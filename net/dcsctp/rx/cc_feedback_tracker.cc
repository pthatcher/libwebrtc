#include "net/dcsctp/rx/cc_feedback_tracker.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <utility>
#include <vector>

#include "api/units/time_delta.h"
#include "api/units/timestamp.h"
#include "net/dcsctp/common/internal_types.h"
#include "net/dcsctp/common/sequence_numbers.h"
#include "net/dcsctp/packet/chunk/cc_feedback_chunk.h"
#include "net/dcsctp/public/types.h"

namespace dcsctp {
namespace {

constexpr uint16_t kArrivalTimeOffsetOverRange = 0x1ffe;
constexpr uint16_t kArrivalTimeOffsetUnavailable = 0x1fff;

}  // namespace

void CcFeedbackTracker::Reset() {
  sequence_unwrapper_ = UnwrappedCcPacketSequenceNumber::Unwrapper();
  receptions_.clear();
  next_feedback_sequence_number_.reset();
  highest_sequence_number_ = 0;
  repeated_first_sequence_number_ = 0;
  repeated_last_sequence_number_ = -1;
  repeats_remaining_ = 0;
}

void CcFeedbackTracker::Observe(CcPacketSequenceNumber sequence_number,
                                webrtc::Timestamp arrival_time,
                                EcnMarking ecn) {
  int64_t unwrapped = *sequence_unwrapper_.Unwrap(sequence_number);
  if (repeats_remaining_ > 0 && unwrapped >= repeated_first_sequence_number_ &&
      unwrapped <= repeated_last_sequence_number_) {
    receptions_.try_emplace(unwrapped, Reception{arrival_time, ecn});
    return;
  }
  if (!next_feedback_sequence_number_.has_value()) {
    next_feedback_sequence_number_ = unwrapped;
    highest_sequence_number_ = unwrapped;
  } else if (unwrapped < *next_feedback_sequence_number_) {
    if (repeats_remaining_ > 0 &&
        unwrapped >= repeated_first_sequence_number_ &&
        unwrapped <= repeated_last_sequence_number_) {
      receptions_.try_emplace(unwrapped, Reception{arrival_time, ecn});
    }
    return;
  } else if (unwrapped - *next_feedback_sequence_number_ >
             kMaxForwardSequenceJump) {
    receptions_.clear();
    next_feedback_sequence_number_ = unwrapped;
    highest_sequence_number_ = unwrapped;
  } else {
    highest_sequence_number_ = std::max(highest_sequence_number_, unwrapped);
  }

  receptions_.try_emplace(unwrapped, Reception{arrival_time, ecn});
}

std::optional<CcFeedbackChunk> CcFeedbackTracker::CreateFeedback(
    webrtc::Timestamp now) {
  if (!next_feedback_sequence_number_.has_value()) {
    if (repeats_remaining_ == 0) {
      return std::nullopt;
    }
  }

  int64_t first;
  int64_t last;
  if (repeats_remaining_ > 0) {
    first = repeated_first_sequence_number_;
    last = repeated_last_sequence_number_;
    --repeats_remaining_;
  } else {
    first = *next_feedback_sequence_number_;
    last = std::min(highest_sequence_number_,
                    first + static_cast<int64_t>(kMaxPacketsPerReport) - 1);
    repeated_first_sequence_number_ = first;
    repeated_last_sequence_number_ = last;
    repeats_remaining_ = kFeedbackRepeatCount;
    if (last == highest_sequence_number_) {
      next_feedback_sequence_number_.reset();
    } else {
      next_feedback_sequence_number_ = last + 1;
    }
  }
  std::vector<CcFeedbackChunk::PacketInfo> packets;
  packets.reserve(static_cast<size_t>(last - first + 1));
  for (int64_t sequence_number = first; sequence_number <= last;
       ++sequence_number) {
    auto reception = receptions_.find(sequence_number);
    if (reception == receptions_.end()) {
      packets.push_back(
          CcFeedbackChunk::PacketInfo(false, EcnMarking::kNotEct, 0));
    } else {
      packets.push_back(CcFeedbackChunk::PacketInfo(
          true, reception->second.ecn,
          ArrivalTimeOffset(now, reception->second.arrival_time)));
    }
  }

  if (repeats_remaining_ == 0) {
    receptions_.erase(receptions_.begin(), receptions_.upper_bound(last));
  }

  return CcFeedbackChunk(static_cast<uint32_t>(first), CompactTimestamp(now),
                         std::move(packets));
}

uint32_t CcFeedbackTracker::CompactTimestamp(webrtc::Timestamp timestamp) {
  int64_t seconds = timestamp.us() / 1'000'000;
  int64_t micros = timestamp.us() % 1'000'000;
  return static_cast<uint32_t>(seconds * 65536 + (micros * 65536) / 1'000'000);
}

uint16_t CcFeedbackTracker::ArrivalTimeOffset(webrtc::Timestamp report_time,
                                              webrtc::Timestamp arrival_time) {
  if (!report_time.IsFinite() || !arrival_time.IsFinite() ||
      arrival_time > report_time) {
    return kArrivalTimeOffsetUnavailable;
  }
  int64_t offset = ((report_time - arrival_time).us() * 1024) / 1'000'000;
  return static_cast<uint16_t>(
      std::min<int64_t>(offset, kArrivalTimeOffsetOverRange));
}

}  // namespace dcsctp