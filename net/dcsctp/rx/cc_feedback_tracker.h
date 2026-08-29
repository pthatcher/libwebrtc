#ifndef NET_DCSCTP_RX_CC_FEEDBACK_TRACKER_H_
#define NET_DCSCTP_RX_CC_FEEDBACK_TRACKER_H_

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>

#include "api/units/timestamp.h"
#include "net/dcsctp/common/internal_types.h"
#include "net/dcsctp/common/sequence_numbers.h"
#include "net/dcsctp/packet/chunk/cc_feedback_chunk.h"
#include "net/dcsctp/public/types.h"

namespace dcsctp {

// Tracks first arrival times and creates bounded contiguous feedback reports.
class CcFeedbackTracker {
 public:
  static constexpr size_t kMaxPacketsPerReport = 512;
  static constexpr int64_t kMaxForwardSequenceJump = 4096;
  static constexpr int kFeedbackRepeatCount = 2;

  void Observe(CcPacketSequenceNumber sequence_number,
               webrtc::Timestamp arrival_time,
               EcnMarking ecn);

  bool has_pending_feedback() const {
    return next_feedback_sequence_number_.has_value() || repeats_remaining_ > 0;
  }

  std::optional<CcFeedbackChunk> CreateFeedback(webrtc::Timestamp now);
  void Reset();

 private:
  struct Reception {
    webrtc::Timestamp arrival_time;
    EcnMarking ecn;
  };

  static uint32_t CompactTimestamp(webrtc::Timestamp timestamp);
  static uint16_t ArrivalTimeOffset(webrtc::Timestamp report_time,
                                    webrtc::Timestamp arrival_time);

  UnwrappedCcPacketSequenceNumber::Unwrapper sequence_unwrapper_;
  std::map<int64_t, Reception> receptions_;
  std::optional<int64_t> next_feedback_sequence_number_;
  int64_t highest_sequence_number_ = 0;
  int64_t repeated_first_sequence_number_ = 0;
  int64_t repeated_last_sequence_number_ = -1;
  int repeats_remaining_ = 0;
};

}  // namespace dcsctp

#endif  // NET_DCSCTP_RX_CC_FEEDBACK_TRACKER_H_