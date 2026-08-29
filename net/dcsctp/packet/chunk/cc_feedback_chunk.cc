#include "net/dcsctp/packet/chunk/cc_feedback_chunk.h"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "net/dcsctp/packet/bounded_byte_reader.h"
#include "net/dcsctp/packet/bounded_byte_writer.h"
#include "rtc_base/checks.h"
#include "rtc_base/strings/string_builder.h"

namespace dcsctp {
namespace {

constexpr uint16_t kReceivedMask = 0x8000;
constexpr uint16_t kEcnMask = 0x6000;
constexpr int kEcnShift = 13;

}  // namespace

std::optional<CcFeedbackChunk> CcFeedbackChunk::Parse(
    std::span<const uint8_t> data) {
  std::optional<BoundedByteReader<kHeaderSize>> reader = ParseTLV(data);
  if (!reader.has_value()) {
    return std::nullopt;
  }

  uint16_t packet_count = reader->Load16<12>();
  if (reader->Load16<14>() != 0 ||
      reader->variable_data_size() != packet_count * kPacketInfoSize) {
    return std::nullopt;
  }

  std::vector<PacketInfo> packets;
  packets.reserve(packet_count);
  for (size_t index = 0; index < packet_count; ++index) {
    BoundedByteReader<kPacketInfoSize> packet_reader =
        reader->sub_reader<kPacketInfoSize>(index * kPacketInfoSize);
    uint16_t encoded = packet_reader.Load16<0>();
    bool received = (encoded & kReceivedMask) != 0;
    EcnMarking ecn = static_cast<EcnMarking>((encoded & kEcnMask) >> kEcnShift);
    uint16_t arrival_time_offset = encoded & kArrivalTimeOffsetMask;
    if (!received && encoded != 0) {
      return std::nullopt;
    }
    packets.push_back(PacketInfo(received, ecn, arrival_time_offset));
  }

  return CcFeedbackChunk(reader->Load32<4>(), reader->Load32<8>(),
                         std::move(packets));
}

void CcFeedbackChunk::SerializeTo(std::vector<uint8_t>& out) const {
  RTC_CHECK_LE(packets_.size(), kMaxPacketCount);
  size_t variable_size = packets_.size() * kPacketInfoSize;
  BoundedByteWriter<kHeaderSize> writer = AllocateTLV(out, variable_size);
  writer.Store32<4>(base_sequence_number_);
  writer.Store32<8>(report_timestamp_);
  writer.Store16<12>(static_cast<uint16_t>(packets_.size()));
  writer.Store16<14>(0);

  for (size_t index = 0; index < packets_.size(); ++index) {
    const PacketInfo& packet = packets_[index];
    RTC_CHECK_LE(packet.arrival_time_offset, kArrivalTimeOffsetMask);
    RTC_CHECK(packet.received || (packet.ecn == EcnMarking::kNotEct &&
                                  packet.arrival_time_offset == 0));
    uint16_t encoded = packet.received ? kReceivedMask : 0;
    encoded |= static_cast<uint16_t>(packet.ecn) << kEcnShift;
    encoded |= packet.arrival_time_offset;
    BoundedByteWriter<kPacketInfoSize> packet_writer =
        writer.sub_writer<kPacketInfoSize>(index * kPacketInfoSize);
    packet_writer.Store16<0>(encoded);
  }
}

std::string CcFeedbackChunk::ToString() const {
  webrtc::StringBuilder builder;
  builder << "CCFB, base_sequence_number=" << base_sequence_number_
          << ", report_timestamp=" << report_timestamp_
          << ", packet_count=" << packets_.size();
  return builder.Release();
}

}  // namespace dcsctp