#ifndef NET_DCSCTP_PACKET_CHUNK_CC_FEEDBACK_CHUNK_H_
#define NET_DCSCTP_PACKET_CHUNK_CC_FEEDBACK_CHUNK_H_

#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "net/dcsctp/packet/chunk/chunk.h"
#include "net/dcsctp/packet/tlv_trait.h"
#include "net/dcsctp/public/types.h"

namespace dcsctp {

struct CcFeedbackChunkConfig : ChunkConfig {
  // Experimental value. Obtain a temporary IANA assignment before deployment.
  static constexpr int kType = 131;
  static constexpr size_t kHeaderSize = 16;
  static constexpr size_t kVariableLengthAlignment = 2;
};

// Reports receiver arrival times for physical SCTP packet identifiers.
class CcFeedbackChunk : public Chunk, public TLVTrait<CcFeedbackChunkConfig> {
 public:
  static constexpr int kType = CcFeedbackChunkConfig::kType;
  static constexpr uint16_t kArrivalTimeOffsetMask = 0x1fff;
  static constexpr size_t kMaxPacketCount =
      (std::numeric_limits<uint16_t>::max() -
       CcFeedbackChunkConfig::kHeaderSize) /
      2;

  using PacketInfo = CongestionControlFeedback::PacketInfo;

  CcFeedbackChunk(uint32_t base_sequence_number,
                  uint32_t report_timestamp,
                  std::vector<PacketInfo> packets)
      : base_sequence_number_(base_sequence_number),
        report_timestamp_(report_timestamp),
        packets_(std::move(packets)) {}

  static std::optional<CcFeedbackChunk> Parse(std::span<const uint8_t> data);

  void SerializeTo(std::vector<uint8_t>& out) const override;
  std::string ToString() const override;

  uint32_t base_sequence_number() const { return base_sequence_number_; }
  uint32_t report_timestamp() const { return report_timestamp_; }
  std::span<const PacketInfo> packets() const { return packets_; }

  CongestionControlFeedback TakeFeedback() && {
    return CongestionControlFeedback{
        .base_sequence_number = base_sequence_number_,
        .report_timestamp = report_timestamp_,
        .packets = std::move(packets_),
    };
  }

 private:
  static constexpr size_t kPacketInfoSize = 2;

  const uint32_t base_sequence_number_;
  const uint32_t report_timestamp_;
  std::vector<PacketInfo> packets_;
};

}  // namespace dcsctp

#endif  // NET_DCSCTP_PACKET_CHUNK_CC_FEEDBACK_CHUNK_H_