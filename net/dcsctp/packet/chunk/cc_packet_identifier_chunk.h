#ifndef NET_DCSCTP_PACKET_CHUNK_CC_PACKET_IDENTIFIER_CHUNK_H_
#define NET_DCSCTP_PACKET_CHUNK_CC_PACKET_IDENTIFIER_CHUNK_H_

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "net/dcsctp/packet/chunk/chunk.h"
#include "net/dcsctp/packet/tlv_trait.h"

namespace dcsctp {

struct CcPacketIdentifierChunkConfig : ChunkConfig {
  // Experimental value. Obtain a temporary IANA assignment before deployment.
  static constexpr int kType = 129;
  static constexpr size_t kHeaderSize = 8;
  static constexpr size_t kVariableLengthAlignment = 0;
};

// Identifies one physical SCTP packet for receiver-timestamp feedback.
class CcPacketIdentifierChunk : public Chunk,
                                public TLVTrait<CcPacketIdentifierChunkConfig> {
 public:
  static constexpr int kType = CcPacketIdentifierChunkConfig::kType;

  explicit CcPacketIdentifierChunk(uint32_t sequence_number)
      : sequence_number_(sequence_number) {}

  static std::optional<CcPacketIdentifierChunk> Parse(
      std::span<const uint8_t> data);

  void SerializeTo(std::vector<uint8_t>& out) const override;
  std::string ToString() const override;

  uint32_t sequence_number() const { return sequence_number_; }

 private:
  const uint32_t sequence_number_;
};

}  // namespace dcsctp

#endif  // NET_DCSCTP_PACKET_CHUNK_CC_PACKET_IDENTIFIER_CHUNK_H_