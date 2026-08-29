#ifndef NET_DCSCTP_PACKET_CHUNK_PADDING_CHUNK_H_
#define NET_DCSCTP_PACKET_CHUNK_PADDING_CHUNK_H_

#include <cstddef>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "net/dcsctp/packet/chunk/chunk.h"
#include "net/dcsctp/packet/tlv_trait.h"

namespace dcsctp {

struct PaddingChunkConfig : ChunkConfig {
  // RFC 4820, Section 3.
  static constexpr int kType = 0x84;
  static constexpr size_t kHeaderSize = 4;
  static constexpr size_t kVariableLengthAlignment = 1;
};

// Adds non-user-data bytes to an SCTP packet, as specified by RFC 4820.
class PaddingChunk : public Chunk, public TLVTrait<PaddingChunkConfig> {
 public:
  static constexpr int kType = PaddingChunkConfig::kType;

  explicit PaddingChunk(size_t padding_bytes) : padding_bytes_(padding_bytes) {}

  static std::optional<PaddingChunk> Parse(std::span<const uint8_t> data);

  void SerializeTo(std::vector<uint8_t>& out) const override;
  std::string ToString() const override;

  size_t padding_bytes() const { return padding_bytes_; }

 private:
  const size_t padding_bytes_;
};

}  // namespace dcsctp

#endif  // NET_DCSCTP_PACKET_CHUNK_PADDING_CHUNK_H_
