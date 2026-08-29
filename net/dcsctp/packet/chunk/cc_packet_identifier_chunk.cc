#include "net/dcsctp/packet/chunk/cc_packet_identifier_chunk.h"

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "net/dcsctp/packet/bounded_byte_reader.h"
#include "net/dcsctp/packet/bounded_byte_writer.h"
#include "rtc_base/strings/string_builder.h"

namespace dcsctp {

std::optional<CcPacketIdentifierChunk> CcPacketIdentifierChunk::Parse(
    std::span<const uint8_t> data) {
  std::optional<BoundedByteReader<kHeaderSize>> reader = ParseTLV(data);
  if (!reader.has_value()) {
    return std::nullopt;
  }
  return CcPacketIdentifierChunk(reader->Load32<4>());
}

void CcPacketIdentifierChunk::SerializeTo(std::vector<uint8_t>& out) const {
  BoundedByteWriter<kHeaderSize> writer = AllocateTLV(out);
  writer.Store32<4>(sequence_number_);
}

std::string CcPacketIdentifierChunk::ToString() const {
  webrtc::StringBuilder builder;
  builder << "CCID, sequence_number=" << sequence_number_;
  return builder.Release();
}

}  // namespace dcsctp