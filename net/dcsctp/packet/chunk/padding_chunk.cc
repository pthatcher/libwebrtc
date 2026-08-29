#include "net/dcsctp/packet/chunk/padding_chunk.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "net/dcsctp/packet/bounded_byte_reader.h"
#include "net/dcsctp/packet/bounded_byte_writer.h"
#include "rtc_base/strings/string_builder.h"

namespace dcsctp {

std::optional<PaddingChunk> PaddingChunk::Parse(std::span<const uint8_t> data) {
  std::optional<BoundedByteReader<kHeaderSize>> reader = ParseTLV(data);
  if (!reader.has_value() ||
      !std::ranges::all_of(reader->variable_data(),
                           [](uint8_t value) { return value == 0; })) {
    return std::nullopt;
  }
  return PaddingChunk(reader->variable_data_size());
}

void PaddingChunk::SerializeTo(std::vector<uint8_t>& out) const {
  AllocateTLV(out, padding_bytes_);
}

std::string PaddingChunk::ToString() const {
  webrtc::StringBuilder builder;
  builder << "PAD, padding_bytes=" << padding_bytes_;
  return builder.Release();
}

}  // namespace dcsctp
