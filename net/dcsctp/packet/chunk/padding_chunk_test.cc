#include "net/dcsctp/packet/chunk/padding_chunk.h"

#include <cstdint>
#include <vector>

#include "net/dcsctp/testing/testing_macros.h"
#include "test/gtest.h"

namespace dcsctp {
namespace {

TEST(PaddingChunkTest, FromCapture) {
  uint8_t data[] = {0x84, 0x00, 0x00, 0x07, 0x00, 0x00, 0x00, 0x00};

  ASSERT_HAS_VALUE_AND_ASSIGN(PaddingChunk chunk, PaddingChunk::Parse(data));
  EXPECT_EQ(chunk.padding_bytes(), 3u);
}

TEST(PaddingChunkTest, SerializeAndDeserialize) {
  PaddingChunk chunk(37);

  std::vector<uint8_t> serialized;
  chunk.SerializeTo(serialized);

  ASSERT_HAS_VALUE_AND_ASSIGN(PaddingChunk deserialized,
                              PaddingChunk::Parse(serialized));
  EXPECT_EQ(deserialized.padding_bytes(), 37u);
  EXPECT_EQ(deserialized.ToString(), "PAD, padding_bytes=37");
}

TEST(PaddingChunkTest, RejectsNonZeroPadding) {
  uint8_t data[] = {0x84, 0x00, 0x00, 0x08, 0x00, 0x01, 0x00, 0x00};
  EXPECT_FALSE(PaddingChunk::Parse(data).has_value());
}

}  // namespace
}  // namespace dcsctp
