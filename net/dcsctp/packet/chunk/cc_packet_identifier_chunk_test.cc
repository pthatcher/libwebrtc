#include "net/dcsctp/packet/chunk/cc_packet_identifier_chunk.h"

#include <cstdint>
#include <vector>

#include "net/dcsctp/testing/testing_macros.h"
#include "test/gtest.h"

namespace dcsctp {
namespace {

TEST(CcPacketIdentifierChunkTest, FromCapture) {
  uint8_t data[] = {0x81, 0x00, 0x00, 0x08, 0x12, 0x34, 0x56, 0x78};

  ASSERT_HAS_VALUE_AND_ASSIGN(CcPacketIdentifierChunk chunk,
                              CcPacketIdentifierChunk::Parse(data));
  EXPECT_EQ(chunk.sequence_number(), 0x12345678u);
}

TEST(CcPacketIdentifierChunkTest, SerializeAndDeserialize) {
  CcPacketIdentifierChunk chunk(0xfedcba98);

  std::vector<uint8_t> serialized;
  chunk.SerializeTo(serialized);

  ASSERT_HAS_VALUE_AND_ASSIGN(CcPacketIdentifierChunk deserialized,
                              CcPacketIdentifierChunk::Parse(serialized));
  EXPECT_EQ(deserialized.sequence_number(), 0xfedcba98u);
  EXPECT_EQ(deserialized.ToString(), "CCID, sequence_number=4275878552");
}

TEST(CcPacketIdentifierChunkTest, RejectsWrongLength) {
  uint8_t data[] = {0x81, 0x00, 0x00, 0x04};
  EXPECT_FALSE(CcPacketIdentifierChunk::Parse(data).has_value());
}

}  // namespace
}  // namespace dcsctp