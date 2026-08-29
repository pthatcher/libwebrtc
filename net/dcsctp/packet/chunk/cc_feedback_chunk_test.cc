#include "net/dcsctp/packet/chunk/cc_feedback_chunk.h"

#include <cstdint>
#include <vector>

#include "net/dcsctp/public/types.h"
#include "net/dcsctp/testing/testing_macros.h"
#include "test/gmock.h"
#include "test/gtest.h"

namespace dcsctp {
namespace {
using ::testing::ElementsAre;
using ::testing::ElementsAreArray;

TEST(CcFeedbackChunkTest, FromCapture) {
  uint8_t data[] = {
      0x83, 0x00, 0x00, 0x16,  // Header and length.
      0x12, 0x34, 0x56, 0x78,  // Base sequence number.
      0x01, 0x02, 0x03, 0x04,  // Report timestamp.
      0x00, 0x03, 0x00, 0x00,  // Packet count and reserved.
      0x80, 0x05,              // Received, not ECT, offset 5.
      0x00, 0x00,              // Not received.
      0xe0, 0x09,              // Received, CE, offset 9.
      0x00, 0x00,              // SCTP padding.
  };

  ASSERT_HAS_VALUE_AND_ASSIGN(CcFeedbackChunk chunk,
                              CcFeedbackChunk::Parse(data));
  EXPECT_EQ(chunk.base_sequence_number(), 0x12345678u);
  EXPECT_EQ(chunk.report_timestamp(), 0x01020304u);
  EXPECT_THAT(
      chunk.packets(),
      ElementsAre(CcFeedbackChunk::PacketInfo(true, EcnMarking::kNotEct, 5),
                  CcFeedbackChunk::PacketInfo(false, EcnMarking::kNotEct, 0),
                  CcFeedbackChunk::PacketInfo(true, EcnMarking::kCe, 9)));
}

TEST(CcFeedbackChunkTest, SerializeAndDeserialize) {
  CcFeedbackChunk chunk(
      123, 456,
      {CcFeedbackChunk::PacketInfo(true, EcnMarking::kEct1, 17),
       CcFeedbackChunk::PacketInfo(false, EcnMarking::kNotEct, 0)});

  std::vector<uint8_t> serialized;
  chunk.SerializeTo(serialized);

  ASSERT_HAS_VALUE_AND_ASSIGN(CcFeedbackChunk deserialized,
                              CcFeedbackChunk::Parse(serialized));
  EXPECT_EQ(deserialized.base_sequence_number(), 123u);
  EXPECT_EQ(deserialized.report_timestamp(), 456u);
  EXPECT_THAT(deserialized.packets(), ElementsAreArray(chunk.packets()));
  EXPECT_EQ(deserialized.ToString(),
            "CCFB, base_sequence_number=123, report_timestamp=456, "
            "packet_count=2");
}

TEST(CcFeedbackChunkTest, RejectsPacketCountMismatch) {
  uint8_t data[] = {0x83, 0x00, 0x00, 0x12, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00,
                    0x00, 0x02, 0x00, 0x02, 0x00, 0x00, 0x80, 0x01, 0x00, 0x00};
  EXPECT_FALSE(CcFeedbackChunk::Parse(data).has_value());
}

TEST(CcFeedbackChunkTest, RejectsMetadataForMissingPacket) {
  uint8_t data[] = {0x83, 0x00, 0x00, 0x12, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00,
                    0x00, 0x02, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00};
  EXPECT_FALSE(CcFeedbackChunk::Parse(data).has_value());
}

TEST(CcFeedbackChunkTest, RejectsNonZeroReservedField) {
  uint8_t data[] = {0x83, 0x00, 0x00, 0x10, 0x00, 0x00, 0x00, 0x01,
                    0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x01};
  EXPECT_FALSE(CcFeedbackChunk::Parse(data).has_value());
}

}  // namespace
}  // namespace dcsctp