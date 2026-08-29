#include "net/dcsctp/rx/cc_feedback_tracker.h"

#include <cstddef>

#include "api/units/time_delta.h"
#include "api/units/timestamp.h"
#include "net/dcsctp/common/internal_types.h"
#include "net/dcsctp/packet/chunk/cc_feedback_chunk.h"
#include "net/dcsctp/public/types.h"
#include "test/gtest.h"

namespace dcsctp {
namespace {
using ::webrtc::TimeDelta;
using ::webrtc::Timestamp;

TEST(CcFeedbackTrackerTest, ReportsReceivedPacketsAndGaps) {
  CcFeedbackTracker tracker;
  tracker.Observe(CcPacketSequenceNumber(10), Timestamp::Millis(100),
                  EcnMarking::kEct1);
  tracker.Observe(CcPacketSequenceNumber(12), Timestamp::Millis(125),
                  EcnMarking::kCe);

  std::optional<CcFeedbackChunk> feedback =
      tracker.CreateFeedback(Timestamp::Millis(200));
  ASSERT_TRUE(feedback.has_value());
  EXPECT_EQ(feedback->base_sequence_number(), 10u);
  ASSERT_EQ(feedback->packets().size(), 3u);
  EXPECT_TRUE(feedback->packets()[0].received);
  EXPECT_EQ(feedback->packets()[0].ecn, EcnMarking::kEct1);
  EXPECT_EQ(feedback->packets()[0].arrival_time_offset, 102u);
  EXPECT_FALSE(feedback->packets()[1].received);
  EXPECT_TRUE(feedback->packets()[2].received);
  EXPECT_EQ(feedback->packets()[2].ecn, EcnMarking::kCe);
  EXPECT_TRUE(tracker.has_pending_feedback());
  EXPECT_TRUE(tracker.CreateFeedback(Timestamp::Millis(225)).has_value());
  EXPECT_TRUE(tracker.CreateFeedback(Timestamp::Millis(250)).has_value());
  EXPECT_FALSE(tracker.has_pending_feedback());
}

TEST(CcFeedbackTrackerTest, KeepsFirstArrivalOfDuplicatePacket) {
  CcFeedbackTracker tracker;
  tracker.Observe(CcPacketSequenceNumber(1), Timestamp::Millis(100),
                  EcnMarking::kEct0);
  tracker.Observe(CcPacketSequenceNumber(1), Timestamp::Millis(150),
                  EcnMarking::kCe);

  std::optional<CcFeedbackChunk> feedback =
      tracker.CreateFeedback(Timestamp::Millis(200));
  ASSERT_TRUE(feedback.has_value());
  ASSERT_EQ(feedback->packets().size(), 1u);
  EXPECT_EQ(feedback->packets()[0].ecn, EcnMarking::kEct0);
  EXPECT_EQ(feedback->packets()[0].arrival_time_offset, 102u);
}

TEST(CcFeedbackTrackerTest, SplitsLargeRangesIntoBoundedReports) {
  CcFeedbackTracker tracker;
  constexpr size_t kPacketCount = CcFeedbackTracker::kMaxPacketsPerReport + 1;
  for (size_t index = 0; index < kPacketCount; ++index) {
    tracker.Observe(CcPacketSequenceNumber(static_cast<uint32_t>(index)),
                    Timestamp::Millis(index), EcnMarking::kNotEct);
  }

  std::optional<CcFeedbackChunk> first =
      tracker.CreateFeedback(Timestamp::Seconds(1));
  ASSERT_TRUE(first.has_value());
  EXPECT_EQ(first->packets().size(), CcFeedbackTracker::kMaxPacketsPerReport);
  EXPECT_TRUE(tracker.has_pending_feedback());

  EXPECT_EQ(
      tracker.CreateFeedback(Timestamp::Seconds(1))->base_sequence_number(),
      0u);
  EXPECT_EQ(
      tracker.CreateFeedback(Timestamp::Seconds(1))->base_sequence_number(),
      0u);

  std::optional<CcFeedbackChunk> second =
      tracker.CreateFeedback(Timestamp::Seconds(1));
  ASSERT_TRUE(second.has_value());
  EXPECT_EQ(second->base_sequence_number(),
            CcFeedbackTracker::kMaxPacketsPerReport);
  EXPECT_EQ(second->packets().size(), 1u);
  EXPECT_TRUE(tracker.CreateFeedback(Timestamp::Seconds(1)).has_value());
  EXPECT_TRUE(tracker.CreateFeedback(Timestamp::Seconds(1)).has_value());
  EXPECT_FALSE(tracker.has_pending_feedback());
}

TEST(CcFeedbackTrackerTest, RepeatedFeedbackIncludesLateArrival) {
  CcFeedbackTracker tracker;
  tracker.Observe(CcPacketSequenceNumber(10), Timestamp::Millis(100),
                  EcnMarking::kEct1);
  tracker.Observe(CcPacketSequenceNumber(12), Timestamp::Millis(120),
                  EcnMarking::kEct1);
  ASSERT_TRUE(tracker.CreateFeedback(Timestamp::Millis(200)).has_value());

  tracker.Observe(CcPacketSequenceNumber(11), Timestamp::Millis(210),
                  EcnMarking::kCe);
  std::optional<CcFeedbackChunk> repeated =
      tracker.CreateFeedback(Timestamp::Millis(225));

  ASSERT_TRUE(repeated.has_value());
  ASSERT_EQ(repeated->packets().size(), 3u);
  EXPECT_TRUE(repeated->packets()[1].received);
  EXPECT_EQ(repeated->packets()[1].ecn, EcnMarking::kCe);
}

TEST(CcFeedbackTrackerTest, ResetsOnImplausiblyLargeForwardJump) {
  CcFeedbackTracker tracker;
  tracker.Observe(CcPacketSequenceNumber(1), Timestamp::Millis(1),
                  EcnMarking::kNotEct);
  tracker.Observe(CcPacketSequenceNumber(
                      1 + CcFeedbackTracker::kMaxForwardSequenceJump + 1),
                  Timestamp::Millis(2), EcnMarking::kNotEct);

  std::optional<CcFeedbackChunk> feedback =
      tracker.CreateFeedback(Timestamp::Millis(3));
  ASSERT_TRUE(feedback.has_value());
  EXPECT_EQ(feedback->base_sequence_number(),
            1u + CcFeedbackTracker::kMaxForwardSequenceJump + 1);
  EXPECT_EQ(feedback->packets().size(), 1u);
}

TEST(CcFeedbackTrackerTest, UnwrapsSequenceNumberRollover) {
  CcFeedbackTracker tracker;
  tracker.Observe(CcPacketSequenceNumber(0xffff'ffff), Timestamp::Millis(1),
                  EcnMarking::kNotEct);
  tracker.Observe(CcPacketSequenceNumber(0), Timestamp::Millis(2),
                  EcnMarking::kNotEct);

  std::optional<CcFeedbackChunk> feedback =
      tracker.CreateFeedback(Timestamp::Millis(3));
  ASSERT_TRUE(feedback.has_value());
  EXPECT_EQ(feedback->base_sequence_number(), 0xffff'ffffu);
  EXPECT_EQ(feedback->packets().size(), 2u);
}

}  // namespace
}  // namespace dcsctp