#include "media/sctp/dcsctp_congestion_controller.h"

#include <memory>

#include "api/transport/goog_cc_factory.h"
#include "api/transport/network_types.h"
#include "api/units/data_rate.h"
#include "api/units/data_size.h"
#include "api/units/timestamp.h"
#include "test/create_test_environment.h"
#include "test/gtest.h"

namespace webrtc {
namespace {

TEST(DcSctpCongestionControllerTest, InitializesIndependentGoogCcController) {
  Environment env = CreateTestEnvironment();
  DcSctpCongestionController controller(
      env,
      std::make_unique<GoogCcNetworkControllerFactory>(GoogCcFactoryConfig{
          .rfc_8888_feedback_negotiated = true,
      }),
      Timestamp::Millis(100));

  ASSERT_TRUE(controller.target_rate().has_value());
  EXPECT_EQ(controller.target_rate()->target_rate,
            DataRate::KilobitsPerSec(300));
  ASSERT_TRUE(controller.pacer_config().has_value());
  EXPECT_GT(controller.pacer_config()->data_rate(),
            controller.target_rate()->target_rate);
  EXPECT_FALSE(controller.TakeProbeClusters().empty());
  EXPECT_TRUE(controller.TakeProbeClusters().empty());
}

TEST(DcSctpCongestionControllerTest, AcceptsSentPacketsAndFeedback) {
  Environment env = CreateTestEnvironment();
  DcSctpCongestionController controller(
      env,
      std::make_unique<GoogCcNetworkControllerFactory>(GoogCcFactoryConfig{
          .rfc_8888_feedback_negotiated = true,
      }),
      Timestamp::Zero());

  SentPacket sent_packet{
      .send_time = Timestamp::Millis(10),
      .size = DataSize::Bytes(1200),
      .sequence_number = 1,
  };
  controller.OnPacketSent(sent_packet);

  TransportPacketsFeedback feedback;
  feedback.feedback_time = Timestamp::Millis(30);
  PacketResult packet_result;
  packet_result.sent_packet = sent_packet;
  packet_result.receive_time = Timestamp::Millis(20);
  feedback.packet_feedbacks.push_back(packet_result);
  controller.OnFeedback(std::move(feedback));
  controller.OnProcessInterval(Timestamp::Millis(50), DataSize::Zero());

  ASSERT_TRUE(controller.target_rate().has_value());
  EXPECT_TRUE(controller.target_rate()->target_rate.IsFinite());
  ASSERT_TRUE(controller.congestion_window().has_value());
  EXPECT_TRUE(controller.congestion_window()->IsFinite());
}

}  // namespace
}  // namespace webrtc
