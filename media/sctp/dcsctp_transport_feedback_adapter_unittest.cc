#include "media/sctp/dcsctp_transport_feedback_adapter.h"

#include <cstdint>

#include "api/transport/ecn_marking.h"
#include "api/transport/network_types.h"
#include "api/units/data_size.h"
#include "api/units/time_delta.h"
#include "api/units/timestamp.h"
#include "net/dcsctp/public/dcsctp_socket.h"
#include "net/dcsctp/public/types.h"
#include "test/gtest.h"

namespace webrtc {
namespace {

TEST(DcSctpTransportFeedbackAdapterTest, CorrelatesSendAndFeedback) {
  DcSctpTransportFeedbackAdapter adapter;
  ASSERT_TRUE(adapter.OnPacketSent(dcsctp::CongestionControlPacketSent{
      .sequence_number = 42,
      .send_time = Timestamp::Millis(100),
      .packet_size = 1200,
  }));
  ASSERT_TRUE(adapter.OnPacketSent(dcsctp::CongestionControlPacketSent{
      .sequence_number = 43,
      .send_time = Timestamp::Millis(110),
      .packet_size = 800,
  }));

  std::optional<TransportPacketsFeedback> result = adapter.OnFeedback(
      dcsctp::CongestionControlFeedback{
          .base_sequence_number = 42,
          .report_timestamp = 0x10000,
          .packets =
              {
                  {.received = true,
                   .ecn = dcsctp::EcnMarking::kCe,
                   .arrival_time_offset = 512},
                  {.received = false,
                   .ecn = dcsctp::EcnMarking::kNotEct,
                   .arrival_time_offset = 0},
              },
      },
      Timestamp::Seconds(10));

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->feedback_time, Timestamp::Seconds(10));
  EXPECT_EQ(result->data_in_flight, DataSize::Zero());
  EXPECT_TRUE(result->transport_supports_ecn);
  ASSERT_EQ(result->packet_feedbacks.size(), 2u);
  EXPECT_EQ(result->packet_feedbacks[0].sent_packet.sequence_number, 42);
  EXPECT_EQ(result->packet_feedbacks[0].sent_packet.send_time,
            Timestamp::Millis(100));
  EXPECT_EQ(result->packet_feedbacks[0].sent_packet.size,
            DataSize::Bytes(1200));
  EXPECT_EQ(result->packet_feedbacks[0].receive_time, Timestamp::Millis(9500));
  EXPECT_EQ(result->packet_feedbacks[0].arrival_time_offset,
            TimeDelta::Millis(500));
  EXPECT_EQ(result->packet_feedbacks[0].ecn, EcnMarking::kCe);
  EXPECT_TRUE(result->packet_feedbacks[1].reported_lost_for_the_first_time);
  EXPECT_FALSE(result->packet_feedbacks[1].IsReceived());
}

TEST(DcSctpTransportFeedbackAdapterTest, UnwrapsPacketSequenceNumbers) {
  DcSctpTransportFeedbackAdapter adapter;
  ASSERT_TRUE(adapter.OnPacketSent(dcsctp::CongestionControlPacketSent{
      .sequence_number = UINT32_MAX,
      .send_time = Timestamp::Millis(100),
      .packet_size = 100,
  }));
  std::optional<SentPacket> wrapped =
      adapter.OnPacketSent(dcsctp::CongestionControlPacketSent{
          .sequence_number = 0,
          .send_time = Timestamp::Millis(101),
          .packet_size = 100,
      });

  ASSERT_TRUE(wrapped.has_value());
  EXPECT_EQ(wrapped->sequence_number, int64_t{UINT32_MAX} + 1);
}

TEST(DcSctpTransportFeedbackAdapterTest, ReportsLateRecoveryAfterLoss) {
  DcSctpTransportFeedbackAdapter adapter;
  ASSERT_TRUE(adapter.OnPacketSent(dcsctp::CongestionControlPacketSent{
      .sequence_number = 42,
      .send_time = Timestamp::Millis(100),
      .packet_size = 1200,
  }));
  dcsctp::CongestionControlFeedback loss{
      .base_sequence_number = 42,
      .report_timestamp = 0,
      .packets = {{.received = false,
                   .ecn = dcsctp::EcnMarking::kNotEct,
                   .arrival_time_offset = 0}},
  };
  ASSERT_TRUE(adapter.OnFeedback(loss, Timestamp::Millis(200)).has_value());
  EXPECT_FALSE(adapter.OnFeedback(loss, Timestamp::Millis(225)).has_value());

  std::optional<TransportPacketsFeedback> recovery = adapter.OnFeedback(
      dcsctp::CongestionControlFeedback{
          .base_sequence_number = 42,
          .report_timestamp = 3277,
          .packets = {{.received = true,
                       .ecn = dcsctp::EcnMarking::kEct1,
                       .arrival_time_offset = 0}},
      },
      Timestamp::Millis(250));

  ASSERT_TRUE(recovery.has_value());
  ASSERT_EQ(recovery->packet_feedbacks.size(), 1u);
  EXPECT_TRUE(
      recovery->packet_feedbacks[0].reported_recovered_for_the_first_time);
}

TEST(DcSctpTransportFeedbackAdapterTest, PreservesProbeClusterMetadata) {
  DcSctpTransportFeedbackAdapter adapter;
  std::optional<SentPacket> sent =
      adapter.OnPacketSent(dcsctp::CongestionControlPacketSent{
          .sequence_number = 42,
          .send_time = Timestamp::Millis(100),
          .packet_size = 1200,
          .probe_bitrate_bps = 1'500'000,
          .probe_cluster_id = 9,
          .probe_cluster_min_probes = 5,
          .probe_cluster_min_bytes = 7500,
          .probe_cluster_bytes_sent = 2400,
      });

  ASSERT_TRUE(sent.has_value());
  EXPECT_EQ(sent->pacing_info.send_bitrate, DataRate::BitsPerSec(1'500'000));
  EXPECT_EQ(sent->pacing_info.probe_cluster_id, 9);
  EXPECT_EQ(sent->pacing_info.probe_cluster_min_probes, 5);
  EXPECT_EQ(sent->pacing_info.probe_cluster_min_bytes, 7500);
  EXPECT_EQ(sent->pacing_info.probe_cluster_bytes_sent, 2400);
}

TEST(DcSctpTransportFeedbackAdapterTest, ExpiresOldSendHistory) {
  DcSctpTransportFeedbackAdapter adapter;
  ASSERT_TRUE(adapter.OnPacketSent(dcsctp::CongestionControlPacketSent{
      .sequence_number = 1,
      .send_time = Timestamp::Zero(),
      .packet_size = 1200,
  }));
  ASSERT_TRUE(adapter.OnPacketSent(dcsctp::CongestionControlPacketSent{
      .sequence_number = 2,
      .send_time = Timestamp::Seconds(61),
      .packet_size = 800,
  }));

  std::optional<TransportPacketsFeedback> result = adapter.OnFeedback(
      dcsctp::CongestionControlFeedback{
          .base_sequence_number = 2,
          .report_timestamp = 0,
          .packets = {{.received = true,
                       .ecn = dcsctp::EcnMarking::kEct1,
                       .arrival_time_offset = 0}},
      },
      Timestamp::Seconds(62));

  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->data_in_flight, DataSize::Zero());
  ASSERT_EQ(result->packet_feedbacks.size(), 1u);
  EXPECT_EQ(result->packet_feedbacks[0].sent_packet.sequence_number, 2);
}

TEST(DcSctpTransportFeedbackAdapterTest, ResetClearsRouteState) {
  DcSctpTransportFeedbackAdapter adapter;
  ASSERT_TRUE(adapter.OnPacketSent(dcsctp::CongestionControlPacketSent{
      .sequence_number = UINT32_MAX,
      .send_time = Timestamp::Millis(100),
      .packet_size = 1200,
  }));
  EXPECT_EQ(adapter.data_in_flight(), DataSize::Bytes(1200));

  adapter.Reset();
  std::optional<SentPacket> sent =
      adapter.OnPacketSent(dcsctp::CongestionControlPacketSent{
          .sequence_number = 7,
          .send_time = Timestamp::Millis(200),
          .packet_size = 800,
      });

  ASSERT_TRUE(sent.has_value());
  EXPECT_EQ(sent->sequence_number, 7);
  EXPECT_EQ(adapter.data_in_flight(), DataSize::Bytes(800));
}

}  // namespace
}  // namespace webrtc
