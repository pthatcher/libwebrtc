#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "absl/strings/string_view.h"
#include "api/environment/environment.h"
#include "api/test/create_network_emulation_manager.h"
#include "api/test/network_emulation/network_emulation_interfaces.h"
#include "api/test/network_emulation_manager.h"
#include "api/test/simulated_network.h"
#include "api/transport/goog_cc_factory.h"
#include "api/units/data_rate.h"
#include "api/units/data_size.h"
#include "api/units/time_delta.h"
#include "api/units/timestamp.h"
#include "media/sctp/dcsctp_congestion_controller.h"
#include "media/sctp/dcsctp_transport_feedback_adapter.h"
#include "net/dcsctp/public/dcsctp_message.h"
#include "net/dcsctp/public/dcsctp_options.h"
#include "net/dcsctp/public/dcsctp_socket.h"
#include "net/dcsctp/public/types.h"
#include "net/dcsctp/socket/dcsctp_socket.h"
#include "net/dcsctp/timer/task_queue_timeout.h"
#include "rtc_base/copy_on_write_buffer.h"
#include "rtc_base/logging.h"
#include "rtc_base/random.h"
#include "rtc_base/socket_address.h"
#include "rtc_base/task_utils/repeating_task.h"
#include "rtc_base/thread.h"
#include "system_wrappers/include/clock.h"
#include "test/create_test_environment.h"
#include "test/gtest.h"
#include "test/network/simulated_network.h"

namespace webrtc {
namespace {

constexpr dcsctp::StreamID kStreamId(1);
constexpr dcsctp::PPID kPpid(53);
constexpr size_t kTestMessageSize = 128 * 1024;
constexpr size_t kDesiredBacklog = 1024 * 1024;

class BoundSocket : public EmulatedNetworkReceiverInterface {
 public:
  void Bind(EmulatedEndpoint* endpoint) {
    endpoint_ = endpoint;
    uint16_t port = endpoint->BindReceiver(0, this).value();
    source_address_ = SocketAddress(endpoint_->GetPeerLocalAddress(), port);
  }

  void SetDestination(const BoundSocket& destination) {
    destination_address_ = destination.source_address_;
  }

  void SetReceiver(std::function<void(EmulatedIpPacket)> receiver) {
    receiver_ = std::move(receiver);
  }

  void Send(std::span<const uint8_t> data) {
    endpoint_->SendPacket(source_address_, destination_address_,
                          CopyOnWriteBuffer(data.data(), data.size()));
  }

 private:
  void OnPacketReceived(EmulatedIpPacket packet) override {
    receiver_(std::move(packet));
  }

  EmulatedEndpoint* endpoint_ = nullptr;
  SocketAddress source_address_;
  SocketAddress destination_address_;
  std::function<void(EmulatedIpPacket)> receiver_;
};

class GoogCcSctpActor : public dcsctp::DcSctpSocketCallbacks {
 public:
  GoogCcSctpActor(absl::string_view name,
                  BoundSocket& network_socket,
                  const Environment& env)
      : thread_(Thread::Current()),
        network_socket_(network_socket),
        env_(env),
        timeout_factory_(
            *thread_,
            [this] { return dcsctp::TimeMs(env_.clock().CurrentTime().ms()); },
            [this](dcsctp::TimeoutID timeout_id) {
              socket_.HandleTimeout(timeout_id);
            }),
        random_(1),
        controller_(
            env_,
            std::make_unique<GoogCcNetworkControllerFactory>(
                GoogCcFactoryConfig{.rfc_8888_feedback_negotiated = true}),
            env_.clock().CurrentTime()),
        socket_(name, *this, nullptr, CreateOptions()) {
    network_socket_.SetReceiver([this](EmulatedIpPacket packet) {
      Timestamp arrival_time = packet.arrival_time;
      dcsctp::EcnMarking ecn = ToDcSctpEcn(packet.ecn);
      CopyOnWriteBuffer data = std::move(packet.data);
      thread_->PostTask([this, arrival_time, ecn, data = std::move(data)] {
        socket_.ReceivePacket(
            data, dcsctp::PacketReceiveMetadata{.arrival_time = arrival_time,
                                                .ecn = ecn});
      });
    });
    ApplyControllerUpdate();
    process_task_ = RepeatingTaskHandle::DelayedStart(
        thread_, controller_.process_interval(),
        [this] {
          controller_.OnProcessInterval(
              env_.clock().CurrentTime(),
              DataSize::Bytes(socket_.total_buffered_amount()));
          ApplyControllerUpdate();
          return controller_.process_interval();
        },
        TaskQueueBase::DelayPrecision::kLow, &env_.clock());
  }

  ~GoogCcSctpActor() override {
    if (process_task_.Running()) {
      process_task_.Stop();
    }
  }

  void Connect() { socket_.Connect(); }
  bool connected() const {
    return socket_.state() == dcsctp::SocketState::kConnected;
  }

  void QueueMessages(size_t count, size_t message_size = kTestMessageSize) {
    for (size_t index = 0; index < count; ++index) {
      socket_.Send(dcsctp::DcSctpMessage(kStreamId, kPpid,
                                         std::vector<uint8_t>(message_size)),
                   dcsctp::SendOptions());
    }
  }

  void StartContinuousSending() {
    sending_ = true;
    socket_.SetBufferedAmountLowThreshold(kStreamId, kDesiredBacklog / 2);
    ScheduleRefill();
  }

  size_t TakeReceivedBytes() {
    size_t bytes = received_bytes_;
    received_bytes_ = 0;
    return bytes;
  }
  size_t total_received_bytes() const { return total_received_bytes_; }

  DataRate target_rate() const {
    return controller_.target_rate().has_value()
               ? controller_.target_rate()->target_rate
               : DataRate::Zero();
  }

  dcsctp::SendPacketStatus SendPacketWithStatus(
      std::span<const uint8_t> data) override {
    network_socket_.Send(data);
    return dcsctp::SendPacketStatus::kSuccess;
  }

  std::unique_ptr<dcsctp::Timeout> CreateTimeout(
      TaskQueueBase::DelayPrecision precision) override {
    return timeout_factory_.CreateTimeout(precision);
  }

  Timestamp Now() override { return env_.clock().CurrentTime(); }

  uint32_t GetRandomInt(uint32_t low, uint32_t high) override {
    return random_.Rand(low, high);
  }

  void OnMessageReceived(dcsctp::DcSctpMessage message) override {
    received_bytes_ += message.payload().size();
    total_received_bytes_ += message.payload().size();
  }

  void OnCongestionControlFeedback(
      dcsctp::CongestionControlFeedback feedback) override {
    std::optional<TransportPacketsFeedback> adapted =
        feedback_adapter_.OnFeedback(std::move(feedback), Now());
    if (adapted.has_value()) {
      controller_.OnFeedback(std::move(*adapted));
      ApplyControllerUpdate();
    }
  }

  void OnCongestionControlPacketSent(
      dcsctp::CongestionControlPacketSent packet) override {
    std::optional<SentPacket> sent = feedback_adapter_.OnPacketSent(packet);
    if (sent.has_value()) {
      controller_.OnPacketSent(std::move(*sent));
      ApplyControllerUpdate();
    }
  }

  void OnTotalBufferedAmountLow() override { ScheduleRefill(); }
  void OnBufferedAmountLow(dcsctp::StreamID) override { ScheduleRefill(); }
  void OnError(dcsctp::ErrorKind, absl::string_view) override {}
  void OnAborted(dcsctp::ErrorKind, absl::string_view) override {}
  void OnConnected() override { ApplyControllerUpdate(); }
  void OnClosed() override {}
  void OnConnectionRestarted() override {}
  void OnStreamsResetFailed(std::span<const dcsctp::StreamID>,
                            absl::string_view) override {}
  void OnStreamsResetPerformed(std::span<const dcsctp::StreamID>) override {}
  void OnIncomingStreamsReset(std::span<const dcsctp::StreamID>) override {}

 private:
  static dcsctp::DcSctpOptions CreateOptions() {
    dcsctp::DcSctpOptions options;
    options.mtu = 1200;
    options.heartbeat_interval = dcsctp::DurationMs(0);
    options.enable_congestion_control_feedback = true;
    options.congestion_control_mode = dcsctp::CongestionControlMode::kGoogCc;
    return options;
  }

  static dcsctp::EcnMarking ToDcSctpEcn(EcnMarking ecn) {
    return static_cast<dcsctp::EcnMarking>(static_cast<uint8_t>(ecn));
  }

  void ScheduleRefill() {
    if (!sending_ || refill_pending_) {
      return;
    }
    refill_pending_ = true;
    thread_->PostTask([this] {
      refill_pending_ = false;
      if (!sending_ || socket_.total_buffered_amount() >= kDesiredBacklog) {
        return;
      }
      socket_.Send(
          dcsctp::DcSctpMessage(kStreamId, kPpid,
                                std::vector<uint8_t>(kTestMessageSize)),
          dcsctp::SendOptions());
      ScheduleRefill();
    });
  }

  void ApplyControllerUpdate() {
    if (controller_.target_rate().has_value()) {
      socket_.SetCongestionControlPacingRate(
          controller_.target_rate()->target_rate.bps());
    }
    if (controller_.congestion_window().has_value()) {
      DataSize window = *controller_.congestion_window();
      DataSize in_flight = feedback_adapter_.data_in_flight();
      socket_.SetCongestionControlSendAllowance(
          window > in_flight ? (window - in_flight).bytes() : 0);
    }
    if (socket_.state() == dcsctp::SocketState::kConnected) {
      for (const ProbeClusterConfig& probe : controller_.TakeProbeClusters()) {
        socket_.SendCongestionControlProbe(dcsctp::CongestionControlProbe{
            .target_bitrate_bps =
                static_cast<uint64_t>(probe.target_data_rate.bps()),
            .cluster_id = probe.id,
            .min_packet_count = probe.target_probe_count,
            .min_bytes = static_cast<size_t>(
                (probe.target_data_rate * probe.target_duration).bytes()),
            .min_packet_interval = probe.min_probe_delta,
        });
      }
    }
  }

  Thread* const thread_;
  BoundSocket& network_socket_;
  const Environment& env_;
  dcsctp::TaskQueueTimeoutFactory timeout_factory_;
  Random random_;
  DcSctpTransportFeedbackAdapter feedback_adapter_;
  DcSctpCongestionController controller_;
  dcsctp::DcSctpSocket socket_;
  RepeatingTaskHandle process_task_;
  bool sending_ = false;
  bool refill_pending_ = false;
  size_t received_bytes_ = 0;
  size_t total_received_bytes_ = 0;
};

class DcSctpCongestionControlNetworkTest : public ::testing::Test {
 protected:
  DcSctpCongestionControlNetworkTest()
      : emulation_(
            CreateNetworkEmulationManager({.time_mode = TimeMode::kSimulated})),
        env_(CreateTestEnvironment(
            {.time = emulation_->time_controller()->GetClock()})) {}

  void CreateNetwork(BuiltInNetworkBehaviorConfig forward_config,
                     BuiltInNetworkBehaviorConfig return_config) {
    EmulatedEndpoint* sender_endpoint =
        emulation_->CreateEndpoint(EmulatedEndpointConfig());
    EmulatedEndpoint* receiver_endpoint =
        emulation_->CreateEndpoint(EmulatedEndpointConfig());
    auto forward_behavior = std::make_unique<SimulatedNetwork>(forward_config);
    forward_network_ = forward_behavior.get();
    auto return_behavior = std::make_unique<SimulatedNetwork>(return_config);
    return_network_ = return_behavior.get();
    EmulatedNetworkNode* forward_node =
        emulation_->CreateEmulatedNode(std::move(forward_behavior));
    EmulatedNetworkNode* return_node =
        emulation_->CreateEmulatedNode(std::move(return_behavior));
    emulation_->CreateRoute(sender_endpoint, {forward_node}, receiver_endpoint);
    emulation_->CreateRoute(receiver_endpoint, {return_node}, sender_endpoint);
    sender_socket_.Bind(sender_endpoint);
    receiver_socket_.Bind(receiver_endpoint);
    sender_socket_.SetDestination(receiver_socket_);
    receiver_socket_.SetDestination(sender_socket_);
  }

  void AdvanceTime(TimeDelta duration) {
    constexpr TimeDelta kStep = TimeDelta::Millis(10);
    TimeDelta advanced = TimeDelta::Zero();
    while (advanced < duration) {
      TimeDelta step = std::min(kStep, duration - advanced);
      emulation_->time_controller()->AdvanceTime(step);
      advanced += step;
    }
  }

  DataRate MeasureRate(GoogCcSctpActor& receiver, TimeDelta duration) {
    receiver.TakeReceivedBytes();
    AdvanceTime(duration);
    return DataSize::Bytes(receiver.TakeReceivedBytes()) / duration;
  }

  std::unique_ptr<NetworkEmulationManager> emulation_;
  Environment env_;
  SimulatedNetwork* forward_network_ = nullptr;
  SimulatedNetwork* return_network_ = nullptr;
  BoundSocket sender_socket_;
  BoundSocket receiver_socket_;
};

TEST_F(DcSctpCongestionControlNetworkTest, ConvergesOnOneMegabitLink) {
  BuiltInNetworkBehaviorConfig config;
  config.link_capacity = DataRate::KilobitsPerSec(1000);
  config.queue_delay_ms = 30;
  CreateNetwork(config, config);
  GoogCcSctpActor sender("A", sender_socket_, env_);
  GoogCcSctpActor receiver("Z", receiver_socket_, env_);
  sender.Connect();
  AdvanceTime(TimeDelta::Seconds(1));
  ASSERT_TRUE(sender.connected());
  sender.StartContinuousSending();

  AdvanceTime(TimeDelta::Seconds(2));
  DataRate delivered = MeasureRate(receiver, TimeDelta::Seconds(1));

  EXPECT_GT(delivered, DataRate::KilobitsPerSec(500));
  EXPECT_LT(delivered, DataRate::KilobitsPerSec(1100));
  EXPECT_GT(sender.target_rate(), DataRate::KilobitsPerSec(500));
}

TEST_F(DcSctpCongestionControlNetworkTest, AdaptsToBandwidthReduction) {
  BuiltInNetworkBehaviorConfig config;
  config.link_capacity = DataRate::KilobitsPerSec(1000);
  config.queue_delay_ms = 30;
  CreateNetwork(config, config);
  GoogCcSctpActor sender("A", sender_socket_, env_);
  GoogCcSctpActor receiver("Z", receiver_socket_, env_);
  sender.Connect();
  AdvanceTime(TimeDelta::Seconds(1));
  sender.StartContinuousSending();
  AdvanceTime(TimeDelta::Seconds(2));
  DataRate before = MeasureRate(receiver, TimeDelta::Seconds(1));

  config.link_capacity = DataRate::KilobitsPerSec(300);
  forward_network_->SetConfig(config);
  AdvanceTime(TimeDelta::Seconds(2));
  DataRate after = MeasureRate(receiver, TimeDelta::Seconds(1));

  EXPECT_GT(before, DataRate::KilobitsPerSec(500));
  EXPECT_LT(after, DataRate::KilobitsPerSec(450));
  EXPECT_LT(sender.target_rate(), DataRate::KilobitsPerSec(500));
}

TEST_F(DcSctpCongestionControlNetworkTest, ContinuesWithFeedbackPacketLoss) {
  BuiltInNetworkBehaviorConfig forward_config;
  forward_config.link_capacity = DataRate::KilobitsPerSec(1000);
  forward_config.queue_delay_ms = 30;
  BuiltInNetworkBehaviorConfig return_config = forward_config;
  CreateNetwork(forward_config, return_config);
  GoogCcSctpActor sender("A", sender_socket_, env_);
  GoogCcSctpActor receiver("Z", receiver_socket_, env_);
  sender.Connect();
  AdvanceTime(TimeDelta::Seconds(1));
  ASSERT_TRUE(sender.connected());
  return_config.loss_percent = 30;
  return_network_->SetConfig(return_config);
  sender.StartContinuousSending();

  DataRate delivered = MeasureRate(receiver, TimeDelta::Seconds(4));

  EXPECT_GT(delivered, DataRate::KilobitsPerSec(100));
  EXPECT_TRUE(sender.target_rate().IsFinite());
  EXPECT_GT(sender.target_rate(), DataRate::KilobitsPerSec(100));
}

TEST_F(DcSctpCongestionControlNetworkTest, HandlesHighRttAndReordering) {
  BuiltInNetworkBehaviorConfig config;
  config.link_capacity = DataRate::KilobitsPerSec(800);
  config.queue_delay_ms = 100;
  config.delay_standard_deviation_ms = 30;
  config.allow_reordering = true;
  CreateNetwork(config, config);
  GoogCcSctpActor sender("A", sender_socket_, env_);
  GoogCcSctpActor receiver("Z", receiver_socket_, env_);
  sender.Connect();
  AdvanceTime(TimeDelta::Seconds(2));
  ASSERT_TRUE(sender.connected());
  constexpr size_t kHighRttMessageSize = 16 * 1024;
  sender.QueueMessages(2, kHighRttMessageSize);

  AdvanceTime(TimeDelta::Seconds(4));

  EXPECT_EQ(receiver.total_received_bytes(), 2 * kHighRttMessageSize);
  EXPECT_TRUE(sender.target_rate().IsFinite());
}

TEST_F(DcSctpCongestionControlNetworkTest,
       MatchesCanonicalRtpCapacityStepProfile) {
  BuiltInNetworkBehaviorConfig forward_config;
  forward_config.link_capacity = DataRate::KilobitsPerSec(500);
  forward_config.queue_delay_ms = 100;
  BuiltInNetworkBehaviorConfig return_config;
  return_config.queue_delay_ms = 100;
  CreateNetwork(forward_config, return_config);
  GoogCcSctpActor sender("A", sender_socket_, env_);
  GoogCcSctpActor receiver("Z", receiver_socket_, env_);
  sender.Connect();
  AdvanceTime(TimeDelta::Seconds(1));
  ASSERT_TRUE(sender.connected());
  sender.StartContinuousSending();

  AdvanceTime(TimeDelta::Seconds(24));
  DataRate at_500 = sender.target_rate();
  RTC_LOG(LS_INFO) << "SCTP matched profile target at 500 kbps: " << at_500;

  forward_config.link_capacity = DataRate::KilobitsPerSec(800);
  forward_network_->SetConfig(forward_config);
  AdvanceTime(TimeDelta::Seconds(20));
  DataRate at_800 = sender.target_rate();
  RTC_LOG(LS_INFO) << "SCTP matched profile target at 800 kbps: " << at_800;

  forward_config.link_capacity = DataRate::KilobitsPerSec(100);
  forward_config.queue_delay_ms = 200;
  return_config.queue_delay_ms = 200;
  forward_network_->SetConfig(forward_config);
  return_network_->SetConfig(return_config);
  AdvanceTime(TimeDelta::Seconds(50));
  DataRate at_100 = sender.target_rate();
  RTC_LOG(LS_INFO) << "SCTP matched profile target at 100 kbps: " << at_100;

  EXPECT_NEAR(at_500.kbps(), 450, 100);
  EXPECT_NEAR(at_800.kbps(), 750, 150);
  EXPECT_NEAR(at_100.kbps(), 90, 25);
}

TEST_F(DcSctpCongestionControlNetworkTest, MatchesCanonicalRtpHighLossProfile) {
  BuiltInNetworkBehaviorConfig forward_config;
  forward_config.link_capacity = DataRate::KilobitsPerSec(2000);
  forward_config.queue_delay_ms = 200;
  forward_config.loss_percent = 10;
  BuiltInNetworkBehaviorConfig return_config;
  return_config.queue_delay_ms = 200;
  CreateNetwork(forward_config, return_config);
  GoogCcSctpActor sender("A", sender_socket_, env_);
  GoogCcSctpActor receiver("Z", receiver_socket_, env_);
  sender.Connect();
  AdvanceTime(TimeDelta::Seconds(2));
  ASSERT_TRUE(sender.connected());
  sender.StartContinuousSending();

  AdvanceTime(TimeDelta::Seconds(118));
  DataRate target = sender.target_rate();
  RTC_LOG(LS_INFO) << "SCTP matched 10% loss target: " << target;

  EXPECT_GT(target.kbps(), 100);
  EXPECT_GT(receiver.total_received_bytes(), 0u);
}

}  // namespace
}  // namespace webrtc
