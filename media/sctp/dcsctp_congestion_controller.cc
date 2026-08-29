#include "media/sctp/dcsctp_congestion_controller.h"

#include <iterator>
#include <memory>
#include <optional>
#include <utility>

#include "api/environment/environment.h"
#include "api/transport/network_control.h"
#include "api/transport/network_types.h"
#include "api/units/data_rate.h"
#include "api/units/data_size.h"
#include "api/units/time_delta.h"
#include "api/units/timestamp.h"

namespace webrtc {
namespace {

constexpr DataRate kMinDataRate = DataRate::KilobitsPerSec(30);
constexpr DataRate kMaxDataRate = DataRate::KilobitsPerSec(100'000);
constexpr DataRate kStartingDataRate = DataRate::KilobitsPerSec(300);

NetworkControllerConfig CreateConfig(const Environment& env, Timestamp now) {
  NetworkControllerConfig config(env);
  config.constraints.at_time = now;
  config.constraints.min_data_rate = kMinDataRate;
  config.constraints.max_data_rate = kMaxDataRate;
  config.constraints.starting_rate = kStartingDataRate;
  return config;
}

}  // namespace

DcSctpCongestionController::DcSctpCongestionController(
    const Environment& env,
    std::unique_ptr<NetworkControllerFactoryInterface> factory,
    Timestamp now)
    : process_interval_(factory->GetProcessInterval()),
      controller_(factory->Create(CreateConfig(env, now))) {
  OnNetworkAvailability(true, now);
  OnProcessInterval(now, DataSize::Zero());
}

void DcSctpCongestionController::OnNetworkAvailability(bool available,
                                                       Timestamp at_time) {
  ApplyUpdate(controller_->OnNetworkAvailability(
      {.at_time = at_time, .network_available = available}));
}

void DcSctpCongestionController::OnPacketSent(SentPacket packet) {
  ApplyUpdate(controller_->OnSentPacket(std::move(packet)));
}

void DcSctpCongestionController::OnFeedback(TransportPacketsFeedback feedback) {
  std::optional<TimeDelta> feedback_rtt;
  for (const PacketResult& packet : feedback.packet_feedbacks) {
    if (feedback.feedback_time.IsFinite() &&
        packet.sent_packet.send_time.IsFinite()) {
      TimeDelta packet_rtt =
          feedback.feedback_time - packet.sent_packet.send_time;
      feedback_rtt = feedback_rtt.has_value()
                         ? std::min(*feedback_rtt, packet_rtt)
                         : packet_rtt;
    }
  }
  if (feedback_rtt.has_value()) {
    feedback_rtt_ = feedback_rtt;
  }
  ApplyUpdate(controller_->OnTransportPacketsFeedback(std::move(feedback)));
}

void DcSctpCongestionController::OnProcessInterval(Timestamp at_time,
                                                   DataSize pacer_queue) {
  ApplyUpdate(controller_->OnProcessInterval(
      {.at_time = at_time, .pacer_queue = pacer_queue}));
}

std::vector<ProbeClusterConfig>
DcSctpCongestionController::TakeProbeClusters() {
  return std::exchange(probe_clusters_, {});
}

void DcSctpCongestionController::ApplyUpdate(NetworkControlUpdate update) {
  if (update.target_rate.has_value()) {
    target_rate_ = std::move(update.target_rate);
  }
  if (update.pacer_config.has_value()) {
    pacer_config_ = std::move(update.pacer_config);
  }
  if (update.congestion_window.has_value()) {
    congestion_window_ = update.congestion_window;
    has_native_congestion_window_ = true;
  }
  UpdateFallbackCongestionWindow();
  if (!update.probe_cluster_configs.empty()) {
    probe_clusters_.insert(
        probe_clusters_.end(),
        std::make_move_iterator(update.probe_cluster_configs.begin()),
        std::make_move_iterator(update.probe_cluster_configs.end()));
  }
}

void DcSctpCongestionController::UpdateFallbackCongestionWindow() {
  if (has_native_congestion_window_ || !target_rate_.has_value()) {
    return;
  }
  constexpr DataSize kMinimumWindow = DataSize::Bytes(2 * 1500);
  congestion_window_ = std::max(
      kMinimumWindow, target_rate_->target_rate *
                          (feedback_rtt_.value_or(TimeDelta::Millis(100)) +
                           TimeDelta::Millis(100)));
}

}  // namespace webrtc
