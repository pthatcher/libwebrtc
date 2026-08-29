#ifndef MEDIA_SCTP_DCSCTP_CONGESTION_CONTROLLER_H_
#define MEDIA_SCTP_DCSCTP_CONGESTION_CONTROLLER_H_

#include <memory>
#include <vector>

#include "api/environment/environment.h"
#include "api/transport/network_control.h"
#include "api/transport/network_types.h"
#include "api/units/time_delta.h"
#include "api/units/timestamp.h"

namespace webrtc {

// Owns the independent network controller used for dcSCTP traffic and retains
// its latest output for the SCTP pacer.
class DcSctpCongestionController {
 public:
  DcSctpCongestionController(
      const Environment& env,
      std::unique_ptr<NetworkControllerFactoryInterface> factory,
      Timestamp now);

  void OnNetworkAvailability(bool available, Timestamp at_time);
  void OnPacketSent(SentPacket packet);
  void OnFeedback(TransportPacketsFeedback feedback);
  void OnProcessInterval(Timestamp at_time, DataSize pacer_queue);

  TimeDelta process_interval() const { return process_interval_; }
  const std::optional<TargetTransferRate>& target_rate() const {
    return target_rate_;
  }
  const std::optional<PacerConfig>& pacer_config() const {
    return pacer_config_;
  }
  const std::optional<DataSize>& congestion_window() const {
    return congestion_window_;
  }
  std::vector<ProbeClusterConfig> TakeProbeClusters();

 private:
  void ApplyUpdate(NetworkControlUpdate update);
  void UpdateFallbackCongestionWindow();

  const TimeDelta process_interval_;
  const std::unique_ptr<NetworkControllerInterface> controller_;
  std::optional<TargetTransferRate> target_rate_;
  std::optional<PacerConfig> pacer_config_;
  std::optional<DataSize> congestion_window_;
  bool has_native_congestion_window_ = false;
  std::optional<TimeDelta> feedback_rtt_;
  std::vector<ProbeClusterConfig> probe_clusters_;
};

}  // namespace webrtc

#endif  // MEDIA_SCTP_DCSCTP_CONGESTION_CONTROLLER_H_
