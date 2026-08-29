#ifndef MEDIA_SCTP_DCSCTP_TRANSPORT_FEEDBACK_ADAPTER_H_
#define MEDIA_SCTP_DCSCTP_TRANSPORT_FEEDBACK_ADAPTER_H_

#include <cstdint>
#include <map>
#include <optional>

#include "api/transport/network_types.h"
#include "api/units/data_size.h"
#include "api/units/timestamp.h"
#include "net/dcsctp/public/dcsctp_socket.h"
#include "net/dcsctp/public/types.h"
#include "rtc_base/numerics/sequence_number_unwrapper.h"

namespace webrtc {

// Correlates dcSCTP physical packet send events with receiver feedback and
// converts them to the transport-independent input consumed by network
// controllers.
class DcSctpTransportFeedbackAdapter {
 public:
  std::optional<SentPacket> OnPacketSent(
      dcsctp::CongestionControlPacketSent packet);
  std::optional<TransportPacketsFeedback> OnFeedback(
      dcsctp::CongestionControlFeedback feedback,
      Timestamp feedback_receive_time);
  DataSize data_in_flight() const { return data_in_flight_; }
  void Reset();

 private:
  struct HistoryEntry {
    SentPacket sent_packet;
    bool reported_lost = false;
    bool counted_in_flight = true;
  };

  SeqNumUnwrapper<uint32_t> sequence_unwrapper_;
  std::map<int64_t, HistoryEntry> history_;
  std::optional<uint32_t> last_report_timestamp_;
  Timestamp report_time_ = Timestamp::MinusInfinity();
  DataSize data_in_flight_ = DataSize::Zero();
};

}  // namespace webrtc

#endif  // MEDIA_SCTP_DCSCTP_TRANSPORT_FEEDBACK_ADAPTER_H_
