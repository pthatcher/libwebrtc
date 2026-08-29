#include "media/sctp/dcsctp_transport_feedback_adapter.h"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <utility>
#include <vector>

#include "api/transport/ecn_marking.h"
#include "api/transport/network_types.h"
#include "api/units/data_size.h"
#include "api/units/time_delta.h"
#include "api/units/timestamp.h"
#include "modules/rtp_rtcp/source/ntp_time_util.h"
#include "net/dcsctp/public/dcsctp_socket.h"
#include "net/dcsctp/public/types.h"

namespace webrtc {
namespace {

constexpr uint16_t kArrivalTimeOffsetOverRange = 0x1ffe;
constexpr uint16_t kArrivalTimeOffsetUnavailable = 0x1fff;
constexpr TimeDelta kSendTimeHistoryWindow = TimeDelta::Seconds(60);

EcnMarking ToWebRtcEcnMarking(dcsctp::EcnMarking ecn) {
  switch (ecn) {
    case dcsctp::EcnMarking::kNotEct:
      return EcnMarking::kNotEct;
    case dcsctp::EcnMarking::kEct1:
      return EcnMarking::kEct1;
    case dcsctp::EcnMarking::kEct0:
      return EcnMarking::kEct0;
    case dcsctp::EcnMarking::kCe:
      return EcnMarking::kCe;
  }
}

TimeDelta ArrivalTimeOffset(uint16_t encoded) {
  if (encoded == kArrivalTimeOffsetOverRange) {
    return TimeDelta::PlusInfinity();
  }
  if (encoded == kArrivalTimeOffsetUnavailable) {
    return TimeDelta::MinusInfinity();
  }
  return TimeDelta::Seconds(encoded) / 1024;
}

}  // namespace

void DcSctpTransportFeedbackAdapter::Reset() {
  sequence_unwrapper_.Reset();
  history_.clear();
  last_report_timestamp_.reset();
  report_time_ = Timestamp::MinusInfinity();
  data_in_flight_ = DataSize::Zero();
}

std::optional<SentPacket> DcSctpTransportFeedbackAdapter::OnPacketSent(
    dcsctp::CongestionControlPacketSent packet) {
  while (!history_.empty() &&
         packet.send_time - history_.begin()->second.sent_packet.send_time >
             kSendTimeHistoryWindow) {
    if (history_.begin()->second.counted_in_flight) {
      data_in_flight_ -= history_.begin()->second.sent_packet.size;
    }
    history_.erase(history_.begin());
  }

  int64_t sequence_number = sequence_unwrapper_.Unwrap(packet.sequence_number);
  SentPacket sent_packet{
      .send_time = packet.send_time,
      .size = DataSize::Bytes(packet.packet_size),
      .pacing_info = PacedPacketInfo(packet.probe_cluster_id,
                                     packet.probe_cluster_min_probes,
                                     packet.probe_cluster_min_bytes),
      .sequence_number = sequence_number,
      .data_in_flight = data_in_flight_,
  };
  sent_packet.pacing_info.send_bitrate =
      DataRate::BitsPerSec(packet.probe_bitrate_bps);
  sent_packet.pacing_info.probe_cluster_bytes_sent =
      packet.probe_cluster_bytes_sent;
  data_in_flight_ += sent_packet.size;
  history_.insert_or_assign(sequence_number,
                            HistoryEntry{.sent_packet = sent_packet});
  return sent_packet;
}

std::optional<TransportPacketsFeedback>
DcSctpTransportFeedbackAdapter::OnFeedback(
    dcsctp::CongestionControlFeedback feedback,
    Timestamp feedback_receive_time) {
  if (feedback.packets.empty()) {
    return std::nullopt;
  }

  if (!last_report_timestamp_.has_value()) {
    report_time_ = feedback_receive_time;
  } else {
    TimeDelta delta = CompactNtpIntervalToTimeDelta(feedback.report_timestamp -
                                                    *last_report_timestamp_);
    report_time_ = delta < TimeDelta::Seconds(-5) ? feedback_receive_time
                                                  : report_time_ + delta;
  }
  last_report_timestamp_ = feedback.report_timestamp;

  TransportPacketsFeedback result;
  result.feedback_time = feedback_receive_time;
  result.transport_supports_ecn = true;
  int64_t base_sequence_number =
      sequence_unwrapper_.PeekUnwrap(feedback.base_sequence_number);
  for (size_t index = 0; index < feedback.packets.size(); ++index) {
    int64_t sequence_number = base_sequence_number + index;
    auto sent = history_.find(sequence_number);
    if (sent == history_.end()) {
      continue;
    }

    const dcsctp::CongestionControlFeedback::PacketInfo& packet =
        feedback.packets[index];
    HistoryEntry& entry = sent->second;
    if (!packet.received && entry.reported_lost) {
      continue;
    }
    PacketResult packet_result;
    packet_result.sent_packet = entry.sent_packet;
    packet_result.reported_lost_for_the_first_time = !packet.received;
    if (packet.received) {
      TimeDelta arrival_time_offset =
          ArrivalTimeOffset(packet.arrival_time_offset);
      packet_result.arrival_time_offset = arrival_time_offset;
      if (arrival_time_offset.IsFinite()) {
        packet_result.receive_time = report_time_ - arrival_time_offset;
      }
      packet_result.ecn = ToWebRtcEcnMarking(packet.ecn);
      result.transport_supports_ecn &=
          packet.ecn != dcsctp::EcnMarking::kNotEct;
      packet_result.reported_recovered_for_the_first_time = entry.reported_lost;
    } else {
      entry.reported_lost = true;
    }
    if (entry.counted_in_flight) {
      data_in_flight_ -= entry.sent_packet.size;
      entry.counted_in_flight = false;
    }
    if (packet.received) {
      history_.erase(sent);
    }
    result.packet_feedbacks.push_back(std::move(packet_result));
  }
  result.data_in_flight = data_in_flight_;
  if (result.packet_feedbacks.empty()) {
    return std::nullopt;
  }
  return result;
}

}  // namespace webrtc
