/*
 *  Copyright (c) 2021 The WebRTC project authors. All Rights Reserved.
 *
 *  Use of this source code is governed by a BSD-style license
 *  that can be found in the LICENSE file in the root of the source
 *  tree. An additional intellectual property rights grant can be found
 *  in the file PATENTS.  All contributing project authors may
 *  be found in the AUTHORS file in the root of the source tree.
 */
#include "net/dcsctp/socket/transmission_control_block.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/functional/bind_front.h"
#include "absl/strings/string_view.h"
#include "api/task_queue/task_queue_base.h"
#include "api/units/time_delta.h"
#include "api/units/timestamp.h"
#include "net/dcsctp/common/internal_types.h"
#include "net/dcsctp/common/math.h"
#include "net/dcsctp/packet/chunk/cc_feedback_chunk.h"
#include "net/dcsctp/packet/chunk/cc_packet_identifier_chunk.h"
#include "net/dcsctp/packet/chunk/data_chunk.h"
#include "net/dcsctp/packet/chunk/idata_chunk.h"
#include "net/dcsctp/packet/chunk/padding_chunk.h"
#include "net/dcsctp/packet/chunk/reconfig_chunk.h"
#include "net/dcsctp/packet/sctp_packet.h"
#include "net/dcsctp/public/dcsctp_handover_state.h"
#include "net/dcsctp/public/dcsctp_options.h"
#include "net/dcsctp/public/dcsctp_socket.h"
#include "net/dcsctp/public/types.h"
#include "net/dcsctp/rx/cc_feedback_tracker.h"
#include "net/dcsctp/rx/data_tracker.h"
#include "net/dcsctp/rx/reassembly_queue.h"
#include "net/dcsctp/socket/capabilities.h"
#include "net/dcsctp/socket/packet_sender.h"
#include "net/dcsctp/socket/stream_reset_handler.h"
#include "net/dcsctp/timer/timer.h"
#include "net/dcsctp/tx/retransmission_queue.h"
#include "net/dcsctp/tx/retransmission_timeout.h"
#include "net/dcsctp/tx/send_queue.h"
#include "rtc_base/checks.h"
#include "rtc_base/logging.h"
#include "rtc_base/strings/string_builder.h"

namespace dcsctp {
using ::webrtc::TimeDelta;
using ::webrtc::Timestamp;

TransmissionControlBlock::TransmissionControlBlock(
    TimerManager& timer_manager,
    absl::string_view log_prefix,
    const DcSctpOptions& options,
    const Capabilities& capabilities,
    DcSctpSocketCallbacks& callbacks,
    SendQueue& send_queue,
    VerificationTag my_verification_tag,
    TSN my_initial_tsn,
    VerificationTag peer_verification_tag,
    TSN peer_initial_tsn,
    size_t a_rwnd,
    TieTag tie_tag,
    PacketSender& packet_sender,
    std::function<bool()> is_connection_established)
    : log_prefix_(log_prefix),
      options_(options),
      timer_manager_(timer_manager),
      capabilities_(capabilities),
      callbacks_(callbacks),
      t3_rtx_(timer_manager_.CreateTimer(
          "t3-rtx",
          absl::bind_front(&TransmissionControlBlock::OnRtxTimerExpiry, this),
          TimerOptions(options.rto_initial.ToTimeDelta(),
                       TimerBackoffAlgorithm::kExponential,
                       /*max_restarts=*/std::nullopt,
                       options.max_timer_backoff_duration.has_value()
                           ? options.max_timer_backoff_duration->ToTimeDelta()
                           : TimeDelta::PlusInfinity()))),
      delayed_ack_timer_(timer_manager_.CreateTimer(
          "delayed-ack",
          absl::bind_front(&TransmissionControlBlock::OnDelayedAckTimerExpiry,
                           this),
          TimerOptions(options.delayed_ack_max_timeout.ToTimeDelta(),
                       TimerBackoffAlgorithm::kExponential,
                       /*max_restarts=*/0,
                       /*max_backoff_duration=*/TimeDelta::PlusInfinity(),
                       webrtc::TaskQueueBase::DelayPrecision::kHigh))),
      cc_feedback_timer_(timer_manager_.CreateTimer(
          "cc-feedback",
          absl::bind_front(&TransmissionControlBlock::OnCcFeedbackTimerExpiry,
                           this),
          TimerOptions(
              options.congestion_control_feedback_interval.ToTimeDelta(),
              TimerBackoffAlgorithm::kExponential,
              /*max_restarts=*/0,
              /*max_backoff_duration=*/TimeDelta::PlusInfinity(),
              webrtc::TaskQueueBase::DelayPrecision::kHigh))),
      pacing_timer_(timer_manager_.CreateTimer(
          "cc-pacing",
          absl::bind_front(&TransmissionControlBlock::OnPacingTimerExpiry,
                           this),
          TimerOptions(TimeDelta::Millis(1),
                       TimerBackoffAlgorithm::kFixed,
                       /*max_restarts=*/0,
                       /*max_backoff_duration=*/TimeDelta::PlusInfinity(),
                       webrtc::TaskQueueBase::DelayPrecision::kHigh))),
      my_verification_tag_(my_verification_tag),
      my_initial_tsn_(my_initial_tsn),
      peer_verification_tag_(peer_verification_tag),
      peer_initial_tsn_(peer_initial_tsn),
      tie_tag_(tie_tag),
      is_connection_established_(std::move(is_connection_established)),
      packet_sender_(packet_sender),
      next_cc_packet_sequence_number_(
          capabilities.congestion_control_feedback
              ? callbacks.GetRandomInt(0, std::numeric_limits<uint32_t>::max())
              : 0),
      rto_(options),
      tx_error_counter_(log_prefix, options),
      data_tracker_(log_prefix, delayed_ack_timer_.get(), peer_initial_tsn),
      reassembly_queue_(log_prefix,
                        options.max_receiver_window_buffer_size,
                        capabilities.message_interleaving),
      retransmission_queue_(
          log_prefix,
          &callbacks_,
          my_initial_tsn,
          a_rwnd,
          send_queue,
          absl::bind_front(&TransmissionControlBlock::ObserveRTT, this),
          [this]() { tx_error_counter_.Clear(); },
          *t3_rtx_,
          options,
          capabilities.partial_reliability,
          capabilities.message_interleaving,
          capabilities.congestion_control_feedback &&
              options.congestion_control_mode ==
                  CongestionControlMode::kGoogCc),
      stream_reset_handler_(log_prefix,
                            this,
                            &timer_manager,
                            &data_tracker_,
                            &reassembly_queue_,
                            &retransmission_queue_),
      heartbeat_handler_(log_prefix, options, this, &timer_manager_) {
  send_queue.EnableMessageInterleaving(capabilities.message_interleaving);
}

void TransmissionControlBlock::ObserveRTT(TimeDelta rtt) {
  TimeDelta prev_rto = rto_.rto();
  rto_.ObserveRTT(rtt);
  RTC_DLOG(LS_VERBOSE) << log_prefix_ << "new rtt=" << webrtc::ToString(rtt)
                       << ", srtt=" << webrtc::ToString(rto_.srtt())
                       << ", rto=" << webrtc::ToString(rto_.rto()) << " ("
                       << webrtc::ToString(prev_rto) << ")";
  t3_rtx_->set_duration(rto_.rto());

  TimeDelta delayed_ack_tmo = std::min(
      rto_.rto() * 0.5, options_.delayed_ack_max_timeout.ToTimeDelta());
  delayed_ack_timer_->set_duration(delayed_ack_tmo);
}

TimeDelta TransmissionControlBlock::OnRtxTimerExpiry() {
  Timestamp now = callbacks_.Now();
  RTC_DLOG(LS_INFO) << log_prefix_ << "Timer " << t3_rtx_->name()
                    << " has expired";
  if (cookie_echo_chunk_.has_value()) {
    // In the COOKIE_ECHO state, let the T1-COOKIE timer trigger
    // retransmissions, to avoid having two timers doing that.
    RTC_DLOG(LS_VERBOSE) << "Not retransmitting as T1-cookie is active.";
  } else {
    if (IncrementTxErrorCounter("t3-rtx expired")) {
      retransmission_queue_.HandleT3RtxTimerExpiry();
      if (capabilities_.congestion_control_feedback &&
          options_.congestion_control_mode == CongestionControlMode::kGoogCc) {
        rto_retransmission_pending_ = true;
        MaybeSendRtoRetransmission(now);
      } else {
        SendBufferedPackets(now);
      }
    }
  }
  return TimeDelta::Zero();
}

TimeDelta TransmissionControlBlock::OnDelayedAckTimerExpiry() {
  data_tracker_.HandleDelayedAckTimerExpiry();
  MaybeSendSack();
  return TimeDelta::Zero();
}

TimeDelta TransmissionControlBlock::OnCcFeedbackTimerExpiry() {
  std::optional<CcFeedbackChunk> feedback =
      cc_feedback_tracker_.CreateFeedback(callbacks_.Now());
  if (feedback.has_value()) {
    SctpPacket::Builder builder = PacketBuilder();
    builder.Add(*feedback);
    Send(builder);
  }
  if (cc_feedback_tracker_.has_pending_feedback()) {
    cc_feedback_timer_->Start();
  }
  return TimeDelta::Zero();
}

TimeDelta TransmissionControlBlock::OnPacingTimerExpiry() {
  if (rto_retransmission_pending_) {
    MaybeSendRtoRetransmission(callbacks_.Now());
  } else if (!pending_probes_.empty()) {
    SendNextProbePacket();
  } else {
    MaybeSendFastRetransmit();
    SendBufferedPackets(callbacks_.Now());
  }
  return TimeDelta::Zero();
}

void TransmissionControlBlock::SetCongestionControlPacingRate(
    uint64_t bits_per_second) {
  congestion_control_pacing_rate_bps_ = bits_per_second;
  if (bits_per_second == 0) {
    pacing_timer_->Stop();
    next_paced_send_time_ = Timestamp::MinusInfinity();
  }
}

void TransmissionControlBlock::SendCongestionControlProbe(
    CongestionControlProbe probe) {
  if (!capabilities_.congestion_control_feedback ||
      probe.target_bitrate_bps == 0 || probe.min_packet_count <= 0 ||
      probe.min_bytes == 0 || probe.min_packet_interval <= TimeDelta::Zero()) {
    return;
  }
  pending_probes_.push_back(PendingProbe{.config = probe});
  if (!pacing_timer_->is_running() && pending_probes_.size() == 1) {
    SendNextProbePacket();
  }
}

void TransmissionControlBlock::ResetCongestionControlOnRouteChange() {
  pacing_timer_->Stop();
  cc_feedback_timer_->Stop();
  pending_probes_.clear();
  rto_retransmission_pending_ = false;
  congestion_control_pacing_rate_bps_ = 0;
  next_paced_send_time_ = Timestamp::MinusInfinity();
  retransmission_queue_.set_googcc_send_allowance(0);
  cc_feedback_tracker_.Reset();
  next_cc_packet_sequence_number_ = CcPacketSequenceNumber(
      callbacks_.GetRandomInt(0, std::numeric_limits<uint32_t>::max()));
}

void TransmissionControlBlock::ObserveCcPacket(
    CcPacketSequenceNumber sequence_number,
    Timestamp arrival_time,
    EcnMarking ecn) {
  if (!capabilities_.congestion_control_feedback) {
    return;
  }
  cc_feedback_tracker_.Observe(sequence_number, arrival_time, ecn);
  if (!cc_feedback_timer_->is_running()) {
    cc_feedback_timer_->Start();
  }
}

size_t TransmissionControlBlock::BytesAvailableForData(
    const SctpPacket::Builder& builder) const {
  size_t bytes = builder.bytes_remaining();
  if (!capabilities_.congestion_control_feedback) {
    return bytes;
  }
  bytes = bytes < CcPacketIdentifierChunkConfig::kHeaderSize
              ? 0
              : bytes - CcPacketIdentifierChunkConfig::kHeaderSize;
  if (options_.congestion_control_mode == CongestionControlMode::kGoogCc) {
    size_t current_packet_size =
        builder.empty()
            ? SctpPacket::kHeaderSize
            : RoundDownTo4(options_.mtu) - builder.bytes_remaining();
    size_t fixed_bytes =
        current_packet_size + CcPacketIdentifierChunkConfig::kHeaderSize;
    size_t allowance = retransmission_queue_.googcc_send_allowance();
    size_t allowance_for_data =
        allowance > fixed_bytes ? allowance - fixed_bytes : 0;
    bytes = std::min(bytes, RoundDownTo4(allowance_for_data));
  }
  return bytes;
}

void TransmissionControlBlock::IncrementCcPacketSequenceNumber() {
  next_cc_packet_sequence_number_ =
      CcPacketSequenceNumber(*next_cc_packet_sequence_number_ + 1);
}

bool TransmissionControlBlock::WaitForPacing(SctpPacket::Builder& builder,
                                             Timestamp now) {
  if (!capabilities_.congestion_control_feedback ||
      congestion_control_pacing_rate_bps_ == 0 ||
      now >= next_paced_send_time_) {
    return false;
  }
  if (!builder.empty()) {
    packet_sender_.Send(
        builder, /*write_checksum=*/!capabilities_.zero_checksum_enabled());
  }
  pacing_timer_->set_duration(
      std::max(next_paced_send_time_ - now, TimeDelta::Millis(1)));
  pacing_timer_->Start();
  return true;
}

void TransmissionControlBlock::OnPacedPacketSent(size_t packet_size,
                                                 Timestamp now) {
  if (congestion_control_pacing_rate_bps_ == 0) {
    return;
  }
  int64_t interval_us = (static_cast<int64_t>(packet_size) * 8 * 1'000'000 +
                         congestion_control_pacing_rate_bps_ - 1) /
                        congestion_control_pacing_rate_bps_;
  next_paced_send_time_ =
      std::max(now, next_paced_send_time_) +
      std::max(TimeDelta::Micros(interval_us), TimeDelta::Millis(1));
}

void TransmissionControlBlock::MaybeSendRtoRetransmission(Timestamp now) {
  SctpPacket::Builder builder = PacketBuilder();
  if (WaitForPacing(builder, now)) {
    return;
  }
  size_t retransmission_bytes = builder.bytes_remaining();
  retransmission_bytes =
      retransmission_bytes < CcPacketIdentifierChunkConfig::kHeaderSize
          ? 0
          : retransmission_bytes - CcPacketIdentifierChunkConfig::kHeaderSize;
  auto chunks =
      retransmission_queue_.GetChunksForRtoRetransmit(retransmission_bytes);
  rto_retransmission_pending_ = false;
  if (chunks.empty()) {
    return;
  }
  builder.Add(CcPacketIdentifierChunk(*next_cc_packet_sequence_number_));
  for (auto& [tsn, data] : chunks) {
    if (capabilities_.message_interleaving) {
      builder.Add(IDataChunk(tsn, std::move(data), false));
    } else {
      builder.Add(DataChunk(tsn, std::move(data), false));
    }
  }
  size_t packet_size = RoundDownTo4(options_.mtu) - builder.bytes_remaining();
  if (packet_sender_.Send(
          builder,
          /*write_checksum=*/!capabilities_.zero_checksum_enabled())) {
    OnPacedPacketSent(packet_size, now);
    ReportCcPacketSent(packet_size);
    IncrementCcPacketSequenceNumber();
  }
}

void TransmissionControlBlock::ReportCcPacketSent(
    size_t packet_size,
    const CongestionControlProbe* probe,
    int32_t probe_bytes_sent) {
  retransmission_queue_.ConsumeGoogccSendAllowance(packet_size);
  CongestionControlPacketSent sent{
      .sequence_number = *next_cc_packet_sequence_number_,
      .send_time = callbacks_.Now(),
      .packet_size = packet_size,
  };
  if (probe != nullptr) {
    sent.probe_bitrate_bps = probe->target_bitrate_bps;
    sent.probe_cluster_id = probe->cluster_id;
    sent.probe_cluster_min_probes = probe->min_packet_count;
    sent.probe_cluster_min_bytes = static_cast<int32_t>(std::min<size_t>(
        probe->min_bytes, std::numeric_limits<int32_t>::max()));
    sent.probe_cluster_bytes_sent = probe_bytes_sent;
  }
  callbacks_.OnCongestionControlPacketSent(sent);
}

void TransmissionControlBlock::SendNextProbePacket() {
  if (pending_probes_.empty()) {
    return;
  }

  PendingProbe& probe = pending_probes_.front();
  int32_t packets_remaining =
      std::max(1, probe.config.min_packet_count - probe.packets_sent);
  size_t bytes_remaining = probe.config.min_bytes > probe.bytes_sent
                               ? probe.config.min_bytes - probe.bytes_sent
                               : 0;
  constexpr size_t kProbePacketOverhead =
      SctpPacket::kHeaderSize + CcPacketIdentifierChunkConfig::kHeaderSize +
      PaddingChunkConfig::kHeaderSize;
  size_t target_packet_size = RoundUpTo4(
      std::max(kProbePacketOverhead,
               (bytes_remaining + packets_remaining - 1) / packets_remaining));
  target_packet_size = std::min(target_packet_size, RoundDownTo4(options_.mtu));

  SctpPacket::Builder builder = PacketBuilder();
  builder.Add(CcPacketIdentifierChunk(*next_cc_packet_sequence_number_));
  size_t packet_bytes_remaining = target_packet_size - SctpPacket::kHeaderSize -
                                  CcPacketIdentifierChunkConfig::kHeaderSize;
  size_t chunk_budget =
      std::min(builder.bytes_remaining(), packet_bytes_remaining);
  auto chunks = retransmission_queue_.has_data_to_be_fast_retransmitted()
                    ? retransmission_queue_.GetChunksForFastRetransmit(
                          chunk_budget, /*is_probe=*/true)
                    : retransmission_queue_.GetChunksToSend(callbacks_.Now(),
                                                            chunk_budget,
                                                            /*is_probe=*/true);
  for (auto& [tsn, data] : chunks) {
    if (capabilities_.message_interleaving) {
      builder.Add(IDataChunk(tsn, std::move(data), false));
    } else {
      builder.Add(DataChunk(tsn, std::move(data), false));
    }
  }

  size_t current_packet_size =
      RoundDownTo4(options_.mtu) - builder.bytes_remaining();
  if (chunks.empty() && current_packet_size < target_packet_size) {
    std::optional<std::pair<TSN, Data>> redundant =
        retransmission_queue_.GetChunkForProbe(
            target_packet_size - current_packet_size, probe.redundant_tsns);
    if (redundant.has_value()) {
      probe.redundant_tsns.push_back(redundant->first);
      if (capabilities_.message_interleaving) {
        builder.Add(
            IDataChunk(redundant->first, std::move(redundant->second), false));
      } else {
        builder.Add(
            DataChunk(redundant->first, std::move(redundant->second), false));
      }
      current_packet_size =
          RoundDownTo4(options_.mtu) - builder.bytes_remaining();
    }
  }
  if (current_packet_size < target_packet_size) {
    size_t remaining = target_packet_size - current_packet_size;
    if (remaining >= PaddingChunkConfig::kHeaderSize) {
      builder.Add(PaddingChunk(remaining - PaddingChunkConfig::kHeaderSize));
    }
  }
  bool sent = packet_sender_.Send(
      builder, /*write_checksum=*/!capabilities_.zero_checksum_enabled());
  if (sent) {
    probe.packets_sent++;
    probe.bytes_sent += target_packet_size;
    ReportCcPacketSent(target_packet_size, &probe.config,
                       static_cast<int32_t>(probe.bytes_sent));
    IncrementCcPacketSequenceNumber();
  }

  bool complete = probe.packets_sent >= probe.config.min_packet_count &&
                  probe.bytes_sent >= probe.config.min_bytes;
  TimeDelta interval = std::max(probe.config.min_packet_interval,
                                TimeDelta::Seconds(target_packet_size * 8) /
                                    probe.config.target_bitrate_bps);
  if (complete) {
    pending_probes_.pop_front();
  }
  pacing_timer_->set_duration(interval);
  pacing_timer_->Start();
}

void TransmissionControlBlock::MaybeSendSack() {
  if (data_tracker_.ShouldSendAck(/*also_if_delayed=*/false)) {
    SctpPacket::Builder builder = PacketBuilder();
    builder.Add(
        data_tracker_.CreateSelectiveAck(reassembly_queue_.remaining_bytes()));
    Send(builder);
  }
}

void TransmissionControlBlock::MaybeSendForwardTsn(SctpPacket::Builder& builder,
                                                   Timestamp now) {
  if (now >= limit_forward_tsn_until_ &&
      retransmission_queue_.ShouldSendForwardTsn(now)) {
    if (capabilities_.message_interleaving) {
      builder.Add(retransmission_queue_.CreateIForwardTsn());
    } else {
      builder.Add(retransmission_queue_.CreateForwardTsn());
    }
    // https://datatracker.ietf.org/doc/html/rfc3758
    // "IMPLEMENTATION NOTE: An implementation may wish to limit the number of
    // duplicate FORWARD TSN chunks it sends by ... waiting a full RTT before
    // sending a duplicate FORWARD TSN."
    // "Any delay applied to the sending of FORWARD TSN chunk SHOULD NOT exceed
    // 200ms and MUST NOT exceed 500ms".
    limit_forward_tsn_until_ =
        now + std::min(TimeDelta::Millis(200), rto_.srtt());
  }
}

void TransmissionControlBlock::MaybeSendFastRetransmit() {
  if (!pending_probes_.empty()) {
    return;
  }
  if (!retransmission_queue_.has_data_to_be_fast_retransmitted()) {
    return;
  }

  SctpPacket::Builder builder(peer_verification_tag_, options_);
  Timestamp now = callbacks_.Now();
  if (WaitForPacing(builder, now)) {
    return;
  }

  // https://datatracker.ietf.org/doc/html/rfc4960#section-7.2.4
  // "Determine how many of the earliest (i.e., lowest TSN) DATA chunks marked
  // for retransmission will fit into a single packet, subject to constraint of
  // the path MTU of the destination transport address to which the packet is
  // being sent.  Call this value K. Retransmit those K DATA chunks in a single
  // packet.  When a Fast Retransmit is being performed, the sender SHOULD
  // ignore the value of cwnd and SHOULD NOT delay retransmission for this
  // single packet."

  auto chunks = retransmission_queue_.GetChunksForFastRetransmit(
      BytesAvailableForData(builder));
  if (chunks.empty()) {
    return;
  }
  if (capabilities_.congestion_control_feedback) {
    builder.Add(CcPacketIdentifierChunk(*next_cc_packet_sequence_number_));
  }
  for (auto& [tsn, data] : chunks) {
    if (capabilities_.message_interleaving) {
      builder.Add(IDataChunk(tsn, std::move(data), false));
    } else {
      builder.Add(DataChunk(tsn, std::move(data), false));
    }
  }
  size_t packet_size = RoundDownTo4(options_.mtu) - builder.bytes_remaining();
  if (packet_sender_.Send(
          builder,
          /*write_checksum=*/!capabilities_.zero_checksum_enabled()) &&
      capabilities_.congestion_control_feedback) {
    OnPacedPacketSent(packet_size, now);
    ReportCcPacketSent(packet_size);
    IncrementCcPacketSequenceNumber();
  }
}

void TransmissionControlBlock::SendBufferedPackets(SctpPacket::Builder& builder,
                                                   Timestamp now) {
  if (!pending_probes_.empty()) {
    if (!pacing_timer_->is_running()) {
      SendNextProbePacket();
    }
    return;
  }
  if (retransmission_queue_.has_data_to_be_fast_retransmitted()) {
    MaybeSendFastRetransmit();
    if (retransmission_queue_.has_data_to_be_fast_retransmitted()) {
      return;
    }
  }
  for (int packet_idx = 0; packet_idx < options_.max_burst; ++packet_idx) {
    if (WaitForPacing(builder, now)) {
      return;
    }
    // Only add control chunks to the first packet that is sent, if sending
    // multiple packets in one go (as allowed by the congestion window).
    if (packet_idx == 0) {
      if (cookie_echo_chunk_.has_value()) {
        // https://tools.ietf.org/html/rfc4960#section-5.1
        // "The COOKIE ECHO chunk can be bundled with any pending outbound DATA
        // chunks, but it MUST be the first chunk in the packet..."
        RTC_DCHECK(builder.empty());
        builder.Add(*cookie_echo_chunk_);
      }

      // https://tools.ietf.org/html/rfc4960#section-6
      // "Before an endpoint transmits a DATA chunk, if any received DATA
      // chunks have not been acknowledged (e.g., due to delayed ack), the
      // sender should create a SACK and bundle it with the outbound DATA chunk,
      // as long as the size of the final SCTP packet does not exceed the
      // current MTU."
      if (data_tracker_.ShouldSendAck(/*also_if_delayed=*/true)) {
        builder.Add(data_tracker_.CreateSelectiveAck(
            reassembly_queue_.remaining_bytes()));
      }
      MaybeSendForwardTsn(builder, now);
      std::optional<ReConfigChunk> reconfig =
          stream_reset_handler_.MakeStreamResetRequest();
      if (reconfig.has_value()) {
        builder.Add(*reconfig);
      }
    }

    auto chunks = retransmission_queue_.GetChunksToSend(
        now, BytesAvailableForData(builder));

    if (!chunks.empty()) {
      // https://datatracker.ietf.org/doc/html/rfc9260#section-8.3
      // Sending DATA means that the path is not idle - restart heartbeat timer.
      heartbeat_handler_.RestartTimer();
    }

    bool set_immediate_sack_bit =
        cwnd() < (options_.immediate_sack_under_cwnd_mtus * options_.mtu);
    if (!chunks.empty() && capabilities_.congestion_control_feedback) {
      builder.Add(CcPacketIdentifierChunk(*next_cc_packet_sequence_number_));
    }
    for (auto& [tsn, data] : chunks) {
      if (capabilities_.message_interleaving) {
        builder.Add(IDataChunk(tsn, std::move(data), set_immediate_sack_bit));
      } else {
        builder.Add(DataChunk(tsn, std::move(data), set_immediate_sack_bit));
      }
    }

    // https://www.ietf.org/archive/id/draft-tuexen-tsvwg-sctp-zero-checksum-02.html#section-4.2
    // "When an end point sends a packet containing a COOKIE ECHO chunk, it MUST
    // include a correct CRC32c checksum in the packet containing the COOKIE
    // ECHO chunk."
    bool write_checksum = !capabilities_.zero_checksum_enabled() ||
                          cookie_echo_chunk_.has_value();
    size_t packet_size = RoundDownTo4(options_.mtu) - builder.bytes_remaining();
    if (!packet_sender_.Send(builder, write_checksum)) {
      break;
    }
    if (!chunks.empty() && capabilities_.congestion_control_feedback) {
      OnPacedPacketSent(packet_size, now);
      ReportCcPacketSent(packet_size);
      IncrementCcPacketSequenceNumber();
    }

    if (cookie_echo_chunk_.has_value()) {
      // https://tools.ietf.org/html/rfc4960#section-5.1
      // "...  until the COOKIE ACK is returned the sender MUST NOT send any
      // other packets to the peer."
      break;
    }
  }
}

std::string TransmissionControlBlock::ToString() const {
  webrtc::StringBuilder sb;

  sb.AppendFormat(
      "verification_tag=%08x, last_cumulative_ack=%u, capabilities=",
      *peer_verification_tag_, *data_tracker_.last_cumulative_acked_tsn());

  if (capabilities_.partial_reliability) {
    sb << "PR,";
  }
  if (capabilities_.message_interleaving) {
    sb << "IL,";
  }
  if (capabilities_.reconfig) {
    sb << "Reconfig,";
  }
  if (capabilities_.congestion_control_feedback) {
    sb << "CCFB,";
  }
  if (capabilities_.zero_checksum_enabled()) {
    sb << "ZeroChecksum,";
  }
  sb << " max_in=" << capabilities_.negotiated_maximum_incoming_streams;
  sb << " max_out=" << capabilities_.negotiated_maximum_outgoing_streams;

  return sb.Release();
}

HandoverReadinessStatus TransmissionControlBlock::GetHandoverReadiness() const {
  HandoverReadinessStatus status;
  status.Add(data_tracker_.GetHandoverReadiness());
  status.Add(stream_reset_handler_.GetHandoverReadiness());
  status.Add(reassembly_queue_.GetHandoverReadiness());
  status.Add(retransmission_queue_.GetHandoverReadiness());
  if (cc_feedback_tracker_.has_pending_feedback()) {
    status.Add(HandoverUnreadinessReason::kCcFeedbackPending);
  }
  if (!pending_probes_.empty()) {
    status.Add(HandoverUnreadinessReason::kCcProbePending);
  }
  return status;
}

void TransmissionControlBlock::AddHandoverState(
    webrtc::Timestamp now,
    DcSctpSocketHandoverState& state) {
  state.capabilities.partial_reliability = capabilities_.partial_reliability;
  state.capabilities.message_interleaving = capabilities_.message_interleaving;
  state.capabilities.reconfig = capabilities_.reconfig;
  state.capabilities.congestion_control_feedback =
      capabilities_.congestion_control_feedback;
  state.capabilities.zero_checksum = capabilities_.zero_checksum_enabled();
  state.capabilities.negotiated_maximum_incoming_streams =
      capabilities_.negotiated_maximum_incoming_streams;
  state.capabilities.negotiated_maximum_outgoing_streams =
      capabilities_.negotiated_maximum_outgoing_streams;

  state.my_verification_tag = my_verification_tag().value();
  state.peer_verification_tag = peer_verification_tag().value();
  state.my_initial_tsn = my_initial_tsn().value();
  state.peer_initial_tsn = peer_initial_tsn().value();
  state.tie_tag = tie_tag().value();
  state.tx.next_cc_packet_sequence_number =
      next_cc_packet_sequence_number_.value();

  data_tracker_.AddHandoverState(state);
  stream_reset_handler_.AddHandoverState(state);
  reassembly_queue_.AddHandoverState(state);
  retransmission_queue_.AddHandoverState(now, state);
}

void TransmissionControlBlock::RestoreFromState(
    webrtc::Timestamp now,
    const DcSctpSocketHandoverState& state) {
  next_cc_packet_sequence_number_ =
      CcPacketSequenceNumber(state.tx.next_cc_packet_sequence_number);
  data_tracker_.RestoreFromState(state);
  retransmission_queue_.RestoreFromState(now, state);
  reassembly_queue_.RestoreFromState(state);
}
}  // namespace dcsctp
