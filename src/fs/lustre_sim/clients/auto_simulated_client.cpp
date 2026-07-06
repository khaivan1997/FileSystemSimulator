#include "fs/lustre_sim/clients/auto_simulated_client.hpp"

#include <simgrid/s4u.hpp>
#include <xbt/log.h>

#include "core/report/event_bus.hpp"
#include "core/simulation/logging.hpp"
#include "fs/lustre_sim/utils/utils.hpp"

#include <algorithm>
#include <inttypes.h>
#include <utility>

XBT_LOG_EXTERNAL_DEFAULT_CATEGORY(fs_client);

namespace sim::fs::lustre_sim {

namespace {
std::string ioOperationLabel(ClientIoMode mode) {
  return mode == ClientIoMode::Read ? "Read" : "Write";
}

} // namespace

AutoSimulatedClient::AutoSimulatedClient(std::uint64_t session_id,
                                         const AutoClientConfig &params,
                                         std::string actor_name,
                                         std::string mds_mailbox,
                                         std::string file_path_override)
    : session_id_(session_id), params_(params),
      actor_name_(std::move(actor_name)), mds_mailbox_(std::move(mds_mailbox)),
      desired_file_bytes_(params.desired_file_bytes) {
  if (!file_path_override.empty()) {
    file_path_ = std::move(file_path_override);
  } else {
    file_path_ = "/" + actor_name_ + "/session-" + std::to_string(session_id_);
  }
}

void AutoSimulatedClient::start() {
  requestMetadata(msg::MetadataIntent::Lookup);
}

core::Message AutoSimulatedClient::popOutgoing() {
  core::Message msg = std::move(outbox_.front());
  outbox_.pop_front();
  return msg;
}

void AutoSimulatedClient::handleMessage(const core::Message &msg) {
  if (timed_out_) {
    const std::string payload_desc =
        msg.payload ? msg.payload->debug_string() : std::string("<null>");
    SIM_LOG_DEBUG(actor_name_,
                  "session=%" PRIu64
                  " ignoring message after timeout payload=%s",
                  session_id_, payload_desc.c_str());
    return;
  }

  if (auto *metadata = msg.as<msg::MetadataResponse>()) {
    awaiting_metadata_ = false;
    inode_ = metadata->inode;
    lock_held_ = true;
    layout_ = metadata->layout;
    stripe_completed_.assign(layout_.stripes.size(), false);
    stripe_inflight_.assign(layout_.stripes.size(), false);
    stripe_sent_at_.assign(layout_.stripes.size(), 0.0);
    inflight_count_ = 0;
    io_started_ = false;
    any_error_ = false;
    error_reason_.clear();
    SIM_LOG_INFO(actor_name_, "session=%" PRIu64 " metadata inode=%s layout=%s",
                 session_id_, metadata->inode.c_str(),
                 metadata->layout.debug_string().c_str());
    requestIo();
    return;
  }

  if (auto *io = msg.as<msg::RespIoDone>()) {
    const std::size_t idx = io->stripe_index;
    if (io->write_attempt_token != 0 &&
        io->write_attempt_token != write_attempt_token_) {
      SIM_LOG_DEBUG(actor_name_,
                    "session=%" PRIu64
                    " ignoring stale IO response stripe=%zu token=%" PRIu64
                    " current=%" PRIu64,
                    session_id_, idx, io->write_attempt_token,
                    write_attempt_token_);
      return;
    }
    const double disk_duration = io->disk_duration_seconds;
    double cycle_duration = disk_duration;
    if (idx < stripe_sent_at_.size() && stripe_sent_at_[idx] > 0.0) {
      cycle_duration =
          simgrid::s4u::Engine::get_clock() - stripe_sent_at_[idx];
      stripe_sent_at_[idx] = 0.0;
    }
    if (idx < stripe_inflight_.size() && stripe_inflight_[idx]) {
      stripe_inflight_[idx] = false;
      if (inflight_count_ > 0)
        --inflight_count_;
    } else if (idx < stale_inflight_.size() && stale_inflight_[idx]) {
      stale_inflight_[idx] = false;
      SIM_LOG_DEBUG(actor_name_,
                    "session=%" PRIu64 " IO response for stale stripe %zu",
                    session_id_, idx);
      return;
    } else if (idx >= stripe_completed_.size()) {
      SIM_LOG_WARN(actor_name_,
                   "session=%" PRIu64 " IO response for unknown stripe %zu",
                   session_id_, idx);
      return;
    } else if (!lock_held_ || !io_started_) {
      SIM_LOG_DEBUG(actor_name_,
                    "session=%" PRIu64
                    " IO response ignored (state) stripe=%zu",
                    session_id_, idx);
      return;
    } else {
      SIM_LOG_WARN(actor_name_,
                   "session=%" PRIu64
                   " IO response for non-inflight stripe %zu",
                   session_id_, idx);
      return;
    }

    if (io->success) {
      stripe_completed_[idx] = true;
      SIM_LOG_INFO(
          actor_name_,
          "session=%" PRIu64
          " IO success stripe=%zu bytes=%zu used=%s disk_duration=%.6f cycle_duration=%.6f",
          session_id_, idx, io->bytes_transferred,
          utils::used_over_capacity_string(io->used_bytes, io->capacity_bytes)
              .c_str(),
          disk_duration, cycle_duration);
      sim::core::events::EventBus::instance()
          .emplace<sim::core::events::StripeIoEvent>(
              actor_name_, params_.job_id, io->inode, session_id_, idx,
              ioOperationLabel(params_.io_mode), true, io->bytes_transferred,
              io->used_bytes, io->capacity_bytes, disk_duration,
              cycle_duration, io->detail);
      maybeFinishIo();
    } else {
      const std::string reason = io->detail.empty() ? "io-failure" : io->detail;
      SIM_LOG_WARN(actor_name_,
                   "session=%" PRIu64
                   " IO error stripe=%zu detail=%s used=%s disk_duration=%.6f cycle_duration=%.6f",
                   session_id_, idx, reason.c_str(),
                   utils::used_over_capacity_string(io->used_bytes,
                                                    io->capacity_bytes)
                       .c_str(),
                   disk_duration, cycle_duration);
      sim::core::events::EventBus::instance()
          .emplace<sim::core::events::StripeIoEvent>(
              actor_name_, params_.job_id, io->inode, session_id_, idx,
              ioOperationLabel(params_.io_mode), false, io->bytes_transferred,
              io->used_bytes, io->capacity_bytes, disk_duration,
              cycle_duration, reason);
      notifyLayoutFailure(reason, idx < layout_.stripes.size()
                                      ? layout_.stripes[idx].ost_name
                                      : std::string{});
      stripe_completed_[idx] = true;
      any_error_ = true;
      if (error_reason_.empty())
        error_reason_ = reason;
      reportIncompleteStripesAsFailures(reason);
      // Fail fast: no retry/refresh path, return partial/failure immediately.
      stale_inflight_ = stripe_inflight_;
      if (!stripe_inflight_.empty())
        std::fill(stripe_inflight_.begin(), stripe_inflight_.end(), false);
      inflight_count_ = 0;
      if (!stripe_completed_.empty())
        std::fill(stripe_completed_.begin(), stripe_completed_.end(), true);
      io_started_ = false;
      completed_ = true;
      releaseLock(reason, false);
      return;
    }
    return;
  }

  const auto payload_desc =
      msg.payload ? msg.payload->debug_string() : std::string("<null>");
  SIM_LOG_WARN(actor_name_, "session=%" PRIu64 " unexpected payload %s",
               session_id_, payload_desc.c_str());
}

void AutoSimulatedClient::enqueue(core::Message message) {
  message.id = session_id_;
  outbox_.push_back(std::move(message));
}

void AutoSimulatedClient::requestMetadata(msg::MetadataIntent intent) {
  if (awaiting_metadata_ || timed_out_)
    return;
  if (params_.io_mode != ClientIoMode::Read)
    ++write_attempt_token_;
  auto payload = std::make_unique<msg::MetadataRequest>(
      file_path_, intent, params_.write_lock, desired_file_bytes_,
      params_.preferred_oss_count, write_attempt_token_);
  payload->job_id = params_.job_id; // Propagate job_id for jobstats
  core::Message message{session_id_, "", mds_mailbox_, std::move(payload)};
  enqueue(std::move(message));
  awaiting_metadata_ = true;
  if (first_metadata_timestamp_ == 0.0) {
    first_metadata_timestamp_ = simgrid::s4u::Engine::get_clock();
    if (params_.session_timeout_seconds > 0.0)
      timeout_deadline_ =
          first_metadata_timestamp_ + params_.session_timeout_seconds;
  }
}

void AutoSimulatedClient::requestIo() {
  if (timed_out_)
    return;
  if (!inode_.has_value())
    return;
  const bool is_write = params_.io_mode != ClientIoMode::Read;
  if (layout_.stripes.empty()) {
    completed_ = true;
    releaseLock("no-stripes", !is_write);
    return;
  }
  if (io_started_)
    return;
  io_started_ = true;

  if (stripe_completed_.size() != layout_.stripes.size())
    stripe_completed_.assign(layout_.stripes.size(), false);
  if (stripe_inflight_.size() != layout_.stripes.size())
    stripe_inflight_.assign(layout_.stripes.size(), false);
  if (stripe_sent_at_.size() != layout_.stripes.size())
    stripe_sent_at_.assign(layout_.stripes.size(), 0.0);

  for (std::size_t i = 0; i < layout_.stripes.size(); ++i) {
    if (layout_.stripes[i].extent_bytes == 0) {
      stripe_completed_[i] = true;
      stripe_inflight_[i] = false;
      if (is_write) {
        any_error_ = true;
        if (error_reason_.empty())
          error_reason_ = "io-partial";
      }
    } else {
      dispatchStripe(i);
    }
  }

  maybeFinishIo();
}

void AutoSimulatedClient::dispatchStripe(std::size_t stripe_index) {
  if (timed_out_)
    return;
  if (!inode_.has_value())
    return;
  if (stripe_index >= layout_.stripes.size())
    return;
  if (stripe_completed_.size() <= stripe_index)
    stripe_completed_.resize(stripe_index + 1, false);
  if (stripe_inflight_.size() <= stripe_index)
    stripe_inflight_.resize(stripe_index + 1, false);
  if (stripe_completed_[stripe_index] || stripe_inflight_[stripe_index])
    return;

  const auto &stripe = layout_.stripes[stripe_index];
  if (stripe.oss_mailbox.empty()) {
    SIM_LOG_WARN(actor_name_,
                 "session=%" PRIu64 " missing oss mailbox for stripe %zu",
                 session_id_, stripe_index);
    stripe_completed_[stripe_index] = true;
    any_error_ = true;
    if (error_reason_.empty())
      error_reason_ = "missing-oss-mailbox";
    notifyLayoutFailure("missing-oss-mailbox", stripe.ost_name);
    completed_ = false;
    maybeFinishIo();
    return;
  }

  std::size_t bytes = stripe.extent_bytes;
  if (bytes == 0) {
    const std::size_t stripe_count = layout_.stripes.size();
    if (desired_file_bytes_ > 0 && stripe_count > 0)
      bytes = std::max<std::size_t>(1, desired_file_bytes_ / stripe_count);
    else
      bytes = params_.io_size_bytes;
  }
  if (bytes == 0) {
    stripe_completed_[stripe_index] = true;
    return;
  }

  const bool is_write = params_.io_mode != ClientIoMode::Read;
  const auto op = is_write ? msg::IoRequest::Operation::Write
                           : msg::IoRequest::Operation::Read;
  auto payload = std::make_unique<msg::IoRequest>(
      *inode_, bytes, op, stripe.ost_name, stripe.start_offset, false,
      params_.preferred_oss_count, stripe_index, write_attempt_token_);
  payload->read_lock = !is_write;
  payload->job_id = params_.job_id; // Propagate job_id for jobstats
  core::Message message{session_id_, "", stripe.oss_mailbox,
                        std::move(payload)};
  enqueue(std::move(message));
  stripe_inflight_[stripe_index] = true;
  stripe_sent_at_[stripe_index] = simgrid::s4u::Engine::get_clock();
  ++inflight_count_;
}

void AutoSimulatedClient::maybeFinishIo() {
  if (!io_started_)
    return;
  if (!allStripesCompleted())
    return;
  if (inflight_count_ != 0)
    return;
  completed_ = true;
  if (any_error_) {
    const std::string reason =
        error_reason_.empty() ? "io-partial" : error_reason_;
    reportIncompleteStripesAsFailures(reason);
    releaseLock(reason, false);
  } else {
    releaseLock("io-complete", true);
  }
}

void AutoSimulatedClient::releaseLock(const std::string &reason, bool success,
                                      bool final_result) {
  if (!lock_held_ || !inode_.has_value())
    return;
  SIM_LOG_INFO(
      actor_name_,
      "session=%" PRIu64 " releasing lock inode=%s reason=%s success=%s",
      session_id_, inode_->c_str(), reason.c_str(), success ? "true" : "false");
  auto payload = std::make_unique<msg::ReqReleaseLock>(
      *inode_, reason, success, write_attempt_token_, final_result);
  core::Message message{session_id_, "", mds_mailbox_, std::move(payload)};
  enqueue(std::move(message));
  if (final_result) {
    final_outcome_set_ = true;
    final_success_ = success;
    final_reason_ = reason;
  }
  lock_held_ = false;
}

bool AutoSimulatedClient::tick() {
  bool activity = false;
  const double now = simgrid::s4u::Engine::get_clock();
  if (!timed_out_ && timeout_deadline_ > 0.0 && now >= timeout_deadline_) {
    const double elapsed =
        first_metadata_timestamp_ > 0.0 ? now - first_metadata_timestamp_ : 0.0;
    SIM_LOG_WARN(actor_name_,
                 "session=%" PRIu64
                 " timing out after %.3f seconds (reason=timeout)",
                 session_id_, elapsed);
    handleTimeout();
    activity = true;
  }
  if (timed_out_)
    return activity;
  return activity;
}

bool AutoSimulatedClient::allStripesCompleted() const {
  if (stripe_completed_.empty())
    return true;
  return std::all_of(stripe_completed_.begin(), stripe_completed_.end(),
                     [](bool done) { return done; });
}

void AutoSimulatedClient::notifyLayoutFailure(const std::string &reason,
                                              const std::string &ost_name) {
  if (!inode_.has_value())
    return;
  auto payload = std::make_unique<msg::LayoutFailure>(
      *inode_, ost_name, reason, write_attempt_token_);
  core::Message message{session_id_, "", mds_mailbox_, std::move(payload)};
  enqueue(std::move(message));
  SIM_LOG_WARN(actor_name_,
               "session=%" PRIu64
               " reported layout failure inode=%s ost=%s reason=%s",
               session_id_, inode_->c_str(), ost_name.c_str(), reason.c_str());
}

void AutoSimulatedClient::reportIncompleteStripesAsFailures(
    const std::string &reason) {
  if (!inode_.has_value() || layout_.stripes.empty())
    return;
  if (stripe_completed_.size() < layout_.stripes.size())
    stripe_completed_.resize(layout_.stripes.size(), false);
  for (std::size_t idx = 0; idx < layout_.stripes.size(); ++idx) {
    if (stripe_completed_[idx])
      continue;
    notifyLayoutFailure(reason.empty() ? "io-failure" : reason,
                        layout_.stripes[idx].ost_name);
    stripe_completed_[idx] = true;
  }
}

void AutoSimulatedClient::sendRevokeRequest(const std::string &reason) {
  auto payload = std::make_unique<msg::ReqRevokeMetadata>(
      inode_.value_or(std::string{}), reason, write_attempt_token_);
  core::Message message{session_id_, "", mds_mailbox_, std::move(payload)};
  enqueue(std::move(message));
}

void AutoSimulatedClient::handleTimeout() {
  if (timed_out_)
    return;
  awaiting_metadata_ = false;
  io_started_ = false;
  inflight_count_ = 0;
  if (!stripe_inflight_.empty())
    std::fill(stripe_inflight_.begin(), stripe_inflight_.end(), false);
  if (!stripe_sent_at_.empty())
    std::fill(stripe_sent_at_.begin(), stripe_sent_at_.end(), 0.0);
  reportIncompleteStripesAsFailures("timeout");
  sendRevokeRequest("timeout");
  releaseLock("timeout", false);
  if (!final_outcome_set_) {
    final_outcome_set_ = true;
    final_success_ = false;
    final_reason_ = "timeout";
  }
  timed_out_ = true;
  completed_ = true;
}

} // namespace sim::fs::lustre_sim
