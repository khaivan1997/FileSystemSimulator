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
  if (mode == ClientIoMode::Read)
    return "Read";
  if (mode == ClientIoMode::Migrate)
    return "Migrate";
  return "Write";
}

} // namespace

AutoSimulatedClient::AutoSimulatedClient(std::uint64_t session_id,
                                         const AutoClientConfig &params,
                                         std::string actor_name,
                                         std::string mds_mailbox,
                                         std::string file_path_override,
                                         msg::MigrationStrategy migration_strategy)
    : session_id_(session_id), params_(params),
      actor_name_(std::move(actor_name)), mds_mailbox_(std::move(mds_mailbox)),
      desired_file_bytes_(params.desired_file_bytes),
      migration_strategy_(migration_strategy) {
  if (!file_path_override.empty()) {
    file_path_ = std::move(file_path_override);
  } else {
    file_path_ = "/" + actor_name_ + "/session-" + std::to_string(session_id_);
  }
}

void AutoSimulatedClient::start() {
  if (params_.io_mode == ClientIoMode::Migrate) {
    startMigration();
    return;
  }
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

  // Migration mode is phase-driven: each phase accepts only its expected message
  // type; all others are treated as out-of-phase and ignored.
  if (params_.io_mode == ClientIoMode::Migrate) {
    if (migration_phase_ == MigrationPhase::AwaitSourceMetadata ||
        migration_phase_ == MigrationPhase::AwaitShadowMetadata) {
      if (auto *metadata = msg.as<msg::MetadataResponse>()) {
        if (handleMigrationMetadataResponse(*metadata))
          return;
      }
    } else if (migration_phase_ == MigrationPhase::InProgress) {
      if (auto *io = msg.as<msg::RespIoDone>()) {
        if (handleMigrationIoDone(*io))
          return;
      }
    } else if (migration_phase_ == MigrationPhase::AwaitSwapAck) {
      if (auto *swap = msg.as<msg::RespSwapLayout>()) {
        if (handleMigrationSwapResponse(*swap))
          return;
      }
    } else if (migration_phase_ == MigrationPhase::AwaitHerculesAck) {
      if (auto *migration = msg.as<msg::RespMigrateLayout>()) {
        if (handleMigrationMigrateResponse(*migration))
          return;
      }
    } else if (migration_phase_ == MigrationPhase::Completed) {
      return;
    }

    const std::string payload_desc =
        msg.payload ? msg.payload->debug_string() : std::string("<null>");
    SIM_LOG_WARN(actor_name_,
                 "session=%" PRIu64
                 " unexpected message during migration phase=%d payload=%s",
                 session_id_, static_cast<int>(migration_phase_),
                 payload_desc.c_str());
    return;
  }

  if (auto *swap = msg.as<msg::RespSwapLayout>()) {
    // Normal migration (client copy-and-swap) completion response from MDS.
    SIM_LOG_WARN(actor_name_,
                 "session=%" PRIu64 " unexpected swap response payload=%s",
                 session_id_, swap->debug_string().c_str());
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

    if (auto *migration = msg.as<msg::RespMigrateLayout>()) {
      // Hercules migration completion response from MDS.
      SIM_LOG_WARN(actor_name_,
                   "session=%" PRIu64 " unexpected migrate response payload=%s",
                   session_id_, migration->debug_string().c_str());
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
  (void)intent;
  if (awaiting_metadata_ || timed_out_)
    return;
  if (params_.io_mode == ClientIoMode::Write)
    ++write_attempt_token_;
  requestMetadataForPath(file_path_, params_.write_lock, desired_file_bytes_,
                         params_.preferred_oss_count, params_.requested_layout);
}

void AutoSimulatedClient::requestMetadataForPath(
    const std::string& path, bool write_lock, std::size_t desired_bytes,
    std::size_t preferred_oss_count,
    std::vector<msg::MetadataRequest::RequestedStripe> requested_layout) {
  if (timed_out_)
    return;
  // Migration is phase-driven; do not gate migration metadata sends on the
  // normal-path metadata in-flight flag.
  if (params_.io_mode != ClientIoMode::Migrate && awaiting_metadata_)
    return;
  auto payload = std::make_unique<msg::MetadataRequest>(
      path, msg::MetadataIntent::Lookup, write_lock, desired_bytes,
      preferred_oss_count, std::move(requested_layout), write_attempt_token_);
  payload->job_id = params_.job_id; // Propagate job_id for jobstats
  core::Message message{session_id_, "", mds_mailbox_, std::move(payload)};
  enqueue(std::move(message));
  if (params_.io_mode != ClientIoMode::Migrate)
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
  const bool is_write = params_.io_mode == ClientIoMode::Write;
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

  const bool is_write = params_.io_mode == ClientIoMode::Write;
  const auto op = is_write ? msg::IoRequest::Operation::Write
                           : msg::IoRequest::Operation::Read;
  auto payload = std::make_unique<msg::IoRequest>(
      *inode_, bytes, op, stripe.ost_name, stripe.start_offset,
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
  releaseLockForInode(*inode_, reason, success, final_result);
  lock_held_ = false;
}

void AutoSimulatedClient::releaseLockForInode(const std::string& inode,
                                              const std::string& reason,
                                              bool success,
                                              bool final_result) {
  SIM_LOG_INFO(
      actor_name_,
      "session=%" PRIu64 " releasing lock inode=%s reason=%s success=%s",
      session_id_, inode.c_str(), reason.c_str(), success ? "true" : "false");
  auto payload = std::make_unique<msg::ReqReleaseLock>(
      inode, reason, success, write_attempt_token_, final_result);
  core::Message message{session_id_, "", mds_mailbox_, std::move(payload)};
  enqueue(std::move(message));
  if (final_result) {
    final_outcome_set_ = true;
    final_success_ = success;
    final_reason_ = reason;
  }
  if (inode_ && *inode_ == inode)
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
  notifyLayoutFailureForInode(*inode_, reason, ost_name);
}

void AutoSimulatedClient::notifyLayoutFailureForInode(
    const std::string& inode, const std::string& reason,
    const std::string& ost_name,
    std::vector<msg::LayoutFailure::ExtentReport> completed_target_extents) {
  auto payload = std::make_unique<msg::LayoutFailure>(
      inode, ost_name, reason, write_attempt_token_,
      std::move(completed_target_extents));
  core::Message message{session_id_, "", mds_mailbox_, std::move(payload)};
  enqueue(std::move(message));
  SIM_LOG_WARN(actor_name_,
               "session=%" PRIu64
               " reported layout failure inode=%s ost=%s reason=%s",
               session_id_, inode.c_str(), ost_name.c_str(), reason.c_str());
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
  sendRevokeRequestForInode(inode_.value_or(std::string{}), reason);
}

void AutoSimulatedClient::sendRevokeRequestForInode(const std::string& inode,
                                                    const std::string& reason) {
  auto payload = std::make_unique<msg::ReqRevokeMetadata>(
      inode, reason, write_attempt_token_);
  core::Message message{session_id_, "", mds_mailbox_, std::move(payload)};
  enqueue(std::move(message));
}

void AutoSimulatedClient::handleTimeout() {
  if (timed_out_)
    return;
  if (params_.io_mode == ClientIoMode::Migrate && !migrationCompleted()) {
    awaiting_metadata_ = false;
    io_started_ = false;
    inflight_count_ = 0;
    abortMigration("timeout");
    timed_out_ = true;
    completed_ = true;
    return;
  }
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

void AutoSimulatedClient::startMigration() {
  if (migrationCompleted())
    return;
  ++write_attempt_token_;
  migration_source_inode_.clear();
  migration_shadow_inode_.clear();
  migration_source_layout_ = {};
  migration_shadow_layout_ = {};
  migration_total_bytes_ = 0;
  migration_target_to_source_indices_.clear();
  migration_source_chunk_ready_.clear();
  migration_source_chunk_received_.clear();
  migration_new_chunk_states_.clear();
  migration_reads_inflight_ = 0;
  migration_writes_inflight_ = 0;
  migration_failure_reason_.clear();
  migration_source_lock_held_ = false;
  migration_shadow_lock_held_ = false;
  migration_phase_ = MigrationPhase::AwaitSourceMetadata;
  requestMetadataForPath(file_path_, true, 0, 0);
}

bool AutoSimulatedClient::handleMigrationMetadataResponse(
    const msg::MetadataResponse& metadata) {
  if (migration_phase_ == MigrationPhase::AwaitSourceMetadata) {
    handleMigrationSourceMetadata(metadata);
    return true;
  }
  if (migration_phase_ == MigrationPhase::AwaitShadowMetadata) {
    handleMigrationShadowMetadata(metadata);
    return true;
  }
  return false;
}

bool AutoSimulatedClient::handleMigrationIoDone(const msg::RespIoDone& io) {
  if (migration_phase_ != MigrationPhase::InProgress)
    return false;
  if (!migration_source_inode_.empty() && io.inode == migration_source_inode_) {
    handleMigrationReadAck(io);
    runNormalMigrationProgress();
    return true;
  }
  if (!migration_shadow_inode_.empty() && io.inode == migration_shadow_inode_) {
    handleMigrationWriteAck(io);
    runNormalMigrationProgress();
    return true;
  }
  failMigration("migrate-unexpected-io-ack");
  return true;
}

bool AutoSimulatedClient::handleMigrationSwapResponse(
    const msg::RespSwapLayout& swap) {
  if (migration_phase_ != MigrationPhase::AwaitSwapAck)
    return false;
  if (!swap.success) {
    failMigration(swap.detail.empty() ? "swap-layout-failed" : swap.detail);
    return true;
  }
  if (migration_source_lock_held_)
    releaseLockForInode(migration_source_inode_, "migrate-complete", true, true);
  migration_source_lock_held_ = false;
  if (migration_shadow_lock_held_) {
    sendRevokeRequestForInode(migration_shadow_inode_, "migrate-shadow-cleanup");
    releaseLockForInode(migration_shadow_inode_, "migrate-shadow-cleanup", true,
                        false);
  }
  migration_shadow_lock_held_ = false;
  completeMigrationSuccess("migrate-complete");
  return true;
}

bool AutoSimulatedClient::handleMigrationMigrateResponse(
    const msg::RespMigrateLayout& migration) {
  if (migration_phase_ != MigrationPhase::AwaitHerculesAck)
    return false;
  if (!migration.success) {
    failMigration(migration.detail.empty() ? "migrate-hercules-failed"
                                           : migration.detail);
    return true;
  }
  if (migration_source_lock_held_)
    releaseLockForInode(migration_source_inode_, "migrate-complete", true, true);
  migration_source_lock_held_ = false;
  completeMigrationSuccess("migrate-complete");
  return true;
}

void AutoSimulatedClient::abortMigration(const std::string& reason) {
  failMigration(reason);
}

std::size_t
AutoSimulatedClient::migrationSumLayoutBytes(const msg::FileLayout& layout) const {
  std::size_t total = 0;
  for (const auto& stripe : layout.stripes)
    total += stripe.extent_bytes;
  return total;
}

void AutoSimulatedClient::dispatchNormalMigrationReads() {
  migration_source_chunk_ready_.assign(migration_source_layout_.stripes.size(), false);
  migration_source_chunk_received_.assign(migration_source_layout_.stripes.size(),
                                           false);
  migration_reads_inflight_ = 0;
  for (std::size_t source_idx = 0; source_idx < migration_source_layout_.stripes.size();
       ++source_idx) {
    const auto& src = migration_source_layout_.stripes[source_idx];
    if (src.extent_bytes == 0) {
      migration_source_chunk_ready_[source_idx] = true;
      continue;
    }
    if (src.oss_mailbox.empty()) {
      failMigration("migrate-missing-oss-mailbox");
      return;
    }
    auto payload = std::make_unique<msg::IoRequest>(
        migration_source_inode_, src.extent_bytes, msg::IoRequest::Operation::Read,
        src.ost_name, src.start_offset, 0, source_idx, write_attempt_token_);
    payload->read_lock = true;
    core::Message read_msg{session_id_, "", src.oss_mailbox, std::move(payload)};
    enqueue(std::move(read_msg));
    ++migration_reads_inflight_;
  }
  if (migration_reads_inflight_ == 0) {
    failMigration("migrate-missing-source-range");
    return;
  }
  migration_phase_ = MigrationPhase::InProgress;
}

void AutoSimulatedClient::dispatchMigrationSwap() {
  auto payload = std::make_unique<msg::ReqSwapLayout>(migration_source_inode_,
                                                      migration_shadow_inode_);
  core::Message swap_msg{session_id_, "", mds_mailbox_, std::move(payload)};
  enqueue(std::move(swap_msg));
  migration_phase_ = MigrationPhase::AwaitSwapAck;
}

void AutoSimulatedClient::dispatchNormalMigrationWrites() {
  for (std::size_t target_idx = 0; target_idx < migration_shadow_layout_.stripes.size();
       ++target_idx) {
    const auto& target = migration_shadow_layout_.stripes[target_idx];
    if (target.extent_bytes == 0)
      continue;
    if (migration_new_chunk_states_[target_idx] != NewChunkWriteState::NotReady)
      continue;
    if (!migrationTargetReadsComplete(target_idx))
      continue;
    if (target.oss_mailbox.empty()) {
      failMigration("migrate-missing-oss-mailbox");
      return;
    }
    auto payload = std::make_unique<msg::IoRequest>(
        migration_shadow_inode_, target.extent_bytes,
        msg::IoRequest::Operation::Write, target.ost_name, target.start_offset,
        params_.migration_target_stripes, target_idx, write_attempt_token_);
    core::Message write_msg{session_id_, "", target.oss_mailbox, std::move(payload)};
    enqueue(std::move(write_msg));
    migration_new_chunk_states_[target_idx] = NewChunkWriteState::InProgress;
    ++migration_writes_inflight_;
  }
}

void AutoSimulatedClient::runNormalMigrationProgress() {
  if (migration_phase_ != MigrationPhase::InProgress)
    return;
  if (!migration_failure_reason_.empty()) {
    if (migration_reads_inflight_ == 0 && migration_writes_inflight_ == 0)
      failMigration(migration_failure_reason_);
    return;
  }
  dispatchNormalMigrationWrites();

  bool has_not_ready_targets = false;
  bool has_inprogress_targets = false;
  for (std::size_t target_idx = 0; target_idx < migration_shadow_layout_.stripes.size();
       ++target_idx) {
    const auto& target = migration_shadow_layout_.stripes[target_idx];
    if (target.extent_bytes == 0)
      continue;
    if (migration_new_chunk_states_[target_idx] ==
        NewChunkWriteState::NotReady) {
      has_not_ready_targets = true;
      continue;
    }
    if (migration_new_chunk_states_[target_idx] ==
        NewChunkWriteState::InProgress)
      has_inprogress_targets = true;
  }

  if (has_not_ready_targets) {
    if (migration_reads_inflight_ == 0) {
      failMigration("migrate-target-not-ready");
      return;
    }
    return;
  }

  if (has_inprogress_targets)
    return;

  if (migration_writes_inflight_ != 0) {
    failMigration("migrate-write-state-inconsistent");
    return;
  }

  dispatchMigrationSwap();
}

bool AutoSimulatedClient::migrationTargetReadsComplete(std::size_t target_idx) const {
  if (target_idx >= migration_target_to_source_indices_.size())
    return false;
  const auto& sources = migration_target_to_source_indices_[target_idx];
  for (const std::size_t source_idx : sources) {
    if (source_idx >= migration_source_chunk_ready_.size())
      return false;
    if (!migration_source_chunk_ready_[source_idx])
      return false;
  }
  return true;
}

void AutoSimulatedClient::handleMigrationSourceMetadata(
    const msg::MetadataResponse& metadata) {
  migration_source_inode_ = metadata.inode;
  migration_source_layout_ = metadata.layout;
  migration_total_bytes_ = migrationSumLayoutBytes(migration_source_layout_);
  migration_source_lock_held_ = true;

  if (migration_total_bytes_ == 0) {
    releaseLockForInode(migration_source_inode_, "migrate-empty-source", true, true);
    completeMigrationSuccess("migrate-empty-source");
    return;
  }

  if (migration_strategy_ == msg::MigrationStrategy::Hercules) {
    startHerculesMigration();
    return;
  }
  startNormalMigration();
}

void AutoSimulatedClient::handleMigrationShadowMetadata(
    const msg::MetadataResponse& metadata) {
  migration_shadow_inode_ = metadata.inode;
  migration_shadow_layout_ = metadata.layout;
  migration_shadow_lock_held_ = true;
  const std::size_t shadow_capacity = migrationSumLayoutBytes(migration_shadow_layout_);
  if (migration_shadow_layout_.stripes.empty() ||
      shadow_capacity < migration_total_bytes_) {
    failMigration("shadow-layout-insufficient");
    return;
  }
  migration_target_to_source_indices_.assign(migration_shadow_layout_.stripes.size(),
                                             {});
  migration_new_chunk_states_.assign(migration_shadow_layout_.stripes.size(),
                                     NewChunkWriteState::NotReady);

  for (std::size_t target_idx = 0; target_idx < migration_shadow_layout_.stripes.size();
       ++target_idx) {
    const auto& target = migration_shadow_layout_.stripes[target_idx];
    if (target.extent_bytes == 0) {
      migration_new_chunk_states_[target_idx] = NewChunkWriteState::Succeeded;
      continue;
    }

    const std::size_t target_start = target.start_offset;
    const std::size_t target_end = target.start_offset + target.extent_bytes;
    for (std::size_t source_idx = 0; source_idx < migration_source_layout_.stripes.size();
         ++source_idx) {
      const auto& source = migration_source_layout_.stripes[source_idx];
      if (source.extent_bytes == 0)
        continue;
      const std::size_t source_start = source.start_offset;
      const std::size_t source_end = source.start_offset + source.extent_bytes;
      const std::size_t overlap_start = std::max(target_start, source_start);
      const std::size_t overlap_end = std::min(target_end, source_end);
      if (overlap_end <= overlap_start)
        continue;
      migration_target_to_source_indices_[target_idx].push_back(source_idx);
    }
    if (migration_target_to_source_indices_[target_idx].empty()) {
      failMigration("migrate-missing-source-range");
      return;
    }
  }

  dispatchNormalMigrationReads();
}

void AutoSimulatedClient::handleMigrationReadAck(const msg::RespIoDone& io) {
  const std::size_t source_idx = io.stripe_index;
  if (source_idx >= migration_source_chunk_ready_.size() ||
      source_idx >= migration_source_chunk_received_.size()) {
    failMigration("migrate-source-read-out-of-range");
    return;
  }
  if (migration_source_chunk_received_[source_idx]) {
    failMigration("migrate-source-read-duplicate");
    return;
  }
  if (migration_reads_inflight_ == 0) {
    failMigration("migrate-read-inflight-underflow");
    return;
  }
  migration_source_chunk_received_[source_idx] = true;
  --migration_reads_inflight_;
  if (!io.success) {
    if (migration_failure_reason_.empty())
      migration_failure_reason_ =
          io.detail.empty() ? "migrate-read-failed" : io.detail;
    return;
  }
  migration_source_chunk_ready_[source_idx] = true;
}

void AutoSimulatedClient::handleMigrationWriteAck(const msg::RespIoDone& io) {
  const std::size_t target_idx = io.stripe_index;
  if (target_idx >= migration_new_chunk_states_.size()) {
    failMigration("migrate-write-target-out-of-range");
    return;
  }
  if (migration_new_chunk_states_[target_idx] !=
      NewChunkWriteState::InProgress) {
    failMigration("migrate-write-target-not-pending");
    return;
  }
  if (migration_writes_inflight_ == 0) {
    failMigration("migrate-write-inflight-underflow");
    return;
  }
  migration_new_chunk_states_[target_idx] =
      io.success ? NewChunkWriteState::Succeeded
                 : NewChunkWriteState::Failed;
  --migration_writes_inflight_;
  if (!io.success && migration_failure_reason_.empty())
    migration_failure_reason_ =
        io.detail.empty() ? "migrate-write-failed" : io.detail;
}

void AutoSimulatedClient::startHerculesMigration() {
  const std::size_t target_oss_count =
      params_.migration_target_stripes > 0 ? params_.migration_target_stripes
                                           : params_.preferred_oss_count;
  auto payload = std::make_unique<msg::ReqMigrateLayout>(
      migration_source_inode_, target_oss_count, params_.migration_chunk_size_bytes,
      msg::MigrationStrategy::Hercules);
  core::Message migrate_msg{session_id_, "", mds_mailbox_, std::move(payload)};
  enqueue(std::move(migrate_msg));
  migration_phase_ = MigrationPhase::AwaitHerculesAck;
}

void AutoSimulatedClient::startNormalMigration() {
  // MetadataRequest.preferred_oss_count is an OSS-selection cap (not exact stripe count).
  const std::size_t target_oss_count =
      params_.migration_target_stripes > 0 ? params_.migration_target_stripes
                                           : params_.preferred_oss_count;
  migration_phase_ = MigrationPhase::AwaitShadowMetadata;
  requestMetadataForPath(file_path_ + ":shadow", true, migration_total_bytes_,
                         target_oss_count, params_.requested_layout);
}

void AutoSimulatedClient::failMigration(const std::string& reason) {
  if (migrationCompleted())
    return;
  if (!migration_shadow_inode_.empty()) {
    std::unordered_map<std::string, std::size_t> completed_by_ost;
    for (std::size_t i = 0; i < migration_new_chunk_states_.size(); ++i) {
      if (migration_new_chunk_states_[i] != NewChunkWriteState::Succeeded)
        continue;
      if (i >= migration_shadow_layout_.stripes.size())
        continue;
      const auto& stripe = migration_shadow_layout_.stripes[i];
      completed_by_ost[stripe.ost_name] += stripe.extent_bytes;
    }
    std::vector<msg::LayoutFailure::ExtentReport> completed_extents;
    completed_extents.reserve(completed_by_ost.size());
    for (const auto& [ost_name, extent_bytes] : completed_by_ost)
      completed_extents.push_back({ost_name, extent_bytes});
    notifyLayoutFailureForInode(migration_shadow_inode_, reason, {},
                                std::move(completed_extents));
  }
  if (migration_shadow_lock_held_ && !migration_shadow_inode_.empty()) {
    sendRevokeRequestForInode(migration_shadow_inode_, reason);
    releaseLockForInode(migration_shadow_inode_, reason, false, false);
  }
  migration_shadow_lock_held_ = false;
  if (migration_source_lock_held_) {
    sendRevokeRequestForInode(migration_source_inode_, reason);
    releaseLockForInode(migration_source_inode_, reason, false, true);
  }
  migration_source_lock_held_ = false;
  final_outcome_set_ = true;
  final_success_ = false;
  final_reason_ = reason;
  completed_ = true;
  migration_reads_inflight_ = 0;
  migration_writes_inflight_ = 0;
  migration_phase_ = MigrationPhase::Completed;
}

void AutoSimulatedClient::completeMigrationSuccess(const std::string& reason) {
  migration_shadow_lock_held_ = false;
  migration_source_lock_held_ = false;
  final_outcome_set_ = true;
  final_success_ = true;
  final_reason_ = reason;
  completed_ = true;
  migration_reads_inflight_ = 0;
  migration_writes_inflight_ = 0;
  migration_phase_ = MigrationPhase::Completed;
}

} // namespace sim::fs::lustre_sim
