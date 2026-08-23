#include "fs/lustre_sim/components/hercules_migration.hpp"

#include "core/my_database.hpp"
#include "core/simulation/logging.hpp"
#include "fs/lustre_sim/components/oss.hpp"

#include <algorithm>
#include <inttypes.h>

namespace sim::fs::lustre_sim {
namespace {

const msg::OstEntry *findOstEntry(const std::vector<msg::OstEntry> &table,
                                  std::string_view ost_name) {
  for (const auto &entry : table) {
    if (entry.name == ost_name)
      return &entry;
  }
  return nullptr;
}

std::optional<std::string>
resolveOssForOst(const std::vector<msg::OstEntry> &table,
                 std::string_view ost_name) {
  if (const auto *entry = findOstEntry(table, ost_name))
    return entry->oss_mailbox;
  return std::nullopt;
}

} // namespace

MdsActor::HerculesMdsSession::HerculesMdsSession(
    MdsActor &mds, std::uint64_t migration_id, std::uint64_t request_id,
    std::string client_mailbox, std::string owner, std::string inode,
    msg::MigrationStrategy strategy, msg::FileLayout source_layout,
    msg::FileLayout target_layout)
    : mds_(mds), migration_id_(migration_id), request_id_(request_id),
      client_mailbox_(std::move(client_mailbox)), owner_(std::move(owner)),
      inode_(std::move(inode)),
      strategy_(strategy), source_layout_(std::move(source_layout)),
      target_layout_(std::move(target_layout)) {}

bool MdsActor::HerculesMdsSession::initialize(std::string &detail) {
  auto append_extent = [](std::unordered_map<std::string, std::size_t> &extents,
                          const msg::FileLayout::Stripe &stripe) {
    if (stripe.ost_name.empty())
      return;
    extents[stripe.ost_name] += stripe.extent_bytes;
  };

  for (const auto &stripe : source_layout_.stripes)
    append_extent(final_source_extents_, stripe);
  for (const auto &stripe : target_layout_.stripes)
    append_extent(final_target_extents_, stripe);
  for (const auto &[target_ost, target_bytes] : final_target_extents_) {
    const auto source_it = final_source_extents_.find(target_ost);
    const std::size_t source_bytes =
        source_it == final_source_extents_.end() ? 0 : source_it->second;
    reserved_target_extents_[target_ost] = std::max(source_bytes, target_bytes);
  }

  for (const auto &dst : target_layout_.stripes) {
    if (dst.oss_mailbox.empty()) {
      detail = "target-oss-unresolved";
      return false;
    }
  }

  std::size_t chunk_index = 0;
  for (const auto &src : source_layout_.stripes) {
    if (src.oss_mailbox.empty()) {
      detail = "source-oss-unresolved";
      return false;
    }
    if (src.extent_bytes == 0)
      continue;
    chunks_.push_back(ChunkPlan{src.ost_name, src.oss_mailbox,
                                src.start_offset, src.extent_bytes,
                                chunk_index++});
  }

  std::unordered_map<std::string, std::size_t> plan_by_target_oss;
  for (const auto &dst : target_layout_.stripes) {
    if (dst.oss_mailbox.empty() || dst.extent_bytes == 0)
      continue;
    if (plan_by_target_oss.count(dst.oss_mailbox) == 0) {
      plan_by_target_oss.emplace(dst.oss_mailbox, target_plans_.size());
      target_plans_.push_back(TargetPlan{dst.oss_mailbox, chunks_});
    }
  }

  return true;
}

void MdsActor::HerculesMdsSession::start() {
  if (target_plans_.empty()) {
    complete(true, "ok");
    return;
  }
  phase_ = Phase::DispatchingPlans;
  dispatchPlans();
}

void MdsActor::HerculesMdsSession::onPlanAck(
    const core::Message &msg, const msg::RespServerMigratePlan &payload) {
  if (phase_ == Phase::Completed || payload.migration_id != migration_id_)
    return;
  if (phase_ != Phase::AwaitPlanAck) {
    SIM_LOG_WARN(mds_.name(),
                 "ignoring target plan ack while not awaiting acks id=%" PRIu64
                 " phase=%d from=%s",
                 payload.migration_id, static_cast<int>(phase_), msg.src.c_str());
    return;
  }

  auto plan_it = std::find_if(
      target_plans_.begin(), target_plans_.end(),
      [&](const TargetPlan &p) { return p.target_oss_mailbox == msg.src; });
  if (plan_it == target_plans_.end()) {
    SIM_LOG_WARN(mds_.name(),
                 "ignoring target plan ack from unexpected source id=%" PRIu64
                 " actual=%s",
                 payload.migration_id, msg.src.c_str());
    return;
  }

  auto &plan = *plan_it;
  if (plan.acknowledged) {
    SIM_LOG_WARN(mds_.name(),
                 "ignoring duplicate target plan ack id=%" PRIu64
                 " from=%s",
                 payload.migration_id, msg.src.c_str());
    return;
  }

  plan.acknowledged = true;
  plan.success = payload.success;
  if (payload.success) {
    bytes_moved_ += payload.bytes_moved;
  } else {
    any_plan_failed_ = true;
    if (first_failure_detail_.empty()) {
      first_failure_detail_ =
          payload.detail.empty() ? "target-plan-failed" : payload.detail;
    }
  }

  const bool all_acknowledged =
      std::all_of(target_plans_.begin(), target_plans_.end(),
                  [](const TargetPlan &p) { return p.acknowledged; });
  if (!all_acknowledged)
    return;

  if (any_plan_failed_) {
    complete(false, first_failure_detail_.empty() ? "target-plan-failed"
                                                  : first_failure_detail_);
    return;
  }
  complete(true, "ok");
}

void MdsActor::HerculesMdsSession::dispatchPlans() {
  if (phase_ != Phase::DispatchingPlans)
    return;
  phase_ = Phase::AwaitPlanAck;

  for (const auto &plan : target_plans_) {
    std::vector<msg::ReqServerMigratePlan::Chunk> plan_chunks;
    plan_chunks.reserve(plan.chunks.size());
    for (const auto &chunk : plan.chunks) {
      plan_chunks.push_back(msg::ReqServerMigratePlan::Chunk{
          chunk.source_ost, chunk.source_oss_mailbox, chunk.file_offset,
          chunk.bytes, chunk.chunk_index});
    }
    std::vector<msg::ReqServerMigratePlan::TargetStripe> target_layout;
    for (const auto& stripe : target_layout_.stripes) {
      if (stripe.oss_mailbox != plan.target_oss_mailbox)
        continue;
      target_layout.push_back(msg::ReqServerMigratePlan::TargetStripe{
          stripe.index, stripe.ost_name, stripe.start_offset,
          stripe.extent_bytes});
    }

    auto payload = std::make_unique<msg::ReqServerMigratePlan>(
        inode_, plan.target_oss_mailbox, mds_.name(), migration_id_,
        std::move(target_layout),
        std::move(plan_chunks));
    core::Message request{0, mds_.name(), plan.target_oss_mailbox,
                          std::move(payload)};
    mds_.sendAsync(plan.target_oss_mailbox, request);
  }

}

void MdsActor::HerculesMdsSession::complete(bool success,
                                            const std::string &detail) {
  if (phase_ == Phase::Completed)
    return;
  phase_ = Phase::Completed;

  bool final_success = success;
  std::string final_detail = detail;

  if (success) {
    if (!sim::core::MyDatabase::instance().ownsExclusiveLock(inode_, owner_)) {
      final_success = false;
      final_detail = "lock-not-held-at-hercules-commit";
    }
  }

  if (final_success) {
    sim::core::FileRecord record{};
    record.exists = true;
    std::size_t total = 0;
    for (const auto &stripe : target_layout_.stripes) {
      record.stripes.push_back({stripe.ost_name, stripe.extent_bytes});
      total += stripe.extent_bytes;
    }
    record.size_bytes = total;
    sim::core::MyDatabase::instance().beginTxn(inode_, owner_, record, 0);
    if (!sim::core::MyDatabase::instance().commitTxn(inode_, owner_)) {
      sim::core::MyDatabase::instance().abortTxn(inode_, owner_);
      final_success = false;
      final_detail = "hercules-commit-txn-failed";
    }
  }

  if (final_success) {
    for (const auto &[source_ost, _] : final_source_extents_) {
      if (final_target_extents_.count(source_ost) != 0)
        continue;
      const auto source_oss = resolveOssForOst(mds_.cached_table_, source_ost);
      if (!source_oss.has_value())
        continue;
      auto reclaim = std::make_unique<msg::ReqReclaimInode>(
          inode_, source_ost, "hercules-migrate-reclaim-source");
      core::Message reclaim_msg{0, mds_.name(), *source_oss, std::move(reclaim)};
      mds_.sendAsync(*source_oss, reclaim_msg);
    }
    for (const auto &[target_ost, target_bytes] : final_target_extents_) {
      const auto target_oss = resolveOssForOst(mds_.cached_table_, target_ost);
      if (!target_oss.has_value())
        continue;
      auto set_target = std::make_unique<msg::ReqSetInodeExtent>(
          inode_, target_ost, target_bytes, "hercules-migrate-finalize");
      core::Message set_target_msg{0, mds_.name(), *target_oss,
                                   std::move(set_target)};
      mds_.sendAsync(*target_oss, set_target_msg);
    }
  } else {
    for (const auto &[target_ost, _reserved] : reserved_target_extents_) {
      const auto target_oss = resolveOssForOst(mds_.cached_table_, target_ost);
      if (!target_oss.has_value())
        continue;
      const auto source_it = final_source_extents_.find(target_ost);
      const std::size_t rollback_bytes =
          source_it == final_source_extents_.end() ? 0 : source_it->second;
      auto rollback = std::make_unique<msg::ReqSetInodeExtent>(
          inode_, target_ost, rollback_bytes, "hercules-migrate-rollback");
      core::Message rollback_msg{0, mds_.name(), *target_oss,
                                 std::move(rollback)};
      mds_.sendAsync(*target_oss, rollback_msg);
    }
  }

  auto resp = std::make_unique<msg::RespMigrateLayout>(
      final_success, inode_, strategy_, bytes_moved_,
      final_success ? "ok" : final_detail);
  core::Message response{request_id_, mds_.name(), client_mailbox_,
                         std::move(resp)};
  mds_.sendAsync(client_mailbox_, response);
}

void HerculesTargetOssSession::handlePlanRequest(
    OssActor &oss, const msg::ReqServerMigratePlan &migrate_req) {
  inode_ = migrate_req.inode;
  mds_mailbox_ = migrate_req.mds_mailbox;
  migration_id_ = migrate_req.migration_id;
  expected_chunks_ = 0;
  expected_writes_ = 0;
  completed_read_chunks_ = 0;
  completed_write_chunks_ = 0;
  bytes_moved_ = 0;
  failed_ = false;
  failure_detail_.clear();
  phase_ = Phase::AwaitReadResponses;
  read_ready_by_chunk_index_.clear();
  target_layout_.clear();
  pending_reads_by_request_id_.clear();
  pending_writes_by_request_id_.clear();

  std::unordered_map<std::size_t, bool> needed_reads;
  for (const auto& stripe : migrate_req.target_layout) {
    if (stripe.ost_name.empty() || stripe.extent_bytes == 0)
      continue;
    const std::size_t stripe_start = stripe.start_offset;
    const std::size_t stripe_end = stripe.start_offset + stripe.extent_bytes;
    for (const auto& chunk : migrate_req.chunks) {
      if (chunk.bytes == 0)
        continue;
      const std::size_t chunk_start = chunk.file_offset;
      const std::size_t chunk_end = chunk.file_offset + chunk.bytes;
      if (chunk_end <= stripe_start || chunk_start >= stripe_end)
        continue;
      needed_reads.try_emplace(chunk.chunk_index, false);
    }
  }

  read_ready_by_chunk_index_ = std::move(needed_reads);
  for (const auto& stripe : migrate_req.target_layout) {
    if (stripe.ost_name.empty() || stripe.extent_bytes == 0)
      continue;
    target_layout_.push_back(stripe);
  }
  expected_chunks_ = read_ready_by_chunk_index_.size();
  expected_writes_ = target_layout_.size();

  for (const auto& chunk : migrate_req.chunks) {
    if (chunk.bytes == 0)
      continue;
    if (read_ready_by_chunk_index_.find(chunk.chunk_index) ==
        read_ready_by_chunk_index_.end()) {
      continue;
    }
    const std::uint64_t read_request_id = oss.nextHerculesIoRequestId();
    pending_reads_by_request_id_.emplace(read_request_id,
                                         PendingRead{chunk.chunk_index});
    auto read_payload = std::make_unique<msg::IoRequest>(
        inode_, chunk.bytes, msg::IoRequest::Operation::Read,
        chunk.source_ost, chunk.file_offset, 0, chunk.chunk_index, 0);
    core::Message read_msg{read_request_id, oss.name(), chunk.source_oss_mailbox,
                           std::move(read_payload)};
    oss.sendAsync(chunk.source_oss_mailbox, read_msg);
  }

  if (expected_chunks_ == 0) {
    finalize(oss, false, "no-required-source-chunks");
    return;
  }
}

void HerculesTargetOssSession::startWritePhase(OssActor& oss) {
  phase_ = Phase::AwaitWriteResponses;
  for (const auto& stripe : target_layout_) {
    const std::uint64_t write_request_id = oss.nextHerculesIoRequestId();
    pending_writes_by_request_id_.emplace(
        write_request_id, PendingWrite{static_cast<std::size_t>(stripe.stripe_index),
                                       stripe.extent_bytes});
    auto write_payload = std::make_unique<msg::IoRequest>(
        inode_, stripe.extent_bytes, msg::IoRequest::Operation::Write,
        stripe.ost_name, stripe.start_offset, 0,
        static_cast<std::size_t>(stripe.stripe_index), 0);
    core::Message write_msg{
        write_request_id, oss.name(), oss.name(), std::move(write_payload)};
    oss.sendAsync(oss.name(), write_msg);
  }

  if (completed_write_chunks_ >= expected_writes_) {
    const bool success = !failed_;
    const std::string detail =
        success ? "ok"
                : (failure_detail_.empty() ? "target-plan-failed" : failure_detail_);
    finalize(oss, success, detail);
  }
}

bool HerculesTargetOssSession::handleReadResponse(const core::Message &msg,
                                                  const msg::RespIoDone &read_done) {
  const auto pending_it = pending_reads_by_request_id_.find(msg.id);
  if (pending_it == pending_reads_by_request_id_.end())
    return false;
  const PendingRead pending = pending_it->second;
  pending_reads_by_request_id_.erase(pending_it);

  if (phase_ != Phase::AwaitReadResponses)
    return true;

  ++completed_read_chunks_;
  if (read_done.success)
    read_ready_by_chunk_index_[pending.chunk_index] = true;
  else {
    failed_ = true;
    if (failure_detail_.empty())
      failure_detail_ =
          read_done.detail.empty() ? "migrate-read-failed" : read_done.detail;
  }

  return true;
}

bool HerculesTargetOssSession::handleWriteResponse(
    const core::Message &msg, const msg::RespIoDone &write_done) {
  const auto pending_it = pending_writes_by_request_id_.find(msg.id);
  if (pending_it == pending_writes_by_request_id_.end())
    return false;
  const PendingWrite pending = pending_it->second;
  pending_writes_by_request_id_.erase(pending_it);

  if (phase_ != Phase::AwaitWriteResponses)
    return true;

  ++completed_write_chunks_;
  if (write_done.success) {
    bytes_moved_ += pending.bytes;
  } else {
    failed_ = true;
    if (failure_detail_.empty()) {
      failure_detail_ =
          write_done.detail.empty() ? "migrate-write-failed" : write_done.detail;
    }
  }

  return true;
}

void HerculesTargetOssSession::finalize(OssActor& oss, bool success,
                                        const std::string& detail) {
  phase_ = Phase::Completed;
  oss.sendServerMigratePlanResponse(mds_mailbox_, success, inode_, migration_id_,
                                    bytes_moved_, detail);
}

bool HerculesTargetOssSession::run(OssActor& oss, const core::Message& msg) {
  const auto* io_done = msg.as<msg::RespIoDone>();
  if (io_done == nullptr)
    return false;

  const bool processed =
      handleReadResponse(msg, *io_done) || handleWriteResponse(msg, *io_done);
  if (!processed)
    return false;

  if (phase_ == Phase::AwaitReadResponses &&
      completed_read_chunks_ >= expected_chunks_) {
    if (failed_) {
      const std::string detail =
          failure_detail_.empty() ? "migrate-read-failed" : failure_detail_;
      finalize(oss, false, detail);
      return true;
    }

    bool all_reads_ready = true;
    for (const auto& [chunk_index, ready] : read_ready_by_chunk_index_) {
      (void)chunk_index;
      if (!ready) {
        all_reads_ready = false;
        break;
      }
    }
    if (!all_reads_ready) {
      const std::string detail =
          failure_detail_.empty() ? "migrate-read-failed" : failure_detail_;
      finalize(oss, false, detail);
      return true;
    }
    startWritePhase(oss);
  }

  if (phase_ == Phase::AwaitWriteResponses &&
      completed_write_chunks_ >= expected_writes_) {
    const bool success = !failed_;
    const std::string detail =
        success ? "ok"
                : (failure_detail_.empty() ? "target-plan-failed" : failure_detail_);
    finalize(oss, success, detail);
  }
  return true;
}

} // namespace sim::fs::lustre_sim
