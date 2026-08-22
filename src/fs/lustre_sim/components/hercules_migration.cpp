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

  std::size_t chunk_index = 0;
  for (const auto &src : source_layout_.stripes) {
    if (src.oss_mailbox.empty()) {
      detail = "source-oss-unresolved";
      return false;
    }
    const std::size_t src_start = src.start_offset;
    const std::size_t src_end = src.start_offset + src.extent_bytes;
    for (const auto &dst : target_layout_.stripes) {
      if (dst.oss_mailbox.empty()) {
        detail = "target-oss-unresolved";
        return false;
      }
      const std::size_t dst_start = dst.start_offset;
      const std::size_t dst_end = dst.start_offset + dst.extent_bytes;
      const std::size_t overlap_start = std::max(src_start, dst_start);
      const std::size_t overlap_end = std::min(src_end, dst_end);
      if (overlap_end <= overlap_start)
        continue;
      chunks_.push_back(ChunkPlan{
          src.ost_name,
          src.oss_mailbox,
          overlap_start - src.start_offset,
          dst.ost_name,
          dst.oss_mailbox,
          overlap_start - dst.start_offset,
          overlap_end - overlap_start,
          chunk_index++});
    }
  }

  std::unordered_map<std::string, std::size_t> plan_by_target_oss;
  for (const auto &chunk : chunks_) {
    auto it = plan_by_target_oss.find(chunk.target_oss_mailbox);
    if (it == plan_by_target_oss.end()) {
      const std::size_t plan_index = target_plans_.size();
      plan_by_target_oss.emplace(chunk.target_oss_mailbox, plan_index);
      target_plans_.push_back(TargetPlan{chunk.target_oss_mailbox, plan_index});
      it = plan_by_target_oss.find(chunk.target_oss_mailbox);
    }
    target_plans_[it->second].chunks.push_back(chunk);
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
  if (payload.target_plan_index >= target_plans_.size()) {
    SIM_LOG_WARN(mds_.name(),
                 "ignoring unknown target plan ack id=%" PRIu64
                 " plan=%zu from=%s",
                 payload.migration_id, payload.target_plan_index, msg.src.c_str());
    return;
  }

  auto &plan = target_plans_[payload.target_plan_index];
  if (plan.acknowledged) {
    SIM_LOG_WARN(mds_.name(),
                 "ignoring duplicate target plan ack id=%" PRIu64
                 " plan=%zu from=%s",
                 payload.migration_id, payload.target_plan_index, msg.src.c_str());
    return;
  }
  if (msg.src != plan.target_oss_mailbox) {
    SIM_LOG_WARN(mds_.name(),
                 "ignoring target plan ack from unexpected source id=%" PRIu64
                 " plan=%zu expected=%s actual=%s",
                 payload.migration_id, payload.target_plan_index,
                 plan.target_oss_mailbox.c_str(), msg.src.c_str());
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
          chunk.source_ost, chunk.source_oss_mailbox, chunk.source_offset,
          chunk.target_ost, chunk.target_offset, chunk.bytes, chunk.chunk_index});
    }

    auto payload = std::make_unique<msg::ReqServerMigratePlan>(
        inode_, plan.target_oss_mailbox, mds_.name(), migration_id_,
        plan.plan_index, std::move(plan_chunks));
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

bool HerculesTargetOssSession::handlePlanRequest(
    OssActor &oss, const core::Message &msg,
    const msg::ReqServerMigratePlan &migrate_req) {
  (void)msg;
  if (migrate_req.target_oss_mailbox != oss.name()) {
    oss.sendServerMigratePlanResponse(
        migrate_req.mds_mailbox, false, migrate_req.inode, migrate_req.migration_id,
        migrate_req.target_plan_index, 0, "plan-target-oss-mismatch");
    return true;
  }

  const std::string plan_key =
      oss.planKey(migrate_req.migration_id, migrate_req.target_plan_index);
  if (oss.active_hercules_target_plans_.count(plan_key) != 0) {
    oss.sendServerMigratePlanResponse(
        migrate_req.mds_mailbox, false, migrate_req.inode, migrate_req.migration_id,
        migrate_req.target_plan_index, 0, "plan-already-active");
    return true;
  }

  std::size_t expected_chunks = 0;
  for (const auto &chunk : migrate_req.chunks) {
    if (chunk.bytes == 0)
      continue;
    if (chunk.source_oss_mailbox.empty()) {
      oss.sendServerMigratePlanResponse(migrate_req.mds_mailbox, false,
                                        migrate_req.inode, migrate_req.migration_id,
                                        migrate_req.target_plan_index, 0,
                                        "missing-source-oss-mailbox");
      return true;
    }
    ++expected_chunks;
  }

  ActiveOssHerculesTargetPlan state{};
  state.inode = migrate_req.inode;
  state.mds_mailbox = migrate_req.mds_mailbox;
  state.target_plan_index = migrate_req.target_plan_index;
  state.expected_chunks = expected_chunks;
  state.phase = ActiveOssHerculesTargetPlan::Phase::AwaitChunkWrites;
  for (const auto &chunk : migrate_req.chunks) {
    if (chunk.bytes == 0)
      continue;
    if (!state.expected_chunk_indices.insert(chunk.chunk_index).second) {
      oss.sendServerMigratePlanResponse(
          migrate_req.mds_mailbox, false, migrate_req.inode,
          migrate_req.migration_id, migrate_req.target_plan_index, 0,
          "duplicate-chunk-index-in-plan");
      return true;
    }
    state.source_oss_by_chunk_index.emplace(chunk.chunk_index,
                                            chunk.source_oss_mailbox);
  }
  oss.active_hercules_target_plans_[plan_key] = std::move(state);

  if (expected_chunks == 0) {
    oss.sendServerMigratePlanResponse(migrate_req.mds_mailbox, true, migrate_req.inode,
                                      migrate_req.migration_id,
                                      migrate_req.target_plan_index, 0, "ok");
    oss.active_hercules_target_plans_.erase(plan_key);
    return true;
  }

  for (const auto &chunk : migrate_req.chunks) {
    if (chunk.bytes == 0)
      continue;
    auto chunk_payload = std::make_unique<msg::ReqServerMigrateChunk>(
        migrate_req.inode, chunk.source_ost, chunk.source_oss_mailbox,
        chunk.target_ost, migrate_req.target_oss_mailbox, migrate_req.mds_mailbox,
        chunk.source_offset, chunk.target_offset, chunk.bytes,
        migrate_req.migration_id, migrate_req.target_plan_index, chunk.chunk_index);
    core::Message chunk_msg{0, oss.name(), chunk.source_oss_mailbox,
                            std::move(chunk_payload)};
    oss.sendAsync(chunk.source_oss_mailbox, chunk_msg);
  }

  return true;
}

bool HerculesTargetOssSession::handleChunkRequest(
    OssActor &oss, const core::Message &msg,
    const msg::ReqServerMigrateChunk &migrate_req) {
  if (!migrate_req.target_oss_mailbox.empty() &&
      msg.src != migrate_req.target_oss_mailbox) {
    if (!migrate_req.target_oss_mailbox.empty()) {
      auto write_payload = std::make_unique<msg::ReqServerMigrateWrite>(
          migrate_req.inode, migrate_req.source_ost, migrate_req.target_ost,
          migrate_req.mds_mailbox, migrate_req.target_offset, migrate_req.bytes,
          migrate_req.migration_id, migrate_req.target_plan_index,
          migrate_req.chunk_index, false, "chunk-request-source-mismatch");
      core::Message write_msg{0, oss.name(), migrate_req.target_oss_mailbox,
                              std::move(write_payload)};
      oss.sendAsync(migrate_req.target_oss_mailbox, write_msg);
      return true;
    }
    oss.sendServerMigratePlanResponse(
        migrate_req.mds_mailbox, false, migrate_req.inode, migrate_req.migration_id,
        migrate_req.target_plan_index, 0, "chunk-request-source-mismatch");
    return true;
  }

  auto *source_disk =
      dynamic_cast<SimpleOst *>(oss.resolveDisk(migrate_req.source_ost));
  if (source_disk == nullptr) {
    if (!migrate_req.target_oss_mailbox.empty()) {
      auto write_payload = std::make_unique<msg::ReqServerMigrateWrite>(
          migrate_req.inode, migrate_req.source_ost, migrate_req.target_ost,
          migrate_req.mds_mailbox, migrate_req.target_offset, migrate_req.bytes,
          migrate_req.migration_id, migrate_req.target_plan_index,
          migrate_req.chunk_index, false, "unknown-or-unsupported-source-ost");
      core::Message write_msg{0, oss.name(), migrate_req.target_oss_mailbox,
                              std::move(write_payload)};
      oss.sendAsync(migrate_req.target_oss_mailbox, write_msg);
      return true;
    }
    oss.sendServerMigratePlanResponse(
        migrate_req.mds_mailbox, false, migrate_req.inode, migrate_req.migration_id,
        migrate_req.target_plan_index, 0, "unknown-or-unsupported-source-ost");
    return true;
  }
  if (migrate_req.target_oss_mailbox.empty()) {
    oss.sendServerMigratePlanResponse(
        migrate_req.mds_mailbox, false, migrate_req.inode, migrate_req.migration_id,
        migrate_req.target_plan_index, 0, "missing-target-oss-mailbox");
    return true;
  }

  auto read_payload = std::make_unique<msg::IoRequest>(
      migrate_req.inode, migrate_req.bytes, msg::IoRequest::Operation::Read,
      migrate_req.source_ost, migrate_req.source_offset, false, 0, 0, 0);
  core::Message read_msg{msg.id, oss.name(), oss.name(), std::move(read_payload)};
  auto read_resp = source_disk->handle(read_msg);
  const auto *read_done = read_resp.as<msg::RespIoDone>();
  const bool read_ok = (read_done != nullptr && read_done->success);
  const std::string read_detail =
      read_ok ? "ok"
              : (read_done != nullptr ? read_done->detail
                                      : std::string("migrate-read-response-missing"));

  auto write_payload = std::make_unique<msg::ReqServerMigrateWrite>(
      migrate_req.inode, migrate_req.source_ost, migrate_req.target_ost,
      migrate_req.mds_mailbox, migrate_req.target_offset, migrate_req.bytes,
      migrate_req.migration_id, migrate_req.target_plan_index,
      migrate_req.chunk_index, read_ok, read_ok ? std::string{} : read_detail);
  core::Message write_msg{0, oss.name(), migrate_req.target_oss_mailbox,
                          std::move(write_payload)};
  oss.sendAsync(migrate_req.target_oss_mailbox, write_msg);
  return true;
}

bool HerculesTargetOssSession::handleWriteRequest(
    OssActor &oss, const core::Message &msg,
    const msg::ReqServerMigrateWrite &migrate_write) {
  bool chunk_success = false;
  std::string detail;

  if (!migrate_write.source_read_success) {
    detail = migrate_write.detail.empty() ? "source-read-failed" : migrate_write.detail;
  } else {
    auto *target_disk =
        dynamic_cast<SimpleOst *>(oss.resolveDisk(migrate_write.target_ost));
    if (target_disk == nullptr) {
      detail = (oss.disks_.count(migrate_write.target_ost) == 0)
                   ? std::string(defaults::IO_STATUS_UNKNOWN_OST)
                   : std::string("unsupported-target-ost");
    } else {
      auto write_payload = std::make_unique<msg::IoRequest>(
          migrate_write.inode, migrate_write.bytes, msg::IoRequest::Operation::Write,
          migrate_write.target_ost, migrate_write.target_offset, false, 0, 0, 0);
      core::Message write_msg{msg.id, oss.name(), oss.name(), std::move(write_payload)};
      auto write_resp = target_disk->handle(write_msg);
      const auto *write_done = write_resp.as<msg::RespIoDone>();
      chunk_success = (write_done != nullptr && write_done->success);
      detail = chunk_success ? "ok"
                             : (write_done != nullptr
                                    ? write_done->detail
                                    : std::string("migrate-write-response-missing"));
    }
  }

  const std::string plan_key = oss.planKey(migrate_write.migration_id,
                                           migrate_write.target_plan_index);
  auto plan_it = oss.active_hercules_target_plans_.find(plan_key);
  if (plan_it != oss.active_hercules_target_plans_.end()) {
    auto &plan = plan_it->second;
    if (plan.phase != ActiveOssHerculesTargetPlan::Phase::AwaitChunkWrites) {
      SIM_LOG_WARN(oss.name(),
                   "ignoring migrate write in invalid plan phase inode=%s"
                   " migration_id=%" PRIu64 " plan=%zu phase=%d",
                   migrate_write.inode.c_str(), migrate_write.migration_id,
                   migrate_write.target_plan_index,
                   static_cast<int>(plan.phase));
      return true;
    }
    if (migrate_write.inode != plan.inode) {
      SIM_LOG_WARN(oss.name(),
                   "ignoring migrate write with inode mismatch expected=%s"
                   " actual=%s migration_id=%" PRIu64 " plan=%zu",
                   plan.inode.c_str(), migrate_write.inode.c_str(),
                   migrate_write.migration_id, migrate_write.target_plan_index);
      return true;
    }
    const auto source_it =
        plan.source_oss_by_chunk_index.find(migrate_write.chunk_index);
    if (source_it == plan.source_oss_by_chunk_index.end()) {
      SIM_LOG_WARN(oss.name(),
                   "ignoring migrate write for unknown chunk inode=%s"
                   " migration_id=%" PRIu64 " plan=%zu chunk=%zu",
                   migrate_write.inode.c_str(), migrate_write.migration_id,
                   migrate_write.target_plan_index, migrate_write.chunk_index);
      return true;
    }
    if (msg.src != source_it->second) {
      SIM_LOG_WARN(oss.name(),
                   "ignoring migrate write from unexpected source"
                   " inode=%s migration_id=%" PRIu64 " plan=%zu chunk=%zu"
                   " expected=%s actual=%s",
                   migrate_write.inode.c_str(), migrate_write.migration_id,
                   migrate_write.target_plan_index, migrate_write.chunk_index,
                   source_it->second.c_str(), msg.src.c_str());
      return true;
    }
    if (plan.completed_chunk_indices.insert(migrate_write.chunk_index).second) {
      ++plan.completed_chunks;
      if (chunk_success)
        plan.bytes_moved += migrate_write.bytes;
      else if (!plan.failed) {
        plan.failed = true;
        plan.failure_detail = detail;
      }
    }

    if (plan.completed_chunks >= plan.expected_chunks) {
      plan.phase = ActiveOssHerculesTargetPlan::Phase::Completed;
      const bool success = !plan.failed;
      oss.sendServerMigratePlanResponse(
          plan.mds_mailbox, success, plan.inode, migrate_write.migration_id,
          plan.target_plan_index, plan.bytes_moved,
          success ? "ok"
                  : (plan.failure_detail.empty() ? "target-plan-failed"
                                                 : plan.failure_detail));
      oss.active_hercules_target_plans_.erase(plan_it);
    }
    return true;
  }

  SIM_LOG_WARN(oss.name(),
               "dropping stray migrate write result inode=%s migration_id=%" PRIu64
               " plan=%zu chunk=%zu detail=%s",
               migrate_write.inode.c_str(), migrate_write.migration_id,
               migrate_write.target_plan_index, migrate_write.chunk_index,
               detail.c_str());
  return true;
}

} // namespace sim::fs::lustre_sim
