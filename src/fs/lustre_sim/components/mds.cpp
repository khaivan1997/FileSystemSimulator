#include "fs/lustre_sim/components/mds.hpp"

#include "core/my_database.hpp"
#include "core/report/event_bus.hpp"
#include "core/simulation/logging.hpp"
#include "core/simulation/message.hpp"
#include "fs/lustre_sim/components/hercules_migration.hpp"
#include "fs/lustre_sim/utils/utils.hpp"

#include <inttypes.h>
#include <simgrid/s4u.hpp>
#include <xbt/log.h>

#include <algorithm>
#include <cstddef>
#include <ranges>
#include <unordered_map>
#include <unordered_set>

XBT_LOG_NEW_DEFAULT_CATEGORY(fs_mds, "Metadata server actor");

namespace sim::fs::lustre_sim {
namespace {

std::string makeOwnerKey(const std::string &src, std::uint64_t session_id) {
  return src + "#" + std::to_string(session_id);
}

inline constexpr std::string_view MIGRATION_SHADOW_CLEANUP_REASON =
    "migrate-shadow-cleanup";

std::size_t sumLayoutBytes(const msg::FileLayout &layout) {
  std::size_t total = 0;
  for (const auto &stripe : layout.stripes)
    total += stripe.extent_bytes;
  return total;
}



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

MdsActor::MdsActor(std::string name, simgrid::s4u::Host *host, MdsParams params)
    : core::ActorBase(std::move(name), host), params_(std::move(params)) {
  const bool standalone = params_.mgs_mailbox.empty();
  if (standalone)
    setOstTableStateReady();
  else
    setOstTableStateNeedRefresh();
}

void MdsActor::run() {
  SIM_LOG_INFO(name(), "listening on host %s", host()->get_cname());

  auto comm = receiveAsync();
  if (!params_.mgs_mailbox.empty())
    requestOstTable();

  while (isRunning()) {
    if (auto *msg = tryReceive(comm)) {
      handleMessage(*msg);
      delete msg;
    } else {
      simgrid::s4u::this_actor::sleep_for(
          defaults::ACTOR_POLL_INTERVAL_SECONDS);
    }
    ensureOstTableRequest();
    reapPendingSends();
  }
}

void MdsActor::handleMessage(const core::Message &msg) {
  const auto payload_desc =
      msg.payload ? msg.payload->debug_string() : std::string("<null>");
  SIM_LOG_INFO(name(), "received id=%" PRIu64 " from %s payload=%s", msg.id,
               msg.src.c_str(), payload_desc.c_str());

  if (auto *metadata_req = msg.as<msg::MetadataRequest>()) {
    handleMetadataRequest(msg, *metadata_req);
    return;
  }

  if (auto *revoke_req = msg.as<msg::ReqRevokeMetadata>()) {
    handleRevokeRequest(msg, *revoke_req);
    return;
  }

  if (auto *table_resp = msg.as<msg::OstTableResponse>()) {
    handleOstTableResponse(msg, *table_resp);
    return;
  }

  if (auto *lock_release = msg.as<msg::ReqReleaseLock>()) {
    handleLockRelease(msg, *lock_release);
    return;
  }

  if (auto *failure = msg.as<msg::LayoutFailure>()) {
    handleLayoutFailure(msg, *failure);
    return;
  }

  if (auto *swap_req = msg.as<msg::ReqSwapLayout>()) {
    handleSwapLayout(msg, *swap_req);
    return;
  }

  if (auto *migrate_req = msg.as<msg::ReqMigrateLayout>()) {
    handleMigrateLayout(msg, *migrate_req);
    return;
  }

  if (auto *plan_resp = msg.as<msg::RespServerMigratePlan>()) {
    handleServerMigratePlanResponse(msg, *plan_resp);
    return;
  }

  if (msg.as<msg::Shutdown>() != nullptr) {
    handleShutdown(msg);
    return;
  }

  SIM_LOG_WARN(name(), "unexpected payload from %s: %s", msg.src.c_str(),
               payload_desc.c_str());
}

void MdsActor::handleMetadataRequest(
    const core::Message &msg, const msg::MetadataRequest &request_payload) {
  MdsActorPendingMetadata pending{msg.id, msg.src, request_payload,
                                  deriveInode(request_payload)};
  processMetadataRequest(std::move(pending));
}

void MdsActor::handleOstTableResponse(
    const core::Message &msg, const msg::OstTableResponse &response_payload) {
  const bool matches_pending_request =
      (pending_request_id_ != 0 && msg.id == pending_request_id_);
  cached_table_ = response_payload.entries;
  const bool snapshot_empty = cached_table_.empty();
  if (snapshot_empty)
    setOstTableStateNeedRefresh();
  else
    setOstTableStateReady();
  last_refresh_timestamp_ = simgrid::s4u::Engine::get_clock();
  if (matches_pending_request) {
    pending_request_id_ = 0;
  }

  SIM_LOG_INFO(name(), "updated OST table (%zu entries)", cached_table_.size());

  if (ost_table_state_.isReady()) {
    drainPendingMetadataRequests();
  }
}

void MdsActor::handleRevokeRequest(const core::Message &msg,
                                   const msg::ReqRevokeMetadata &payload) {
  SIM_LOG_INFO(name(),
               "received revoke request from %s id=%" PRIu64 " reason=%s",
               msg.src.c_str(), msg.id, payload.reason.c_str());

  const std::string owner = makeOwnerKey(msg.src, msg.id);
  if (!payload.inode.empty() && payload.write_attempt_token != 0) {
    const bool same_owner_has_any =
        sim::core::MyDatabase::instance().hasStagedTxn(payload.inode, owner);
    const bool token_matches = sim::core::MyDatabase::instance().hasStagedTxn(
        payload.inode, owner, payload.write_attempt_token);
    if (same_owner_has_any && !token_matches) {
      SIM_LOG_WARN(name(),
                   "ignoring stale revoke inode=%s owner=%s token=%" PRIu64
                   " (token mismatch)",
                   payload.inode.c_str(), owner.c_str(), payload.write_attempt_token);
      return;
    }
  }

  auto matches_request = [&](const MdsActorPendingMetadata &pending) {
    return pending.id == msg.id && pending.client == msg.src;
  };

  auto remove_from_queue = [&](std::deque<MdsActorPendingMetadata> &queue) {
    const auto before = queue.size();
    queue.erase(std::remove_if(queue.begin(), queue.end(), matches_request),
                queue.end());
    return before != queue.size();
  };

  const bool removed_from_pending =
      remove_from_queue(pending_metadata_requests_);
  bool removed_from_waitqueues = false;
  for (auto it = inode_waitqueues_.begin(); it != inode_waitqueues_.end();) {
    if (remove_from_queue(it->second)) {
      removed_from_waitqueues = true;
    }
    if (it->second.empty()) {
      it = inode_waitqueues_.erase(it);
    } else {
      ++it;
    }
  }

  if (!payload.inode.empty())
    sim::core::MyDatabase::instance().abortTxn(payload.inode, owner);

  if (!payload.inode.empty())
    releaseLock(payload.inode, owner);

  SIM_LOG_INFO(name(),
               "revocation cleanup summary pending=%s waitqueues=%s",
               removed_from_pending ? "true" : "false",
               removed_from_waitqueues ? "true" : "false");
}

void MdsActor::requestOstTable() {
  if (params_.mgs_mailbox.empty())
    return;
  if (ost_table_state_.refreshInFlight())
    return;

  const std::uint64_t message_id = ++request_counter_;
  pending_request_id_ = message_id;
  auto payload = std::make_unique<msg::OstTableRequest>();
  core::Message request{message_id, name(), params_.mgs_mailbox,
                        std::move(payload)};
  sendAsync(params_.mgs_mailbox, request);
  setOstTableStateRefreshInFlight();
  SIM_LOG_INFO(name(), "requested OST table from %s id=%" PRIu64,
               params_.mgs_mailbox.c_str(), request.id);
}

void MdsActor::ensureOstTableRequest() {
  if (!ost_table_state_.needsRefresh())
    return;
  if (params_.mgs_mailbox.empty())
    return;
  requestOstTable();
}

msg::FileLayout
MdsActor::buildLayoutFromRecord(const sim::core::FileRecord &record,
                                const std::string &inode) const {
  msg::FileLayout layout{};
  std::size_t offset = 0;
  for (const auto &stripe_record : record.stripes) {
    std::string oss_mailbox;
    if (const auto resolved =
            resolveOssForOst(cached_table_, stripe_record.ost_name);
        resolved.has_value()) {
      oss_mailbox = *resolved;
    } else {
      SIM_LOG_WARN(name(),
                   "inode=%s stripe OST %s not present in cached table; "
                   "returning MDT stripe with unresolved mailbox",
                   inode.c_str(), stripe_record.ost_name.c_str());
    }
    msg::FileLayout::Stripe stripe{
        static_cast<int>(layout.stripes.size()), offset,
        stripe_record.stripe_size_bytes, stripe_record.ost_name, oss_mailbox};
    layout.stripes.push_back(std::move(stripe));
    offset += stripe_record.stripe_size_bytes;
  }
  return layout;
}

msg::FileLayout MdsActor::generateLayoutForDesired(
    std::size_t desired_total, std::size_t preferred_oss_count,
    const std::vector<msg::MetadataRequest::RequestedStripe>& requested_layout) const {
  if (!requested_layout.empty())
    return buildLayoutFromRequested(requested_layout);

  msg::FileLayout generated{};
  struct Candidate {
    const msg::OstEntry *entry{nullptr};
    std::size_t available{0};
    std::size_t assigned{0};
  };

  std::vector<Candidate> candidates;
  candidates.reserve(cached_table_.size());
  std::size_t total_available = 0;
  for (const auto &ost : cached_table_) {
    if (!ost.online)
      continue;
    const std::size_t available = ost.capacity_bytes > ost.used_bytes
                                      ? ost.capacity_bytes - ost.used_bytes
                                      : 0;
    if (available == 0)
      continue;
    candidates.push_back(Candidate{&ost, available, 0});
    total_available += available;
  }
  if (candidates.empty())
    return generated;

  if (preferred_oss_count > 0) {
    std::vector<std::pair<std::string, std::size_t>> oss_totals;
    for (const auto &candidate : candidates) {
      auto it = std::find_if(
          oss_totals.begin(), oss_totals.end(), [&](const auto &entry) {
            return entry.first == candidate.entry->oss_mailbox;
          });
      if (it == oss_totals.end()) {
        oss_totals.emplace_back(candidate.entry->oss_mailbox,
                                candidate.available);
      } else {
        it->second += candidate.available;
      }
    }

    std::sort(oss_totals.begin(), oss_totals.end(),
              [](const auto &lhs, const auto &rhs) {
                return lhs.second > rhs.second;
              });
    const std::size_t keep_oss = std::min(preferred_oss_count, oss_totals.size());
    std::vector<std::string> selected_oss;
    selected_oss.reserve(keep_oss);
    for (std::size_t i = 0; i < keep_oss; ++i)
      selected_oss.push_back(oss_totals[i].first);

    auto is_selected_oss = [&](const std::string &mailbox) {
      return std::find(selected_oss.begin(), selected_oss.end(), mailbox) !=
             selected_oss.end();
    };
    candidates.erase(std::remove_if(candidates.begin(), candidates.end(),
                                    [&](const Candidate &candidate) {
                                      return !is_selected_oss(
                                          candidate.entry->oss_mailbox);
                                    }),
                     candidates.end());
    total_available = 0;
    for (const auto &candidate : candidates)
      total_available += candidate.available;
    if (candidates.empty())
      return generated;
  }

  // Capacity-aware simulator model: distribute bytes over eligible OSTs while
  // honoring each OST's free space. This intentionally differs from Lustre's
  // fixed-stripe-size round-robin object placement.
  std::size_t remaining = std::min(desired_total, total_available);
  while (remaining > 0) {
    std::size_t active = 0;
    for (const auto &candidate : candidates) {
      if (candidate.available > 0)
        ++active;
    }
    if (active == 0)
      break;

    const std::size_t share = (remaining + active - 1) / active;
    bool progressed = false;
    for (auto &candidate : candidates) {
      if (candidate.available == 0 || remaining == 0)
        continue;
      const std::size_t allocation =
          std::min(candidate.available, std::min(share, remaining));
      if (allocation == 0)
        continue;
      candidate.assigned += allocation;
      candidate.available -= allocation;
      remaining -= allocation;
      progressed = true;
    }
    if (!progressed)
      break;
  }

  std::size_t offset = 0;
  for (const auto &candidate : candidates) {
    if (candidate.assigned == 0)
      continue;
    msg::FileLayout::Stripe stripe{static_cast<int>(generated.stripes.size()),
                                   offset, candidate.assigned,
                                   candidate.entry->name,
                                   candidate.entry->oss_mailbox};
    generated.stripes.push_back(std::move(stripe));
    offset += candidate.assigned;
  }
  return generated;
}

msg::FileLayout MdsActor::buildLayoutFromRequested(
    const std::vector<msg::MetadataRequest::RequestedStripe>& requested_layout) const {
  msg::FileLayout generated{};
  std::size_t offset = 0;
  for (const auto& requested : requested_layout) {
    if (requested.ost_name.empty() || requested.extent_bytes == 0)
      continue;
    const auto oss_mailbox = resolveOssForOst(cached_table_, requested.ost_name);
    if (!oss_mailbox.has_value()) {
      SIM_LOG_WARN(name(), "requested layout contains unknown OST %s",
                   requested.ost_name.c_str());
      return {};
    }
    msg::FileLayout::Stripe stripe{
        static_cast<int>(generated.stripes.size()), offset, requested.extent_bytes,
        requested.ost_name, *oss_mailbox};
    generated.stripes.push_back(std::move(stripe));
    offset += requested.extent_bytes;
  }
  return generated;
}

void MdsActor::respondToMetadataRequest(
    std::uint64_t id, const std::string &dst,
    const msg::MetadataRequest &request_payload, const std::string &inode) {
  msg::FileLayout layout{};
  const auto record_opt = sim::core::MyDatabase::instance().getFile(inode);
  const bool record_missing = !record_opt.has_value() || !record_opt->exists;
  if (!record_missing && !record_opt->stripes.empty()) {
    layout = buildLayoutFromRecord(*record_opt, inode);
  }

  if (request_payload.write_lock && request_payload.desired_bytes > 0) {
    const std::size_t desired_total = request_payload.desired_bytes;
    const bool has_existing_layout = !layout.stripes.empty();
    if (!has_existing_layout) {
      layout = generateLayoutForDesired(desired_total,
                                        request_payload.preferred_oss_count,
                                        request_payload.requested_layout);
      const std::size_t planned_total = sumLayoutBytes(layout);
      if (layout.stripes.empty() || planned_total < desired_total) {
        if (layout.stripes.empty()) {
          SIM_LOG_WARN(name(),
                       "no writable stripe placement for path=%s (desired=%zu)",
                       request_payload.path.c_str(), desired_total);
        } else {
          SIM_LOG_WARN(name(),
                       "incomplete stripe placement for path=%s planned=%zu desired=%zu",
                       request_payload.path.c_str(), planned_total,
                       desired_total);
        }
        // No retry path: return current (possibly partial/empty) layout and let
        // client finish with immediate partial/failure semantics.
      }
    } else if (request_payload.preferred_oss_count > 0) {
      SIM_LOG_INFO(name(),
                   "ignoring preferred_oss_count=%zu for existing inode=%s; "
                   "layout changes require explicit migrate flow",
                   request_payload.preferred_oss_count, inode.c_str());
    }
  } else if (layout.stripes.empty()) {
    if (!request_payload.write_lock) {
      SIM_LOG_INFO(name(), "read metadata for %s (inode=%s) with no record",
                   request_payload.path.c_str(), inode.c_str());
    } else if (request_payload.desired_bytes == 0) {
      SIM_LOG_WARN(name(),
                   "write metadata for %s requested desired=0 with no record; "
                   "returning empty layout",
                   request_payload.path.c_str());
    } else {
      SIM_LOG_WARN(name(),
                   "write metadata for %s produced empty layout (desired=%zu)",
                   request_payload.path.c_str(), request_payload.desired_bytes);
    }
  }

  if (request_payload.write_lock && request_payload.desired_bytes > 0 &&
      !layout.stripes.empty()) {
    sim::core::FileRecord staged_record{};
    staged_record.exists = true;
    staged_record.stripes.reserve(layout.stripes.size());
    std::size_t staged_bytes = 0;
    for (const auto &stripe : layout.stripes) {
      const auto stripe_bytes = static_cast<std::size_t>(stripe.extent_bytes);
      staged_record.stripes.push_back({stripe.ost_name, stripe_bytes});
      staged_bytes += stripe_bytes;
    }
    staged_record.size_bytes = staged_bytes;
    const std::string owner = makeOwnerKey(dst, id);
    sim::core::MyDatabase::instance().beginTxn(
        inode, owner, staged_record, request_payload.write_attempt_token);
    SIM_LOG_INFO(name(),
                 "staged pending layout inode=%s owner=%s stripes=%zu desired=%zu preferred_oss_count=%zu write_attempt_token=%" PRIu64,
                 inode.c_str(), owner.c_str(), layout.stripes.size(),
                 request_payload.desired_bytes,
                 request_payload.preferred_oss_count,
                 request_payload.write_attempt_token);
  }

  const std::string layout_debug = layout.debug_string();
  auto payload =
      std::make_unique<msg::MetadataResponse>(inode, std::move(layout));
  core::Message response{id, name(), dst, std::move(payload)};
  sendAsync(dst, response);

  SIM_LOG_INFO(name(),
               "-> %s MetadataResponse{id=%" PRIu64 ", inode=%s, layout=%s}, ",
               dst.c_str(), response.id, inode.c_str(), layout_debug.c_str());

  if (!ost_table_state_.refreshInFlight() &&
      params_.refresh_interval_seconds > 0.0) {
    const double now = simgrid::s4u::Engine::get_clock();
    if (now - last_refresh_timestamp_ >= params_.refresh_interval_seconds / 2.0)
      requestOstTable();
  }
}

void MdsActor::enqueueMetadataRequest(MdsActorPendingMetadata request) {
  const bool already_queued = std::ranges::any_of(
      pending_metadata_requests_, [&](const MdsActorPendingMetadata &queued) {
        return queued.id == request.id && queued.client == request.client &&
               queued.inode == request.inode;
      });
  if (already_queued) {
    SIM_LOG_DEBUG(name(),
                  "skip duplicate queued metadata request id=%" PRIu64
                  " from %s",
                  request.id, request.client.c_str());
    return;
  }

  pending_metadata_requests_.push_back(std::move(request));
  const auto &back = pending_metadata_requests_.back();
  SIM_LOG_INFO(name(),
               "queued metadata request id=%" PRIu64 " from %s (paused)",
               back.id, back.client.c_str());
}

void MdsActor::processMetadataRequest(MdsActorPendingMetadata request) {
  if (!ost_table_state_.isReady()) {
    if (ost_table_state_.needsRefresh()) {
      SIM_LOG_INFO(name(),
                   "postponed metadata request id=%" PRIu64
                   " from %s (table not ready, queued)",
                   request.id, request.client.c_str());
    }
    enqueueMetadataRequest(std::move(request));
    return;
  }

  const std::string inode = request.inode;
  const std::string owner = makeOwnerKey(request.client, request.id);
  const auto mode = request.request.write_lock
                        ? sim::core::MyDatabase::LockMode::Exclusive
                        : sim::core::MyDatabase::LockMode::Shared;
  if (!sim::core::MyDatabase::instance().tryAcquireLock(inode, owner, mode)) {
    auto &queue = inode_waitqueues_[inode];
    queue.push_back(std::move(request));
    const auto &back = queue.back();
    SIM_LOG_INFO(name(),
                 "queued metadata request id=%" PRIu64 " for inode=%s (locked)",
                 back.id, inode.c_str());
    return;
  }

  respondToMetadataRequest(request.id, request.client, request.request, inode);
}

void MdsActor::drainPendingMetadataRequests() {
  if (!ost_table_state_.isReady())
    return;
  auto pending = std::move(pending_metadata_requests_);
  pending_metadata_requests_.clear();
  for (auto &req : pending)
    processMetadataRequest(std::move(req));
}

std::string MdsActor::deriveInode(const msg::MetadataRequest &request) const {
  return request.path;
}

void MdsActor::releaseLock(const std::string &inode, const std::string &owner) {
  sim::core::MyDatabase::instance().releaseLock(inode, owner);

  auto queue_it = inode_waitqueues_.find(inode);
  if (queue_it == inode_waitqueues_.end())
    return;

  // Only iterate over requests that were already queued when this lock was
  // released. A request that still cannot acquire the lock re-queues itself in
  // processMetadataRequest(); reprocessing it in the same turn would cause a
  // zero-time busy loop and stall the simulation clock.
  const std::size_t queued_before_release = queue_it->second.size();
  for (std::size_t i = 0; i < queued_before_release; ++i) {
    auto next = std::move(queue_it->second.front());
    queue_it->second.pop_front();
    processMetadataRequest(std::move(next));
    if (!ost_table_state_.isReady())
      break;
  }

  if (queue_it->second.empty())
    inode_waitqueues_.erase(queue_it);

}

void MdsActor::reclaimShadowExtents(std::uint64_t id, const std::string &inode,
                                    const std::string &owner,
                                    const std::string &reason) {
  const auto staged_or_committed =
      sim::core::MyDatabase::instance().getStagedOrCommitted(inode, owner);
  if (!staged_or_committed.has_value()) {
    SIM_LOG_WARN(name(), "reclaim skipped inode=%s owner=%s (no staged layout)",
                 inode.c_str(), owner.c_str());
    return;
  }

  dispatchReclaimForLayout(id, inode,
                           buildLayoutFromRecord(*staged_or_committed, inode),
                           reason);
}

void MdsActor::dispatchReclaimForLayout(std::uint64_t id,
                                        const std::string &inode,
                                        const msg::FileLayout &layout,
                                        const std::string &reason) {
  std::vector<msg::LayoutFailure::ExtentReport> extents;
  extents.reserve(layout.stripes.size());
  for (const auto &stripe : layout.stripes) {
    if (stripe.ost_name.empty())
      continue;
    extents.push_back({stripe.ost_name, stripe.extent_bytes});
  }
  dispatchReclaimForExtents(id, inode, extents, reason);
}

void MdsActor::dispatchReclaimForExtents(
    std::uint64_t id, const std::string &inode,
    const std::vector<msg::LayoutFailure::ExtentReport> &extents,
    const std::string &reason) {
  std::unordered_map<std::string, std::size_t> extents_by_ost;
  for (const auto &extent : extents) {
    if (extent.ost_name.empty() || extent.extent_bytes == 0)
      continue;
    extents_by_ost[extent.ost_name] += extent.extent_bytes;
  }
  for (const auto &[ost_name, extent_bytes] : extents_by_ost) {
    const auto oss_mailbox = resolveOssForOst(cached_table_, ost_name);
    if (!oss_mailbox.has_value()) {
      SIM_LOG_WARN(name(),
                   "reclaim skipped inode=%s ost=%s: unresolved OSS mailbox",
                   inode.c_str(), ost_name.c_str());
      continue;
    }

    auto payload =
        std::make_unique<msg::ReqReclaimExtent>(ost_name, extent_bytes, reason);
    core::Message reclaim{id, name(), *oss_mailbox, std::move(payload)};
    sendAsync(*oss_mailbox, reclaim);
    SIM_LOG_INFO(name(), "requested extent reclaim inode=%s ost=%s bytes=%zu oss=%s",
                 inode.c_str(), ost_name.c_str(), extent_bytes,
                 oss_mailbox->c_str());
  }
}

void MdsActor::handleLockRelease(const core::Message &msg,
                                 const msg::ReqReleaseLock &payload) {
  SIM_LOG_INFO(
      name(), "received lock release for inode=%s from %s reason=%s success=%s",
      payload.inode.c_str(), msg.src.c_str(), payload.reason.c_str(),
      payload.success ? "true" : "false");
  const std::string owner = makeOwnerKey(msg.src, msg.id);
  const bool owner_has_staged =
      sim::core::MyDatabase::instance().hasStagedTxn(payload.inode, owner);
  if (owner_has_staged) {
    if (payload.write_attempt_token != 0 &&
        !sim::core::MyDatabase::instance().hasStagedTxn(
            payload.inode, owner, payload.write_attempt_token)) {
      SIM_LOG_WARN(
          name(),
          "ignoring stale lock release inode=%s owner=%s token=%" PRIu64
          " (token mismatch)",
          payload.inode.c_str(), owner.c_str(), payload.write_attempt_token);
      return;
    }
    if (!payload.final_result) {
      if (payload.success &&
          payload.reason == MIGRATION_SHADOW_CLEANUP_REASON) {
        reclaimShadowExtents(msg.id, payload.inode, owner, payload.reason);
      }
      SIM_LOG_INFO(
          name(),
          "received non-final release inode=%s owner=%s; dropping pending txn",
          payload.inode.c_str(), owner.c_str());
      sim::core::MyDatabase::instance().abortTxn(payload.inode, owner);
      releaseLock(payload.inode, owner);
      return;
    }
    if (sim::core::MyDatabase::instance().commitTxn(payload.inode, owner)) {
      const auto committed_opt =
          sim::core::MyDatabase::instance().getFile(payload.inode);
      const std::size_t committed_bytes =
          committed_opt.has_value() && committed_opt->size_bytes.has_value()
              ? *committed_opt->size_bytes
              : 0;
      const std::size_t stripe_count =
          committed_opt.has_value() ? committed_opt->stripes.size() : 0;
      if (payload.success) {
        SIM_LOG_INFO(name(),
                     "committed final layout inode=%s stripes=%zu bytes=%zu",
                     payload.inode.c_str(), stripe_count, committed_bytes);
      } else {
        SIM_LOG_INFO(name(),
                     "committed partial layout inode=%s stripes=%zu bytes=%zu",
                     payload.inode.c_str(), stripe_count, committed_bytes);
      }
    } else {
      SIM_LOG_INFO(name(),
                   "commit skipped for inode=%s owner=%s (no staged txn)",
                   payload.inode.c_str(), owner.c_str());
    }
  }
  releaseLock(payload.inode, owner);
}

void MdsActor::handleShutdown(const core::Message &msg) {
  SIM_LOG_INFO(name(), "received shutdown from %s", msg.src.c_str());
  sim::core::events::publish_annotation(name(), "Shutdown",
                                        "initiated by " + msg.src);
  stop();
}

void MdsActor::handleLayoutFailure(const core::Message &msg,
                                   const msg::LayoutFailure &failure) {
  SIM_LOG_WARN(name(),
               "received layout failure from %s inode=%s ost=%s detail=%s",
               msg.src.c_str(), failure.inode.c_str(), failure.ost_name.c_str(),
               failure.detail.c_str());
  const std::string owner = makeOwnerKey(msg.src, msg.id);
  const bool owner_has_staged =
      sim::core::MyDatabase::instance().hasStagedTxn(failure.inode, owner);
  const bool token_matches =
      failure.write_attempt_token == 0 ||
      sim::core::MyDatabase::instance().hasStagedTxn(
          failure.inode, owner, failure.write_attempt_token);
  if (owner_has_staged && !token_matches) {
    SIM_LOG_WARN(name(),
                 "ignoring stale layout failure inode=%s ost=%s token=%" PRIu64
                 " (token mismatch)",
                 failure.inode.c_str(), failure.ost_name.c_str(),
                 failure.write_attempt_token);
  } else if (owner_has_staged && !failure.ost_name.empty()) {
    sim::core::MyDatabase::instance().markTxnFailure(
        failure.inode, owner, failure.ost_name, failure.write_attempt_token);
  }
  if (!failure.completed_target_extents.empty() &&
      (failure.write_attempt_token == 0 || token_matches)) {
    dispatchReclaimForExtents(msg.id, failure.inode,
                              failure.completed_target_extents,
                              "normal-migrate-reclaim-target-on-failure");
  }
  if (!failure.ost_name.empty() && !owner_has_staged &&
      failure.write_attempt_token == 0)
    sim::core::MyDatabase::instance().markFailure(failure.inode,
                                                  failure.ost_name);
  // Layout failures are recorded and finalized by lock-release handling only.
  (void)msg;
}

void MdsActor::handleSwapLayout(const core::Message& msg,
                                const msg::ReqSwapLayout& payload) {
  auto reply = [&](bool success, const std::string& detail) {
    auto resp = std::make_unique<msg::RespSwapLayout>(
        success, payload.inode_orig, payload.inode_shadow, detail);
    core::Message response{msg.id, name(), msg.src, std::move(resp)};
    sendAsync(msg.src, response);
  };

  if (payload.inode_orig.empty() || payload.inode_shadow.empty()) {
    reply(false, "invalid-inode");
    return;
  }
  if (payload.inode_orig == payload.inode_shadow) {
    reply(false, "same-inode");
    return;
  }

  const std::string owner = makeOwnerKey(msg.src, msg.id);
  if (!sim::core::MyDatabase::instance().ownsExclusiveLock(payload.inode_orig,
                                                            owner) ||
      !sim::core::MyDatabase::instance().ownsExclusiveLock(payload.inode_shadow,
                                                           owner)) {
    reply(false, "lock-not-held");
    return;
  }

  const auto source_record =
      sim::core::MyDatabase::instance().getStagedOrCommitted(
          payload.inode_orig, owner);
  const auto shadow_record =
      sim::core::MyDatabase::instance().getStagedOrCommitted(
          payload.inode_shadow, owner);
  if (!source_record.has_value() || !shadow_record.has_value()) {
    reply(false, "missing-layout");
    return;
  }

  const msg::FileLayout source_layout =
      buildLayoutFromRecord(*source_record, payload.inode_orig);

  const bool swapped = sim::core::MyDatabase::instance().swapLayouts(
      payload.inode_orig, payload.inode_shadow, owner);
  if (!swapped) {
    reply(false, "swap-failed");
    return;
  }

  dispatchReclaimForLayout(msg.id, payload.inode_orig, source_layout,
                          "normal-migrate-reclaim-source");
  SIM_LOG_INFO(name(), "swapped layouts inode_orig=%s inode_shadow=%s owner=%s",
               payload.inode_orig.c_str(), payload.inode_shadow.c_str(),
               owner.c_str());
  reply(true, "ok");
}

void MdsActor::handleMigrateLayout(const core::Message &msg,
                                   const msg::ReqMigrateLayout &payload) {
  auto reply = [&](bool success, const std::string &detail,
                   std::size_t bytes_moved = 0) {
    auto resp = std::make_unique<msg::RespMigrateLayout>(
        success, payload.inode, payload.strategy, bytes_moved, detail);
    core::Message response{msg.id, name(), msg.src, std::move(resp)};
    sendAsync(msg.src, response);
  };

  if (payload.inode.empty()) {
    reply(false, "invalid-inode");
    return;
  }
  if (payload.strategy == msg::MigrationStrategy::Normal) {
    reply(false, "normal-strategy-use-client-copy-swap");
    return;
  }

  const std::string owner = makeOwnerKey(msg.src, msg.id);
  if (!sim::core::MyDatabase::instance().ownsExclusiveLock(payload.inode, owner)) {
    reply(false, "lock-not-held");
    return;
  }

  if (!startHerculesMigration(msg, payload, owner))
    return;
}

bool MdsActor::startHerculesMigration(const core::Message &msg,
                                      const msg::ReqMigrateLayout &payload,
                                      const std::string &owner) {
  auto reply = [&](bool success, const std::string &detail,
                   std::size_t bytes_moved = 0) {
    auto resp = std::make_unique<msg::RespMigrateLayout>(
        success, payload.inode, payload.strategy, bytes_moved, detail);
    core::Message response{msg.id, name(), msg.src, std::move(resp)};
    sendAsync(msg.src, response);
  };

  for (const auto &entry : active_hercules_migrations_) {
    if (entry.second != nullptr && entry.second->inode() == payload.inode) {
      reply(false, "migration-already-in-flight");
      return false;
    }
  }

  const auto source_opt =
      sim::core::MyDatabase::instance().getStagedOrCommitted(payload.inode, owner);
  if (!source_opt.has_value() || source_opt->stripes.empty()) {
    reply(false, "missing-source-layout");
    return false;
  }
  msg::FileLayout source_layout = buildLayoutFromRecord(*source_opt, payload.inode);
  const std::size_t total_bytes = sumLayoutBytes(source_layout);
  if (total_bytes == 0) {
    reply(true, "ok", 0);
    return true;
  }

  msg::FileLayout target_layout = generateLayoutForDesired(
      total_bytes, payload.preferred_oss_count, {});
  if (target_layout.stripes.empty() || sumLayoutBytes(target_layout) < total_bytes) {
    reply(false, "target-layout-insufficient");
    return false;
  }

  const std::uint64_t migration_id = ++migration_counter_;
  auto session = std::make_unique<HerculesMdsSession>(
      *this, migration_id, msg.id, msg.src, owner, payload.inode, payload.strategy,
      std::move(source_layout), std::move(target_layout));

  std::string detail;
  if (!session->initialize(detail)) {
    reply(false, detail.empty() ? "migration-init-failed" : detail);
    return false;
  }

  active_hercules_migrations_[migration_id] = std::move(session);
  active_hercules_migrations_[migration_id]->start();
  if (active_hercules_migrations_[migration_id]->isCompleted())
    active_hercules_migrations_.erase(migration_id);
  return true;
}

void MdsActor::handleServerMigratePlanResponse(
    const core::Message &msg, const msg::RespServerMigratePlan &payload) {
  auto it = active_hercules_migrations_.find(payload.migration_id);
  if (it == active_hercules_migrations_.end())
    return;
  if (it->second != nullptr)
    it->second->onPlanAck(msg, payload);
  if (it->second == nullptr || it->second->isCompleted())
    active_hercules_migrations_.erase(it);
}

} // namespace sim::fs::lustre_sim
