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
  SIM_LOG_DEBUG(name(), "received id=%" PRIu64 " from %s payload=%s", msg.id,
               msg.src.c_str(), payload_desc.c_str());

  if (auto *metadata_req = msg.as<msg::MetadataRequest>()) {
    handleMetadataRequest(msg, *metadata_req);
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

  SIM_LOG_DEBUG(name(), "updated OST table (%zu entries)", cached_table_.size());

  if (ost_table_state_.isReady()) {
    drainPendingMetadataRequests();
    drainPendingHerculesMigrations();
  }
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
  SIM_LOG_DEBUG(name(), "requested OST table from %s id=%" PRIu64,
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
  msg::FileLayout previous_layout{};
  const auto record_opt = sim::core::MyDatabase::instance().getFile(inode);
  const bool record_missing = !record_opt.has_value() || !record_opt->exists;
  if (!record_missing && !record_opt->stripes.empty()) {
    layout = buildLayoutFromRecord(*record_opt, inode);
  }

  const std::string owner = makeOwnerKey(dst, id);
  bool stage_new_layout = false;

  if (request_payload.regenerate_layout && request_payload.write_lock) {
    // Client-driven (normal) migration: keep the current committed layout as
    // `previous_layout` for the client to read from, generate a new same-size
    // layout to write to (prioritizing the requested layout), and stage it on
    // the SAME inode. Commit on the client's final release replaces the source;
    // abort on failure keeps the old layout. No shadow inode, no swap.
    previous_layout = layout;
    const std::size_t desired_total = sumLayoutBytes(previous_layout);
    if (desired_total == 0) {
      // Nothing to migrate; return an empty new layout and stage nothing.
      layout = msg::FileLayout{};
      SIM_LOG_INFO(name(),
                   "regenerate for inode=%s with empty source; no migration",
                   inode.c_str());
    } else {
      msg::FileLayout new_layout = generateLayoutForDesired(
          desired_total, request_payload.preferred_oss_count,
          request_payload.requested_layout);
      const std::size_t planned_total = sumLayoutBytes(new_layout);
      if (new_layout.stripes.empty() || planned_total != desired_total) {
        SIM_LOG_WARN(name(),
                     "regenerate produced invalid layout for inode=%s "
                     "planned=%zu desired=%zu; returning empty new layout",
                     inode.c_str(), planned_total, desired_total);
        layout = msg::FileLayout{};
      } else {
        layout = std::move(new_layout);
        stage_new_layout = true;
      }
    }
  } else if (request_payload.write_lock && request_payload.desired_bytes > 0) {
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
      stage_new_layout = !layout.stripes.empty();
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

  if (stage_new_layout && !layout.stripes.empty()) {
    std::vector<sim::core::StripeRecord> staged_stripes;
    staged_stripes.reserve(layout.stripes.size());
    for (const auto &stripe : layout.stripes) {
      staged_stripes.push_back(
          {stripe.ost_name, static_cast<std::size_t>(stripe.extent_bytes)});
    }
    sim::core::MyDatabase::instance().stageLayout(
        inode, owner, staged_stripes, request_payload.write_attempt_token);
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
  payload->previous_layout = std::move(previous_layout);
  core::Message response{id, name(), dst, std::move(payload)};
  sendAsync(dst, response);

  SIM_LOG_DEBUG(name(),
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
  if (queue_it != inode_waitqueues_.end()) {
    // Only iterate over requests that were already queued when this lock was
    // released. A request that still cannot acquire the lock re-queues itself
    // in processMetadataRequest(); reprocessing it in the same turn would
    // cause a zero-time busy loop and stall the simulation clock.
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

  // A Hercules request can arrive while a client still owns the inode lock
  // (for example, immediately after the client enqueues its final release).
  // Retry it after the release instead of returning a transient inode-busy
  // failure to the caller.
  drainPendingHerculesMigrations();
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
    if (!payload.final_result || !payload.success) {
      SIM_LOG_INFO(
          name(),
          "aborting staged txn inode=%s owner=%s final_result=%s success=%s",
          payload.inode.c_str(), owner.c_str(),
          payload.final_result ? "true" : "false",
          payload.success ? "true" : "false");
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
      SIM_LOG_INFO(name(),
                   "committed final layout inode=%s stripes=%zu bytes=%zu",
                   payload.inode.c_str(), stripe_count, committed_bytes);
    } else {
      SIM_LOG_INFO(name(),
                   "commit skipped for inode=%s owner=%s (no staged txn)",
                   payload.inode.c_str(), owner.c_str());
    }
  }
  // A client can time out after its metadata request has been queued but
  // before MDS has granted the lock and sent MetadataResponse. Reuse the
  // terminal release message to remove only that request, including the
  // attempt-token fence so an old release cannot cancel a newer attempt.
  const auto matches_request = [&](const MdsActorPendingMetadata &pending) {
    if (pending.id != msg.id || pending.client != msg.src ||
        pending.inode != payload.inode)
      return false;
    return payload.write_attempt_token == 0 ||
           pending.request.write_attempt_token == payload.write_attempt_token;
  };
  bool removed_queued_request = false;
  auto remove_matching = [&](auto &queue) {
    const auto before = queue.size();
    queue.erase(std::remove_if(queue.begin(), queue.end(), matches_request),
                queue.end());
    removed_queued_request |= before != queue.size();
  };
  remove_matching(pending_metadata_requests_);
  for (auto it = inode_waitqueues_.begin(); it != inode_waitqueues_.end();) {
    remove_matching(it->second);
    if (it->second.empty())
      it = inode_waitqueues_.erase(it);
    else
      ++it;
  }
  if (removed_queued_request) {
    SIM_LOG_INFO(name(),
                 "removed queued metadata request inode=%s owner=%s",
                 payload.inode.c_str(), owner.c_str());
  }

  releaseLock(payload.inode, owner);
}

void MdsActor::handleShutdown(const core::Message &msg) {
  SIM_LOG_INFO(name(), "received shutdown from %s", msg.src.c_str());
  sim::core::events::publish_annotation(name(), "Shutdown",
                                        "initiated by " + msg.src);
  stop();
}

void MdsActor::handleMigrateLayout(const core::Message &msg,
                                   const msg::ReqMigrateLayout &payload) {
  processMigrateLayout(msg.id, msg.src, payload);
}

void MdsActor::processMigrateLayout(std::uint64_t id, const std::string &client,
                                    const msg::ReqMigrateLayout &payload) {
  auto reply = [&](bool success, const std::string &detail,
                   std::size_t bytes_moved = 0) {
    auto resp = std::make_unique<msg::RespMigrateLayout>(
        success, payload.path, payload.strategy, bytes_moved, detail);
    core::Message response{id, name(), client, std::move(resp)};
    sendAsync(client, response);
  };

  if (payload.path.empty()) {
    reply(false, "invalid-path");
    return;
  }
  if (payload.strategy == msg::MigrationStrategy::Normal) {
    reply(false, "normal-strategy-use-metadata-regenerate");
    return;
  }
  // The MDS owns all layout work, which needs the OST table to resolve OSS
  // mailboxes and generate the target layout. If the table is not loaded yet,
  // queue the request and retry on OST-table arrival (same as metadata
  // requests) instead of failing on startup timing.
  if (!ost_table_state_.isReady()) {
    enqueueHerculesMigration({id, client, payload});
    return;
  }

  // Full separation: the MDS owns the lock and does all layout work. The inode
  // is derived from the path (identity in this simulator).
  const std::string inode = payload.path;
  if (!startHerculesMigration(id, client, payload, inode))
    return;
}

void MdsActor::enqueueHerculesMigration(MdsActorPendingMigration request) {
  const bool already_queued = std::ranges::any_of(
      pending_hercules_migrations_,
      [&](const MdsActorPendingMigration &queued) {
        return queued.id == request.id && queued.client == request.client &&
               queued.request.path == request.request.path;
      });
  if (already_queued) {
    SIM_LOG_DEBUG(name(),
                  "skip duplicate queued hercules migration id=%" PRIu64
                  " from %s",
                  request.id, request.client.c_str());
    return;
  }

  pending_hercules_migrations_.push_back(std::move(request));
  const auto &back = pending_hercules_migrations_.back();
  SIM_LOG_INFO(name(),
               "queued hercules migration id=%" PRIu64
               " from %s (waiting for OST table or inode lock)",
               back.id, back.client.c_str());
}

void MdsActor::drainPendingHerculesMigrations() {
  if (!ost_table_state_.isReady())
    return;
  auto pending = std::move(pending_hercules_migrations_);
  pending_hercules_migrations_.clear();
  for (auto &req : pending)
    processMigrateLayout(req.id, req.client, req.request);
}

bool MdsActor::startHerculesMigration(std::uint64_t id,
                                      const std::string &client,
                                      const msg::ReqMigrateLayout &payload,
                                      const std::string &inode) {
  auto reply = [&](bool success, const std::string &detail,
                   std::size_t bytes_moved = 0) {
    auto resp = std::make_unique<msg::RespMigrateLayout>(
        success, inode, payload.strategy, bytes_moved, detail);
    core::Message response{id, name(), client, std::move(resp)};
    sendAsync(client, response);
  };

  for (const auto &entry : active_hercules_migrations_) {
    if (entry.second != nullptr && !entry.second->isCompleted() &&
        entry.second->inode() == inode) {
      reply(false, "migration-already-in-flight");
      return false;
    }
  }

  // The MDS acquires and holds the exclusive lock for the whole migration under
  // its own owner key; it is released in HerculesMdsSession::complete().
  const std::uint64_t migration_id = ++migration_counter_;
  const std::string owner = makeOwnerKey(name(), migration_id);
  if (!sim::core::MyDatabase::instance().tryAcquireLock(
          inode, owner, sim::core::MyDatabase::LockMode::Exclusive)) {
    // The request is valid but another client or migration currently owns the
    // inode. Keep it pending and retry when that owner releases the lock.
    enqueueHerculesMigration({id, client, payload});
    return false;
  }

  const auto source_opt =
      sim::core::MyDatabase::instance().getStagedOrCommitted(inode, owner);
  if (!source_opt.has_value() || source_opt->stripes.empty()) {
    releaseLock(inode, owner);
    reply(false, "missing-source-layout");
    return false;
  }
  msg::FileLayout source_layout = buildLayoutFromRecord(*source_opt, inode);
  const std::size_t total_bytes = sumLayoutBytes(source_layout);
  if (total_bytes == 0) {
    releaseLock(inode, owner);
    reply(true, "ok", 0);
    return true;
  }

  // Generate the new layout based on the current one, prioritizing the
  // client-requested layout when provided.
  msg::FileLayout target_layout = generateLayoutForDesired(
      total_bytes, payload.preferred_oss_count, payload.requested_layout);
  if (target_layout.stripes.empty() || sumLayoutBytes(target_layout) != total_bytes) {
    releaseLock(inode, owner);
    reply(false, "target-layout-size-mismatch");
    return false;
  }

  auto session = std::make_unique<HerculesMdsSession>(
      *this, migration_id, id, client, owner, inode, payload.strategy,
      std::move(source_layout), std::move(target_layout));

  std::string detail;
  if (!session->initialize(detail)) {
    releaseLock(inode, owner);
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
  // onPlanAck may complete the session, release the inode lock and start a
  // queued migration, which inserts into the map and can rehash it. Look the
  // entry up again instead of reusing the old iterator.
  it = active_hercules_migrations_.find(payload.migration_id);
  if (it == active_hercules_migrations_.end())
    return;
  if (it->second == nullptr || it->second->isCompleted())
    active_hercules_migrations_.erase(it);
}

} // namespace sim::fs::lustre_sim
