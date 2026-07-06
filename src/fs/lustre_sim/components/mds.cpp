#include "fs/lustre_sim/components/mds.hpp"

#include "core/my_database.hpp"
#include "core/report/event_bus.hpp"
#include "core/simulation/logging.hpp"
#include "core/simulation/message.hpp"
#include "fs/lustre_sim/utils/utils.hpp"

#include <inttypes.h>
#include <simgrid/s4u.hpp>
#include <xbt/log.h>

#include <algorithm>
#include <cstddef>

XBT_LOG_NEW_DEFAULT_CATEGORY(fs_mds, "Metadata server actor");

namespace sim::fs::lustre_sim {
namespace {

std::string makeOwnerKey(const std::string &src, std::uint64_t session_id) {
  return src + "#" + std::to_string(session_id);
}

} // namespace

MdsActor::MdsActor(std::string name, simgrid::s4u::Host *host, MdsParams params)
    : core::ActorBase(std::move(name), host), params_(std::move(params)) {
  const bool standalone = params_.mgs_mailbox.empty();
  table_ready_ = standalone;
  request_needed_ = !table_ready_;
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
  if (!table_ready_) {
    enqueueMetadataRequest(std::move(pending));
    request_needed_ = true;
    SIM_LOG_INFO(name(),
                 "postponed metadata request id=%" PRIu64
                 " from %s (table not ready, queued)",
                 msg.id, msg.src.c_str());
    return;
  }
  processMetadataRequest(std::move(pending));
}

void MdsActor::handleOstTableResponse(
    const core::Message &msg, const msg::OstTableResponse &response_payload) {
  const bool matches_pending_request =
      (pending_request_id_ != 0 && msg.id == pending_request_id_);
  cached_table_ = response_payload.entries;
  const bool snapshot_empty = cached_table_.empty();
  table_ready_ = !snapshot_empty;
  request_needed_ = !table_ready_;
  last_refresh_timestamp_ = simgrid::s4u::Engine::get_clock();
  if (matches_pending_request) {
    refresh_in_flight_ = false;
    pending_request_id_ = 0;
  }

  SIM_LOG_INFO(name(), "updated OST table (%zu entries)", cached_table_.size());

  const bool can_resume_metadata = table_ready_;
  if (can_resume_metadata) {
    metadata_paused_ = false;
    drainPendingMetadataRequests();
  } else {
    metadata_paused_ = true;
    request_needed_ = true;
  }
}

void MdsActor::handleRevokeRequest(const core::Message &msg,
                                   const msg::ReqRevokeMetadata &payload) {
  SIM_LOG_INFO(name(),
               "received revoke request from %s id=%" PRIu64 " reason=%s",
               msg.src.c_str(), msg.id, payload.reason.c_str());

  const std::string owner = makeOwnerKey(msg.src, msg.id);
  if (!payload.inode.empty() && payload.write_attempt_token != 0) {
    auto txn_it = pending_write_layouts_.find(payload.inode);
    if (txn_it != pending_write_layouts_.end() && txn_it->second.owner == owner &&
        payload.write_attempt_token != txn_it->second.write_attempt_token) {
      SIM_LOG_WARN(name(),
                   "ignoring stale revoke inode=%s owner=%s token=%" PRIu64
                   " expected=%" PRIu64,
                   payload.inode.c_str(), owner.c_str(),
                   payload.write_attempt_token, txn_it->second.write_attempt_token);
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

  if (!payload.inode.empty()) {
    auto txn_it = pending_write_layouts_.find(payload.inode);
    if (txn_it != pending_write_layouts_.end() && txn_it->second.owner == owner) {
      pending_write_layouts_.erase(txn_it);
      SIM_LOG_INFO(name(), "revocation dropped pending layout inode=%s owner=%s",
                   payload.inode.c_str(), owner.c_str());
    }
  }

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
  if (refresh_in_flight_)
    return;

  const std::uint64_t message_id = ++request_counter_;
  pending_request_id_ = message_id;
  auto payload = std::make_unique<msg::OstTableRequest>();
  core::Message request{message_id, name(), params_.mgs_mailbox,
                        std::move(payload)};
  sendAsync(params_.mgs_mailbox, request);
  refresh_in_flight_ = true;
  request_needed_ = false;
  SIM_LOG_INFO(name(), "requested OST table from %s id=%" PRIu64,
               params_.mgs_mailbox.c_str(), request.id);
}

void MdsActor::respondToMetadataRequest(
    std::uint64_t id, const std::string &dst,
    const msg::MetadataRequest &request_payload) {
  respondToMetadataRequest(id, dst, request_payload,
                           deriveInode(request_payload));
}

void MdsActor::ensureOstTableRequest() {
  if (!request_needed_)
    return;
  if (params_.mgs_mailbox.empty())
    return;
  if (refresh_in_flight_)
    return;
  requestOstTable();
}

void MdsActor::respondToMetadataRequest(
    std::uint64_t id, const std::string &dst,
    const msg::MetadataRequest &request_payload, const std::string &inode) {
  msg::FileLayout layout{};
  auto sum_layout_bytes = [](const msg::FileLayout &value) {
    std::size_t total = 0;
    for (const auto &stripe : value.stripes)
      total += stripe.extent_bytes;
    return total;
  };
  auto normalize_layout_offsets = [](msg::FileLayout &value) {
    std::size_t offset = 0;
    for (std::size_t i = 0; i < value.stripes.size(); ++i) {
      value.stripes[i].index = static_cast<int>(i);
      value.stripes[i].start_offset = offset;
      offset += value.stripes[i].extent_bytes;
    }
  };
  auto build_layout_from_record = [&](const sim::core::FileRecord &record) {
    msg::FileLayout from_record{};
    std::size_t offset = 0;
    for (const auto &stripe_record : record.stripes) {
      std::string oss_mailbox;
      if (const auto resolved =
              utils::resolve_oss_for_ost(cached_table_, stripe_record.ost_name);
          resolved.has_value()) {
        oss_mailbox = *resolved;
      } else {
        SIM_LOG_WARN(name(),
                     "inode=%s stripe OST %s not present in cached table; "
                     "returning MDT stripe with unresolved mailbox",
                     inode.c_str(), stripe_record.ost_name.c_str());
      }
      msg::FileLayout::Stripe stripe{
          static_cast<int>(from_record.stripes.size()), offset,
          stripe_record.stripe_size_bytes, stripe_record.ost_name, oss_mailbox};
      from_record.stripes.push_back(std::move(stripe));
      offset += stripe_record.stripe_size_bytes;
    }
    return from_record;
  };
  auto truncate_layout_to = [&](msg::FileLayout &value, std::size_t target_bytes) {
    std::size_t consumed = 0;
    for (auto &stripe : value.stripes) {
      if (consumed >= target_bytes) {
        stripe.extent_bytes = 0;
        continue;
      }
      const std::size_t keep =
          std::min<std::size_t>(stripe.extent_bytes, target_bytes - consumed);
      stripe.extent_bytes = keep;
      consumed += keep;
    }
    normalize_layout_offsets(value);
  };
  auto generate_layout_for_desired = [&](std::size_t desired_total,
                                         std::size_t preferred_oss_count) {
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
            oss_totals.begin(), oss_totals.end(),
            [&](const auto &entry) {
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

    // Distribute desired bytes across all eligible OSTs while honoring
    // individual free capacity. This avoids non-converging retries when a few
    // OSTs are nearly full.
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
  };
  const auto record_opt = sim::core::MyDatabase::instance().getFile(inode);
  const bool record_missing = !record_opt.has_value() ||
                              (record_opt.has_value() && !record_opt->exists);
  if (!record_missing && !record_opt->stripes.empty()) {
    layout = build_layout_from_record(*record_opt);
  }

  if (request_payload.write_lock && request_payload.desired_bytes > 0) {
    const std::size_t desired_total = request_payload.desired_bytes;
    if (!layout.stripes.empty()) {
      const std::size_t current_total = sum_layout_bytes(layout);
      if (desired_total < current_total) {
        // Lustre-like truncate: keep inode/layout mapping and shrink tail.
        truncate_layout_to(layout, desired_total);
      } else if (desired_total > current_total ||
                 request_payload.preferred_oss_count > 0) {
        // For growth in this simulator, re-plan a full writable layout to match
        // requested bytes. This avoids stale undersized layouts from MDT reuse.
        layout = generate_layout_for_desired(desired_total,
                                             request_payload.preferred_oss_count);
      }
    } else {
      layout = generate_layout_for_desired(desired_total,
                                           request_payload.preferred_oss_count);
    }

    const std::size_t planned_total = sum_layout_bytes(layout);
    if (layout.stripes.empty() || planned_total < desired_total) {
      if (layout.stripes.empty()) {
        SIM_LOG_WARN(name(),
                     "no writable stripe placement for path=%s (desired=%zu)",
                     request_payload.path.c_str(), desired_total);
      } else {
        SIM_LOG_WARN(name(),
                     "incomplete stripe placement for path=%s planned=%zu desired=%zu",
                     request_payload.path.c_str(), planned_total, desired_total);
      }
      // No dynamic scale-up/retry path: return current (possibly partial/empty)
      // layout and let client finish with immediate partial/failure semantics.
    }
  } else if (layout.stripes.empty()) {
    if (!request_payload.write_lock) {
      SIM_LOG_INFO(name(), "read metadata for %s (inode=%s) with no record",
                   request_payload.path.c_str(), inode.c_str());
    } else {
      if (request_payload.desired_bytes == 0) {
        SIM_LOG_WARN(
            name(),
            "skipping metadata response for %s: desired_bytes not specified",
            request_payload.path.c_str());
        releaseLock(inode, makeOwnerKey(dst, id));
        return;
      }
      SIM_LOG_WARN(name(),
                   "write metadata for %s produced empty layout (desired=%zu)",
                   request_payload.path.c_str(), request_payload.desired_bytes);
    }
  }

  if (request_payload.write_lock && request_payload.desired_bytes > 0 &&
      !layout.stripes.empty()) {
    PendingWriteLayout txn{};
    txn.owner = makeOwnerKey(dst, id);
    txn.desired_bytes = request_payload.desired_bytes;
    txn.write_attempt_token = request_payload.write_attempt_token;
    txn.proposed.reserve(layout.stripes.size());
    for (const auto &stripe : layout.stripes) {
      txn.proposed.push_back(
          {stripe.ost_name, static_cast<std::size_t>(stripe.extent_bytes)});
    }
    pending_write_layouts_[inode] = std::move(txn);
    SIM_LOG_INFO(name(),
                 "staged pending layout inode=%s owner=%s stripes=%zu desired=%zu preferred_oss_count=%zu write_attempt_token=%" PRIu64,
                 inode.c_str(), dst.c_str(), layout.stripes.size(),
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

  if (!refresh_in_flight_ && params_.refresh_interval_seconds > 0.0) {
    const double now = simgrid::s4u::Engine::get_clock();
    if (now - last_refresh_timestamp_ >= params_.refresh_interval_seconds / 2.0)
      requestOstTable();
  }
}

void MdsActor::enqueueMetadataRequest(MdsActorPendingMetadata request) {
  const bool already_queued = std::any_of(
      pending_metadata_requests_.begin(), pending_metadata_requests_.end(),
      [&](const MdsActorPendingMetadata &queued) {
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
  if (metadata_paused_) {
    enqueueMetadataRequest(std::move(request));
    return;
  }

  const std::string inode = request.inode;
  const std::string owner = makeOwnerKey(request.client, request.id);
  auto &lock = lock_states_[inode];
  const bool wants_write = request.request.write_lock;
  const bool conflict =
      (wants_write &&
       (lock.exclusive ||
        (lock.shared_count > 0 &&
         (lock.shared_owners.count(owner) == 0 ||
          lock.shared_owners.size() > 1)))) ||
      (!wants_write && lock.exclusive && lock.exclusive_owner != owner);
  if (conflict) {
    auto &queue = inode_waitqueues_[inode];
    queue.push_back(std::move(request));
    const auto &back = queue.back();
    SIM_LOG_INFO(name(),
                 "queued metadata request id=%" PRIu64 " for inode=%s (locked)",
                 back.id, inode.c_str());
    return;
  }

  if (wants_write) {
    lock.exclusive = true;
    lock.exclusive_owner = owner;
    lock.shared_count = 0;
    lock.shared_owners.clear();
  } else {
    ++lock.shared_count;
    ++lock.shared_owners[owner];
  }
  respondToMetadataRequest(request.id, request.client, request.request, inode);
}

void MdsActor::drainPendingMetadataRequests() {
  if (metadata_paused_)
    return;
  auto pending = std::move(pending_metadata_requests_);
  pending_metadata_requests_.clear();
  for (auto &req : pending)
    processMetadataRequest(std::move(req));
}

std::string MdsActor::deriveInode(const msg::MetadataRequest &request) const {
  return request.path + ":inode";
}

void MdsActor::releaseLock(const std::string &inode, const std::string &owner) {
  auto it = lock_states_.find(inode);
  if (it == lock_states_.end())
    return;

  auto &lock = it->second;
  if (lock.exclusive && lock.exclusive_owner == owner) {
    lock.exclusive = false;
    lock.exclusive_owner.clear();
  } else if (!lock.exclusive) {
    auto owner_it = lock.shared_owners.find(owner);
    if (owner_it != lock.shared_owners.end()) {
      if (owner_it->second > 0)
        --owner_it->second;
      if (owner_it->second == 0)
        lock.shared_owners.erase(owner_it);
      if (lock.shared_count > 0)
        --lock.shared_count;
    }
  }

  if (!lock.exclusive && lock.shared_count == 0)
    lock_states_.erase(it);

  auto queue_it = inode_waitqueues_.find(inode);
  if (queue_it == inode_waitqueues_.end())
    return;

  while (!queue_it->second.empty()) {
    auto next = std::move(queue_it->second.front());
    queue_it->second.pop_front();
    processMetadataRequest(std::move(next));
    if (metadata_paused_)
      break;
  }

  if (queue_it->second.empty())
    inode_waitqueues_.erase(queue_it);

}

void MdsActor::handleLockRelease(const core::Message &msg,
                                 const msg::ReqReleaseLock &payload) {
  SIM_LOG_INFO(
      name(), "received lock release for inode=%s from %s reason=%s success=%s",
      payload.inode.c_str(), msg.src.c_str(), payload.reason.c_str(),
      payload.success ? "true" : "false");
  const std::string owner = makeOwnerKey(msg.src, msg.id);
  if (auto txn_it = pending_write_layouts_.find(payload.inode);
      txn_it != pending_write_layouts_.end() && txn_it->second.owner == owner) {
    if (payload.write_attempt_token != 0 &&
        payload.write_attempt_token != txn_it->second.write_attempt_token) {
      SIM_LOG_WARN(
          name(),
          "ignoring stale lock release inode=%s owner=%s token=%" PRIu64
          " expected=%" PRIu64,
          payload.inode.c_str(), owner.c_str(), payload.write_attempt_token,
          txn_it->second.write_attempt_token);
      return;
    }
    if (!payload.final_result) {
      SIM_LOG_INFO(
          name(),
          "received non-final release inode=%s owner=%s; dropping pending txn",
          payload.inode.c_str(), owner.c_str());
      pending_write_layouts_.erase(txn_it);
      releaseLock(payload.inode, owner);
      return;
    }
    const auto &txn = txn_it->second;
    sim::core::FileRecord record{};
    record.exists = true;
    record.stripes.reserve(txn.proposed.size());
    std::size_t committed_bytes = 0;
    for (const auto &stripe : txn.proposed) {
      std::size_t bytes = stripe.stripe_size_bytes;
      if (!payload.success && txn.failed_osts.find(stripe.ost_name) != txn.failed_osts.end())
        bytes = 0;
      record.stripes.push_back({stripe.ost_name, bytes});
      committed_bytes += bytes;
    }
    // Persist the realized size from the committed/staged stripe extents.
    // This prevents metadata from claiming bytes that were never laid out.
    record.size_bytes = committed_bytes;
    sim::core::MyDatabase::instance().upsertFile(payload.inode, record);
    if (payload.success) {
      SIM_LOG_INFO(name(),
                   "committed final layout inode=%s stripes=%zu bytes=%zu",
                   payload.inode.c_str(), record.stripes.size(),
                   committed_bytes);
    } else {
      SIM_LOG_INFO(
          name(),
          "committed partial layout inode=%s stripes=%zu bytes=%zu failed_osts=%zu",
          payload.inode.c_str(), record.stripes.size(), committed_bytes,
          txn.failed_osts.size());
    }
    pending_write_layouts_.erase(txn_it);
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
  auto txn_it = pending_write_layouts_.find(failure.inode);
  const bool has_pending_txn = txn_it != pending_write_layouts_.end();
  const bool owner_matches = has_pending_txn && txn_it->second.owner == owner;
  const bool token_matches =
      !has_pending_txn || failure.write_attempt_token == 0 ||
      failure.write_attempt_token == txn_it->second.write_attempt_token;
  const bool accepted_for_active_txn = owner_matches && token_matches;
  if (accepted_for_active_txn && !failure.ost_name.empty()) {
    txn_it->second.failed_osts.insert(failure.ost_name);
  } else if (owner_matches &&
             failure.write_attempt_token != 0 &&
             failure.write_attempt_token != txn_it->second.write_attempt_token) {
    SIM_LOG_WARN(name(),
                 "ignoring stale layout failure inode=%s ost=%s token=%" PRIu64
                 " expected=%" PRIu64,
                 failure.inode.c_str(), failure.ost_name.c_str(),
                 failure.write_attempt_token, txn_it->second.write_attempt_token);
  } else if (has_pending_txn && !owner_matches) {
    SIM_LOG_WARN(name(),
                 "ignoring foreign layout failure inode=%s from %s (owner=%s)",
                 failure.inode.c_str(), owner.c_str(),
                 txn_it->second.owner.c_str());
  }
  if (!failure.ost_name.empty() && !has_pending_txn &&
      failure.write_attempt_token == 0)
    sim::core::MyDatabase::instance().markFailure(failure.inode,
                                                  failure.ost_name);
  // Dynamic scale-up and retry are disabled. Layout failures are recorded and
  // finalized by lock-release handling only.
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
  auto owns_exclusive_lock = [&](const std::string& inode) {
    const auto lock_it = lock_states_.find(inode);
    return lock_it != lock_states_.end() && lock_it->second.exclusive &&
           lock_it->second.exclusive_owner == owner;
  };
  if (!owns_exclusive_lock(payload.inode_orig) ||
      !owns_exclusive_lock(payload.inode_shadow)) {
    reply(false, "lock-not-held");
    return;
  }

  auto materialize_pending_layout_if_needed = [&](const std::string& inode) {
    const auto record_opt = sim::core::MyDatabase::instance().getFile(inode);
    if (record_opt.has_value() && record_opt->exists)
      return true;

    auto txn_it = pending_write_layouts_.find(inode);
    if (txn_it == pending_write_layouts_.end() || txn_it->second.owner != owner)
      return false;

    sim::core::FileRecord record{};
    record.exists = true;
    record.stripes.reserve(txn_it->second.proposed.size());
    std::size_t total_bytes = 0;
    for (const auto& stripe : txn_it->second.proposed) {
      std::size_t bytes = stripe.stripe_size_bytes;
      if (txn_it->second.failed_osts.count(stripe.ost_name) != 0)
        bytes = 0;
      record.stripes.push_back({stripe.ost_name, bytes});
      total_bytes += bytes;
    }
    record.size_bytes = total_bytes;
    sim::core::MyDatabase::instance().upsertFile(inode, record);
    pending_write_layouts_.erase(txn_it);
    return true;
  };

  if (!materialize_pending_layout_if_needed(payload.inode_orig) ||
      !materialize_pending_layout_if_needed(payload.inode_shadow)) {
    reply(false, "missing-layout");
    return;
  }

  const bool swapped = sim::core::MyDatabase::instance().swapLayouts(
      payload.inode_orig, payload.inode_shadow);
  if (!swapped) {
    reply(false, "swap-failed");
    return;
  }

  SIM_LOG_INFO(name(), "swapped layouts inode_orig=%s inode_shadow=%s owner=%s",
               payload.inode_orig.c_str(), payload.inode_shadow.c_str(),
               owner.c_str());
  reply(true, "ok");
}

} // namespace sim::fs::lustre_sim
