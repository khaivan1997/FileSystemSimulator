#include "fs/lustre_sim/components/oss.hpp"
#include "fs/lustre_sim/components/hercules_migration.hpp"

#include "core/report/event_bus.hpp"
#include "core/simulation/logging.hpp"
#include "core/simulation/message.hpp"
#include "fs/lustre_sim/constants.hpp"
#include "fs/lustre_sim/messages/all.hpp"
#include "fs/lustre_sim/utils/utils.hpp"

#include <inttypes.h>
#include <simgrid/s4u.hpp>
#include <xbt/log.h>

#include <sstream>
#include <stdexcept>
#include <utility>

XBT_LOG_NEW_DEFAULT_CATEGORY(fs_oss, "Object storage server actor");

namespace sim::fs::lustre_sim {

OssActor::OssActor(std::string name, simgrid::s4u::Host *host,
                   std::vector<std::unique_ptr<sim::storage::OstBase>> disks,
                   OssParams params)
    : core::ActorBase(std::move(name), host), params_(std::move(params)) {
  if (host == nullptr)
    throw std::invalid_argument("OSS host must not be null");
  if (disks.empty())
    throw std::invalid_argument("at least one OST model must be provided");

  for (auto &disk : disks)
    mountOst(std::move(disk));

  next_status_update_time_ = simgrid::s4u::Engine::get_clock();
  initializeDownStates();
}

void OssActor::mountOst(std::unique_ptr<sim::storage::OstBase> disk) {
  if (!disk)
    throw std::invalid_argument("disk model must not be null");
  if (disk->host() != host())
    throw std::invalid_argument("OST host mismatch when mounting onto OSS " +
                                name());

  const std::string disk_name = disk->name();
  auto [it, inserted] = disks_.emplace(disk_name, std::move(disk));
  if (!inserted)
    throw std::invalid_argument("duplicate OST name: " + disk_name);
  ost_recovery_deadline_.erase(disk_name);
  SIM_LOG_INFO(name(), "mounted OST %s", disk_name.c_str());
}

void OssActor::run() {
  initializeMountedOsts();
  SIM_LOG_INFO(name(), "listening on host %s", host()->get_cname());

  auto comm = receiveAsync();
  sendStatusUpdate();
  while (isRunning()) {
    pollPendingIo();
    if (auto *msg = tryReceive(comm)) {
      handleRequest(*msg);
      delete msg;
    } else {
      const double now = simgrid::s4u::Engine::get_clock();
      if (!params_.mgs_mailbox.empty() &&
          params_.status_update_interval_seconds > 0.0 &&
          now >= next_status_update_time_) {
        sendStatusUpdate();
        next_status_update_time_ = now + params_.status_update_interval_seconds;
      }
      simgrid::s4u::this_actor::sleep_for(
          defaults::ACTOR_POLL_INTERVAL_SECONDS);
    }
    cleanupCompletedHerculesPlans();
    reapPendingSends();
  }
}

void OssActor::initializeMountedOsts() {
  for (auto& [ost_name, disk] : disks_) {
    (void)ost_name;
    if (auto* simple_ost = dynamic_cast<SimpleOst*>(disk.get());
        simple_ost != nullptr) {
      simple_ost->initializeFromDatabase();
    }
  }
}

sim::storage::OstBase* OssActor::resolveDisk(const std::string& ost_name) {
  if (!ost_name.empty()) {
    const auto it = disks_.find(ost_name);
    if (it != disks_.end())
      return it->second.get();
    return nullptr;
  }
  if (disks_.size() == 1)
    return disks_.begin()->second.get();
  return nullptr;
}

std::string OssActor::planKey(std::uint64_t migration_id,
                              const std::string& inode) const {
  return std::to_string(migration_id) + "#" + inode;
}

std::uint64_t OssActor::nextHerculesIoRequestId() {
  if (next_hercules_io_request_id_ == 0)
    ++next_hercules_io_request_id_;
  return next_hercules_io_request_id_++;
}

void OssActor::sendServerMigratePlanResponse(
    const std::string& mds_mailbox, bool success, const std::string& inode,
    std::uint64_t migration_id, std::size_t bytes_moved,
    const std::string& detail) {
  auto payload = std::make_unique<msg::RespServerMigratePlan>(
      success, inode, migration_id, bytes_moved, detail);
  core::Message response{0, name(), mds_mailbox, std::move(payload)};
  sendAsync(mds_mailbox, response);
}

bool OssActor::handleShutdownMessage(const core::Message& msg) {
  if (msg.as<msg::Shutdown>() == nullptr)
    return false;

  SIM_LOG_INFO(name(), "received shutdown from %s", msg.src.c_str());
  sim::core::events::publish_annotation(name(), "Shutdown",
                                        "initiated by " + msg.src);
  stop();
  return true;
}

bool OssActor::handleInodeReclaimRequest(const core::Message& msg) {
  const auto* reclaim_req = msg.as<msg::ReqReclaimInode>();
  if (reclaim_req == nullptr)
    return false;

  sim::storage::OstBase* disk = resolveDisk(reclaim_req->ost_name);
  if (disk == nullptr) {
    SIM_LOG_WARN(name(), "reclaim request for inode=%s ignored: unknown ost=%s",
                 reclaim_req->inode.c_str(), reclaim_req->ost_name.c_str());
    return true;
  }
  if (auto* simple_ost = dynamic_cast<SimpleOst*>(disk); simple_ost != nullptr) {
    const std::size_t reclaimed = simple_ost->releaseInodeExtent(reclaim_req->inode);
    SIM_LOG_INFO(name(),
                 "reclaim inode=%s ost=%s reclaimed=%zu reason=%s used=%zu/%zu",
                 reclaim_req->inode.c_str(), disk->name().c_str(), reclaimed,
                 reclaim_req->reason.c_str(), disk->used_bytes(),
                 disk->capacity_bytes());
  } else {
    SIM_LOG_WARN(name(),
                 "reclaim request for inode=%s ignored: unsupported OST model %s",
                 reclaim_req->inode.c_str(), disk->name().c_str());
  }
  return true;
}

bool OssActor::handleInodeExtentSetRequest(const core::Message& msg) {
  const auto* set_extent = msg.as<msg::ReqSetInodeExtent>();
  if (set_extent == nullptr)
    return false;

  auto send_set_extent_response = [&](bool success, const std::string& detail) {
    if (set_extent->reply_mailbox.empty())
      return;
    auto payload = std::make_unique<msg::RespSetInodeExtent>(
        success, set_extent->inode, set_extent->ost_name, set_extent->extent_bytes,
        detail, set_extent->migration_id);
    core::Message response{0, name(), set_extent->reply_mailbox,
                           std::move(payload)};
    sendAsync(set_extent->reply_mailbox, response);
  };

  sim::storage::OstBase* disk = resolveDisk(set_extent->ost_name);
  if (disk == nullptr) {
    SIM_LOG_WARN(name(), "set extent ignored inode=%s unknown ost=%s",
                 set_extent->inode.c_str(), set_extent->ost_name.c_str());
    send_set_extent_response(false, std::string(defaults::IO_STATUS_UNKNOWN_OST));
    return true;
  }
  if (auto* simple_ost = dynamic_cast<SimpleOst*>(disk); simple_ost != nullptr) {
    const bool ok =
        simple_ost->setInodeExtent(set_extent->inode, set_extent->extent_bytes);
    SIM_LOG_INFO(name(),
                 "set extent inode=%s ost=%s bytes=%zu reason=%s success=%s used=%zu/%zu",
                 set_extent->inode.c_str(), disk->name().c_str(),
                 set_extent->extent_bytes, set_extent->reason.c_str(),
                 ok ? "true" : "false", disk->used_bytes(),
                 disk->capacity_bytes());
    send_set_extent_response(ok, ok ? "ok" : std::string(defaults::IO_STATUS_CAPACITY_EXCEEDED));
  } else {
    SIM_LOG_WARN(name(), "set extent ignored inode=%s unsupported OST model %s",
                 set_extent->inode.c_str(), disk->name().c_str());
    send_set_extent_response(false, "unsupported-ost-model");
  }
  return true;
}

bool OssActor::handleServerMigrateResponse(const core::Message& msg) {
  for (auto it = active_hercules_target_plans_.begin();
       it != active_hercules_target_plans_.end();) {
    if (it->second.run(*this, msg)) {
      return true;
    }
    ++it;
  }
  return false;
}

bool OssActor::handleServerMigratePlanRequest(const core::Message& msg) {
  const auto* migrate_plan = msg.as<msg::ReqServerMigratePlan>();
  if (migrate_plan == nullptr)
    return false;
  const std::string plan_key = planKey(migrate_plan->migration_id, migrate_plan->inode);
  if (active_hercules_target_plans_.count(plan_key) != 0) {
    sendServerMigratePlanResponse(migrate_plan->mds_mailbox, false, migrate_plan->inode,
                                  migrate_plan->migration_id, 0,
                                  "plan-already-active");
    return true;
  }

  auto [it, inserted] =
      active_hercules_target_plans_.emplace(plan_key, HerculesTargetOssSession{});
  if (!inserted)
    return true;
  it->second.handlePlanRequest(*this, *migrate_plan);
  return true;
}

void OssActor::cleanupCompletedHerculesPlans() {
  for (auto it = active_hercules_target_plans_.begin();
       it != active_hercules_target_plans_.end();) {
    if (it->second.isCompleted()) {
      it = active_hercules_target_plans_.erase(it);
    } else {
      ++it;
    }
  }
}

bool OssActor::handleIoDataRequest(const core::Message& msg) {
  const auto* io_req = msg.as<msg::IoRequest>();
  if (io_req == nullptr)
    return false;

  sim::storage::OstBase* disk = resolveDisk(io_req->ost_name);
  if (disk == nullptr || ost_recovery_deadline_.count(disk->name()) != 0) {
    auto payload = std::make_unique<msg::RespIoDone>(
        false, io_req->inode, 0,
        disk == nullptr ? std::string(defaults::IO_STATUS_UNKNOWN_OST)
                        : std::string(defaults::IO_STATUS_OST_DOWN),
        disk ? disk->used_bytes() : 0, disk ? disk->capacity_bytes() : 0,
        io_req->stripe_index, io_req->write_attempt_token, 0.0);
    sim::core::Message response{msg.id, name(), msg.src, std::move(payload)};
    send(msg.src, response);
    SIM_LOG_WARN(name(), "could not service OST request ost=%s (down=%s)",
                 io_req->ost_name.c_str(), (disk == nullptr ? "unknown" : "true"));
    return true;
  }

  if (auto* simple_ost = dynamic_cast<SimpleOst*>(disk); simple_ost != nullptr) {
    auto started = simple_ost->startIo(msg, msg.src);
    if (started.immediate_response.has_value()) {
      auto response = std::move(*started.immediate_response);
      response.src = name();
      response.dst = msg.src;
      response.id = msg.id;
      send(msg.src, response);
      const auto response_desc =
          response.payload ? response.payload->debug_string() : std::string("<null>");
      SIM_LOG_INFO(name(), "-> %s id=%" PRIu64 " payload=%s", msg.src.c_str(),
                   response.id, response_desc.c_str());
    } else if (started.pending_io.has_value()) {
      pending_io_.emplace_back(msg.id, msg.src, simple_ost,
                               std::move(*started.pending_io));
    } else {
      auto payload = std::make_unique<msg::RespIoDone>(
          false, io_req->inode, 0,
          std::string(defaults::IO_STATUS_INTERNAL_STARTIO_EMPTY),
          simple_ost->used_bytes(), simple_ost->capacity_bytes(),
          io_req->stripe_index, io_req->write_attempt_token, 0.0);
      sim::core::Message response{msg.id, name(), msg.src, std::move(payload)};
      send(msg.src, response);
      SIM_LOG_ERROR(name(),
                    "startIo returned no immediate response and no pending I/O "
                    "for id=%" PRIu64 " inode=%s",
                    msg.id, io_req->inode.c_str());
    }
    return true;
  }

  auto response = disk->handle(msg);
  response.src = name();
  response.dst = msg.src;
  response.id = msg.id;
  send(msg.src, response);
  const auto response_desc =
      response.payload ? response.payload->debug_string() : std::string("<null>");
  SIM_LOG_INFO(name(), "-> %s id=%" PRIu64 " payload=%s", msg.src.c_str(),
               response.id, response_desc.c_str());
  // Simulation simplification: do not push write-feedback extents from OSS to
  // MDS. The write lifecycle is finalized only through client->MDS lock
  // release/reporting.
  return true;
}

void OssActor::handleRequest(const core::Message &msg) {
  const auto payload_desc =
      msg.payload ? msg.payload->debug_string() : std::string("<null>");
  SIM_LOG_INFO(name(), "received id=%" PRIu64 " from %s payload=%s", msg.id,
               msg.src.c_str(), payload_desc.c_str());

  if (handleShutdownMessage(msg) || handleInodeReclaimRequest(msg) ||
      handleInodeExtentSetRequest(msg) || handleServerMigratePlanRequest(msg) ||
      handleServerMigrateResponse(msg) ||
      handleIoDataRequest(msg))
    return;

  SIM_LOG_WARN(name(), "unexpected payload from %s: %s", msg.src.c_str(),
               payload_desc.c_str());
}

void OssActor::pollPendingIo() {
  if (pending_io_.empty())
    return;

  for (std::size_t i = 0; i < pending_io_.size();) {
    auto& pending = pending_io_[i];
    bool is_complete = false;
    bool success = false;
    std::string detail;
    try {
      if (pending.prepared.activity == nullptr) {
        is_complete = true;
        success = false;
        detail = std::string(defaults::IO_STATUS_MISSING_ACTIVITY);
      } else {
        is_complete = pending.prepared.activity->test();
        if (!is_complete) {
          ++i;
          continue;
        }
        const auto state = pending.prepared.activity->get_state();
        success = (state == simgrid::s4u::Activity::State::FINISHED);
        if (!success) {
          detail = state == simgrid::s4u::Activity::State::FAILED
                       ? std::string(defaults::IO_STATUS_FAILED)
                       : state == simgrid::s4u::Activity::State::CANCELED
                             ? std::string(defaults::IO_STATUS_CANCELED)
                             : std::string(defaults::IO_STATUS_NOT_FINISHED);
        }
      }
    } catch (const std::exception& e) {
      is_complete = true;
      success = false;
      detail = std::string("io-activity-exception: ") + e.what();
    }
    if (!is_complete) {
      ++i;
      continue;
    }

    const double duration = simgrid::s4u::Engine::get_clock() -
                            pending.prepared.start_time_seconds;
    auto response = pending.ost->finishIo(std::move(pending.prepared), duration,
                                          success, std::move(detail));
    response.src = name();
    response.dst = pending.reply_mailbox;
    response.id = pending.request_id;
    send(response.dst, response);
    const auto response_desc = response.payload ? response.payload->debug_string()
                                                : std::string("<null>");
    SIM_LOG_INFO(name(), "-> %s id=%" PRIu64 " payload=%s",
                 response.dst.c_str(), response.id, response_desc.c_str());

    if (i + 1 < pending_io_.size())
      pending_io_[i] = std::move(pending_io_.back());
    pending_io_.pop_back();
  }
}

void OssActor::sendStatusUpdate() {
  if (params_.mgs_mailbox.empty())
    return;

  const double now = simgrid::s4u::Engine::get_clock();
  updateDownStates();
  std::vector<msg::OstEntry> entries;
  entries.reserve(disks_.size());
  for (const auto &[ost_name, disk] : disks_) {
    const bool is_down = ost_recovery_deadline_.count(ost_name) != 0;
    entries.push_back(msg::OstEntry{
        ost_name, is_down ? 0 : disk->used_bytes(), disk->capacity_bytes(), now,
        name(), !is_down, is_down ? ost_recovery_deadline_[ost_name] : 0.0});
    SIM_LOG_DEBUG(name(), "prepared status for %s used=%s online=%s",
                  ost_name.c_str(),
                  utils::used_over_capacity_string(disk->used_bytes(),
                                                   disk->capacity_bytes())
                      .c_str(),
                  is_down ? "false" : "true");
  }

  const std::size_t entry_count = entries.size();
  auto payload = std::make_unique<msg::OssStatusUpdate>(
      name(), std::string(host()->get_cname()), now, std::move(entries));
  core::Message update{0, name(), params_.mgs_mailbox, std::move(payload)};
  sendAsync(params_.mgs_mailbox, update);
  SIM_LOG_DEBUG(name(), "reported status batch to %s (%zu entries)",
                params_.mgs_mailbox.c_str(), entry_count);
}

void OssActor::markOstDown(const std::string &ost_name, double recovery_delay) {
  const double deadline = simgrid::s4u::Engine::get_clock() + recovery_delay;
  ost_recovery_deadline_[ost_name] = deadline;
  SIM_LOG_WARN(name(), "marked %s down (recovers at %.2f)", ost_name.c_str(),
               deadline);
}

void OssActor::updateDownStates() {
  const double now = simgrid::s4u::Engine::get_clock();
  for (auto it = ost_recovery_deadline_.begin();
       it != ost_recovery_deadline_.end();) {
    if (now >= it->second) {
      SIM_LOG_INFO(name(), "recovered %s", it->first.c_str());
      it = ost_recovery_deadline_.erase(it);
    } else {
      ++it;
    }
  }
}

void OssActor::initializeDownStates() {
  const char *prop = host()->get_property("ost_downs");
  if (!prop)
    return;
  std::string value(prop);
  std::istringstream iss(value);
  std::string token;
  while (std::getline(iss, token, ',')) {
    auto pos = token.find('=');
    if (pos == std::string::npos)
      continue;
    std::string ost_name = token.substr(0, pos);
    double delay = std::stod(token.substr(pos + 1));
    if (disks_.count(ost_name) != 0)
      markOstDown(ost_name, delay);
  }
}

} // namespace sim::fs::lustre_sim
