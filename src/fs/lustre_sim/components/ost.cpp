#include "fs/lustre_sim/components/ost.hpp"

#include "core/my_database.hpp"
#include "core/simulation/logging.hpp"
#include "fs/lustre_sim/constants.hpp"
#include "fs/lustre_sim/messages/all.hpp"

#include <simgrid/s4u/Disk.hpp>
#include <simgrid/s4u.hpp>

#include <algorithm>
#include <exception>
#include <stdexcept>

XBT_LOG_NEW_DEFAULT_CATEGORY(fs_ost, "OST device");

namespace sim::fs::lustre_sim {

SimpleOst::SimpleOst(std::string name,
                     simgrid::s4u::Host* host,
                     std::size_t capacity_bytes,
                     double write_bandwidth_bytes_per_sec,
                     double read_bandwidth_bytes_per_sec)
    : sim::storage::OstBase(std::move(name),
                            capacity_bytes,
                            host,
                            read_bandwidth_bytes_per_sec,
                            write_bandwidth_bytes_per_sec)
{
}

void SimpleOst::initializeFromDatabase()
{
  local_extents_.clear();

  sim::core::MyDatabase::instance().forEachRecord(
      [&](const std::string& inode, const sim::core::FileRecord& record) {
        for (const auto& stripe : record.stripes) {
          if (stripe.ost_name != name())
            continue;
          auto [it, inserted] =
              local_extents_.emplace(inode, stripe.stripe_size_bytes);
          if (!inserted && stripe.stripe_size_bytes > it->second)
            it->second = stripe.stripe_size_bytes;
        }
      });

  std::size_t used = 0;
  for (const auto& [inode, extent] : local_extents_) {
    (void)inode;
    used += extent;
  }
  set_used_bytes(used);
}

core::Message SimpleOst::handle(const core::Message& request)
{
  auto started = startIo(request, request.src);
  if (started.immediate_response.has_value())
    return std::move(*started.immediate_response);

  auto prepared = std::move(*started.pending_io);
  prepared.activity->wait();
  const double duration =
      simgrid::s4u::Engine::get_clock() - prepared.start_time_seconds;
  auto response = finishIo(std::move(prepared), duration);
  response.id = request.id;
  response.src = name();
  response.dst = request.src;
  return response;
}

SimpleOst::IoStartResult SimpleOst::startIo(const core::Message& request,
                                            const std::string& owner)
{
  IoStartResult result;
  const auto* io_req = request.as<msg::IoRequest>();
  if (io_req == nullptr) {
    auto payload = std::make_unique<msg::RespIoDone>(
        false, "", 0, std::string(defaults::IO_STATUS_UNSUPPORTED_REQUEST),
        used_bytes(), capacity_bytes(), 0,
        0);
    result.immediate_response =
        core::Message{request.id, name(), request.src, std::move(payload)};
    return result;
  }

  PreparedIo prepared(*io_req);
  prepared.owner = owner;
  prepared.effective_size_bytes = io_req->size;
  prepared.start_time_seconds = simgrid::s4u::Engine::get_clock();

  if (io_req->op == msg::IoRequest::Operation::Write) {
    if (!acquireLock(io_req->inode, owner)) {
      auto payload = std::make_unique<msg::RespIoDone>(
          false, io_req->inode, 0, std::string(defaults::IO_STATUS_LOCK_BUSY),
          used_bytes(), capacity_bytes(),
          io_req->stripe_index, io_req->write_attempt_token, 0.0);
      result.immediate_response =
          core::Message{request.id, name(), request.src, std::move(payload)};
      return result;
    }
    prepared.lock_acquired = true;
    if (!applyWrite(*io_req, prepared.effective_size_bytes,
                    &prepared.write_reservation)) {
      releaseLock(io_req->inode, owner);
      auto payload = std::make_unique<msg::RespIoDone>(
          false, io_req->inode, 0,
          std::string(defaults::IO_STATUS_CAPACITY_EXCEEDED), used_bytes(),
          capacity_bytes(), io_req->stripe_index, io_req->write_attempt_token,
          0.0);
      result.immediate_response =
          core::Message{request.id, name(), request.src, std::move(payload)};
      return result;
    }
    prepared.write_accounting_applied = true;
  }

  try {
    if (io_req->op == msg::IoRequest::Operation::Write)
      prepared.activity = disk()->write_async(prepared.effective_size_bytes);
    else
      prepared.activity = disk()->read_async(prepared.effective_size_bytes);
    if (prepared.activity == nullptr)
      throw std::runtime_error("null-io-activity");
  } catch (const std::exception& e) {
    if (prepared.write_accounting_applied)
      rollbackWrite(prepared.request, prepared.write_reservation);
    if (prepared.lock_acquired)
      releaseLock(prepared.request.inode, owner);
    auto payload = std::make_unique<msg::RespIoDone>(
        false, io_req->inode, 0, std::string("io-start-failed: ") + e.what(),
        used_bytes(), capacity_bytes(), io_req->stripe_index,
        io_req->write_attempt_token, 0.0);
    result.immediate_response =
        core::Message{request.id, name(), request.src, std::move(payload)};
    return result;
  }

  result.pending_io = std::move(prepared);
  return result;
}

core::Message SimpleOst::finishIo(PreparedIo&& prepared, double duration_seconds,
                                  bool success, std::string detail)
{
  if (!success && prepared.write_accounting_applied)
    rollbackWrite(prepared.request, prepared.write_reservation);

  if (prepared.lock_acquired)
    releaseLock(prepared.request.inode, prepared.owner);

  std::size_t bytes = 0;
  if (success)
    bytes = prepared.effective_size_bytes;

  if (detail.empty()) {
    if (!success) {
      detail = std::string(defaults::IO_STATUS_FAILED);
    } else if (prepared.request.op == msg::IoRequest::Operation::Read) {
      detail = std::string(defaults::IO_STATUS_READ);
    } else {
      detail = std::string(defaults::IO_STATUS_COMPLETE);
    }
  }

  SIM_LOG_INFO(name(),
               "transfer inode=%s op=%s size=%zu stripe=%zu time=%.6f",
               prepared.request.inode.c_str(),
               prepared.request.op == msg::IoRequest::Operation::Write ? "write"
                                                                        : "read",
               prepared.effective_size_bytes, prepared.request.stripe_index,
               duration_seconds);

  auto payload = std::make_unique<msg::RespIoDone>(
      success, prepared.request.inode, bytes, std::move(detail), used_bytes(),
      capacity_bytes(), prepared.request.stripe_index,
      prepared.request.write_attempt_token, duration_seconds);
  return {0, name(), "", std::move(payload)};
}

std::size_t SimpleOst::releaseInodeExtent(const std::string& inode)
{
  const auto it = local_extents_.find(inode);
  if (it == local_extents_.end())
    return 0;
  const std::size_t reclaimed = it->second;
  if (reclaimed > 0)
    release(reclaimed);
  local_extents_.erase(it);
  return reclaimed;
}

bool SimpleOst::setInodeExtent(const std::string& inode, std::size_t extent_bytes)
{
  std::size_t previous = 0;
  if (const auto it = local_extents_.find(inode); it != local_extents_.end())
    previous = it->second;

  if (extent_bytes > previous) {
    if (!reserve(extent_bytes - previous))
      return false;
  } else if (previous > extent_bytes) {
    release(previous - extent_bytes);
  }

  if (extent_bytes == 0)
    local_extents_.erase(inode);
  else
    local_extents_[inode] = extent_bytes;
  return true;
}

bool SimpleOst::acquireLock(const std::string& inode, const std::string& owner)
{
  auto it = file_locks_.find(inode);
  if (it == file_locks_.end()) {
    file_locks_[inode] = owner;
    return true;
  }
  return it->second == owner;
}

void SimpleOst::releaseLock(const std::string& inode, const std::string& owner)
{
  auto it = file_locks_.find(inode);
  if (it != file_locks_.end() && it->second == owner)
    file_locks_.erase(it);
}

bool SimpleOst::applyWrite(const msg::IoRequest &request, std::size_t io_size,
                           ExtentReservation* reservation)
{
  const bool had_previous_extent =
      local_extents_.find(request.inode) != local_extents_.end();
  std::size_t previous = 0;
  if (const auto it = local_extents_.find(request.inode);
      it != local_extents_.end()) {
    previous = it->second;
  }

  // Capacity on a single OST must be accounted in OST-local bytes, not by
  // file-global logical offset. The request offset is global file position and
  // would massively overestimate per-OST usage for later stripes.
  std::size_t new_total = std::max(previous, io_size);
  if (request.overwrite && io_size < previous)
    new_total = io_size;
  if (new_total > previous) {
    if (!reserve(new_total - previous))
      return false;
    local_extents_[request.inode] = new_total;
    if (reservation != nullptr) {
      reservation->had_previous_extent = had_previous_extent;
      reservation->previous_extent_bytes = previous;
      reservation->new_extent_bytes = new_total;
    }
    return true;
  }
  if (new_total < previous) {
    release(previous - new_total);
    local_extents_[request.inode] = new_total;
  } else {
    local_extents_[request.inode] = new_total;
  }
  if (reservation != nullptr) {
    reservation->had_previous_extent = had_previous_extent;
    reservation->previous_extent_bytes = previous;
    reservation->new_extent_bytes = new_total;
  }
  return true;
}

void SimpleOst::rollbackWrite(const msg::IoRequest& request,
                              const ExtentReservation& reservation)
{
  if (reservation.new_extent_bytes > reservation.previous_extent_bytes)
    release(reservation.new_extent_bytes - reservation.previous_extent_bytes);

  if (reservation.had_previous_extent) {
    local_extents_[request.inode] = reservation.previous_extent_bytes;
  } else {
    local_extents_.erase(request.inode);
  }
}

double SimpleOst::performIo(std::size_t io_size, bool is_write) const
{
  if (!has_disk())
    throw std::runtime_error("OST has no associated SimGrid disk");

  const double start = simgrid::s4u::Engine::get_clock();
  if (is_write) {
    disk()->write(io_size);
  } else {
    disk()->read(io_size);
  }
  return simgrid::s4u::Engine::get_clock() - start;
}

} // namespace sim::fs::lustre_sim
