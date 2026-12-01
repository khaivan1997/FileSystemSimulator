#include "fs/lustre_sim/components/ost.hpp"

#include "core/my_database.hpp"
#include "core/simulation/logging.hpp"
#include "fs/lustre_sim/constants.hpp"
#include "fs/lustre_sim/messages/all.hpp"

#include <simgrid/s4u/Disk.hpp>
#include <simgrid/s4u.hpp>

#include <algorithm>
#include <exception>
#include <limits>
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
  recomputeUsedFromDatabase();
}

void SimpleOst::recomputeUsedFromDatabase()
{
  // Capacity is a derived projection of MyDatabase committed + staged layout
  // state (single source of truth). Recomputing each report cycle makes usage
  // self-correcting: aborted/superseded migrations simply stop being counted.
  set_used_bytes(sim::core::MyDatabase::instance().usedBytesForOst(name()));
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
      prepared.request.write_attempt_token, duration_seconds,
      prepared.request.op == msg::IoRequest::Operation::Read);
  return {0, name(), "", std::move(payload)};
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
  (void)request;
  // A staged layout is the reservation for the physical write. Recompute the
  // projection here so admission uses committed plus all currently staged
  // layouts, rather than the last OSS status-report snapshot.
  const std::size_t total_used =
      sim::core::MyDatabase::instance().usedBytesForOst(name());
  const std::size_t cap = capacity_bytes();
  set_used_bytes(total_used);
  if (cap != std::numeric_limits<std::size_t>::max() && total_used > cap)
    return false;
  (void)io_size;
  if (reservation != nullptr)
    reservation->reserved_bytes = 0;
  return true;
}

void SimpleOst::rollbackWrite(const msg::IoRequest& request,
                              const ExtentReservation& reservation)
{
  // No-op: physical writes do not mutate derived capacity.
  (void)request;
  (void)reservation;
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
