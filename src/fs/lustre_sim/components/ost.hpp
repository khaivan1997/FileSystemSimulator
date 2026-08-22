#pragma once

#include "fs/lustre_sim/messages/io.hpp"
#include "storage/ost_base.hpp"

#include <simgrid/s4u/Io.hpp>

#include <cstddef>
#include <limits>
#include <optional>
#include <string>
#include <unordered_map>

namespace simgrid::s4u {
class Host;
} // namespace simgrid::s4u

namespace sim::fs::lustre_sim {

class SimpleOst : public sim::storage::OstBase {
public:
  static constexpr std::size_t DEFAULT_CAPACITY_BYTES =
      std::numeric_limits<std::size_t>::max();
  static constexpr double DEFAULT_WRITE_BW_BYTES_PER_SEC = 1e9;
  static constexpr double DEFAULT_READ_BW_BYTES_PER_SEC = 2e9;

  explicit SimpleOst(
      std::string name, simgrid::s4u::Host *host,
      std::size_t capacity_bytes = DEFAULT_CAPACITY_BYTES,
      double write_bandwidth_bytes_per_sec = DEFAULT_WRITE_BW_BYTES_PER_SEC,
      double read_bandwidth_bytes_per_sec = DEFAULT_READ_BW_BYTES_PER_SEC);
  void initializeFromDatabase();

  struct ExtentReservation {
    bool had_previous_extent{false};
    std::size_t previous_extent_bytes{0};
    std::size_t new_extent_bytes{0};
  };

  struct PreparedIo {
    explicit PreparedIo(msg::IoRequest req_in) : request(std::move(req_in)) {}

    msg::IoRequest request;
    std::string owner;
    std::size_t effective_size_bytes{0};
    bool lock_acquired{false};
    bool write_accounting_applied{false};
    ExtentReservation write_reservation;
    double start_time_seconds{0.0};
    simgrid::s4u::IoPtr activity;
  };

  struct IoStartResult {
    std::optional<core::Message> immediate_response;
    std::optional<PreparedIo> pending_io;
  };

  core::Message handle(const core::Message &request) override;
  IoStartResult startIo(const core::Message& request, const std::string& owner);
  core::Message finishIo(PreparedIo&& prepared, double duration_seconds,
                         bool success = true, std::string detail = {});
  std::size_t releaseInodeExtent(const std::string& inode);
  bool setInodeExtent(const std::string& inode, std::size_t extent_bytes);

private:
  bool acquireLock(const std::string &inode, const std::string &owner);
  void releaseLock(const std::string &inode, const std::string &owner);
  bool applyWrite(const msg::IoRequest &request, std::size_t io_size,
                  ExtentReservation* reservation);
  void rollbackWrite(const msg::IoRequest& request,
                     const ExtentReservation& reservation);
  double performIo(std::size_t io_size, bool is_write) const;

  std::unordered_map<std::string, std::string> file_locks_;
  // Local high-watermark per inode to avoid over-reserving capacity when
  // MyDatabase updates arrive later than back-to-back writes.
  std::unordered_map<std::string, std::size_t> local_extents_;
};

} // namespace sim::fs::lustre_sim
