#pragma once

#include "core/simulation/message.hpp"

#include <cstddef>
#include <string>

namespace simgrid::s4u {
class Disk;
class Host;
} // namespace simgrid::s4u

namespace sim::storage {

class OstBase {
public:
  OstBase(std::string name,
          std::size_t capacity_bytes,
          simgrid::s4u::Host* host,
          double read_bandwidth_bytes_per_sec,
          double write_bandwidth_bytes_per_sec,
          bool seal_disk = true);
  virtual ~OstBase();

  virtual core::Message handle(const core::Message& request) = 0;

  const std::string& name() const { return name_; }
  std::size_t capacity_bytes() const { return capacity_bytes_; }
  std::size_t used_bytes() const { return used_bytes_; }
  void set_used_bytes(std::size_t bytes);
  bool has_disk() const { return disk_ != nullptr; }
  simgrid::s4u::Host* host() const { return host_; }

protected:
  bool reserve(std::size_t bytes);
  void release(std::size_t bytes);
  simgrid::s4u::Disk* disk() { return disk_; }
  const simgrid::s4u::Disk* disk() const { return disk_; }

private:
  std::string name_;
  std::size_t capacity_bytes_{0};
  std::size_t used_bytes_{0};
  simgrid::s4u::Disk* disk_{nullptr};
  simgrid::s4u::Host* host_{nullptr};
  bool owns_disk_{false};
};

} // namespace sim::storage
