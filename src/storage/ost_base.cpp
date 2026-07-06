#include "storage/ost_base.hpp"

#include <simgrid/s4u/Disk.hpp>
#include <simgrid/s4u/Host.hpp>

#include <limits>
#include <stdexcept>
#include <utility>

namespace sim::storage {

OstBase::OstBase(std::string name,
                 std::size_t capacity_bytes,
                 simgrid::s4u::Host* host,
                 double read_bandwidth_bytes_per_sec,
                 double write_bandwidth_bytes_per_sec,
                 bool seal_disk)
    : name_(std::move(name)), capacity_bytes_(capacity_bytes), host_(host)
{
  if (host_ == nullptr)
    throw std::invalid_argument("OstBase requires a non-null host");

  disk_ = host_->add_disk(name_, read_bandwidth_bytes_per_sec, write_bandwidth_bytes_per_sec);
  if (disk_ == nullptr)
    throw std::runtime_error("Failed to create SimGrid disk for OST " + name_);
  owns_disk_ = true;
  if (seal_disk)
    disk_->seal();
}

OstBase::~OstBase()
{
  if (owns_disk_ && disk_ != nullptr && host_ != nullptr)
    host_->remove_disk(disk_->get_name());
}

bool OstBase::reserve(std::size_t bytes)
{
  const std::size_t unlimited = std::numeric_limits<std::size_t>::max();
  if (capacity_bytes_ == unlimited) {
    if (bytes > unlimited - used_bytes_)
      used_bytes_ = unlimited;
    else
      used_bytes_ += bytes;
    return true;
  }
  if (bytes > capacity_bytes_ - used_bytes_)
    return false;
  used_bytes_ += bytes;
  return true;
}

void OstBase::release(std::size_t bytes)
{
  used_bytes_ = (bytes >= used_bytes_) ? 0 : (used_bytes_ - bytes);
}

void OstBase::set_used_bytes(std::size_t bytes)
{
  const std::size_t unlimited = std::numeric_limits<std::size_t>::max();
  if (capacity_bytes_ == unlimited) {
    used_bytes_ = bytes;
    return;
  }
  used_bytes_ = (bytes > capacity_bytes_) ? capacity_bytes_ : bytes;
}

} // namespace sim::storage
