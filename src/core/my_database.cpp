#include "core/my_database.hpp"

#include <algorithm>
#include <mutex>

namespace sim::core {

MyDatabase &MyDatabase::instance() {
  static MyDatabase instance;
  return instance;
}

bool MyDatabase::hasFile(const std::string &inode) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return records_.find(inode) != records_.end();
}

std::optional<FileRecord> MyDatabase::getFile(const std::string &inode) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  const auto it = records_.find(inode);
  if (it == records_.end())
    return std::nullopt;
  return it->second;
}

void MyDatabase::upsertFile(const std::string &inode,
                            const FileRecord &record) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  records_[inode] = record;
}

void MyDatabase::updateStripe(const std::string &inode,
                              const std::string &ost_name,
                              std::size_t stripe_size_bytes) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  auto &record = records_[inode];
  record.exists = true;
  const auto idx = findStripeIndex(record, ost_name);
  if (idx.has_value()) {
    record.stripes[*idx].stripe_size_bytes = stripe_size_bytes;
  } else {
    record.stripes.push_back({ost_name, stripe_size_bytes});
  }
}

void MyDatabase::markFailure(const std::string &inode,
                             const std::string &ost_name) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  auto &record = records_[inode];
  record.exists = true;
  const auto idx = findStripeIndex(record, ost_name);
  if (!idx.has_value()) {
    // Failure marker for a stripe with no committed history yet.
    record.stripes.push_back({ost_name, 0});
    return;
  }
  // Preserve existing extent information; do not overwrite committed data.
}

bool MyDatabase::swapLayouts(const std::string &inode1,
                             const std::string &inode2) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  if (inode1.empty() || inode2.empty())
    return false;
  if (inode1 == inode2)
    return true;

  const auto it1 = records_.find(inode1);
  const auto it2 = records_.find(inode2);
  if (it1 == records_.end() || it2 == records_.end())
    return false;

  std::swap(it1->second.stripes, it2->second.stripes);
  std::swap(it1->second.size_bytes, it2->second.size_bytes);
  return true;
}

std::optional<std::size_t> MyDatabase::findStripeIndex(
    const FileRecord &record, const std::string &ost_name) const {
  auto it = std::find_if(
      record.stripes.begin(), record.stripes.end(),
      [&](const StripeRecord &stripe) { return stripe.ost_name == ost_name; });
  if (it == record.stripes.end())
    return std::nullopt;
  return static_cast<std::size_t>(std::distance(record.stripes.begin(), it));
}

} // namespace sim::core
