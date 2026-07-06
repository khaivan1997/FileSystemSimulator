#pragma once

#include <cstddef>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace sim::core {

struct StripeRecord {
  std::string ost_name;
  std::size_t stripe_size_bytes{0};
};

struct FileRecord {
  bool exists{false};
  std::optional<std::size_t> size_bytes;
  std::vector<StripeRecord> stripes;
};

class MyDatabase {
public:
  static MyDatabase &instance();

  bool hasFile(const std::string &inode) const;
  std::optional<FileRecord> getFile(const std::string &inode) const;
  template <typename Func>
  void forEachRecord(Func &&func) const {
    // Note: callback is executed while holding a shared lock.
    // It must not call mutating APIs (upsertFile/updateStripe/markFailure),
    // otherwise it can deadlock waiting for a unique lock upgrade.
    std::shared_lock<std::shared_mutex> lock(mutex_);
    for (const auto &entry : records_) {
      func(entry.first, entry.second);
    }
  }
  void upsertFile(const std::string &inode, const FileRecord &record);
  void updateStripe(const std::string &inode, const std::string &ost_name,
                    std::size_t stripe_size_bytes);
  void markFailure(const std::string &inode, const std::string &ost_name);
  bool swapLayouts(const std::string &inode1, const std::string &inode2);

private:
  MyDatabase() = default;

  std::optional<std::size_t> findStripeIndex(const FileRecord &record,
                                             const std::string &ost_name) const;

  mutable std::shared_mutex mutex_;
  std::unordered_map<std::string, FileRecord> records_;
};

} // namespace sim::core
