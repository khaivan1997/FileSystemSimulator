#pragma once

#include <cstddef>
#include <cstdint>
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
  enum class LockMode { Shared, Exclusive };

  struct AuditLogEntry {
    std::uint64_t sequence{0};
    std::string action;
    std::string inode;
    std::string detail;
  };

  static MyDatabase &instance();

  bool hasFile(const std::string &inode) const;
  std::optional<FileRecord> getFile(const std::string &inode) const;
  template <typename Func>
  void forEachRecord(Func &&func) const {
    // Note: callback is executed while holding a shared lock.
    // It must not call mutating APIs
    // (upsertFile/updateStripe/markFailure/swapLayouts/lock APIs),
    // otherwise it can deadlock waiting for a unique lock upgrade.
    std::shared_lock<std::shared_mutex> lock(mutex_);
    for (const auto &entry : records_) {
      func(entry.first, entry.second);
    }
  }
  // Unsafe for normal runtime write paths: this bypasses owner/lock/txn checks.
  // Use only for controlled bootstrap/admin seeding (e.g., startup preload) where
  // there is no concurrent client transaction context.
  void upsertFile(const std::string &inode, const FileRecord &record);
  void updateStripe(const std::string &inode, const std::string &ost_name,
                    std::size_t stripe_size_bytes);
  void markFailure(const std::string &inode, const std::string &ost_name);
  bool swapLayouts(const std::string &inode1, const std::string &inode2,
                   const std::string &owner = {});
  void beginTxn(const std::string &inode, const std::string &owner,
                const FileRecord &record, std::uint64_t write_attempt_token);
  bool commitTxn(const std::string &inode, const std::string &owner);
  void abortTxn(const std::string &inode, const std::string &owner);
  std::optional<FileRecord> getStagedOrCommitted(const std::string &inode,
                                                 const std::string &owner) const;
  bool hasStagedTxn(const std::string &inode, const std::string &owner,
                    std::uint64_t write_attempt_token = 0) const;
  void markTxnFailure(const std::string &inode, const std::string &owner,
                      const std::string &ost_name,
                      std::uint64_t write_attempt_token = 0);
  bool tryAcquireLock(const std::string &inode, const std::string &owner,
                      LockMode mode);
  void releaseLock(const std::string &inode, const std::string &owner);
  bool ownsExclusiveLock(const std::string &inode,
                         const std::string &owner) const;
  std::vector<AuditLogEntry> auditLogSnapshot() const;

private:
  MyDatabase() = default;

  struct LockState {
    std::size_t shared_count{0};
    bool exclusive{false};
    std::string exclusive_owner;
    std::unordered_map<std::string, std::size_t> shared_owners;
  };
  struct StagedTxn {
    std::string owner;
    FileRecord record;
    std::uint64_t write_attempt_token{0};
  };

  std::optional<std::size_t> findStripeIndex(const FileRecord &record,
                                             const std::string &ost_name) const;
  std::size_t sumStripeBytes(const FileRecord &record) const;
  void appendAuditUnlocked(const std::string &action, const std::string &inode,
                           const std::string &detail);

  mutable std::shared_mutex mutex_;
  std::unordered_map<std::string, FileRecord> records_;
  std::unordered_map<std::string, StagedTxn> staged_txns_;
  std::unordered_map<std::string, LockState> lock_states_;
  std::vector<AuditLogEntry> audit_log_;
  std::uint64_t next_audit_sequence_{1};
};

} // namespace sim::core
