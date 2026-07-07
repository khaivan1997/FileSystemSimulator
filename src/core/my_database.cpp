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
  appendAuditUnlocked("upsert", inode, "record-updated");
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
  appendAuditUnlocked("update-stripe", inode, "ost=" + ost_name);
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
    appendAuditUnlocked("mark-failure", inode, "ost=" + ost_name + ",new=true");
    return;
  }
  // Preserve existing extent information; do not overwrite committed data.
  appendAuditUnlocked("mark-failure", inode, "ost=" + ost_name + ",new=false");
}

bool MyDatabase::swapLayouts(const std::string &inode1,
                             const std::string &inode2,
                             const std::string &owner) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  if (inode1.empty() || inode2.empty())
    return false;
  if (inode1 == inode2)
    return true;

  auto get_layout_view = [&](const std::string &inode)
      -> std::optional<std::pair<FileRecord *, bool>> {
    if (!owner.empty()) {
      auto staged_it = staged_txns_.find(inode);
      if (staged_it != staged_txns_.end() && staged_it->second.owner == owner)
        return std::make_pair(&staged_it->second.record, true);
    }
    auto committed_it = records_.find(inode);
    if (committed_it == records_.end())
      return std::nullopt;
    return std::make_pair(&committed_it->second, false);
  };

  auto lhs_opt = get_layout_view(inode1);
  auto rhs_opt = get_layout_view(inode2);
  if (!lhs_opt.has_value() || !rhs_opt.has_value())
    return false;

  std::swap(lhs_opt->first->stripes, rhs_opt->first->stripes);
  std::swap(lhs_opt->first->size_bytes, rhs_opt->first->size_bytes);
  appendAuditUnlocked("swap-layout", inode1, "peer=" + inode2);
  appendAuditUnlocked("swap-layout", inode2, "peer=" + inode1);
  return true;
}

void MyDatabase::beginTxn(const std::string &inode, const std::string &owner,
                          const FileRecord &record) {
  beginTxn(inode, owner, record, 0);
}

void MyDatabase::beginTxn(const std::string &inode, const std::string &owner,
                          const FileRecord &record,
                          std::uint64_t write_attempt_token) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  staged_txns_[inode] = StagedTxn{owner, record, write_attempt_token};
  appendAuditUnlocked("begin-txn", inode, "owner=" + owner);
}

bool MyDatabase::commitTxn(const std::string &inode, const std::string &owner) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  auto staged_it = staged_txns_.find(inode);
  if (staged_it == staged_txns_.end() || staged_it->second.owner != owner)
    return false;

  FileRecord committed = staged_it->second.record;
  committed.exists = true;
  committed.size_bytes = sumStripeBytes(committed);
  records_[inode] = std::move(committed);
  staged_txns_.erase(staged_it);
  appendAuditUnlocked("commit-txn", inode, "owner=" + owner);
  return true;
}

void MyDatabase::abortTxn(const std::string &inode, const std::string &owner) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  auto staged_it = staged_txns_.find(inode);
  if (staged_it == staged_txns_.end() || staged_it->second.owner != owner)
    return;
  staged_txns_.erase(staged_it);
  appendAuditUnlocked("abort-txn", inode, "owner=" + owner);
}

std::optional<FileRecord> MyDatabase::getStagedOrCommitted(
    const std::string &inode, const std::string &owner) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  auto staged_it = staged_txns_.find(inode);
  if (staged_it != staged_txns_.end() && staged_it->second.owner == owner)
    return staged_it->second.record;
  auto record_it = records_.find(inode);
  if (record_it == records_.end())
    return std::nullopt;
  return record_it->second;
}

bool MyDatabase::hasStagedTxn(const std::string &inode, const std::string &owner,
                              std::uint64_t write_attempt_token) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  auto staged_it = staged_txns_.find(inode);
  if (staged_it == staged_txns_.end() || staged_it->second.owner != owner)
    return false;
  return write_attempt_token == 0 ||
         staged_it->second.write_attempt_token == write_attempt_token;
}

void MyDatabase::markTxnFailure(const std::string &inode, const std::string &owner,
                                const std::string &ost_name,
                                std::uint64_t write_attempt_token) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  auto staged_it = staged_txns_.find(inode);
  if (staged_it == staged_txns_.end() || staged_it->second.owner != owner)
    return;
  if (write_attempt_token != 0 &&
      staged_it->second.write_attempt_token != write_attempt_token)
    return;
  auto &record = staged_it->second.record;
  const auto idx = findStripeIndex(record, ost_name);
  if (!idx.has_value())
    return;
  record.stripes[*idx].stripe_size_bytes = 0;
  record.size_bytes = sumStripeBytes(record);
  appendAuditUnlocked("txn-failure", inode, "owner=" + owner + ",ost=" + ost_name);
}

bool MyDatabase::tryAcquireLock(const std::string &inode,
                                const std::string &owner, LockMode mode) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  auto &state = lock_states_[inode];
  const bool wants_exclusive = mode == LockMode::Exclusive;
  const bool conflict =
      (wants_exclusive &&
       (state.exclusive ||
        (state.shared_count > 0 &&
         (state.shared_owners.count(owner) == 0 ||
          state.shared_owners.size() > 1)))) ||
      (!wants_exclusive && state.exclusive && state.exclusive_owner != owner);
  if (conflict)
    return false;

  if (wants_exclusive) {
    state.exclusive = true;
    state.exclusive_owner = owner;
    state.shared_count = 0;
    state.shared_owners.clear();
  } else {
    ++state.shared_count;
    ++state.shared_owners[owner];
  }
  return true;
}

void MyDatabase::releaseLock(const std::string &inode, const std::string &owner) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  auto it = lock_states_.find(inode);
  if (it == lock_states_.end())
    return;

  auto &state = it->second;
  if (state.exclusive && state.exclusive_owner == owner) {
    state.exclusive = false;
    state.exclusive_owner.clear();
  } else if (!state.exclusive) {
    auto owner_it = state.shared_owners.find(owner);
    if (owner_it != state.shared_owners.end()) {
      if (owner_it->second > 0)
        --owner_it->second;
      if (owner_it->second == 0)
        state.shared_owners.erase(owner_it);
      if (state.shared_count > 0)
        --state.shared_count;
    }
  }

  if (!state.exclusive && state.shared_count == 0)
    lock_states_.erase(it);
}

bool MyDatabase::ownsExclusiveLock(const std::string &inode,
                                   const std::string &owner) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  const auto lock_it = lock_states_.find(inode);
  return lock_it != lock_states_.end() && lock_it->second.exclusive &&
         lock_it->second.exclusive_owner == owner;
}

std::vector<MyDatabase::AuditLogEntry> MyDatabase::auditLogSnapshot() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return audit_log_;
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

std::size_t MyDatabase::sumStripeBytes(const FileRecord &record) const {
  std::size_t total = 0;
  for (const auto &stripe : record.stripes)
    total += stripe.stripe_size_bytes;
  return total;
}

void MyDatabase::appendAuditUnlocked(const std::string &action,
                                     const std::string &inode,
                                     const std::string &detail) {
  audit_log_.push_back(AuditLogEntry{next_audit_sequence_++, action, inode,
                                     detail});
}

} // namespace sim::core
