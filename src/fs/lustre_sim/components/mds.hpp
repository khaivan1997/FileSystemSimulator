#pragma once

#include "core/my_database.hpp"
#include "core/simulation/actor_base.hpp"
#include "fs/lustre_sim/constants.hpp"
#include "fs/lustre_sim/messages/all.hpp"

#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace sim::fs::lustre_sim {

struct MdsParams {
  std::string mgs_mailbox{std::string(defaults::MGS_MAILBOX)};
  // Refresh shortly before the MGS's periodic broadcast so the two defaults
  // remain coupled when the MGS interval changes.
  double refresh_interval_seconds{
      defaults::MGS_BROADCAST_INTERVAL_SECONDS - 1.0};
};

struct MdsActorPendingMetadata {
  std::uint64_t id{0};
  std::string client;
  msg::MetadataRequest request;
  std::string inode;
};

struct MdsActorPendingMigration {
  std::uint64_t id{0};
  std::string client;
  msg::ReqMigrateLayout request;
};

class MdsActor : public core::ActorBase {
public:
  MdsActor(std::string name, simgrid::s4u::Host *host, MdsParams params);

  void run() override;

private:
  struct OstTableState {
    enum class Value { Ready, NeedRefresh, RefreshInFlight };
    Value value{Value::NeedRefresh};

    bool isReady() const { return value == Value::Ready; }
    bool needsRefresh() const { return value == Value::NeedRefresh; }
    bool refreshInFlight() const { return value == Value::RefreshInFlight; }
  };

  void handleMessage(const core::Message &msg);
  void handleMetadataRequest(const core::Message &msg,
                             const msg::MetadataRequest &request);
  void handleOstTableResponse(const core::Message &msg,
                              const msg::OstTableResponse &response);
  void handleLockRelease(const core::Message &msg,
                         const msg::ReqReleaseLock &payload);
  void handleMigrateLayout(const core::Message &msg,
                           const msg::ReqMigrateLayout &payload);
  void processMigrateLayout(std::uint64_t id, const std::string &client,
                            const msg::ReqMigrateLayout &payload);
  void enqueueHerculesMigration(MdsActorPendingMigration request);
  void drainPendingHerculesMigrations();
  void handleServerMigratePlanResponse(const core::Message &msg,
                                       const msg::RespServerMigratePlan &payload);
  void handleShutdown(const core::Message &msg);
  void respondToMetadataRequest(std::uint64_t id, const std::string &dst,
                                const msg::MetadataRequest &request,
                                const std::string &inode);
  msg::FileLayout buildLayoutFromRecord(const sim::core::FileRecord &record,
                                        const std::string &inode) const;
  msg::FileLayout buildLayoutFromRequested(
      const std::vector<msg::MetadataRequest::RequestedStripe>& requested_layout) const;
  msg::FileLayout generateLayoutForDesired(std::size_t desired_total,
                                           std::size_t preferred_oss_count,
                                           const std::vector<msg::MetadataRequest::RequestedStripe>& requested_layout = {}) const;
  void enqueueMetadataRequest(MdsActorPendingMetadata request);
  void processMetadataRequest(MdsActorPendingMetadata request);
  void drainPendingMetadataRequests();
  std::string deriveInode(const msg::MetadataRequest &request) const;
  void releaseLock(const std::string &inode, const std::string &owner);
  bool startHerculesMigration(std::uint64_t id, const std::string &client,
                              const msg::ReqMigrateLayout &payload,
                              const std::string &inode);
  class HerculesMdsSession;

  void requestOstTable();
  void ensureOstTableRequest();
  void setOstTableStateReady() {
    ost_table_state_.value = OstTableState::Value::Ready;
  }
  void setOstTableStateNeedRefresh() {
    ost_table_state_.value = OstTableState::Value::NeedRefresh;
  }
  void setOstTableStateRefreshInFlight() {
    ost_table_state_.value = OstTableState::Value::RefreshInFlight;
  }

  MdsParams params_;
  OstTableState ost_table_state_{};
  std::uint64_t request_counter_{0};
  std::uint64_t pending_request_id_{0};
  std::vector<msg::OstEntry> cached_table_;
  double last_refresh_timestamp_{0.0};
  std::unordered_map<std::string, std::deque<MdsActorPendingMetadata>>
      inode_waitqueues_;
  std::deque<MdsActorPendingMetadata> pending_metadata_requests_;
  std::deque<MdsActorPendingMigration> pending_hercules_migrations_;
  std::uint64_t migration_counter_{0};
  std::unordered_map<std::uint64_t, std::unique_ptr<HerculesMdsSession>>
      active_hercules_migrations_;
};

} // namespace sim::fs::lustre_sim
