#pragma once

#include "core/simulation/actor_base.hpp"
#include "fs/lustre_sim/components/hercules_migration.hpp"
#include "fs/lustre_sim/components/ost.hpp"
#include "fs/lustre_sim/constants.hpp"
#include "fs/lustre_sim/messages/all.hpp"
#include "storage/ost_base.hpp"

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace sim::fs::lustre_sim {

struct OssParams {
  std::string mgs_mailbox{std::string(defaults::MGS_MAILBOX)};
  std::string mds_mailbox{std::string(defaults::MDS_MAILBOX)};
  double status_update_interval_seconds{defaults::OSS_STATUS_UPDATE_INTERVAL_SECONDS};
  double recovery_time_seconds{120.0};
};

class OssActor : public core::ActorBase {
public:
  OssActor(std::string name,
           simgrid::s4u::Host* host,
           std::vector<std::unique_ptr<sim::storage::OstBase>> disks,
           OssParams params);

  void run() override;

private:
  friend class HerculesTargetOssSession;

  struct PendingIo {
    PendingIo(std::uint64_t request_id_in, std::string reply_mailbox_in,
              SimpleOst* ost_in, SimpleOst::PreparedIo prepared_in)
        : request_id(request_id_in),
          reply_mailbox(std::move(reply_mailbox_in)),
          ost(ost_in),
          prepared(std::move(prepared_in)) {}

    std::uint64_t request_id{0};
    std::string reply_mailbox;
    SimpleOst* ost{nullptr};
    SimpleOst::PreparedIo prepared;
  };

  sim::storage::OstBase* resolveDisk(const std::string& ost_name);
  std::string planKey(std::uint64_t migration_id, const std::string& inode) const;
  std::uint64_t nextHerculesIoRequestId();
  void sendServerMigratePlanResponse(const std::string& mds_mailbox, bool success,
                                     const std::string& inode,
                                     std::uint64_t migration_id,
                                     std::size_t bytes_moved,
                                     const std::string& detail,
                                     std::vector<
                                         msg::RespServerMigratePlan::ExtentReport>
                                         completed_target_extents = {});
  bool handleShutdownMessage(const sim::core::Message& msg);
  bool handleInodeReclaimRequest(const sim::core::Message& msg);
  bool handleServerMigratePlanRequest(const sim::core::Message& msg);
  bool handleServerMigrateResponse(const sim::core::Message& msg);
  bool handleIoDataRequest(const sim::core::Message& msg);
  void handleRequest(const sim::core::Message& msg);
  void cleanupCompletedHerculesPlans();
  void mountOst(std::unique_ptr<sim::storage::OstBase> disk);
  void pollPendingIo();
  void sendStatusUpdate();
  void markOstDown(const std::string& ost_name, double recovery_delay);
  void updateDownStates();
  void initializeDownStates();
  void initializeMountedOsts();

  std::unordered_map<std::string, std::unique_ptr<sim::storage::OstBase>> disks_;
  std::unordered_map<std::string, double> ost_recovery_deadline_;
  std::unordered_map<std::string, HerculesTargetOssSession>
      active_hercules_target_plans_;
  std::vector<PendingIo> pending_io_;
  std::uint64_t next_hercules_io_request_id_{1};
  OssParams params_;
  double next_status_update_time_{0.0};
};

} // namespace sim::fs::lustre_sim
