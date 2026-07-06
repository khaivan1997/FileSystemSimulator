#pragma once

#include "core/simulation/actor_base.hpp"
#include "fs/lustre_sim/components/ost.hpp"
#include "fs/lustre_sim/constants.hpp"
#include "fs/lustre_sim/messages/all.hpp"
#include "storage/ost_base.hpp"

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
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

  void mountOst(std::unique_ptr<sim::storage::OstBase> disk);
  bool unmountOst(const std::string& ost_name);

  void run() override;

private:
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

  void handleRequest(const sim::core::Message& msg);
  void pollPendingIo();
  bool hasPendingIoForOst(const std::string& ost_name) const;
  void sendStatusUpdate();
  void markOstDown(const std::string& ost_name, double recovery_delay);
  void updateDownStates();
  void initializeDownStates();
  void initializeMountedOsts();

  std::unordered_map<std::string, std::unique_ptr<sim::storage::OstBase>> disks_;
  std::unordered_map<std::string, double> ost_recovery_deadline_;
  std::vector<PendingIo> pending_io_;
  OssParams params_;
  double next_status_update_time_{0.0};
};

} // namespace sim::fs::lustre_sim
