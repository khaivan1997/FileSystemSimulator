#pragma once

#include "fs/lustre_sim/components/mds.hpp"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace sim::fs::lustre_sim {

class OssActor;

class HerculesTargetOssSession {
public:
  HerculesTargetOssSession() = default;

  void handlePlanRequest(OssActor& oss, const msg::ReqServerMigratePlan& migrate_req);
  bool run(OssActor& oss, const core::Message& msg);
  // Target-side writes are started asynchronously on the same OSS and complete
  // as self-addressed RespIoDone mailbox events (event-loop hop, no inter-host
  // network transfer). This handler consumes those completions.
  bool isCompleted() const { return phase_ == Phase::Completed; }

private:
  struct PendingRead {
    std::size_t chunk_index{0};
  };
  struct PendingWrite {
    std::size_t stripe_index{0};
    std::size_t bytes{0};
  };
  enum class Phase { AwaitReadResponses, AwaitWriteResponses, Completed };

  bool handleReadResponse(const core::Message& msg, const msg::RespIoDone& read_done);
  bool handleWriteResponse(const core::Message& msg, const msg::RespIoDone& write_done);
  void startWritePhase(OssActor& oss);
  void finalize(OssActor& oss, bool success, const std::string& detail);

  std::string inode_;
  std::string mds_mailbox_;
  std::uint64_t migration_id_{0};
  std::size_t expected_chunks_{0}; // read-phase expected completions
  std::size_t expected_writes_{0};
  std::size_t completed_read_chunks_{0};
  std::size_t completed_write_chunks_{0};
  std::size_t bytes_moved_{0};
  bool failed_{false};
  std::string failure_detail_;
  Phase phase_{Phase::AwaitReadResponses};
  std::unordered_map<std::size_t, bool> read_ready_by_chunk_index_;
  std::vector<msg::ReqServerMigratePlan::TargetStripe> target_layout_;
  std::unordered_map<std::uint64_t, PendingRead> pending_reads_by_request_id_;
  std::unordered_map<std::uint64_t, PendingWrite> pending_writes_by_request_id_;
};

class MdsActor::HerculesMdsSession {
public:
  enum class Phase { DispatchingPlans, AwaitPlanAck, Completed };

  struct ChunkPlan {
    std::string source_ost;
    std::string source_oss_mailbox;
    std::size_t file_offset{0};
    std::size_t bytes{0};
    std::size_t chunk_index{0};
  };

  struct TargetPlan {
    std::string target_oss_mailbox;
    std::vector<ChunkPlan> chunks;
    bool acknowledged{false};
    std::optional<bool> success;
  };

  HerculesMdsSession(MdsActor& mds, std::uint64_t migration_id,
                     std::uint64_t request_id, std::string client_mailbox,
                     std::string owner, std::string inode,
                     msg::MigrationStrategy strategy,
                     msg::FileLayout source_layout,
                     msg::FileLayout target_layout);

  std::uint64_t id() const { return migration_id_; }
  const std::string &inode() const { return inode_; }
  bool isCompleted() const { return phase_ == Phase::Completed; }

  bool initialize(std::string &detail);
  void start();
  void onPlanAck(const core::Message &msg,
                 const msg::RespServerMigratePlan &payload);

private:
  void dispatchPlans();
  void complete(bool success, const std::string &detail);

  MdsActor &mds_;
  std::uint64_t migration_id_{0};
  std::uint64_t request_id_{0};
  std::string client_mailbox_;
  std::string owner_;
  std::string inode_;
  msg::MigrationStrategy strategy_{msg::MigrationStrategy::Hercules};
  msg::FileLayout source_layout_;
  msg::FileLayout target_layout_;
  std::vector<ChunkPlan> chunks_;
  std::vector<TargetPlan> target_plans_;
  std::size_t bytes_moved_{0};
  bool any_plan_failed_{false};
  std::string first_failure_detail_;
  Phase phase_{Phase::DispatchingPlans};
  std::unordered_map<std::string, std::size_t> final_source_extents_;
  std::unordered_map<std::string, std::size_t> final_target_extents_;
  std::unordered_map<std::string, std::size_t> reserved_target_extents_;
};

} // namespace sim::fs::lustre_sim
