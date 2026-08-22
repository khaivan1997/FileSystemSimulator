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

struct ActiveOssHerculesTargetPlan {
  enum class Phase { AwaitChunkWrites, Completed };

  std::string inode;
  std::string mds_mailbox;
  std::size_t target_plan_index{0};
  std::size_t expected_chunks{0};
  std::size_t completed_chunks{0};
  std::size_t bytes_moved{0};
  bool failed{false};
  std::string failure_detail;
  Phase phase{Phase::AwaitChunkWrites};
  std::unordered_map<std::size_t, std::string> source_oss_by_chunk_index;
  std::unordered_set<std::size_t> expected_chunk_indices;
  std::unordered_set<std::size_t> completed_chunk_indices;
};

class HerculesTargetOssSession {
public:
  static bool handlePlanRequest(OssActor& oss, const core::Message& msg,
                                const msg::ReqServerMigratePlan& migrate_req);
  static bool handleChunkRequest(OssActor& oss, const core::Message& msg,
                                 const msg::ReqServerMigrateChunk& migrate_req);
  static bool handleWriteRequest(OssActor& oss, const core::Message& msg,
                                 const msg::ReqServerMigrateWrite& migrate_write);
};

class MdsActor::HerculesMdsSession {
public:
  enum class Phase { DispatchingPlans, AwaitPlanAck, Completed };

  struct ChunkPlan {
    std::string source_ost;
    std::string source_oss_mailbox;
    std::size_t source_offset{0};
    std::string target_ost;
    std::string target_oss_mailbox;
    std::size_t target_offset{0};
    std::size_t bytes{0};
    std::size_t chunk_index{0};
  };

  struct TargetPlan {
    std::string target_oss_mailbox;
    std::size_t plan_index{0};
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
