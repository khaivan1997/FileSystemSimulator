#pragma once

#include "fs/lustre_sim/clients/auto_client_config.hpp"

#include "core/simulation/message.hpp"
#include "fs/lustre_sim/messages/all.hpp"

#include <cstdint>
#include <deque>
#include <optional>
#include <string>
#include <vector>

namespace sim::fs::lustre_sim {

class AutoSimulatedClient {
public:
  AutoSimulatedClient(std::uint64_t session_id,
                      const AutoClientConfig& params,
                      std::string actor_name,
                      std::string mds_mailbox,
                      std::string file_path_override = {},
                      msg::MigrationStrategy migration_strategy =
                          msg::MigrationStrategy::Normal);

  std::uint64_t session_id() const { return session_id_; }

  void start();

  bool hasOutgoing() const { return !outbox_.empty(); }
  core::Message popOutgoing();

  void handleMessage(const core::Message& msg);

  bool isComplete() const
  {
    return completed_ && inflight_count_ == 0 && !awaiting_metadata_;
  }

  bool tick();
  bool finalOutcomeKnown() const { return final_outcome_set_; }
  bool finalSuccess() const { return final_success_; }
  const std::string& finalReason() const { return final_reason_; }

private:
  enum class MigrationPhase {
    Disabled,
    AwaitSourceMetadata,
    AwaitShadowMetadata,
    InProgress,
    AwaitSwapAck,
    AwaitHerculesAck,
    Completed
  };

  enum class NewChunkWriteState : std::uint8_t {
    NotReady,
    InProgress,
    Succeeded,
    Failed
  };

  void enqueue(core::Message message);
  void requestMetadata(msg::MetadataIntent intent);
  void requestMetadataForPath(const std::string& path, bool write_lock,
                              std::size_t desired_bytes,
                              std::size_t preferred_oss_count,
                              std::vector<msg::MetadataRequest::RequestedStripe>
                                  requested_layout = {});
  void requestIo();
  void dispatchStripe(std::size_t stripe_index);
  void releaseLock(const std::string& reason, bool success = true,
                   bool final_result = true);
  void releaseLockForInode(const std::string& inode, const std::string& reason,
                           bool success, bool final_result);
  void notifyLayoutFailure(const std::string& reason, const std::string& ost_name);
  void notifyLayoutFailureForInode(const std::string& inode,
                                   const std::string& reason,
                                   const std::string& ost_name,
                                   std::vector<msg::LayoutFailure::ExtentReport>
                                       completed_target_extents = {});
  void reportIncompleteStripesAsFailures(const std::string& reason);
  void maybeFinishIo();
  bool allStripesCompleted() const;
  void sendRevokeRequest(const std::string& reason);
  void sendRevokeRequestForInode(const std::string& inode,
                                 const std::string& reason);
  void handleTimeout();
  void startMigration();
  bool handleMigrationMetadataResponse(const msg::MetadataResponse& metadata);
  bool handleMigrationIoDone(const msg::RespIoDone& io);
  bool handleMigrationSwapResponse(const msg::RespSwapLayout& swap);
  bool handleMigrationMigrateResponse(const msg::RespMigrateLayout& migration);
  void abortMigration(const std::string& reason);
  bool migrationCompleted() const { return migration_phase_ == MigrationPhase::Completed; }
  std::size_t migrationSumLayoutBytes(const msg::FileLayout& layout) const;
  void handleMigrationSourceMetadata(const msg::MetadataResponse& metadata);
  void handleMigrationShadowMetadata(const msg::MetadataResponse& metadata);
  void handleMigrationReadAck(const msg::RespIoDone& io);
  void handleMigrationWriteAck(const msg::RespIoDone& io);
  void startHerculesMigration();
  void startNormalMigration();
  void failMigration(const std::string& reason);
  void completeMigrationSuccess(const std::string& reason);
  void dispatchNormalMigrationReads();
  void dispatchNormalMigrationWrites();
  void runNormalMigrationProgress();
  void dispatchMigrationSwap();
  bool migrationTargetReadsComplete(std::size_t target_idx) const;

  std::uint64_t session_id_;
  AutoClientConfig params_;
  std::string actor_name_;
  std::string mds_mailbox_;
  std::string file_path_;
  std::size_t desired_file_bytes_{0};

  std::optional<std::string> inode_;
  msg::FileLayout layout_;
  std::vector<bool> stripe_completed_;
  std::vector<bool> stripe_inflight_;
  std::vector<bool> stale_inflight_;
  std::vector<double> stripe_sent_at_;
  bool io_started_{false};
  std::size_t inflight_count_{0};
  bool any_error_{false};
  std::string error_reason_;

  std::deque<core::Message> outbox_;

  bool awaiting_metadata_{false};
  bool completed_{false};
  bool lock_held_{false};
  std::uint64_t write_attempt_token_{0};
  bool timed_out_{false};
  double first_metadata_timestamp_{0.0};
  double timeout_deadline_{0.0};
  bool final_outcome_set_{false};
  bool final_success_{false};
  std::string final_reason_;

  MigrationPhase migration_phase_{MigrationPhase::Disabled};
  std::string migration_source_inode_;
  std::string migration_shadow_inode_;
  msg::FileLayout migration_source_layout_;
  msg::FileLayout migration_shadow_layout_;
  std::size_t migration_total_bytes_{0};
  std::vector<std::vector<std::size_t>> migration_target_to_source_indices_;
  std::vector<bool> migration_source_chunk_ready_;
  std::vector<NewChunkWriteState> migration_new_chunk_states_;
  std::size_t migration_reads_inflight_{0};
  std::size_t migration_writes_inflight_{0};
  std::vector<bool> migration_source_chunk_received_;
  bool migration_source_lock_held_{false};
  bool migration_shadow_lock_held_{false};
  std::string migration_failure_reason_;

  msg::MigrationStrategy migration_strategy_{
      msg::MigrationStrategy::Normal};
};

} // namespace sim::fs::lustre_sim
