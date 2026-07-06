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
                      std::string file_path_override = {});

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
  void enqueue(core::Message message);
  void requestMetadata(msg::MetadataIntent intent);
  void requestIo();
  void dispatchStripe(std::size_t stripe_index);
  void releaseLock(const std::string& reason, bool success = true,
                   bool final_result = true);
  void notifyLayoutFailure(const std::string& reason, const std::string& ost_name);
  void reportIncompleteStripesAsFailures(const std::string& reason);
  void maybeFinishIo();
  bool allStripesCompleted() const;
  void sendRevokeRequest(const std::string& reason);
  void handleTimeout();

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
};

} // namespace sim::fs::lustre_sim
