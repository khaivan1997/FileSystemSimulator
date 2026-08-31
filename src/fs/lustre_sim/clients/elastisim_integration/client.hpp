#pragma once

#include "fs/lustre_sim/clients/auto_client_config.hpp"
#include "fs/lustre_sim/messages/metadata.hpp"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace simgrid::s4u {
class Host;
}

namespace sim::integration {

struct ElastiSimClientConfig {
  std::string mgs_mailbox;
  std::string mds_mailbox;
};

enum class IoOperation { Read, Write, Migrate };

struct ElastiSimIoDescriptor {
  IoOperation op{IoOperation::Read};
  std::string inode;
  std::size_t bytes{0};
  // 0 means no session timeout. The workload may override this per request.
  double session_timeout_seconds{0.0};
  std::size_t preferred_oss_count{0};
  std::size_t migration_chunk_size_bytes{0};
  std::vector<sim::fs::lustre_sim::msg::MetadataRequest::RequestedStripe>
      requested_layout;
  sim::fs::lustre_sim::msg::MigrationStrategy migration_strategy{
      sim::fs::lustre_sim::msg::MigrationStrategy::Normal};
  std::string job_id;
  std::string node_name;
};

struct LustreRequestHandle {
  std::uint64_t id{0};
  bool valid() const { return id != 0; }
};

struct ElastiSimRequestRecord {
  std::uint64_t id{0};
  ElastiSimIoDescriptor descriptor;
  double start_time{0.0};
  std::optional<double> completion_time;
  bool success{false};
  std::string detail;
  double duration_seconds{0.0};
  std::string completion_mailbox;
  std::function<void(const ElastiSimRequestRecord&)> on_complete;
};

class ElastiSimClient {
public:
  static ElastiSimClient& instance();

  void initialize(ElastiSimClientConfig config);
  bool isInitialized() const;
  ElastiSimClientConfig config() const;

  LustreRequestHandle beginRequest(const ElastiSimIoDescriptor& descriptor);
  bool completeRequest(const LustreRequestHandle& handle, bool success, std::string detail = {}, double duration = 0.0);
  void startWorker(const std::string& preferred_host = {});
  LustreRequestHandle performIoAsync(
      const ElastiSimIoDescriptor& descriptor,
      std::function<void(const ElastiSimRequestRecord&)> on_complete);
  std::string completionMailbox(const LustreRequestHandle& handle,
                                const std::string& node_name) const;
  bool isComplete(const LustreRequestHandle& handle) const;
  ElastiSimRequestRecord waitFor(const LustreRequestHandle& handle) const;

  std::vector<ElastiSimRequestRecord> history() const;
  std::vector<ElastiSimRequestRecord> inflight() const;

private:
  using LustreConfig = sim::fs::lustre_sim::AutoClientConfig;
  class Worker;

  ElastiSimClient() = default;
  ElastiSimClient(const ElastiSimClient&) = delete;
  ElastiSimClient& operator=(const ElastiSimClient&) = delete;

  void ensureWorker(simgrid::s4u::Host* host);
  void markWorkerStopped();

  std::uint64_t next_id_{1};
  ElastiSimClientConfig config_{};
  bool initialized_{false};
  bool worker_running_{false};
  std::string worker_actor_name_{
      std::string(sim::fs::lustre_sim::defaults::CLIENT_WORKER_MAILBOX)};
  std::shared_ptr<Worker> worker_;
  simgrid::s4u::Host* worker_host_{nullptr};

  std::unordered_map<std::uint64_t, ElastiSimRequestRecord> inflight_;
  std::string ensureLocalMailbox(std::uint64_t request_id, const std::string& node_name) const;
  std::vector<ElastiSimRequestRecord> history_;

  mutable std::mutex mutex_;
};

} // namespace sim::integration
