#pragma once

#include "core/my_database.hpp"
#include "core/simulation/actor_base.hpp"
#include "fs/lustre_sim/constants.hpp"
#include "fs/lustre_sim/messages/all.hpp"

#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace sim::fs::lustre_sim {

struct MdsParams {
  std::string mgs_mailbox{std::string(defaults::MGS_MAILBOX)};
  double refresh_interval_seconds{0.0};
};

struct MdsActorPendingMetadata {
  std::uint64_t id{0};
  std::string client;
  msg::MetadataRequest request;
  std::string inode;
};

class MdsActor : public core::ActorBase {
public:
  MdsActor(std::string name, simgrid::s4u::Host *host, MdsParams params);

  void run() override;

private:
  void handleMessage(const core::Message &msg);
  void handleMetadataRequest(const core::Message &msg,
                             const msg::MetadataRequest &request);
  void handleOstTableResponse(const core::Message &msg,
                              const msg::OstTableResponse &response);
  void handleLockRelease(const core::Message &msg,
                         const msg::ReqReleaseLock &payload);
  void handleRevokeRequest(const core::Message &msg,
                           const msg::ReqRevokeMetadata &payload);
  void handleLayoutFailure(const core::Message &msg,
                           const msg::LayoutFailure &failure);
  void handleSwapLayout(const core::Message &msg,
                        const msg::ReqSwapLayout &payload);
  void handleShutdown(const core::Message &msg);
  void respondToMetadataRequest(std::uint64_t id, const std::string &dst,
                                const msg::MetadataRequest &request);
  void respondToMetadataRequest(std::uint64_t id, const std::string &dst,
                                const msg::MetadataRequest &request,
                                const std::string &inode);
  std::size_t sumLayoutBytes(const msg::FileLayout &layout) const;
  void normalizeLayoutOffsets(msg::FileLayout &layout) const;
  msg::FileLayout buildLayoutFromRecord(const sim::core::FileRecord &record,
                                        const std::string &inode) const;
  void truncateLayoutTo(msg::FileLayout &layout, std::size_t target_bytes) const;
  msg::FileLayout generateLayoutForDesired(std::size_t desired_total,
                                           std::size_t preferred_oss_count) const;
  void enqueueMetadataRequest(MdsActorPendingMetadata request);
  void processMetadataRequest(MdsActorPendingMetadata request);
  void drainPendingMetadataRequests();
  std::string deriveInode(const msg::MetadataRequest &request) const;
  void reclaimShadowExtents(std::uint64_t id, const std::string &inode,
                            const std::string &owner,
                            const std::string &reason);
  void releaseLock(const std::string &inode, const std::string &owner);

  void requestOstTable();
  void ensureOstTableRequest();

  MdsParams params_;
  bool refresh_in_flight_{false};
  std::uint64_t request_counter_{0};
  std::uint64_t pending_request_id_{0};
  std::vector<msg::OstEntry> cached_table_;
  double last_refresh_timestamp_{0.0};
  std::unordered_map<std::string, std::deque<MdsActorPendingMetadata>>
      inode_waitqueues_;
  std::deque<MdsActorPendingMetadata> pending_metadata_requests_;
  bool metadata_paused_{false};
  bool table_ready_{false};
  bool request_needed_{false};
};

} // namespace sim::fs::lustre_sim
