/*
 * =============================================================================
 * EXTENSION - src/elastisim_ext/pfs_read_task.cpp
 * =============================================================================
 *
 * Original file: external/elastisim/src/tasks/PfsReadTask.cpp
 *
 * PURPOSE:
 *   This file overrides ElastiSim's PfsReadTask to integrate with our custom
 *   Lustre file system simulator. Instead of using ElastiSim's default I/O
 *   behavior, this redirects I/O operations through ElastiSimClient which
 *   communicates with our Lustre simulation layer.
 *
 * CHANGES FROM ORIGINAL:
 *   - Integrates with sim::integration::ElastiSimClient for I/O operations
 *   - Publishes I/O events to EventBus for correlation tracking
 *   - Uses custom ElastiSimIoDescriptor for I/O metadata
 *   - Keeps constructor/execute signatures identical to upstream
 *
 * =============================================================================
 */

#include "PfsReadTask.h"

#include "Job.h"
#include "Node.h"
#include "core/report/event_bus.hpp"
#include "core/report/events.hpp"
#include "core/simulation/logging.hpp"
#include "fs/lustre_sim/clients/elastisim_integration/client.hpp"
#include "fs/lustre_sim/config/runtime_flags.hpp"

#include <simgrid/s4u.hpp>

XBT_LOG_EXTERNAL_DEFAULT_CATEGORY(fs_client);

using sim::integration::ElastiSimClient;
using sim::integration::ElastiSimIoDescriptor;
using sim::integration::IoOperation;

PfsReadTask::PfsReadTask(
    const std::string &name, const std::string &iterations, bool synchronized,
    bool asynchronous, const std::optional<std::vector<double>> &ioSizes,
    const std::optional<std::string> &ioModel,
    const std::optional<std::vector<double>> &bandwidths,
    const std::string &bandwidthModel, VectorPattern ioPattern)
    : IoTask(name, iterations, synchronized, asynchronous, ioSizes, ioModel,
             bandwidths, bandwidthModel, ioPattern) {}

void PfsReadTask::execute(const Node *node, const Job *job,
                          const std::vector<Node *> &nodes, int rank,
                          simgrid::s4u::BarrierPtr /*barrier*/) const {
  std::vector<simgrid::s4u::ActivityPtr> activities =
      executeAsync(node, job, nodes, rank);
  for (const auto &activity : activities) {
    activity->wait();
  }
}

std::vector<simgrid::s4u::ActivityPtr>
PfsReadTask::executeAsync(const Node *node, const Job *job,
                          const std::vector<Node *> & /*nodes*/,
                          int rank) const {
  const bool lustre_enabled = sim::fs::lustre_sim::config::lustre_enabled();
  if (!lustre_enabled) {
    std::vector<s4u_Host *> hosts = {node->getHost()};
    std::vector<s4u_Host *> pfsHosts = node->getPfsHosts();
    hosts.insert(std::end(hosts), std::begin(pfsHosts), std::end(pfsHosts));
    const std::size_t numHosts = hosts.size();
    std::vector<double> empty(numHosts);
    std::vector<double> payloads(numHosts * numHosts, 0.0);
    if (numHosts > 1 && ioSizes[rank] > 0) {
      const double payloadPerHost = ioSizes[rank] / static_cast<double>(numHosts - 1);
      for (std::size_t i = numHosts; i < numHosts * numHosts; i += numHosts)
        payloads[i] = payloadPerHost;
    }
    simgrid::s4u::ActivityPtr activity =
        simgrid::s4u::this_actor::exec_init(hosts, empty, payloads);
    activity->start();
    return {activity};
  }

  if (ioSizes[rank] > 0) {
    const std::string job_id = std::to_string(job->getId());
    const auto &ov = overrides();
    // Use explicit inode if provided in the workload, else fall back to the
    // per-rank generated identity.
    const std::string inode =
        ov.inode && !ov.inode->empty()
            ? *ov.inode
            : "job-" + job_id + "-rank-" + std::to_string(rank);
    const std::string actor_name = node->getHostName();

    // Publish I/O start event
    sim::core::events::EventBus::instance()
        .emplace<sim::core::events::JobEvent>(
            actor_name, job_id, sim::core::events::JobEvent::Phase::IoStart,
            "Read " + std::to_string(ioSizes[rank]) + " bytes from rank " +
                std::to_string(rank));

    ElastiSimIoDescriptor descriptor;
    descriptor.op = IoOperation::Read;
    descriptor.inode = inode;
    descriptor.bytes = static_cast<std::size_t>(ioSizes[rank]);
    descriptor.session_timeout_seconds = ov.session_timeout_seconds;
    descriptor.job_id = job_id;
    descriptor.node_name = actor_name;
    // Optional explicit stripe placement from the workload (mode/hercules is
    // ignored for reads; the parser rejects hercules on read tasks).
    for (const auto &stripe : ov.requested_layout) {
      descriptor.requested_layout.push_back(
          {stripe.ost_name, stripe.extent_bytes});
    }

    sim::core::events::publish_annotation(
        actor_name, "ElastiSimIoStart",
        "job=" + job_id + " inode=" + inode + " op=Read bytes=" +
            std::to_string(descriptor.bytes));

    const auto handle = ElastiSimClient::instance().performIoAsync(
        descriptor, [actor_name, job_id, inode,
                     bytes = descriptor.bytes](const auto &record) {
          SIM_LOG_INFO(actor_name,
                       "io_summary job=%s op=Read inode=%s bytes=%zu "
                       "duration=%.6f status=%s",
                       job_id.c_str(), inode.c_str(), bytes,
                       record.duration_seconds,
                       record.success ? "success" : "failure");
          sim::core::events::EventBus::instance()
              .emplace<sim::core::events::IoCorrelationEvent>(
                  actor_name, job_id, inode, bytes, "Read", record.success,
                  record.duration_seconds);
          sim::core::events::EventBus::instance()
              .emplace<sim::core::events::JobEvent>(
                  actor_name, job_id, sim::core::events::JobEvent::Phase::IoEnd,
                  "Completed in " + std::to_string(record.duration_seconds) +
                      "s");
        });
    const auto mailbox = ElastiSimClient::instance().completionMailbox(
        handle, actor_name);
    auto activity = simgrid::s4u::Mailbox::by_name(mailbox)->get_async();
    return {activity};
  }
  return {};
}
