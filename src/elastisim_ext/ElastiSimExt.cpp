/*
 * =============================================================================
 * EXTENSION - src/elastisim_ext/ElastiSimExt.cpp
 * =============================================================================
 *
 * PURPOSE:
 *   Register ElastiSim actors on a shared SimGrid engine without running it.
 *   This enables concurrent execution with the Lustre simulator.
 *
 * =============================================================================
 */

#include "elastisim_ext/ElastiSimExt.hpp"

#include <simgrid/s4u.hpp>
#include <xbt/parse_units.hpp>

#include <fstream>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "Configuration.h"
#include "JobSubmitter.h"
#include "Node.h"
#include "PlatformManager.h"
#include "Scheduler.h"
#include "Sensing.h"
#include "SimulationEngine.h"
#include "core/simulation/logging.hpp"

XBT_LOG_NEW_DEFAULT_CATEGORY(ElastiSimExt, "ElastiSim integration extension");

namespace sim::integration {

namespace {

std::string getPropertyIfExists(const char *property) {
  if (property == nullptr)
    return {};
  return {property};
}

bool is_lustre_host_name(const std::string &name) {
  if (name == "mgs_host" || name == "mds_host" || name == "client1_host")
    return true;
  return name.rfind("oss_", 0) == 0;
}

} // namespace

void ElastiSimExt::registerActors(simgrid::s4u::Engine &engine, int argc,
                                  char *argv[]) {
  if (argc < 2 || argv[1] == nullptr || *argv[1] == '\0')
    throw std::runtime_error("ElastiSim configuration file argument missing");

  Configuration::init(argv[1]);

  static std::ofstream nodeUtilization;
  nodeUtilization = std::ofstream(
      Configuration::get("node_utilization").get<std::string>());
  nodeUtilization << "Time,Node,State,Running jobs,Expected jobs" << std::endl;

  static std::ofstream taskTimes;
  if (Configuration::getBoolIfExists("log_task_times")) {
    taskTimes = std::ofstream(
        Configuration::get("task_times").get<std::string>());
    taskTimes << "Time,Job,Node,Task,Duration" << std::endl;
  } else {
    taskTimes.close();
  }

  const std::vector<s4u_Host *> &hosts = engine.get_all_hosts();
  const std::size_t host_count = hosts.size();
  SIM_LOG_INFO("ElastiSimExt", "discovered hosts=%zu", host_count);
  std::vector<s4u_Host *> filteredHosts;
  std::vector<s4u_Host *> filteredPfs;

  s4u_Host *masterHost = nullptr;
  for (const auto &host : hosts) {
    if (getPropertyIfExists(host->get_property("batch_system")) == "true") {
      if (!masterHost) {
        masterHost = host;
      } else {
        xbt_die("Batch system host already specified");
      }
    } else if (getPropertyIfExists(host->get_property("pfs_host")) == "true") {
      filteredPfs.push_back(host);
    } else if (!is_lustre_host_name(host->get_name())) {
      filteredHosts.push_back(host);
    }
  }

  std::vector<std::unique_ptr<Node>> nodes;
  int id = 0;
  for (const auto &host : filteredHosts) {
    const std::string &hostname = host->get_name();

    std::vector<s4u_Host *> pfsTargets;
    if (host->get_property("pfs_targets")) {
      std::stringstream stream(host->get_property("pfs_targets"));
      while (stream.good()) {
        std::string pfsHostname;
        getline(stream, pfsHostname, ',');
        pfsTargets.push_back(engine.host_by_name(pfsHostname));
      }
    } else {
      pfsTargets = filteredPfs;
    }

    int numGpus = 0;
    long flopsPerGpu = 0;
    long gpuToGpuBandwidth = 0;
    if (host->get_property("num_gpus")) {
      numGpus = std::stoi(host->get_property("num_gpus"));
      flopsPerGpu = static_cast<long>(xbt_parse_get_speed(
          "", 0, host->get_property("flops_per_gpu"), ""));
      if (numGpus > 1) {
        gpuToGpuBandwidth = static_cast<long>(xbt_parse_get_bandwidth(
            "", 0, host->get_property("gpu_to_gpu_bw"), ""));
      }
    }
    std::vector<std::unique_ptr<Gpu>> gpus;
    gpus.reserve(numGpus);
    for (int i = 0; i < numGpus; ++i) {
      gpus.push_back(std::make_unique<Gpu>(i, flopsPerGpu, host));
    }

    if (getPropertyIfExists(host->get_property("node_local_bb")) == "true") {
      const char *read_bandwidth = host->get_property("bb_read_bw");
      const char *write_bandwidth = host->get_property("bb_write_bw");
      SIM_LOG_INFO("ElastiSimExt",
                   "host=%s node-local-bb bb_read_bw=%s bb_write_bw=%s",
                   hostname.c_str(),
                   read_bandwidth == nullptr ? "<null>" : read_bandwidth,
                   write_bandwidth == nullptr ? "<null>" : write_bandwidth);
      s4u_Disk *disk = host->create_disk("BurstBuffer@" + hostname,
                                         read_bandwidth, write_bandwidth);
      disk->seal();
      if (getPropertyIfExists(host->get_property("wide_striping")) == "true") {

        double flopsPerByte = 0;
        if (host->get_property("flops_per_byte")) {
          flopsPerByte =
              xbt_parse_get_speed("", 0, host->get_property("flops_per_byte"),
                                  "");
        }
        nodes.emplace_back(std::make_unique<Node>(
            id++, COMPUTE_NODE_WITH_WIDE_STRIPED_BB, host, disk, pfsTargets,
            flopsPerByte, std::move(gpus), gpuToGpuBandwidth, nodeUtilization,
            taskTimes));
      } else {
        nodes.emplace_back(std::make_unique<Node>(
            id++, COMPUTE_NODE_WITH_BB, host, disk, pfsTargets, 0,
            std::move(gpus), gpuToGpuBandwidth, nodeUtilization, taskTimes));
      }
    } else {
      nodes.emplace_back(std::make_unique<Node>(
          id++, COMPUTE_NODE, host, nullptr, pfsTargets, 0, std::move(gpus),
          gpuToGpuBandwidth, nodeUtilization, taskTimes));
    }
  }

  PlatformManager::init(std::move(nodes));

  if (!masterHost) {
    masterHost = hosts.front();
  }
  s4u_Actor::create("JobSubmitter", masterHost, JobSubmitter());
  s4u_Actor::create("SimulationEngine", masterHost, SimulationEngine());
  s4u_Actor::create("Scheduler", masterHost, Scheduler(masterHost));
  if (Configuration::getBoolIfExists("sensing")) {
    s4u_Actor::create("Sensing", masterHost, Sensing());
  }
}

} // namespace sim::integration
