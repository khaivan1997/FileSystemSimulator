/*
 * This file is part of the ElastiSim software.
 *
 * Copyright (c) 2022, Technical University of Darmstadt, Germany
 *
 * This software may be modified and distributed under the terms of the 3-Clause
 * BSD License. See the LICENSE file in the base directory for details.
 *
 * =============================================================================
 * PATCHED VERSION - src/elastisim_ext/Sensing.cpp
 * =============================================================================
 *
 * Original file: external/elastisim/src/system/Sensing.cpp
 *
 * PROBLEM:
 *   On macOS with newer Xcode SDKs (15.1+), std::ofstream constructors become
 *   ambiguous when passed a nlohmann::json value. nlohmann::json can implicitly
 *   convert to both std::string and std::filesystem::path, and std::ofstream
 *   has constructors for both types.
 *
 * FIX:
 *   Explicitly convert JSON values to std::string before passing to
 *   std::ofstream, using the shared helper in elastisim_ext/json_compat.hpp.
 *
 * PROBLEM 2:
 *   When every non-loopback link is a configured PFS link (same-network test
 *   cases), numberOfLinks is 0 and network_activity was written as 0/0 = nan.
 *   Empty node lists and zero PFS bandwidth had the same division/pop_back
 *   hazards.
 *
 * FIX 2:
 *   network_activity and the relative PFS columns write 0 when the divisor is
 *   0, and the pop_back calls on the comma-joined strings are guarded.
 *
 * =============================================================================
 */

#include "Sensing.h"

#include <fstream>
#include <simgrid/s4u.hpp>

#include "Configuration.h"
#include "Node.h"
#include "PlatformManager.h"
#include "elastisim_ext/json_compat.hpp"

XBT_LOG_NEW_DEFAULT_CATEGORY(Sensing, "Messages within the Sensing actor");

Sensing::Sensing() : sensingInterval(Configuration::get("sensing_interval")) {}

void Sensing::operator()() const {

	s4u_Actor::self()->daemonize();

	simgrid::s4u::Engine* engine = simgrid::s4u::Engine::get_instance();
	// FIX: Use explicit JSON->string conversion to avoid ambiguous ofstream ctors.
	std::ofstream cpuUtilization(sim::integration::json_to_string(
			Configuration::get("cpu_utilization")));
	std::ofstream networkActivity(sim::integration::json_to_string(
			Configuration::get("network_activity")));
	std::ofstream pfsUtilization(sim::integration::json_to_string(
			Configuration::get("pfs_utilization")));
	std::ofstream gpuUtilization(sim::integration::json_to_string(
			Configuration::get("gpu_utilization")));

	std::vector<Node*> nodes;
	std::vector<simgrid::s4u::Link*> links;

	std::string nodeNames;
	for (const auto& node: PlatformManager::getComputeNodes()) {
		nodeNames += node->getHostName() + ",";
		nodes.push_back(node);
	}
	if (!nodeNames.empty()) {
		nodeNames.pop_back();
	}

	std::vector<std::string> pfsReadLinks = Configuration::get("pfs_read_links");
	std::vector<std::string> pfsWriteLinks = Configuration::get("pfs_write_links");
	for (const auto& link: engine->get_all_links()) {
		std::string linkName = link->get_name();
		if (linkName.find("loopback") == std::string::npos &&
			linkName.find("_limiter") == std::string::npos &&
			std::find(std::begin(pfsReadLinks), std::end(pfsReadLinks), linkName) == std::end(pfsReadLinks) &&
			std::find(std::begin(pfsWriteLinks), std::end(pfsWriteLinks), linkName) == std::end(pfsWriteLinks)) {
			links.push_back(link);
		}
	}
	size_t numberOfLinks = links.size();

	double pfsReadBandwidth = PlatformManager::getPfsReadBandwidth();
	double pfsWriteBandwidth = PlatformManager::getPfsWriteBandwidth();

	cpuUtilization << "Time," << nodeNames << std::endl;
	networkActivity << "Time,Utilization" << std::endl;
	pfsUtilization << "Time,Read,Write,Read (rel.),Write (rel.)" << std::endl;
	gpuUtilization << "Time," << nodeNames << std::endl;

	double time;
	double networkUsage;
	double pfsRead;
	double pfsWrite;
	std::string nodeCpuUtilizations;
	std::string nodeGpuUtilizations;

	while (simgrid::s4u::this_actor::get_host()->is_on()) {

		time = simgrid::s4u::Engine::get_clock();

		cpuUtilization << time << ",";
		gpuUtilization << time << ",";
		for (const auto& node: nodes) {
			s4u_Host* host = node->getHost();
			nodeCpuUtilizations += std::to_string(host->get_load() / host->get_speed()) + ",";
			std::vector<const Gpu*> gpus = node->getGpus();
			double totalGpuUtilization = 0;
			for (const auto& gpu: gpus) {
				totalGpuUtilization += gpu->getUtilization();
			}
			nodeGpuUtilizations += gpus.empty() ? "0," : std::to_string(totalGpuUtilization / gpus.size()) + ",";
		}
		if (!nodeCpuUtilizations.empty()) {
			nodeCpuUtilizations.pop_back();
		}
		cpuUtilization << nodeCpuUtilizations << std::endl;
		nodeCpuUtilizations.clear();
		if (!nodeGpuUtilizations.empty()) {
			nodeGpuUtilizations.pop_back();
		}
		gpuUtilization << nodeGpuUtilizations << std::endl;
		nodeGpuUtilizations.clear();

		networkUsage = 0;
		for (const auto& link: links) {
			networkUsage += link->get_load() / link->get_bandwidth();
		}
		networkActivity << time << ",";
		// All links can be PFS links (same-network case); report 0 instead of NaN.
		networkActivity << (numberOfLinks > 0 ? networkUsage / numberOfLinks : 0.0) << std::endl;

		pfsRead = PlatformManager::getPfsReadUtilization();
		pfsWrite = PlatformManager::getPfsWriteUtilization();

		pfsUtilization << time << ",";
		pfsUtilization << pfsRead << ",";
		pfsUtilization << pfsWrite << ",";
		pfsUtilization << (pfsReadBandwidth > 0 ? pfsRead / pfsReadBandwidth : 0.0) << ",";
		pfsUtilization << (pfsWriteBandwidth > 0 ? pfsWrite / pfsWriteBandwidth : 0.0) << std::endl;

		simgrid::s4u::this_actor::sleep_for(sensingInterval);
	}
}
