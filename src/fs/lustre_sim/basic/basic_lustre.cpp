#include "fs/lustre_sim/basic/basic_lustre.hpp"

#include "core/my_database.hpp"
#include "core/report/event_bus.hpp"
#include "core/report/event_exporter.hpp"
#include "core/report/simulation_report.hpp"
#include "core/simulation/actor_base.hpp"
#include "fs/lustre_sim/clients/auto_client.hpp"
#include "fs/lustre_sim/config/runtime_flags.hpp"
#include "fs/lustre_sim/components/mds.hpp"
#include "fs/lustre_sim/components/mgs.hpp"
#include "fs/lustre_sim/components/oss.hpp"
#include "fs/lustre_sim/components/ost.hpp"
#include "fs/lustre_sim/constants.hpp"

#include <simgrid/s4u.hpp>
#include <xbt/parse_units.hpp>

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

#include <json.hpp>

namespace {

std::string make_oss_host_name(std::size_t index) {
  return std::string(sim::fs::lustre_sim::defaults::OSS_HOST_PREFIX) +
         std::to_string(index + 1) +
         std::string(sim::fs::lustre_sim::defaults::OSS_HOST_SUFFIX);
}

std::string make_oss_mailbox(std::size_t index) {
  return std::string(sim::fs::lustre_sim::defaults::OSS_MAILBOX_PREFIX) +
         std::to_string(index + 1);
}

std::string make_ost_name(std::size_t oss_index, std::size_t ost_index) {
  return std::string(sim::fs::lustre_sim::defaults::OST_NAME_PREFIX) +
         std::to_string(oss_index + 1) + "_" + std::to_string(ost_index + 1);
}

std::size_t resolve_ost_count(simgrid::s4u::Host *host) {
  constexpr std::size_t fallback =
      sim::fs::lustre_sim::defaults::DEFAULT_OSTS_PER_OSS;
  if (host == nullptr)
    return fallback;
  const char *value = host->get_property("ost_count");
  if (value == nullptr)
    return fallback;
  try {
    const auto parsed = static_cast<std::size_t>(std::stoul(value));
    return parsed == 0 ? fallback : parsed;
  } catch (...) {
    return fallback;
  }
}

struct OstBandwidth {
  double write_bytes_per_sec{
      sim::fs::lustre_sim::SimpleOst::DEFAULT_WRITE_BW_BYTES_PER_SEC};
  double read_bytes_per_sec{
      sim::fs::lustre_sim::SimpleOst::DEFAULT_READ_BW_BYTES_PER_SEC};
};

std::size_t parse_size_property(simgrid::s4u::Host *host, const char *property,
                                std::size_t fallback) {
  if (host == nullptr || property == nullptr)
    return fallback;
  const char *value = host->get_property(property);
  if (value == nullptr || *value == '\0')
    return fallback;
  try {
    return static_cast<std::size_t>(xbt_parse_get_size("", 0, value, ""));
  } catch (...) {
    return fallback;
  }
}

double parse_bandwidth_property(simgrid::s4u::Host *host, const char *property,
                                double fallback) {
  if (host == nullptr || property == nullptr)
    return fallback;
  const char *value = host->get_property(property);
  if (value == nullptr || *value == '\0')
    return fallback;
  try {
    return xbt_parse_get_bandwidth("", 0, value, "");
  } catch (...) {
    return fallback;
  }
}

OstBandwidth resolve_ost_bandwidth(simgrid::s4u::Host *host) {
  OstBandwidth bw{};
  bw.write_bytes_per_sec =
      parse_bandwidth_property(host, "write_bw", 0.0);
  if (bw.write_bytes_per_sec <= 0.0) {
    bw.write_bytes_per_sec = parse_bandwidth_property(
        host, "bb_write_bw",
        sim::fs::lustre_sim::SimpleOst::DEFAULT_WRITE_BW_BYTES_PER_SEC);
  }
  bw.read_bytes_per_sec =
      parse_bandwidth_property(host, "read_bw", 0.0);
  if (bw.read_bytes_per_sec <= 0.0) {
    bw.read_bytes_per_sec = parse_bandwidth_property(
        host, "bb_read_bw",
        sim::fs::lustre_sim::SimpleOst::DEFAULT_READ_BW_BYTES_PER_SEC);
  }
  return bw;
}

std::size_t resolve_ost_capacity(simgrid::s4u::Host *host) {
  return parse_size_property(host, "ost_size",
                             sim::fs::lustre_sim::SimpleOst::DEFAULT_CAPACITY_BYTES);
}

simgrid::s4u::Host *requireHost(const char *name) {
  auto *host = simgrid::s4u::Host::by_name(name);
  if (host == nullptr)
    throw std::runtime_error(std::string("host not found: ") + name);
  return host;
}

std::vector<simgrid::s4u::Host *> enumerate_oss_hosts() {
  std::vector<simgrid::s4u::Host *> hosts;
  for (std::size_t index = 0;; ++index) {
    const auto host_name = make_oss_host_name(index);
    simgrid::s4u::Host *host = nullptr;
    try {
      host = simgrid::s4u::Host::by_name(host_name.c_str());
    } catch (const std::exception &) {
      host = nullptr;
    }
    if (host == nullptr)
      break;
    hosts.push_back(host);
  }
  return hosts;
}

void load_lustre_preload(const std::string &path) {
  std::ifstream input(path);
  if (!input.is_open()) {
    throw std::runtime_error(
        "lustre configuration broken: preload file not found: " + path);
  }

  nlohmann::json config;
  try {
    input >> config;
  } catch (const std::exception &e) {
    throw std::runtime_error(
        std::string(
            "lustre configuration broken: failed to parse preload JSON: ") +
        e.what());
  }

  if (!config.contains("files") || !config["files"].is_array()) {
    throw std::runtime_error(
        "lustre configuration broken: missing required array field 'files'");
  }

  for (std::size_t file_idx = 0; file_idx < config["files"].size();
       ++file_idx) {
    const auto &entry = config["files"][file_idx];
    if (!entry.is_object()) {
      throw std::runtime_error("lustre configuration broken: files[" +
                               std::to_string(file_idx) +
                               "] must be an object");
    }
    if (!entry.contains("inode") || !entry["inode"].is_string()) {
      throw std::runtime_error("lustre configuration broken: files[" +
                               std::to_string(file_idx) +
                               "].inode must be a string");
    }
    if (!entry.contains("stripes") || !entry["stripes"].is_array()) {
      throw std::runtime_error("lustre configuration broken: files[" +
                               std::to_string(file_idx) +
                               "].stripes must be an array");
    }
    if (!entry.contains("stripe_sizes") || !entry["stripe_sizes"].is_array()) {
      throw std::runtime_error("lustre configuration broken: files[" +
                               std::to_string(file_idx) +
                               "].stripe_sizes must be an array");
    }

    const auto &stripes_json = entry["stripes"];
    const auto &sizes_json = entry["stripe_sizes"];
    if (stripes_json.size() != sizes_json.size()) {
      throw std::runtime_error("lustre configuration broken: stripes and "
                               "stripe_sizes length mismatch for inode=" +
                               entry["inode"].get<std::string>());
    }

    sim::core::FileRecord record{};
    record.exists = true;
    record.stripes.reserve(stripes_json.size());

    std::size_t total = 0;
    for (std::size_t i = 0; i < stripes_json.size(); ++i) {
      if (!stripes_json[i].is_string()) {
        throw std::runtime_error("lustre configuration broken: stripe name "
                                 "must be string for inode=" +
                                 entry["inode"].get<std::string>());
      }
      if (!sizes_json[i].is_number_unsigned()) {
        throw std::runtime_error("lustre configuration broken: stripe size "
                                 "must be unsigned for inode=" +
                                 entry["inode"].get<std::string>());
      }
      const std::string ost_name = stripes_json[i].get<std::string>();
      const std::size_t stripe_size = sizes_json[i].get<std::size_t>();
      record.stripes.push_back({ost_name, stripe_size});
      total += stripe_size;
    }

    if (entry.contains("size_bytes") &&
        entry["size_bytes"].is_number_unsigned())
      record.size_bytes = entry["size_bytes"].get<std::size_t>();
    else
      record.size_bytes = total;

    sim::core::MyDatabase::instance().upsertFile(
        entry["inode"].get<std::string>(), record);
  }
}

std::unordered_map<std::string, std::size_t> build_ost_usage() {
  std::unordered_map<std::string, std::size_t> usage;
  sim::core::MyDatabase::instance().forEachRecord(
      [&](const std::string &, const sim::core::FileRecord &record) {
        for (const auto &stripe : record.stripes) {
          usage[stripe.ost_name] += stripe.stripe_size_bytes;
        }
      });
  return usage;
}

std::size_t saturating_multiply(std::size_t lhs, std::size_t rhs) {
  if (lhs == 0 || rhs == 0)
    return 0;
  if (lhs > std::numeric_limits<std::size_t>::max() / rhs)
    return std::numeric_limits<std::size_t>::max();
  return lhs * rhs;
}

} // namespace

namespace sim::fs::lustre_sim {

void BasicLustre::registerActors(simgrid::s4u::Engine &engine,
                                 bool spawn_autoclient) {
  if (!sim::fs::lustre_sim::config::lustre_enabled())
    return;

  load_lustre_preload("config/lustre.json");
  const auto ost_usage = build_ost_usage();

  auto *host_mgs = requireHost("mgs_host");
  auto *host_mds = requireHost("mds_host");
  simgrid::s4u::Host *host_client =
      requireHost(sim::fs::lustre_sim::defaults::CLIENT_HOST_NAME.data());

  const auto oss_hosts = enumerate_oss_hosts();
  std::vector<std::size_t> ost_counts;
  ost_counts.reserve(oss_hosts.size());
  std::size_t total_osts = 0;
  for (auto *host : oss_hosts) {
    const std::size_t count = resolve_ost_count(host);
    ost_counts.push_back(count);
    total_osts += count;
  }

  sim::core::events::publish_annotation(
      "BasicLustre", "ClusterLayout",
      "OSS active=" + std::to_string(oss_hosts.size()) +
          ", OSS discovered=" + std::to_string(oss_hosts.size()) +
          ", OSTs=" + std::to_string(total_osts));

  MgsParams mgs_params{};
  mgs_params.expected_oss_hosts = oss_hosts.size();
  auto mgs = std::make_shared<MgsActor>(std::string(defaults::MGS_MAILBOX),
                                        host_mgs, mgs_params);

  MdsParams mds_params{};
  auto mds = std::make_shared<MdsActor>(std::string(defaults::MDS_MAILBOX),
                                        host_mds, mds_params);

  OssParams oss_params{};
  oss_params.mds_mailbox = std::string(defaults::MDS_MAILBOX);

  std::shared_ptr<AutoClient> client;
  if (spawn_autoclient) {
    AutoClient::Config client_params{};
    client_params.mgs_mailbox = std::string(defaults::MGS_MAILBOX);
    const std::size_t configured_session_target =
        client_params.session_target > 0 ? client_params.session_target
                                         : AutoClient::kDefaultSessionTarget;
    const std::size_t session_target =
        std::max<std::size_t>(1, configured_session_target);
    const std::size_t stripes_available = total_osts == 0 ? 1 : total_osts;
    const std::size_t default_capacity =
        sim::fs::lustre_sim::SimpleOst::DEFAULT_CAPACITY_BYTES;
    if (default_capacity == std::numeric_limits<std::size_t>::max()) {
      // Unlimited OST capacity means "fill until capacity" is undefined.
      // Keep standalone auto-client target finite and stable.
      client_params.desired_file_bytes = saturating_multiply(
          AutoClient::kDefaultDesiredFileBytes, stripes_available);
    } else {
      const std::size_t per_stripe_goal = (default_capacity / session_target) + 1;
      client_params.desired_file_bytes =
          saturating_multiply(per_stripe_goal, stripes_available);
    }
    client = std::make_shared<AutoClient>(std::string(defaults::CLIENT_MAILBOX),
                                          host_client, client_params);

    sim::core::events::publish_annotation(
        "BasicLustre", "ClientConfig",
        "sessions=" + std::to_string(session_target) + ", target_bytes=" +
            std::to_string(client_params.desired_file_bytes));
  }

  engine.add_actor(defaults::MGS_MAILBOX.data(), host_mgs,
                   [mgs]() { mgs->run(); });
  engine.add_actor(defaults::MDS_MAILBOX.data(), host_mds,
                   [mds]() { mds->run(); });

  for (std::size_t oss_index = 0; oss_index < oss_hosts.size(); ++oss_index) {
    const auto mailbox = make_oss_mailbox(oss_index);
    auto *host = oss_hosts[oss_index];

    const std::size_t ost_count =
        ost_counts.empty() ? resolve_ost_count(host) : ost_counts[oss_index];
    const auto ost_bandwidth = resolve_ost_bandwidth(host);
    const auto ost_capacity = resolve_ost_capacity(host);
    std::vector<std::unique_ptr<sim::storage::OstBase>> oss_disks;
    oss_disks.reserve(ost_count);
    for (std::size_t disk_index = 0; disk_index < ost_count; ++disk_index) {
      const auto ost_name = make_ost_name(oss_index, disk_index);
      auto disk = std::make_unique<SimpleOst>(
          ost_name, host, ost_capacity,
          ost_bandwidth.write_bytes_per_sec, ost_bandwidth.read_bytes_per_sec);
      const auto usage_it = ost_usage.find(ost_name);
      if (usage_it != ost_usage.end())
        disk->set_used_bytes(usage_it->second);
      oss_disks.emplace_back(std::move(disk));
    }

    auto oss = std::make_shared<OssActor>(mailbox, host, std::move(oss_disks),
                                          oss_params);
    engine.add_actor(mailbox, host, [oss]() { oss->run(); });
  }
  if (spawn_autoclient) {
    engine.add_actor(defaults::CLIENT_MAILBOX.data(), host_client,
                     [client]() { client->run(); });
  } else {
    engine.add_actor("ClientAnchor", host_client,
                     []() { simgrid::s4u::this_actor::sleep_for(1e9); });
  }
}

void BasicLustre::finish() {
  if (!sim::fs::lustre_sim::config::lustre_enabled())
    return;

  const auto report = sim::core::build_simulation_report();
  std::cout << "\n==== Lustre Simulation Report ====\n" << report << std::endl;

  // Export correlation events if requested
  const char *export_path = std::getenv("FS_EXPORT_EVENTS");
  if (export_path != nullptr && *export_path != '\0') {
    try {
      sim::core::export_events_csv(export_path);
      std::cerr << "Exported correlation events to: " << export_path << "\n";
    } catch (const std::exception &e) {
      std::cerr << "Warning: Failed to export events: " << e.what() << "\n";
    }
  }

  sim::core::events::EventBus::instance().clear();
}

} // namespace sim::fs::lustre_sim
