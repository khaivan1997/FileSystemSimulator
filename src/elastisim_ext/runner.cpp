/*
 * =============================================================================
 * EXTENSION - src/elastisim_ext/runner.cpp
 * =============================================================================
 *
 * PURPOSE:
 *   Custom runner that initializes both the Lustre file system simulator
 *   and ElastiSim. This orchestrates the simulation startup sequence,
 *   ensuring the filesystem layer is ready before ElastiSim jobs begin.
 *
 * NOTE:
 *   This is a NEW file (not a patch), providing integration between
 *   our Lustre simulator and ElastiSim.
 *
 * =============================================================================
 */

#include "elastisim_ext/runner.hpp"

#include "fs/lustre_sim/basic/basic_lustre.hpp"
#include "core/report/event_bus.hpp"
#include "core/simulation/logging.hpp"
#include "elastisim_ext/ElastiSimExt.hpp"
#include "fs/lustre_sim/clients/elastisim_integration/client.hpp"
#include "fs/lustre_sim/config/runtime_flags.hpp"
#include "fs/lustre_sim/constants.hpp"

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <simgrid/s4u.hpp>

#include <json.hpp>

namespace sim::integration {

XBT_LOG_NEW_DEFAULT_CATEGORY(ElastiSimRunner,
                             "Messages within ElastiSim runner");

namespace {

std::filesystem::path resolve_project_root(const std::filesystem::path &exe_dir) {
  return std::filesystem::weakly_canonical(exe_dir / "..");
}

std::filesystem::path resolve_platform_path(
    const std::filesystem::path &fallback, const char *config_file) {
  const char *override_platform = std::getenv("FS_PLATFORM_FILE");
  if (override_platform != nullptr && *override_platform != '\0')
    return std::filesystem::path(override_platform);

  if (config_file != nullptr && *config_file != '\0') {
    try {
      std::ifstream stream(config_file);
      const nlohmann::json config = nlohmann::json::parse(stream);
      if (config.contains("platform_file") &&
          config["platform_file"].is_string()) {
        const std::filesystem::path configured_platform =
            config["platform_file"].get<std::string>();
        if (configured_platform.is_absolute())
          return configured_platform;

        const auto from_working_directory =
            std::filesystem::weakly_canonical(configured_platform);
        if (std::filesystem::exists(from_working_directory))
          return from_working_directory;

        const auto config_path =
            std::filesystem::weakly_canonical(std::filesystem::path(config_file));
        return (config_path.parent_path() / configured_platform).lexically_normal();
      }
    } catch (const std::exception &error) {
      SIM_LOG_WARN("ElastiSimRunner",
                   "unable to read platform_file from config=%s: %s",
                   config_file, error.what());
    }
  }

  return fallback;
}

} // namespace

ElastiSimRunner::ElastiSimRunner()
    : fs_simulator_(std::make_unique<sim::fs::lustre_sim::BasicLustre>()) {}

int ElastiSimRunner::run(int argc, char *argv[]) {
  const bool lustre_enabled = sim::fs::lustre_sim::config::lustre_enabled();
  if (lustre_enabled) {
    sim::integration::ElastiSimClient::instance().initialize(
        {std::string(sim::fs::lustre_sim::defaults::MGS_MAILBOX),
         std::string(sim::fs::lustre_sim::defaults::MDS_MAILBOX)});
  }

  simgrid::s4u::Engine engine(&argc, argv);
  simgrid::s4u::Engine::set_config("host/model:ptask_L07");

  const auto exe_path = std::filesystem::canonical(std::filesystem::path(argv[0]));
  const auto repo_root = resolve_project_root(exe_path.parent_path());
  const auto default_platform =
      (repo_root / "config" / "integrated" / "cluster_star.xml").lexically_normal();
  const char *config_file = argc >= 2 ? argv[1] : nullptr;
  const auto platform_path = resolve_platform_path(default_platform, config_file);
  const std::string platform_path_string = platform_path.string();
  SIM_LOG_INFO("ElastiSimRunner", "loading platform path=%s exists=%s",
               platform_path_string.c_str(),
               std::filesystem::exists(platform_path) ? "true" : "false");
  if (!std::filesystem::exists(platform_path)) {
    std::cerr << "[WARN] Integrated platform file not found at " << platform_path
              << "\n";
  }
  engine.load_platform(platform_path_string);
  const std::size_t loaded_host_count = engine.get_all_hosts().size();
  SIM_LOG_INFO("ElastiSimRunner", "platform loaded hosts=%zu",
               loaded_host_count);
  if (lustre_enabled) {
    sim::core::events::publish_annotation("BasicLustre", "PlatformLoaded",
                                          platform_path.string());
    sim::integration::ElastiSimClient::instance().startWorker(
        std::string(sim::fs::lustre_sim::defaults::CLIENT_HOST_NAME));
    SIM_LOG_INFO("ElastiSimRunner", "pre-started ElastiSimClientWorker on %s",
                 sim::fs::lustre_sim::defaults::CLIENT_HOST_NAME.data());
  }

  if (lustre_enabled)
    fs_simulator_->registerActors(engine);
  if (argc < 2 || argv[1] == nullptr || *argv[1] == '\0') {
    std::cerr << "[WARN] Missing ElastiSim config argument; running Lustre-only "
                 "on integrated platform\n";
  } else {
    ElastiSimExt::registerActors(engine, argc, argv);
  }

  if (lustre_enabled) {
    sim::core::events::publish_annotation(
        "BasicLustre", "EngineStart", "Actors registered, starting engine loop");
  }
  engine.run();
  if (lustre_enabled) {
    sim::core::events::publish_annotation("BasicLustre", "EngineStop",
                                          "Engine loop completed");
    fs_simulator_->finish();
  }
  return 0;
}

} // namespace sim::integration
