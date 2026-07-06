#include "fs/lustre_sim/basic/basic_lustre.hpp"
#include "fs/lustre_sim/constants.hpp"
#include "fs/lustre_sim/clients/elastisim_integration/client.hpp"
#include "fs/lustre_sim/config/runtime_flags.hpp"
#include "elastisim_ext/runner.hpp"
#include "core/report/event_bus.hpp"

#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <simgrid/s4u.hpp>
#include <string>
#include <string_view>
#include <vector>

namespace {

enum class SimulationMode { Integrated, Standalone, AutoSimulated };

SimulationMode parse_mode(int argc, char* argv[])
{
  if (argc >= 3) {
    const std::string_view value(argv[2]);
    if (value == "standalone")
      return SimulationMode::Standalone;
    if (value == "integrated")
      return SimulationMode::Integrated;
    if (value == "auto-simulated")
      return SimulationMode::AutoSimulated;
  }
  return SimulationMode::Integrated;
}

std::filesystem::path resolve_project_root(const std::filesystem::path& exe_dir)
{
  return std::filesystem::weakly_canonical(exe_dir / "..");
}

std::filesystem::path resolve_platform_path(const std::filesystem::path& fallback)
{
  const char* override_platform = std::getenv("FS_PLATFORM_FILE");
  if (override_platform != nullptr && *override_platform != '\0')
    return std::filesystem::path(override_platform);
  return fallback;
}

int runStandalone(int argc, char* argv[], bool spawn_autoclient)
{
  const bool lustre_enabled = sim::fs::lustre_sim::config::lustre_enabled();
  if (lustre_enabled) {
    sim::integration::ElastiSimClient::instance().initialize(
        {std::string(sim::fs::lustre_sim::defaults::MGS_MAILBOX),
         std::string(sim::fs::lustre_sim::defaults::MDS_MAILBOX)});
  }

  simgrid::s4u::Engine engine(&argc, argv);
  const auto exe_path = std::filesystem::canonical(std::filesystem::path(argv[0]));
  const auto repo_root = resolve_project_root(exe_path.parent_path());
  const auto default_platform =
      (repo_root / "config" / "standalone" / "basic_star.xml").lexically_normal();
  const auto platform_path = resolve_platform_path(default_platform);
  if (!std::filesystem::exists(platform_path)) {
    std::cerr << "[WARN] Standalone platform file not found at " << platform_path << "\n";
  }
  engine.load_platform(platform_path.string());
  if (lustre_enabled) {
    sim::core::events::publish_annotation("BasicLustre", "PlatformLoaded",
                                          platform_path.string());
  }

  sim::fs::lustre_sim::BasicLustre simulation;
  if (lustre_enabled) {
    simulation.registerActors(engine, spawn_autoclient);
    sim::core::events::publish_annotation(
        "BasicLustre", "EngineStart", "Actors registered, starting engine loop");
  }
  engine.run();
  if (lustre_enabled) {
    sim::core::events::publish_annotation("BasicLustre", "EngineStop",
                                          "Engine loop completed");
    simulation.finish();
  }
  return 0;
}

int runIntegrated(int argc, char* argv[])
{
  sim::integration::ElastiSimRunner runner;
  return runner.run(argc, argv);
}

} // namespace

int main(int argc, char* argv[])
{
  const auto mode = parse_mode(argc, argv);
  if (mode == SimulationMode::AutoSimulated)
    return runStandalone(argc, argv, true);
  if (mode == SimulationMode::Standalone)
    return runStandalone(argc, argv, false);
  return runIntegrated(argc, argv);
}
