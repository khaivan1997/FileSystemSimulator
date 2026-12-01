/*
 * =============================================================================
 * EXTENSION - src/elastisim_ext/runner.hpp
 * =============================================================================
 *
 * PURPOSE:
 *   Header for ElastiSimRunner, which orchestrates the combined simulation
 *   of Lustre filesystem and ElastiSim job scheduling.
 *
 * NOTE:
 *   This is a NEW file (not a patch), providing integration between
 *   our Lustre simulator and ElastiSim.
 *
 * =============================================================================
 */

#pragma once

#include <memory>
#include <string>

namespace sim::fs::lustre_sim {
class BasicLustre;
}

namespace sim::integration {

class ElastiSimRunner {
public:
  ElastiSimRunner();

  int run(int argc, char *argv[]);

private:
  std::unique_ptr<sim::fs::lustre_sim::BasicLustre> fs_simulator_;
};

} // namespace sim::integration
