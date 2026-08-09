#pragma once

namespace simgrid::s4u {
class Host;
class Engine;
} // namespace simgrid::s4u

namespace sim::fs::lustre_sim {

class BasicLustre {
public:
  void registerActors(simgrid::s4u::Engine &engine);
  void finish();
};

} // namespace sim::fs::lustre_sim
