#pragma once

namespace simgrid::s4u {
class Engine;
} // namespace simgrid::s4u

namespace sim::integration {

class ElastiSimExt {
public:
  static void registerActors(simgrid::s4u::Engine &engine, int argc,
                             char *argv[]);
};

} // namespace sim::integration
