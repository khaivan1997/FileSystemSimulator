/*
 * =============================================================================
 * EXTENSION - src/elastisim_ext/pfs_task_ext.hpp
 * =============================================================================
 *
 * PURPOSE:
 *   Shared, dependency-light carrier for the extra per-task parameters that our
 *   patched workload parser (src/elastisim_ext/utility.cpp) reads for PFS
 *   read/write tasks and injects into PfsReadTask / PfsWriteTask.
 *
 *   These overrides flow from the workload JSON into ElastiSimIoDescriptor at
 *   task execution time:
 *     - inode           -> descriptor.inode (fallback: job-<id>-rank-<rank>)
 *     - requestLayouts  -> descriptor.requested_layout (MDS honors it)
 *     - mode == hercules-> Hercules migration (write task only)
 *
 *   Kept free of SimGrid / Lustre message headers so it can live inside the
 *   task class headers without pulling heavy dependencies.
 * =============================================================================
 */

#ifndef ELASTISIM_EXT_PFS_TASK_EXT_HPP
#define ELASTISIM_EXT_PFS_TASK_EXT_HPP

#include <cstddef>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace sim::elastisim_ext {

// Layout hint: one requested stripe/extent placed on a named OST.
// Maps to sim::fs::lustre_sim::msg::MetadataRequest::RequestedStripe.
struct  PfsRequestedStripe {
  std::string ost_name;
  std::size_t extent_bytes{0};
};

// Operation/strategy selected via the task "mode" field.
// Normal   -> plain read/write, no migration.
// Migrate  -> layout migration using the Normal same-inode transaction strategy.
// Hercules -> layout migration using the server-side Hercules strategy.
// Migrate and Hercules are valid on write tasks only.
enum class PfsMode { Normal, Migrate, Hercules };

struct PfsRequestOverrides {
  std::optional<std::string> inode;
  // 0 means no session timeout; no implicit fallback is applied.
  double session_timeout_seconds{0.0};
  std::vector<PfsRequestedStripe> requested_layout;
  PfsMode mode{PfsMode::Normal};
};

} // namespace sim::elastisim_ext

#endif // ELASTISIM_EXT_PFS_TASK_EXT_HPP
