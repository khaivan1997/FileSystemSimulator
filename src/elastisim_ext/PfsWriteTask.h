/*
 * =============================================================================
 * EXTENSION (patched header) - src/elastisim_ext/PfsWriteTask.h
 * =============================================================================
 *
 * Original file: external/elastisim/src/tasks/PfsWriteTask.h
 *
 * WHAT WAS WRONG / WHY PATCHED:
 *   The upstream PfsWriteTask cannot carry the extra per-task parameters
 *   (inode, requestLayouts, mode) that our Lustre integration needs. Its
 *   execute()/executeAsync() are const, so the parsed overrides must be stored
 *   on the object and set right after construction by the patched parser
 *   (src/elastisim_ext/utility.cpp).
 *
 * WHAT CHANGED (vs upstream):
 *   - Added `#include "pfs_task_ext.hpp"`.
 *   - Added a `sim::elastisim_ext::PfsRequestOverrides overrides_` member plus
 *     `setOverrides()` / `overrides()` accessors.
 *   Constructor and execute signatures are otherwise identical to upstream so
 *   the shared task-creation template keeps working.
 *
 * This header replaces the upstream one via include-path ordering (the
 * src/elastisim_ext directory is searched BEFORE external/.../src/tasks).
 * =============================================================================
 */

#ifndef ELASTISIM_PFSWRITETASK_H
#define ELASTISIM_PFSWRITETASK_H

#include <vector>
#include "IoTask.h"
#include "pfs_task_ext.hpp"

class PfsWriteTask : public IoTask {

private:
	sim::elastisim_ext::PfsRequestOverrides overrides_;

public:
	PfsWriteTask(const std::string& name, const std::string& iterations, bool synchronized, bool asynchronous,
				 const std::optional<std::vector<double>>& ioSizes, const std::optional<std::string>& ioModel,
				 const std::optional<std::vector<double>>& bandwidths, const std::string& bandwidthModel,
				 VectorPattern ioPattern);

	void setOverrides(sim::elastisim_ext::PfsRequestOverrides overrides) { overrides_ = std::move(overrides); }

	[[nodiscard]] const sim::elastisim_ext::PfsRequestOverrides& overrides() const { return overrides_; }

	void execute(const Node* node, const Job* job, const std::vector<Node*>& nodes, int rank,
				 simgrid::s4u::BarrierPtr barrier) const override;

	[[nodiscard]] std::vector<simgrid::s4u::ActivityPtr>
	executeAsync(const Node* node, const Job* job, const std::vector<Node*>& nodes, int rank) const override;

};


#endif //ELASTISIM_PFSWRITETASK_H
