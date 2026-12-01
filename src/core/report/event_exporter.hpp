#pragma once

#include <string>

namespace sim::core {

// Export all events to CSV format for analysis
void export_events_csv(const std::string &filename);

// Export only I/O correlation events
void export_io_correlation_csv(const std::string &filename);

// Export job timeline events
void export_job_timeline_csv(const std::string &filename);

} // namespace sim::core
