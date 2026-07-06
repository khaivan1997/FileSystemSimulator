#pragma once

#include "core/report/events.hpp"

#include <cstdint>
#include <string>
#include <unordered_map>

namespace sim::fs::lustre_sim {

/**
 * Aggregates per-job I/O statistics from IoCorrelationEvent instances.
 * Implements EventVisitor to process the EventBus history.
 * Aligns with Lustre's jobstats feature (Manual Section 12.2).
 */
struct JobStatsEntry {
  std::uint64_t read_bytes = 0;
  std::uint64_t write_bytes = 0;
  std::uint64_t read_ops = 0;
  std::uint64_t write_ops = 0;
};

using JobStatsMap = std::unordered_map<std::string, JobStatsEntry>;

/**
 * EventVisitor that aggregates job statistics from I/O correlation events.
 * Usage: Create instance, call processEvents(eventBus), then getStats().
 */
class JobStatsTracker : public sim::core::events::EventVisitor {
public:
  JobStatsTracker() = default;

  // EventVisitor interface - ignore events we don't care about
  void visit(const sim::core::events::MessageEvent &) override {}
  void visit(const sim::core::events::AnnotationEvent &) override {}
  void visit(const sim::core::events::JobEvent &) override {}
  void visit(const sim::core::events::StripeIoEvent &) override {}

  // Aggregate stats from I/O correlation events
  void visit(const sim::core::events::IoCorrelationEvent &event) override {
    const std::string &job_id = event.job_id();
    if (job_id.empty()) {
      return; // Skip events without job_id
    }

    auto &entry = stats_[job_id];
    const std::string &op = event.operation();
    const std::size_t bytes = event.bytes();

    if (op == "Read") {
      entry.read_ops++;
      entry.read_bytes += bytes;
    } else if (op == "Write") {
      entry.write_ops++;
      entry.write_bytes += bytes;
    }
  }

  /**
   * Process all events from the EventBus to build statistics.
   * Call this after simulation completes.
   */
  template <typename EventBusType> void processEvents(const EventBusType &bus) {
    const auto &history = bus.history();
    for (const auto &event_ptr : history) {
      event_ptr->accept(*this);
    }
  }

  /**
   * Get aggregated statistics.
   */
  const JobStatsMap &getStats() const { return stats_; }

  /**
   * Clear all statistics.
   */
  void reset() { stats_.clear(); }

  /**
   * Check if any stats have been recorded.
   */
  bool empty() const { return stats_.empty(); }

private:
  JobStatsMap stats_;
};

} // namespace sim::fs::lustre_sim
