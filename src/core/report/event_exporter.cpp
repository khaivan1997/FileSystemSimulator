#include "core/report/event_exporter.hpp"

#include "core/report/event_bus.hpp"
#include "core/report/events.hpp"
#include "fs/lustre_sim/utils/utils.hpp"

#include <fstream>
#include <iomanip>
#include <sstream>
#include <stdexcept>

namespace sim::core {

namespace {

using events::AnnotationEvent;
using events::EventBus;
using events::EventVisitor;
using events::IoCorrelationEvent;
using events::JobEvent;
using events::MessageEvent;
using events::StripeIoEvent;

// Helper to convert JobEvent::Phase to string
std::string phase_to_string(JobEvent::Phase phase) {
  switch (phase) {
  case JobEvent::Phase::Start:
    return "Start";
  case JobEvent::Phase::End:
    return "End";
  case JobEvent::Phase::IoStart:
    return "IoStart";
  case JobEvent::Phase::IoEnd:
    return "IoEnd";
  default:
    return "Unknown";
  }
}

// CSV exporter visitor - exports all events
class CsvExporter final : public EventVisitor {
public:
  explicit CsvExporter(std::ofstream &out) : out_(out) {}

  void visit(const MessageEvent & /*event*/) override {
    // Skip RPC messages (too verbose for correlation analysis)
    // They are tracked in the standard simulation report
  }

  void visit(const AnnotationEvent &event) override {
    out_ << std::fixed << std::setprecision(6) << event.timestamp()
         << ",annotation," << event.actor() << "," << escape_csv(event.title())
         << "," << escape_csv(event.detail()) << "\n";
  }

  void visit(const JobEvent &event) override {
    out_ << std::fixed << std::setprecision(6) << event.timestamp() << ",job,"
         << event.actor() << "," << event.job_id() << ","
         << phase_to_string(event.phase()) << "," << escape_csv(event.detail())
         << "\n";
  }

  void visit(const IoCorrelationEvent &event) override {
    out_ << std::fixed << std::setprecision(6) << event.timestamp() << ",io,"
         << event.actor() << "," << event.job_id() << "," << event.inode()
         << "," << event.operation() << "," << event.bytes() << ","
         << (event.success() ? "1" : "0") << "," << event.duration_seconds()
         << "\n";
  }

  void visit(const StripeIoEvent &event) override {
    std::ostringstream metrics;
    metrics << "session=" << event.session_id()
            << " stripe=" << event.stripe_index()
            << " used="
            << sim::fs::lustre_sim::utils::used_over_capacity_string(
                   event.used_bytes(), event.capacity_bytes())
            << " disk_duration=" << std::fixed << std::setprecision(6)
            << event.disk_duration_seconds()
            << " cycle_duration=" << std::fixed << std::setprecision(6)
            << event.cycle_duration_seconds();
    if (!event.detail().empty())
      metrics << " detail=" << event.detail();

    out_ << std::fixed << std::setprecision(6) << event.timestamp()
         << ",stripe_io," << event.actor() << "," << event.job_id() << ","
         << event.inode() << "," << event.operation() << ","
         << (event.success() ? "1" : "0") << "," << event.bytes() << ","
         << escape_csv(metrics.str()) << "\n";
  }

private:
  std::string escape_csv(const std::string &str) {
    // Simple CSV escaping: quote strings containing commas
    if (str.find(',') != std::string::npos ||
        str.find('"') != std::string::npos) {
      std::string escaped = "\"";
      for (char c : str) {
        if (c == '"')
          escaped += "\"\""; // Escape quotes by doubling
        else
          escaped += c;
      }
      escaped += "\"";
      return escaped;
    }
    return str;
  }

  std::ofstream &out_;
};

// I/O-only exporter - exports only IoCorrelationEvent
class IoOnlyExporter final : public EventVisitor {
public:
  explicit IoOnlyExporter(std::ofstream &out) : out_(out) {}

  void visit(const MessageEvent & /*event*/) override {}
  void visit(const AnnotationEvent & /*event*/) override {}
  void visit(const JobEvent & /*event*/) override {}
  void visit(const StripeIoEvent & /*event*/) override {}

  void visit(const IoCorrelationEvent &event) override {
    out_ << std::fixed << std::setprecision(6) << event.timestamp() << ","
         << event.actor() << "," << event.job_id() << "," << event.inode()
         << "," << event.operation() << "," << event.bytes() << ","
         << (event.success() ? "1" : "0") << "," << event.duration_seconds()
         << "\n";
  }

private:
  std::ofstream &out_;
};

// Job-only exporter - exports only JobEvent
class JobOnlyExporter final : public EventVisitor {
public:
  explicit JobOnlyExporter(std::ofstream &out) : out_(out) {}

  void visit(const MessageEvent & /*event*/) override {}
  void visit(const AnnotationEvent & /*event*/) override {}
  void visit(const IoCorrelationEvent & /*event*/) override {}
  void visit(const StripeIoEvent & /*event*/) override {}

  void visit(const JobEvent &event) override {
    out_ << std::fixed << std::setprecision(6) << event.timestamp() << ","
         << event.actor() << "," << event.job_id() << ","
         << phase_to_string(event.phase()) << "," << event.detail() << "\n";
  }

private:
  std::ofstream &out_;
};

} // namespace

void export_events_csv(const std::string &filename) {
  std::ofstream out(filename);
  if (!out.is_open()) {
    throw std::runtime_error("Failed to open file for writing: " + filename);
  }

  // Write CSV header
  out << "timestamp,event_type,actor,detail1,detail2,detail3,detail4,detail5,"
         "detail6\n";

  // Export all events
  CsvExporter exporter(out);
  EventBus::instance().replay(exporter);

  out.close();
}

void export_io_correlation_csv(const std::string &filename) {
  std::ofstream out(filename);
  if (!out.is_open()) {
    throw std::runtime_error("Failed to open file for writing: " + filename);
  }

  // Write CSV header
  out << "timestamp,actor,job_id,inode,operation,bytes,success,duration_"
         "seconds\n";

  // Export only I/O events
  IoOnlyExporter exporter(out);
  EventBus::instance().replay(exporter);

  out.close();
}

void export_job_timeline_csv(const std::string &filename) {
  std::ofstream out(filename);
  if (!out.is_open()) {
    throw std::runtime_error("Failed to open file for writing: " + filename);
  }

  // Write CSV header
  out << "timestamp,actor,job_id,phase,detail\n";

  // Export only job events
  JobOnlyExporter exporter(out);
  EventBus::instance().replay(exporter);

  out.close();
}

} // namespace sim::core
