#pragma once

#include <simgrid/s4u.hpp>

#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>

namespace sim::core::events {

class EventVisitor;

class Event {
public:
  explicit Event(std::string actor)
      : timestamp_(simgrid::s4u::Engine::get_clock()),
        actor_(std::move(actor)) {}
  virtual ~Event() = default;

  double timestamp() const { return timestamp_; }
  const std::string &actor() const { return actor_; }

  virtual void accept(EventVisitor &visitor) const = 0;

protected:
  double timestamp_{0.0};
  std::string actor_;
};

enum class MessageDirection { Send, Receive };

class MessageEvent final : public Event {
public:
  MessageEvent(std::string actor, MessageDirection direction, std::string peer,
               std::uint64_t message_id, std::string payload_summary)
      : Event(std::move(actor)), direction_(direction), peer_(std::move(peer)),
        message_id_(message_id), payload_summary_(std::move(payload_summary)) {}

  MessageDirection direction() const { return direction_; }
  const std::string &peer() const { return peer_; }
  std::uint64_t message_id() const { return message_id_; }
  const std::string &payload_summary() const { return payload_summary_; }

  void accept(EventVisitor &visitor) const override;

private:
  MessageDirection direction_;
  std::string peer_;
  std::uint64_t message_id_{0};
  std::string payload_summary_;
};

class AnnotationEvent final : public Event {
public:
  AnnotationEvent(std::string actor, std::string title, std::string detail)
      : Event(std::move(actor)), title_(std::move(title)),
        detail_(std::move(detail)) {}

  const std::string &title() const { return title_; }
  const std::string &detail() const { return detail_; }

  void accept(EventVisitor &visitor) const override;

private:
  std::string title_;
  std::string detail_;
};

// ElastiSim job lifecycle event for correlating compute and I/O
class JobEvent final : public Event {
public:
  enum class Phase { Start, End, IoStart, IoEnd };

  JobEvent(std::string actor, std::string job_id, Phase phase,
           std::string detail = "")
      : Event(std::move(actor)), job_id_(std::move(job_id)), phase_(phase),
        detail_(std::move(detail)) {}

  const std::string &job_id() const { return job_id_; }
  Phase phase() const { return phase_; }
  const std::string &detail() const { return detail_; }

  void accept(EventVisitor &visitor) const override;

private:
  std::string job_id_;
  Phase phase_;
  std::string detail_;
};

// Lustre I/O correlation event linking ElastiSim jobs to file system operations
class IoCorrelationEvent final : public Event {
public:
  IoCorrelationEvent(std::string actor, std::string job_id, std::string inode,
                     std::size_t bytes, std::string operation, bool success,
                     double duration_seconds)
      : Event(std::move(actor)), job_id_(std::move(job_id)),
        inode_(std::move(inode)), bytes_(bytes),
        operation_(std::move(operation)), success_(success),
        duration_seconds_(duration_seconds) {}

  const std::string &job_id() const { return job_id_; }
  const std::string &inode() const { return inode_; }
  std::size_t bytes() const { return bytes_; }
  const std::string &operation() const { return operation_; }
  bool success() const { return success_; }
  double duration_seconds() const { return duration_seconds_; }

  void accept(EventVisitor &visitor) const override;

private:
  std::string job_id_;
  std::string inode_;
  std::size_t bytes_{0};
  std::string operation_;
  bool success_{false};
  double duration_seconds_{0.0};
};

// Per-stripe I/O event for typed replay/export of Lustre stripe progress.
class StripeIoEvent final : public Event {
public:
  StripeIoEvent(std::string actor, std::string job_id, std::string inode,
                std::uint64_t session_id, std::size_t stripe_index,
                std::string operation, bool success, std::size_t bytes,
                std::size_t used_bytes, std::size_t capacity_bytes,
                double disk_duration_seconds, double cycle_duration_seconds,
                std::string detail = "")
      : Event(std::move(actor)), job_id_(std::move(job_id)),
        inode_(std::move(inode)), session_id_(session_id),
        stripe_index_(stripe_index), operation_(std::move(operation)),
        success_(success), bytes_(bytes), used_bytes_(used_bytes),
        capacity_bytes_(capacity_bytes),
        disk_duration_seconds_(disk_duration_seconds),
        cycle_duration_seconds_(cycle_duration_seconds),
        detail_(std::move(detail)) {}

  const std::string &job_id() const { return job_id_; }
  const std::string &inode() const { return inode_; }
  std::uint64_t session_id() const { return session_id_; }
  std::size_t stripe_index() const { return stripe_index_; }
  const std::string &operation() const { return operation_; }
  bool success() const { return success_; }
  std::size_t bytes() const { return bytes_; }
  std::size_t used_bytes() const { return used_bytes_; }
  std::size_t capacity_bytes() const { return capacity_bytes_; }
  double disk_duration_seconds() const { return disk_duration_seconds_; }
  double cycle_duration_seconds() const { return cycle_duration_seconds_; }
  const std::string &detail() const { return detail_; }

  void accept(EventVisitor &visitor) const override;

private:
  std::string job_id_;
  std::string inode_;
  std::uint64_t session_id_{0};
  std::size_t stripe_index_{0};
  std::string operation_;
  bool success_{false};
  std::size_t bytes_{0};
  std::size_t used_bytes_{0};
  std::size_t capacity_bytes_{0};
  double disk_duration_seconds_{0.0};
  double cycle_duration_seconds_{0.0};
  std::string detail_;
};

class EventVisitor {
public:
  virtual ~EventVisitor() = default;

  virtual void visit(const MessageEvent &event) = 0;
  virtual void visit(const AnnotationEvent &event) = 0;
  virtual void visit(const JobEvent &event) = 0;
  virtual void visit(const IoCorrelationEvent &event) = 0;
  virtual void visit(const StripeIoEvent &event) = 0;
};

inline void MessageEvent::accept(EventVisitor &visitor) const {
  visitor.visit(*this);
}

inline void AnnotationEvent::accept(EventVisitor &visitor) const {
  visitor.visit(*this);
}

inline void JobEvent::accept(EventVisitor &visitor) const {
  visitor.visit(*this);
}

inline void IoCorrelationEvent::accept(EventVisitor &visitor) const {
  visitor.visit(*this);
}

inline void StripeIoEvent::accept(EventVisitor &visitor) const {
  visitor.visit(*this);
}

} // namespace sim::core::events
