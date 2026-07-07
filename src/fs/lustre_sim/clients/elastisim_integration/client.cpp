#include "fs/lustre_sim/clients/elastisim_integration/client.hpp"

#include <simgrid/s4u.hpp>
#include <simgrid/s4u/Actor.hpp>
#include <simgrid/s4u/Comm.hpp>
#include <simgrid/s4u/Engine.hpp>
#include <simgrid/s4u/Host.hpp>
#include <simgrid/s4u/Mailbox.hpp>

#include "core/simulation/message.hpp"
#include "core/simulation/logging.hpp"
#include "fs/lustre_sim/clients/auto_client.hpp"
#include "fs/lustre_sim/clients/auto_simulated_client.hpp"
#include "fs/lustre_sim/messages/io.hpp"

#include <algorithm>
#include <atomic>
#include <exception>
#include <inttypes.h>
#include <stdexcept>
#include <utility>

XBT_LOG_EXTERNAL_DEFAULT_CATEGORY(fs_client);

namespace {

std::atomic<std::uint64_t> g_client_message_id{1};

std::uint64_t next_message_id() {
  return g_client_message_id.fetch_add(1, std::memory_order_relaxed);
}

void send_message_from(const std::string &src, const std::string &dst,
                       const sim::core::Message &msg) {
  if (dst.empty())
    return;
  auto *copy = new sim::core::Message(msg);
  if (copy->src.empty())
    copy->src = src;
  if (copy->id == 0)
    copy->id = next_message_id();
  copy->dst = dst;
  std::size_t payload_size = sizeof(sim::core::Message);
  if (copy->payload)
    payload_size += copy->payload->payload_size_bytes();
  simgrid::s4u::Mailbox::by_name(dst)->put_init(copy, payload_size)->detach();
}

void send_signal_detached(const std::string &dst) {
  if (dst.empty())
    return;
  static std::uint8_t signal = 0;
  simgrid::s4u::Mailbox::by_name(dst)->put_init(&signal, 0)->detach();
}

sim::fs::lustre_sim::AutoClientConfig
build_session_config(const sim::integration::ElastiSimIoDescriptor &descriptor,
                     const sim::integration::ElastiSimClientConfig &config);

sim::fs::lustre_sim::AutoClientConfig
build_session_config(const sim::integration::ElastiSimIoDescriptor &descriptor,
                     const sim::integration::ElastiSimClientConfig &config) {
  sim::fs::lustre_sim::AutoClientConfig session_config;
  auto op_to_string = [](sim::integration::IoOperation op) {
    if (op == sim::integration::IoOperation::Write)
      return "write";
    if (op == sim::integration::IoOperation::Migrate)
      return "migrate";
    return "read";
  };
  session_config.mgs_mailbox = config.mgs_mailbox;
  session_config.mds_mailbox = config.mds_mailbox;
  session_config.desired_file_bytes = descriptor.bytes;
  session_config.preferred_oss_count = descriptor.preferred_oss_count;
  session_config.io_size_bytes = descriptor.bytes;
  session_config.metadata_size_bytes = descriptor.bytes;
  session_config.migration_target_stripes = descriptor.migration_target_stripes;
  session_config.migration_chunk_size_bytes =
      descriptor.migration_chunk_size_bytes;
  if (descriptor.op == sim::integration::IoOperation::Write) {
    session_config.write_lock = true;
    session_config.io_mode = sim::fs::lustre_sim::ClientIoMode::Write;
  } else if (descriptor.op == sim::integration::IoOperation::Migrate) {
    session_config.write_lock = true;
    session_config.io_mode = sim::fs::lustre_sim::ClientIoMode::Migrate;
  } else {
    session_config.write_lock = false;
    session_config.io_mode = sim::fs::lustre_sim::ClientIoMode::Read;
  }
  session_config.session_timeout_seconds =
      sim::fs::lustre_sim::AutoClient::kDefaultSessionTimeoutSeconds;
  session_config.session_target = 1;
  session_config.job_id = descriptor.job_id; // Propagate job_id for jobstats
  SIM_LOG_DEBUG("ElastiSimClient",
                "build_session_config op=%s inode=%s bytes=%zu migration_target_stripes=%zu migration_chunk=%zu",
                op_to_string(descriptor.op), descriptor.inode.c_str(),
                descriptor.bytes, descriptor.migration_target_stripes,
                descriptor.migration_chunk_size_bytes);
  return session_config;
}

struct WorkerRequest : public sim::core::MessagePayload {
  sim::integration::ElastiSimIoDescriptor descriptor;
  sim::integration::ElastiSimClientConfig config;
  std::string completion_mailbox;

  std::unique_ptr<sim::core::MessagePayload> clone() const override {
    return std::make_unique<WorkerRequest>(*this);
  }
};

struct WorkerShutdownRequest : public sim::core::MessagePayload {
  sim::integration::ElastiSimClientConfig config;

  std::unique_ptr<sim::core::MessagePayload> clone() const override {
    return std::make_unique<WorkerShutdownRequest>(*this);
  }
};

} // namespace

namespace sim::integration {

class ElastiSimClient::Worker : public sim::core::ActorBase {
public:
  Worker(ElastiSimClient &owner, std::string name, simgrid::s4u::Host *host)
      : sim::core::ActorBase(std::move(name), host), owner_(owner) {}

  void run() override {
    struct WorkerStopGuard {
      ElastiSimClient &owner;
      ~WorkerStopGuard() { owner.markWorkerStopped(); }
    } stop_guard{owner_};

    SIM_LOG_INFO(name(), "ElastiSimClientWorker actor started host=%s",
                 host()->get_cname());
    try {
      auto comm = receiveAsync();
      while (isRunning()) {
        bool activity = false;

        if (auto *raw = tryReceive(comm)) {
          activity = true;
          std::unique_ptr<sim::core::Message> msg(raw);
          if (auto *request = msg->as<WorkerRequest>()) {
            startSession(msg->id, request->descriptor, request->config,
                         request->completion_mailbox);
          } else if (auto *shutdown = msg->as<WorkerShutdownRequest>()) {
            handleShutdown(*shutdown);
            continue;
          } else {
            dispatchResponse(*msg);
          }
        }

        for (auto it = sessions_.begin(); it != sessions_.end();) {
          auto &state = it->second;
          bool session_activity = false;
          if (state.session->tick())
            session_activity = true;
          if (flushOutbox(*state.session))
            session_activity = true;
          if (state.session->isComplete()) {
            finalizeSession(it++);
            activity = true;
            continue;
          }
          if (session_activity)
            activity = true;
          ++it;
        }

        reapPendingSends();

        if (!activity)
          simgrid::s4u::this_actor::sleep_for(
              sim::fs::lustre_sim::defaults::ACTOR_POLL_INTERVAL_SECONDS);
      }
    } catch (const std::exception &e) {
      SIM_LOG_ERROR(name(), "worker actor crashed: %s", e.what());
      throw;
    } catch (...) {
      SIM_LOG_ERROR(name(), "worker actor crashed with unknown exception");
      throw;
    }
  }

private:
  struct SessionState {
    std::unique_ptr<sim::fs::lustre_sim::AutoSimulatedClient> session;
    double start_time{simgrid::s4u::Engine::get_clock()};
    bool saw_response{false};
    bool success{false};
    std::string detail;
    std::string completion_mailbox;
  };

  ElastiSimClient &owner_;
  std::unordered_map<std::uint64_t, SessionState> sessions_;

  bool flushOutbox(sim::fs::lustre_sim::AutoSimulatedClient &session) {
    bool sent = false;
    while (session.hasOutgoing()) {
      sim::core::Message msg = session.popOutgoing();
      sendAsync(msg.dst, msg);
      sent = true;
    }
    return sent;
  }

  void startSession(std::uint64_t id, const ElastiSimIoDescriptor &descriptor,
                    const ElastiSimClientConfig &config,
                    const std::string &completion_mailbox) {
    if (sessions_.count(id) != 0)
      return;
    auto session_config = build_session_config(descriptor, config);
    auto session = std::make_unique<sim::fs::lustre_sim::AutoSimulatedClient>(
        id, session_config, name(), session_config.mds_mailbox,
        descriptor.inode);
    SIM_LOG_INFO(name(),
                 "ElastiSimClientWorker startSession id=%" PRIu64
                 " op=%s inode=%s bytes=%zu preferred_oss_count=%zu migration_target_stripes=%zu mds=%s completion=%s",
                 id,
                 descriptor.op == IoOperation::Write
                     ? "write"
                     : descriptor.op == IoOperation::Migrate ? "migrate"
                                                             : "read",
                 descriptor.inode.c_str(), descriptor.bytes,
                 descriptor.preferred_oss_count,
                 descriptor.migration_target_stripes,
                 session_config.mds_mailbox.c_str(),
                 completion_mailbox.c_str());
    const double request_start = simgrid::s4u::Engine::get_clock();
    session->start();
    flushOutbox(*session);
    SessionState state;
    state.session = std::move(session);
    // End-to-end duration is measured from client metadata request kickoff to
    // final completion notification.
    state.start_time = request_start;
    state.completion_mailbox =
        completion_mailbox.empty()
            ? owner_.completionMailbox({id}, descriptor.node_name)
            : completion_mailbox;
    sessions_.emplace(id, std::move(state));
  }

  void dispatchResponse(sim::core::Message &msg) {
    auto it = sessions_.find(msg.id);
    if (it == sessions_.end())
      return;

    if (auto *io = msg.as<sim::fs::lustre_sim::msg::RespIoDone>()) {
      if (!it->second.saw_response)
        it->second.success = io->success;
      else
        it->second.success = it->second.success && io->success;
      it->second.saw_response = true;
      if (!io->detail.empty())
        it->second.detail = io->detail;
    }

    it->second.session->handleMessage(msg);
    if (it->second.session->isComplete())
      finalizeSession(it);
  }

  void finalizeSession(
      std::unordered_map<std::uint64_t, SessionState>::iterator it) {
    auto handle = LustreRequestHandle{it->first};
    const double duration =
        simgrid::s4u::Engine::get_clock() - it->second.start_time;
    bool success = false;
    std::string detail;
    if (it->second.session && it->second.session->finalOutcomeKnown()) {
      success = it->second.session->finalSuccess();
      detail = it->second.session->finalReason().empty()
                   ? (success ? "ok" : "failed")
                   : it->second.session->finalReason();
    } else if (!it->second.saw_response) {
        success = false;
        detail = "no-io";
    } else {
      success = it->second.success;
      detail = it->second.detail.empty() ? (success ? "ok" : "failed")
                                         : it->second.detail;
    }
    if (it->second.session && it->second.session->hasOutgoing())
      flushOutbox(*it->second.session);
    owner_.completeRequest(handle, success, detail, duration);
    if (!it->second.completion_mailbox.empty())
      sendSignalAsync(it->second.completion_mailbox);
    sessions_.erase(it);
  }

  void handleShutdown(const WorkerShutdownRequest &request) {
    SIM_LOG_INFO(name(), "received worker shutdown request");
    finalizeInflightSessions();
    forwardShutdown(request.config);
    stop();
  }

  void finalizeInflightSessions() {
    if (sessions_.empty())
      return;

    const double now = simgrid::s4u::Engine::get_clock();
    for (auto &[id, state] : sessions_) {
      const double duration = now - state.start_time;
      owner_.completeRequest(LustreRequestHandle{id}, false, "shutdown",
                             duration);
      if (!state.completion_mailbox.empty())
        send_signal_detached(state.completion_mailbox);
    }
    sessions_.clear();
  }

  void forwardShutdown(const ElastiSimClientConfig &config) {
    auto send_shutdown = [&](const std::string &dst) {
      if (dst.empty())
        return;
      auto payload = std::make_unique<sim::fs::lustre_sim::msg::Shutdown>();
      sim::core::Message message{0, name(), dst, std::move(payload)};
      send_message_from(name(), dst, message);
      SIM_LOG_INFO(name(), "-> %s Shutdown{}", dst.c_str());
    };

    send_shutdown(config.mds_mailbox);
    if (config.mgs_mailbox != config.mds_mailbox)
      send_shutdown(config.mgs_mailbox);
  }
};

ElastiSimClient &ElastiSimClient::instance() {
  static ElastiSimClient singleton;
  return singleton;
}

void ElastiSimClient::initialize(ElastiSimClientConfig config) {
  std::lock_guard lock(mutex_);
  config_ = std::move(config);
  initialized_ = true;
  inflight_.clear();
  history_.clear();
  next_id_ = 1;
  worker_running_ = false;
  worker_.reset();
  worker_host_ = nullptr;
}

bool ElastiSimClient::isInitialized() const {
  std::lock_guard lock(mutex_);
  return initialized_;
}

ElastiSimClientConfig ElastiSimClient::config() const {
  std::lock_guard lock(mutex_);
  return config_;
}

void ElastiSimClient::startWorker(const std::string &preferred_host) {
  simgrid::s4u::Host *host = nullptr;
  if (!preferred_host.empty()) {
    try {
      host = simgrid::s4u::Host::by_name(preferred_host);
    } catch (const std::exception &) {
      host = nullptr;
    }
  }
  ensureWorker(host);
}

void ElastiSimClient::shutdown() {
  ElastiSimClientConfig current_config;
  bool worker_running = false;
  {
    std::lock_guard lock(mutex_);
    if (!initialized_)
      return;
    current_config = config_;
    worker_running = worker_running_;
  }
  if (!worker_running)
    return;

  auto payload = std::make_unique<WorkerShutdownRequest>();
  payload->config = std::move(current_config);
  sim::core::Message message{0, "", worker_actor_name_, std::move(payload)};
  send_message_from("ElastiSimClient", worker_actor_name_, message);
  SIM_LOG_INFO("ElastiSimClient", "requested shutdown for worker=%s",
               worker_actor_name_.c_str());
}

void ElastiSimClient::ensureWorker(simgrid::s4u::Host *host) {
  std::shared_ptr<Worker> worker_to_spawn;
  simgrid::s4u::Host *spawn_host = nullptr;
  std::string actor_name;
  {
    std::lock_guard lock(mutex_);
    if (worker_running_)
      return;
    simgrid::s4u::Host *preferred_host = nullptr;
    try {
      preferred_host = simgrid::s4u::Host::by_name(
          sim::fs::lustre_sim::defaults::CLIENT_HOST_NAME.data());
    } catch (const std::exception &) {
      preferred_host = nullptr;
    }
    if (preferred_host == nullptr)
      preferred_host = host;
    if (preferred_host == nullptr)
      throw std::runtime_error("ElastiSimClient worker host not available");

    worker_host_ = preferred_host;
    actor_name = worker_actor_name_;
    worker_ = std::make_shared<Worker>(*this, actor_name, worker_host_);
    worker_to_spawn = worker_;
    spawn_host = worker_host_;
    // Mark running before spawn to prevent concurrent callers from trying to
    // create the same actor while this thread is spawning it.
    worker_running_ = true;
  }

  try {
    SIM_LOG_INFO("ElastiSimClient", "starting worker actor=%s host=%s",
                 actor_name.c_str(), spawn_host->get_cname());
    simgrid::s4u::Engine::get_instance()->add_actor(
        actor_name, spawn_host,
        [worker = std::move(worker_to_spawn)]() { worker->run(); });
  } catch (...) {
    std::lock_guard lock(mutex_);
    worker_running_ = false;
    worker_.reset();
    worker_host_ = nullptr;
    throw;
  }
}

void ElastiSimClient::markWorkerStopped() {
  std::lock_guard lock(mutex_);
  worker_running_ = false;
  worker_.reset();
  worker_host_ = nullptr;
}

LustreRequestHandle
ElastiSimClient::beginRequest(const ElastiSimIoDescriptor &descriptor) {
  std::lock_guard lock(mutex_);
  const std::uint64_t id = next_id_++;
  ElastiSimRequestRecord record;
  record.id = id;
  record.descriptor = descriptor;
  record.start_time = simgrid::s4u::Engine::get_clock();
  inflight_.emplace(id, record);
  return {id};
}

bool ElastiSimClient::completeRequest(const LustreRequestHandle &handle,
                                      bool success, std::string detail,
                                      double duration) {
  if (!handle.valid())
    return false;

  std::function<void(const ElastiSimRequestRecord &)> callback;
  ElastiSimRequestRecord record;
  {
    std::lock_guard lock(mutex_);
    auto it = inflight_.find(handle.id);
    if (it == inflight_.end())
      return false;

    it->second.success = success;
    it->second.detail = std::move(detail);
    it->second.completion_time = simgrid::s4u::Engine::get_clock();
    it->second.duration_seconds = duration;
    record = it->second;
    callback = record.on_complete;
    record.on_complete = {};
    history_.push_back(record);
    inflight_.erase(it);
  }

  if (callback)
    callback(record);
  return true;
}

std::vector<ElastiSimRequestRecord> ElastiSimClient::history() const {
  std::lock_guard lock(mutex_);
  return history_;
}

std::vector<ElastiSimRequestRecord> ElastiSimClient::inflight() const {
  std::lock_guard lock(mutex_);
  std::vector<ElastiSimRequestRecord> pending;
  pending.reserve(inflight_.size());
  for (const auto &[_, record] : inflight_)
    pending.push_back(record);
  return pending;
}

std::string
ElastiSimClient::ensureLocalMailbox(std::uint64_t request_id,
                                    const std::string &node_name) const {
  if (!node_name.empty())
    return "ElastiSimClient@" + node_name + "#" + std::to_string(request_id);
  return "ElastiSimClient#" + std::to_string(request_id);
}

LustreRequestHandle ElastiSimClient::performIoAsync(
    const ElastiSimIoDescriptor &descriptor,
    std::function<void(const ElastiSimRequestRecord &)> on_complete) {
  ElastiSimClientConfig current_config;
  {
    std::lock_guard lock(mutex_);
    if (!initialized_)
      throw std::runtime_error("ElastiSimClient not initialized");
    current_config = config_;
  }

  const auto handle = beginRequest(descriptor);
  const auto mailbox = completionMailbox(handle, descriptor.node_name);
  SIM_LOG_INFO("ElastiSimClient",
               "submit handle=%" PRIu64
               " op=%s inode=%s bytes=%zu preferred_oss_count=%zu migration_target_stripes=%zu node=%s completion=%s",
               handle.id,
               descriptor.op == IoOperation::Write
                  ? "write"
                  : descriptor.op == IoOperation::Migrate ? "migrate"
                                                          : "read",
               descriptor.inode.c_str(), descriptor.bytes,
               descriptor.preferred_oss_count,
               descriptor.migration_target_stripes,
               descriptor.node_name.c_str(), mailbox.c_str());
  if (on_complete) {
    std::lock_guard lock(mutex_);
    auto it = inflight_.find(handle.id);
    if (it != inflight_.end()) {
      it->second.on_complete = std::move(on_complete);
      it->second.completion_mailbox = mailbox;
    }
  }
  auto payload = std::make_unique<WorkerRequest>();
  payload->descriptor = descriptor;
  payload->config = current_config;
  payload->completion_mailbox = mailbox;
  sim::core::Message message{handle.id, "", worker_actor_name_,
                             std::move(payload)};
  send_message_from("ElastiSimClient", worker_actor_name_, message);
  return handle;
}

std::string
ElastiSimClient::completionMailbox(const LustreRequestHandle &handle,
                                   const std::string &node_name) const {
  const std::string suffix = "#" + std::to_string(handle.id);
  if (!node_name.empty())
    return "ElastiSimClientComplete@" + node_name + suffix;
  return "ElastiSimClientComplete" + suffix;
}

bool ElastiSimClient::isComplete(const LustreRequestHandle &handle) const {
  if (!handle.valid())
    return false;

  std::lock_guard lock(mutex_);
  if (inflight_.count(handle.id) != 0)
    return false;
  return std::any_of(history_.begin(), history_.end(),
                     [&](const ElastiSimRequestRecord &record) {
                       return record.id == handle.id;
                     });
}

ElastiSimRequestRecord
ElastiSimClient::waitFor(const LustreRequestHandle &handle) const {
  if (!handle.valid())
    throw std::runtime_error(
        "ElastiSimClient waitFor called with invalid handle");

  while (true) {
    {
      std::lock_guard lock(mutex_);
      if (inflight_.count(handle.id) == 0) {
        auto it = std::find_if(history_.begin(), history_.end(),
                               [&](const ElastiSimRequestRecord &record) {
                                 return record.id == handle.id;
                               });
        if (it != history_.end())
          return *it;
        throw std::runtime_error(
            "ElastiSimClient waitFor missing history record");
      }
    }
    simgrid::s4u::this_actor::sleep_for(
        sim::fs::lustre_sim::defaults::ACTOR_POLL_INTERVAL_SECONDS);
  }
}

} // namespace sim::integration
