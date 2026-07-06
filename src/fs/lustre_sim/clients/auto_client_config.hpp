#pragma once

#include "fs/lustre_sim/clients/client_base.hpp"

namespace sim::fs::lustre_sim {

enum class ClientIoMode { Write, Read };

struct AutoClientConfig : ClientParams {
  std::size_t metadata_size_bytes{0};
  std::size_t io_size_bytes{0};
  double think_time_seconds{0.0};
  std::size_t desired_file_bytes{0};
  std::size_t preferred_oss_count{0};
  bool migrate_after_io{false};
  std::size_t migrate_preferred_oss_count{0};
  std::size_t session_target{0};
  bool write_lock{true};
  ClientIoMode io_mode{ClientIoMode::Write};
  std::string job_id; // For jobstats tracking
};

} // namespace sim::fs::lustre_sim
