#pragma once

#include "fs/lustre_sim/clients/client_base.hpp"
#include "fs/lustre_sim/messages/metadata.hpp"

#include <cstdint>
#include <vector>

namespace sim::fs::lustre_sim {

inline constexpr double kDefaultSessionTimeoutSeconds = 50.0;

enum class ClientIoMode : std::uint8_t { Read, Write, Migrate };

struct AutoClientConfig : ClientParams {
  std::size_t metadata_size_bytes{0};
  std::size_t io_size_bytes{0};
  double think_time_seconds{0.0};
  std::size_t desired_file_bytes{0};
  std::size_t preferred_oss_count{0};
  std::size_t migration_target_stripes{0};
  std::size_t migration_chunk_size_bytes{0};
  std::vector<msg::MetadataRequest::RequestedStripe> requested_layout;
  std::size_t session_target{0};
  bool write_lock{true};
  ClientIoMode io_mode{ClientIoMode::Write};
  std::string job_id; // For jobstats tracking
};

} // namespace sim::fs::lustre_sim
