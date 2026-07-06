#pragma once

#include <cstddef>
#include <string_view>

namespace sim::fs::lustre_sim::defaults {

inline constexpr std::string_view MGS_MAILBOX = "MGS";
inline constexpr std::string_view MDS_MAILBOX = "MDS";
inline constexpr std::string_view CLIENT_MAILBOX = "Client1";
inline constexpr std::string_view CLIENT_HOST_NAME = "client1_host";

inline constexpr std::size_t DEFAULT_OSTS_PER_OSS = 2;
inline constexpr std::string_view OSS_HOST_PREFIX = "oss_";
inline constexpr std::string_view OSS_HOST_SUFFIX = "_host";
inline constexpr std::string_view OSS_MAILBOX_PREFIX = "OSS_";
inline constexpr std::string_view OST_NAME_PREFIX = "OST_";

inline constexpr double MGS_BROADCAST_INTERVAL_SECONDS = 1e9;
inline constexpr double OSS_STATUS_UPDATE_INTERVAL_SECONDS = 1e9;

// Actor polling intervals (in seconds)
// These control how frequently actors check for new messages when idle
inline constexpr double ACTOR_POLL_INTERVAL_SECONDS = 0.0001;  // 0.1ms for most actors
inline constexpr double MGS_POLL_INTERVAL_SECONDS = 0.001;     // 1ms for MGS (less frequent)

} // namespace sim::fs::lustre_sim::defaults
