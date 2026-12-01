#pragma once

#include <cstddef>
#include <string_view>

namespace sim::fs::lustre_sim::defaults {

inline constexpr std::string_view MGS_MAILBOX = "MGS";
inline constexpr std::string_view MDS_MAILBOX = "MDS";
inline constexpr std::string_view CLIENT_MAILBOX = "Client1";
inline constexpr std::string_view CLIENT_HOST_NAME = "client1_host";
inline constexpr std::string_view CLIENT_WORKER_MAILBOX = "ElastiSimClientWorker";

inline constexpr std::size_t DEFAULT_OSTS_PER_OSS = 2;
inline constexpr std::string_view OSS_HOST_PREFIX = "oss_";
inline constexpr std::string_view OSS_HOST_SUFFIX = "_host";
inline constexpr std::string_view OSS_MAILBOX_PREFIX = "OSS_";
inline constexpr std::string_view OST_NAME_PREFIX = "OST_";

inline constexpr double MGS_BROADCAST_INTERVAL_SECONDS = 1e9;
inline constexpr double OSS_STATUS_UPDATE_INTERVAL_SECONDS = 60.0;

// Common OSS/OST I/O status/detail strings.
inline constexpr std::string_view IO_STATUS_UNSUPPORTED_REQUEST =
    "unsupported-request";
inline constexpr std::string_view IO_STATUS_MISSING_DISK = "missing-disk";
inline constexpr std::string_view IO_STATUS_LOCK_BUSY = "lock-busy";
inline constexpr std::string_view IO_STATUS_CAPACITY_EXCEEDED =
    "capacity-exceeded";
inline constexpr std::string_view IO_STATUS_UNKNOWN_OST = "unknown-ost";
inline constexpr std::string_view IO_STATUS_OST_DOWN = "ost-down";
inline constexpr std::string_view IO_STATUS_INTERNAL_STARTIO_EMPTY =
    "internal-startio-empty";
inline constexpr std::string_view IO_STATUS_MISSING_ACTIVITY =
    "missing-activity";
inline constexpr std::string_view IO_STATUS_FAILED = "io-failed";
inline constexpr std::string_view IO_STATUS_CANCELED = "io-canceled";
inline constexpr std::string_view IO_STATUS_NOT_FINISHED = "io-not-finished";
inline constexpr std::string_view IO_STATUS_READ = "io-read";
inline constexpr std::string_view IO_STATUS_COMPLETE = "io-complete";

// Actor polling intervals (in seconds)
// These control how frequently actors check for new messages when idle
inline constexpr double ACTOR_POLL_INTERVAL_SECONDS = 0.0001;  // 0.1ms for most actors
inline constexpr double MGS_POLL_INTERVAL_SECONDS = 0.001;     // 1ms for MGS (less frequent)

} // namespace sim::fs::lustre_sim::defaults
