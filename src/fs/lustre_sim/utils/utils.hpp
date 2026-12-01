#pragma once

#include <cstddef>
#include <limits>
#include <string>

namespace sim::fs::lustre_sim::utils {

inline bool is_unbounded_capacity(std::size_t capacity_bytes) {
  return capacity_bytes == std::numeric_limits<std::size_t>::max();
}

inline std::string capacity_to_string(std::size_t capacity_bytes) {
  return is_unbounded_capacity(capacity_bytes)
             ? std::string("unlimited")
             : std::to_string(capacity_bytes);
}

inline std::string used_over_capacity_string(std::size_t used_bytes,
                                             std::size_t capacity_bytes) {
  return std::to_string(used_bytes) + "/" + capacity_to_string(capacity_bytes);
}

} // namespace sim::fs::lustre_sim::utils
