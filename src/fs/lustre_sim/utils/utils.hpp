#pragma once

#include <cstddef>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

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

template <typename OstEntryLike>
inline const OstEntryLike *
find_ost_entry(const std::vector<OstEntryLike> &table,
               std::string_view ost_name) {
  for (const auto &entry : table) {
    if (entry.name == ost_name)
      return &entry;
  }
  return nullptr;
}

template <typename OstEntryLike>
inline std::optional<std::string>
resolve_oss_for_ost(const std::vector<OstEntryLike> &table,
                    std::string_view ost_name) {
  if (const auto *entry = find_ost_entry(table, ost_name))
    return entry->oss_mailbox;
  return std::nullopt;
}

} // namespace sim::fs::lustre_sim::utils

