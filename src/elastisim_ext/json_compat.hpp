#pragma once

#include <string>

#include <json.hpp>

namespace sim::integration {

// Explicit JSON->string conversion to avoid ambiguous std::ofstream constructors
// when json can convert to both std::string and std::filesystem::path.
inline std::string json_to_string(const nlohmann::json &value) {
  return value.get<std::string>();
}

} // namespace sim::integration
