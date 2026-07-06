#pragma once

#include <fstream>
#include <iostream>

#include <json.hpp>

namespace sim::fs::lustre_sim::config {

// Reads config/lustre.json once and returns the "enabled" flag.
// Default is false when field/file is missing or invalid.
inline bool lustre_enabled() {
  static const bool enabled = []() {
    constexpr const char* kPath = "config/lustre.json";
    std::ifstream input(kPath);
    if (!input.is_open())
      return false;

    nlohmann::json config;
    try {
      input >> config;
    } catch (const std::exception& e) {
      std::cerr << "[WARN] Failed to parse " << kPath
                << " for lustre.enabled: " << e.what() << "\n";
      return false;
    }

    if (!config.contains("enabled"))
      return false;
    if (!config["enabled"].is_boolean()) {
      std::cerr << "[WARN] " << kPath
                << " has non-boolean lustre.enabled; defaulting to false\n";
      return false;
    }
    return config["enabled"].get<bool>();
  }();

  return enabled;
}

} // namespace sim::fs::lustre_sim::config
