#pragma once

#include "core/simulation/message.hpp"
#include "fs/lustre_sim/messages/base.hpp"

#include <memory>
#include <cstdint>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

namespace sim::fs::lustre_sim::msg {

enum class MetadataIntent { Lookup };

inline const char *to_string(MetadataIntent intent) {
  switch (intent) {
  case MetadataIntent::Lookup:
    return "lookup";
  }
  return "unknown";
}

enum class MigrationStrategy : std::uint8_t { Normal, Hercules };

inline const char* to_string(MigrationStrategy strategy) {
  switch (strategy) {
  case MigrationStrategy::Normal:
    return "normal";
  case MigrationStrategy::Hercules:
    return "hercules";
  }
  return "unknown";
}

struct MetadataRequest : core::MessagePayload {
  struct RequestedStripe {
    std::string ost_name;
    std::size_t extent_bytes{0};
  };

  std::string path;
  MetadataIntent intent{MetadataIntent::Lookup};
  bool write_lock{true};
  std::size_t desired_bytes{0};
  std::size_t preferred_oss_count{0};
  std::vector<RequestedStripe> requested_layout;
  std::uint64_t write_attempt_token{0};
  std::string job_id; // For jobstats tracking

  MetadataRequest(std::string path_in, MetadataIntent intent_in,
                  bool write_lock_in = true, std::size_t desired_bytes_in = 0,
                  std::size_t preferred_oss_count_in = 0,
                  std::vector<RequestedStripe> requested_layout_in = {},
                  std::uint64_t write_attempt_token_in = 0)
      : path(std::move(path_in)), intent(intent_in), write_lock(write_lock_in),
        desired_bytes(desired_bytes_in),
        preferred_oss_count(preferred_oss_count_in),
        requested_layout(std::move(requested_layout_in)),
        write_attempt_token(write_attempt_token_in) {}

  std::unique_ptr<MessagePayload> clone() const override {
    return std::make_unique<MetadataRequest>(*this);
  }

  std::string_view type_name() const override { return "MetadataRequest"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "MetadataRequest{path=" << path << ", intent=" << to_string(intent)
        << ", write_lock=" << std::boolalpha << write_lock
        << ", desired=" << desired_bytes
        << ", preferred_oss_count=" << preferred_oss_count
        << ", requested_layout=" << requested_layout.size()
        << ", write_attempt_token=" << write_attempt_token << '}';
    return oss.str();
  }
};

struct MetadataResponse : core::MessagePayload {
  std::string inode;
  FileLayout layout;

  MetadataResponse(std::string inode_in, FileLayout layout_in)
      : inode(std::move(inode_in)), layout(std::move(layout_in)) {}

  std::unique_ptr<sim::core::MessagePayload> clone() const override {
    return std::make_unique<MetadataResponse>(*this);
  }

  std::string_view type_name() const override { return "MetadataResponse"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "MetadataResponse{inode=" << inode
        << ", layout=" << layout.debug_string() << "}";
    return oss.str();
  }
};

struct ReqSwapLayout : core::MessagePayload {
  std::string inode_orig;
  std::string inode_shadow;

  ReqSwapLayout(std::string inode_orig_in, std::string inode_shadow_in)
      : inode_orig(std::move(inode_orig_in)),
        inode_shadow(std::move(inode_shadow_in)) {}

  std::unique_ptr<MessagePayload> clone() const override {
    return std::make_unique<ReqSwapLayout>(*this);
  }

  std::string_view type_name() const override { return "ReqSwapLayout"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "ReqSwapLayout{inode_orig=" << inode_orig
        << ", inode_shadow=" << inode_shadow << '}';
    return oss.str();
  }
};

struct RespSwapLayout : core::MessagePayload {
  bool success{false};
  std::string inode_orig;
  std::string inode_shadow;
  std::string detail;

  RespSwapLayout(bool success_in, std::string inode_orig_in,
                 std::string inode_shadow_in, std::string detail_in = {})
      : success(success_in), inode_orig(std::move(inode_orig_in)),
        inode_shadow(std::move(inode_shadow_in)),
        detail(std::move(detail_in)) {}

  std::unique_ptr<MessagePayload> clone() const override {
    return std::make_unique<RespSwapLayout>(*this);
  }

  std::string_view type_name() const override { return "RespSwapLayout"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "RespSwapLayout{success=" << std::boolalpha << success
        << ", inode_orig=" << inode_orig << ", inode_shadow=" << inode_shadow
        << ", detail=" << detail << '}';
    return oss.str();
  }
};

struct ReqMigrateLayout : core::MessagePayload {
  std::string inode;
  std::size_t preferred_oss_count{0};
  std::size_t chunk_size_bytes{0};
  MigrationStrategy strategy{MigrationStrategy::Normal};

  ReqMigrateLayout(std::string inode_in, std::size_t preferred_oss_count_in,
                   std::size_t chunk_size_bytes_in,
                   MigrationStrategy strategy_in)
      : inode(std::move(inode_in)), preferred_oss_count(preferred_oss_count_in),
        chunk_size_bytes(chunk_size_bytes_in), strategy(strategy_in) {}

  std::unique_ptr<MessagePayload> clone() const override {
    return std::make_unique<ReqMigrateLayout>(*this);
  }

  std::string_view type_name() const override { return "ReqMigrateLayout"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "ReqMigrateLayout{inode=" << inode
        << ", preferred_oss_count=" << preferred_oss_count
        << ", chunk_size_bytes=" << chunk_size_bytes
        << ", strategy=" << to_string(strategy) << '}';
    return oss.str();
  }
};

struct RespMigrateLayout : core::MessagePayload {
  bool success{false};
  std::string inode;
  MigrationStrategy strategy{MigrationStrategy::Normal};
  std::size_t bytes_moved{0};
  std::string detail;

  RespMigrateLayout(bool success_in, std::string inode_in,
                    MigrationStrategy strategy_in, std::size_t bytes_moved_in,
                    std::string detail_in = {})
      : success(success_in), inode(std::move(inode_in)), strategy(strategy_in),
        bytes_moved(bytes_moved_in), detail(std::move(detail_in)) {}

  std::unique_ptr<MessagePayload> clone() const override {
    return std::make_unique<RespMigrateLayout>(*this);
  }

  std::string_view type_name() const override { return "RespMigrateLayout"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "RespMigrateLayout{success=" << std::boolalpha << success
        << ", inode=" << inode << ", strategy=" << to_string(strategy)
        << ", bytes_moved=" << bytes_moved << ", detail=" << detail << '}';
    return oss.str();
  }
};

struct ReqReleaseLock : core::MessagePayload {
  std::string inode;
  std::string reason;
  bool success{true};
  bool final_result{true};
  std::uint64_t write_attempt_token{0};

  ReqReleaseLock(std::string inode_in, std::string reason_in, bool success_in,
                 std::uint64_t write_attempt_token_in = 0,
                 bool final_result_in = true)
      : inode(std::move(inode_in)), reason(std::move(reason_in)),
        success(success_in), final_result(final_result_in),
        write_attempt_token(write_attempt_token_in) {}

  std::unique_ptr<MessagePayload> clone() const override {
    return std::make_unique<ReqReleaseLock>(*this);
  }

  std::string_view type_name() const override { return "ReqReleaseLock"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "ReqReleaseLock{inode=" << inode << ", reason=" << reason
        << ", success=" << std::boolalpha << success
        << ", final_result=" << final_result
        << ", write_attempt_token=" << write_attempt_token << '}';
    return oss.str();
  }
};

struct ReqRevokeMetadata : core::MessagePayload {
  std::string inode;
  std::string reason;
  std::uint64_t write_attempt_token{0};

  ReqRevokeMetadata(std::string inode_in, std::string reason_in,
                    std::uint64_t write_attempt_token_in = 0)
      : inode(std::move(inode_in)), reason(std::move(reason_in)),
        write_attempt_token(write_attempt_token_in) {}

  std::unique_ptr<MessagePayload> clone() const override {
    return std::make_unique<ReqRevokeMetadata>(*this);
  }

  std::string_view type_name() const override { return "ReqRevokeMetadata"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "ReqRevokeMetadata{inode=" << inode << ", reason=" << reason
        << ", write_attempt_token=" << write_attempt_token << '}';
    return oss.str();
  }
};

struct LayoutFailure : core::MessagePayload {
  struct ExtentReport {
    std::string ost_name;
    std::size_t extent_bytes{0};
  };

  std::string inode;
  std::string ost_name;
  std::string detail;
  std::uint64_t write_attempt_token{0};
  std::vector<ExtentReport> completed_target_extents;

  LayoutFailure(std::string inode_in, std::string ost_in, std::string detail_in,
                std::uint64_t write_attempt_token_in = 0,
                std::vector<ExtentReport> completed_target_extents_in = {})
      : inode(std::move(inode_in)), ost_name(std::move(ost_in)),
        detail(std::move(detail_in)), write_attempt_token(write_attempt_token_in),
        completed_target_extents(std::move(completed_target_extents_in)) {}

  std::unique_ptr<MessagePayload> clone() const override {
    return std::make_unique<LayoutFailure>(*this);
  }

  std::string_view type_name() const override { return "LayoutFailure"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "LayoutFailure{inode=" << inode << ", ost=" << ost_name
        << ", detail=" << detail
        << ", write_attempt_token=" << write_attempt_token
        << ", completed_target_extents=" << completed_target_extents.size()
        << '}';
    return oss.str();
  }
};

struct OstProblemReport : core::MessagePayload {
  std::string inode;
  std::string ost_name;
  std::string detail;

  OstProblemReport(std::string inode_in, std::string ost_in,
                   std::string detail_in)
      : inode(std::move(inode_in)), ost_name(std::move(ost_in)),
        detail(std::move(detail_in)) {}

  std::unique_ptr<MessagePayload> clone() const override {
    return std::make_unique<OstProblemReport>(*this);
  }

  std::string_view type_name() const override { return "OstProblemReport"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "OstProblemReport{inode=" << inode << ", ost=" << ost_name
        << ", detail=" << detail << '}';
    return oss.str();
  }
};

} // namespace sim::fs::lustre_sim::msg
