#pragma once

#include "core/simulation/message.hpp"

#include "fs/lustre_sim/utils/utils.hpp"

#include <memory>
#include <sstream>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace sim::fs::lustre_sim::msg {

struct IoRequest : public sim::core::MessagePayload {
  enum class Operation { Read, Write };

  std::string inode;
  std::size_t size{0};
  Operation op{Operation::Write};
  std::string ost_name;
  std::size_t offset{0};
  bool read_lock{false};
  std::size_t preferred_oss_count{0};
  std::size_t stripe_index{0};
  std::uint64_t write_attempt_token{0};
  std::string job_id; // For jobstats tracking

  IoRequest(std::string inode_in, std::size_t size_in, Operation op_in,
            std::string ost_name_in = {}, std::size_t offset_in = 0,
            std::size_t preferred_oss_count_in = 0, std::size_t stripe_index_in = 0,
            std::uint64_t write_attempt_token_in = 0)
      : inode(std::move(inode_in)), size(size_in), op(op_in),
        ost_name(std::move(ost_name_in)), offset(offset_in),
        preferred_oss_count(preferred_oss_count_in),
        stripe_index(stripe_index_in),
        write_attempt_token(write_attempt_token_in) {}

  std::unique_ptr<sim::core::MessagePayload> clone() const override {
    return std::make_unique<IoRequest>(*this);
  }

  std::string_view type_name() const override { return "IoRequest"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "IoRequest{inode=" << inode << ", size=" << size
        << ", op=" << (op == Operation::Write ? "write" : "read");
    if (!ost_name.empty())
      oss << ", ost=" << ost_name;
    oss << ", offset=" << offset;
    if (preferred_oss_count > 0)
      oss << ", preferred_oss_count=" << preferred_oss_count;
    oss << ", stripe=" << stripe_index
        << ", write_attempt_token=" << write_attempt_token;
    oss << '}';
    return oss.str();
  }

  std::size_t payload_size_bytes() const override { return size; }
};

struct RespIoDone : public sim::core::MessagePayload {
  bool success{false};
  std::string inode;
  std::size_t bytes_transferred{0};
  std::string detail;
  std::size_t used_bytes{0};
  std::size_t capacity_bytes{0};
  std::size_t stripe_index{0};
  std::uint64_t write_attempt_token{0};
  double disk_duration_seconds{0.0};

  RespIoDone(bool success_in, std::string inode_in, std::size_t bytes_in, std::string detail_in,
             std::size_t used_in, std::size_t capacity_in,
             std::size_t stripe_index_in, std::uint64_t write_attempt_token_in = 0,
             double duration_in = 0.0)
      : success(success_in), inode(std::move(inode_in)), bytes_transferred(bytes_in),
        detail(std::move(detail_in)), used_bytes(used_in),
        capacity_bytes(capacity_in), stripe_index(stripe_index_in),
        write_attempt_token(write_attempt_token_in),
        disk_duration_seconds(duration_in) {}

  std::unique_ptr<sim::core::MessagePayload> clone() const override {
    return std::make_unique<RespIoDone>(*this);
  }

  std::string_view type_name() const override { return "RespIoDone"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "RespIoDone{success=" << std::boolalpha << success
        << ", inode=" << inode << ", bytes=" << bytes_transferred << ", detail=" << detail
        << ", used=" << used_bytes
        << ", capacity="
        << utils::capacity_to_string(capacity_bytes)
        << ", stripe=" << stripe_index
        << ", write_attempt_token=" << write_attempt_token
        << ", disk_duration=" << disk_duration_seconds
        << '}';
    return oss.str();
  }

  std::size_t payload_size_bytes() const override { return bytes_transferred; }
};

struct ReqReclaimInode : public sim::core::MessagePayload {
  std::string inode;
  std::string ost_name;
  std::string reason;

  ReqReclaimInode(std::string inode_in, std::string ost_name_in,
                  std::string reason_in = {})
      : inode(std::move(inode_in)), ost_name(std::move(ost_name_in)),
        reason(std::move(reason_in)) {}

  std::unique_ptr<sim::core::MessagePayload> clone() const override {
    return std::make_unique<ReqReclaimInode>(*this);
  }

  std::string_view type_name() const override { return "ReqReclaimInode"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "ReqReclaimInode{inode=" << inode << ", ost=" << ost_name;
    if (!reason.empty())
      oss << ", reason=" << reason;
    oss << '}';
    return oss.str();
  }
};

struct ReqSetInodeExtent : public sim::core::MessagePayload {
  std::string inode;
  std::string ost_name;
  std::size_t extent_bytes{0};
  std::string reason;
  std::string reply_mailbox;
  std::uint64_t migration_id{0};

  ReqSetInodeExtent(std::string inode_in, std::string ost_name_in,
                    std::size_t extent_bytes_in, std::string reason_in = {},
                    std::string reply_mailbox_in = {},
                    std::uint64_t migration_id_in = 0)
      : inode(std::move(inode_in)), ost_name(std::move(ost_name_in)),
        extent_bytes(extent_bytes_in), reason(std::move(reason_in)),
        reply_mailbox(std::move(reply_mailbox_in)),
        migration_id(migration_id_in) {}

  std::unique_ptr<sim::core::MessagePayload> clone() const override {
    return std::make_unique<ReqSetInodeExtent>(*this);
  }

  std::string_view type_name() const override { return "ReqSetInodeExtent"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "ReqSetInodeExtent{inode=" << inode << ", ost=" << ost_name
        << ", bytes=" << extent_bytes;
    if (!reason.empty())
      oss << ", reason=" << reason;
    if (!reply_mailbox.empty())
      oss << ", reply_mailbox=" << reply_mailbox;
    if (migration_id != 0)
      oss << ", migration_id=" << migration_id;
    oss << '}';
    return oss.str();
  }
};

struct RespSetInodeExtent : public sim::core::MessagePayload {
  bool success{false};
  std::string inode;
  std::string ost_name;
  std::size_t extent_bytes{0};
  std::string detail;
  std::uint64_t migration_id{0};

  RespSetInodeExtent(bool success_in, std::string inode_in,
                     std::string ost_name_in, std::size_t extent_bytes_in,
                     std::string detail_in = {}, std::uint64_t migration_id_in = 0)
      : success(success_in), inode(std::move(inode_in)),
        ost_name(std::move(ost_name_in)), extent_bytes(extent_bytes_in),
        detail(std::move(detail_in)), migration_id(migration_id_in) {}

  std::unique_ptr<sim::core::MessagePayload> clone() const override {
    return std::make_unique<RespSetInodeExtent>(*this);
  }

  std::string_view type_name() const override { return "RespSetInodeExtent"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "RespSetInodeExtent{success=" << std::boolalpha << success
        << ", inode=" << inode << ", ost=" << ost_name
        << ", bytes=" << extent_bytes << ", detail=" << detail;
    if (migration_id != 0)
      oss << ", migration_id=" << migration_id;
    oss << '}';
    return oss.str();
  }
};

struct ReqServerMigratePlan : public sim::core::MessagePayload {
  struct TargetStripe {
    int stripe_index{0};
    std::string ost_name;
    std::size_t start_offset{0};
    std::size_t extent_bytes{0};
  };

  struct Chunk {
    std::string source_ost;
    std::string source_oss_mailbox;
    std::size_t file_offset{0};
    std::size_t bytes{0};
    std::size_t chunk_index{0};
  };

  std::string inode;
  std::string target_oss_mailbox;
  std::string mds_mailbox;
  std::uint64_t migration_id{0};
  std::vector<TargetStripe> target_layout;
  std::vector<Chunk> chunks;

  ReqServerMigratePlan(std::string inode_in, std::string target_oss_mailbox_in,
                       std::string mds_mailbox_in, std::uint64_t migration_id_in,
                       std::vector<TargetStripe> target_layout_in,
                       std::vector<Chunk> chunks_in)
      : inode(std::move(inode_in)),
        target_oss_mailbox(std::move(target_oss_mailbox_in)),
        mds_mailbox(std::move(mds_mailbox_in)), migration_id(migration_id_in),
        target_layout(std::move(target_layout_in)),
        chunks(std::move(chunks_in)) {}

  std::unique_ptr<sim::core::MessagePayload> clone() const override {
    return std::make_unique<ReqServerMigratePlan>(*this);
  }

  std::string_view type_name() const override { return "ReqServerMigratePlan"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "ReqServerMigratePlan{inode=" << inode
        << ", target_oss=" << target_oss_mailbox << ", migration_id="
        << migration_id << ", target_layout=" << target_layout.size()
        << ", chunks=" << chunks.size() << '}';
    return oss.str();
  }
};

struct RespServerMigratePlan : public sim::core::MessagePayload {
  bool success{false};
  std::string inode;
  std::uint64_t migration_id{0};
  std::size_t bytes_moved{0};
  std::string detail;

  RespServerMigratePlan(bool success_in, std::string inode_in,
                        std::uint64_t migration_id_in,
                        std::size_t bytes_moved_in, std::string detail_in = {})
      : success(success_in), inode(std::move(inode_in)),
        migration_id(migration_id_in), bytes_moved(bytes_moved_in),
        detail(std::move(detail_in)) {}

  std::unique_ptr<sim::core::MessagePayload> clone() const override {
    return std::make_unique<RespServerMigratePlan>(*this);
  }

  std::string_view type_name() const override { return "RespServerMigratePlan"; }

  std::string debug_string() const override {
    std::ostringstream oss;
    oss << "RespServerMigratePlan{success=" << std::boolalpha << success
        << ", inode=" << inode << ", migration_id=" << migration_id
        << ", bytes_moved=" << bytes_moved << ", detail=" << detail << '}';
    return oss.str();
  }
};

} // namespace sim::fs::lustre_sim::msg
