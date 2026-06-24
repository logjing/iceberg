#pragma once
/**
 * iceberg_lite Metadata — 读写 Iceberg Table Metadata (C++17)
 *
 * 参考: Apache Iceberg Spec v2 — Table Metadata JSON 结构
 * https://iceberg.apache.org/spec/#table-metadata
 */

#include <cstdint>
#include <string>
#include <vector>

#include "iceberg_lite/schema.h"

namespace iceberg_lite {

// ──── Snapshot ────
struct Snapshot {
    int64_t  snapshot_id = -1;
    int64_t  parent_snapshot_id = -1;   // -1 = 无父快照
    int64_t  sequence_number = 0;
    int64_t  timestamp_ms = 0;
    std::string manifest_list;            // s3://.../metadata/snap-*-...avro
    std::string operation;                // "append", "replace", "overwrite", "delete"
    // summary 省略

    std::string ToJson() const;
    static Snapshot FromJson(const std::string& json);
};

// ──── TableMetadata ────
struct TableMetadata {
    // 必填字段
    int32_t  format_version = 2;          // v1 或 v2
    std::string table_uuid;               // UUID
    std::string location;                 // s3://bucket/warehouse/ns/table
    int64_t  last_sequence_number = 0;
    int64_t  last_updated_ms = 0;

    // Schema
    std::vector<Schema> schemas_;         // schema 历史，最后一个为当前
    int32_t  current_schema_id = 0;

    // Partition
    std::vector<PartitionSpec> partition_specs_;
    int32_t  default_spec_id = 0;

    // SortOrder
    std::vector<SortOrder> sort_orders_;
    int32_t  default_sort_order_id = 0;

    // Snapshots
    std::vector<Snapshot> snapshots_;
    int64_t  current_snapshot_id = -1;

    // Properties (key-value)
    std::vector<std::pair<std::string, std::string>> properties_;

    // ──── 便捷方法 ────

    const Schema& CurrentSchema() const {
        for (auto& s : schemas_) {
            if (s.schema_id == current_schema_id) return s;
        }
        return schemas_.back();  // fallback
    }

    const PartitionSpec& DefaultPartitionSpec() const {
        for (auto& p : partition_specs_) {
            if (p.spec_id == default_spec_id) return p;
        }
        static PartitionSpec empty;
        return partition_specs_.empty() ? empty : partition_specs_.back();
    }

    const Snapshot* CurrentSnapshot() const {
        for (auto& s : snapshots_) {
            if (s.snapshot_id == current_snapshot_id) return &s;
        }
        return nullptr;
    }

    // ──── JSON 序列化 ────
    std::string ToJson() const;
    static TableMetadata FromJson(const std::string& json);
};

}  // namespace iceberg_lite
