#pragma once
/**
 * iceberg_lite Schema — NestedField + Schema + JSON 序列化 (C++17)
 */

#include <string>
#include <vector>

#include "iceberg_lite/types.h"

namespace iceberg_lite {

// ──── Schema ────
struct Schema {
    int32_t schema_id = 0;
    std::vector<NestedFieldPtr> fields_;
    // Iceberg 内部 identifier_field_ids（用于行级操作），简单场景忽略

    Schema() = default;
    explicit Schema(std::vector<NestedFieldPtr> f, int32_t id = 0)
        : schema_id(id), fields_(std::move(f)) {}

    std::vector<NestedFieldPtr> fields() const { return fields_; }

    NestedFieldPtr FindField(int32_t id) const {
        for (auto& f : fields_) {
            if (f->field_id == id) return f;
        }
        return nullptr;
    }

    NestedFieldPtr FindField(const std::string& name) const {
        for (auto& f : fields_) {
            if (f->name == name) return f;
        }
        return nullptr;
    }

    std::string ToString() const;
    std::string ToJson() const;
    static Schema FromJson(const std::string& json);
};

// ──── PartitionSpec ────
struct PartitionField {
    int32_t  source_id  = -1;   // 源字段 ID
    int32_t  field_id   = -1;   // 分区字段 ID (1000+)
    std::string name;           // 分区字段名
    std::string transform;      // "identity", "bucket[N]", "truncate[N]", "year", "month", "day", "hour", "void"

    PartitionField() = default;
    PartitionField(int32_t src, int32_t fid, std::string n, std::string t)
        : source_id(src), field_id(fid), name(std::move(n)), transform(std::move(t)) {}
};

struct PartitionSpec {
    int32_t spec_id = 0;
    std::vector<PartitionField> fields_;

    PartitionSpec() = default;
    explicit PartitionSpec(std::vector<PartitionField> f, int32_t id = 0)
        : spec_id(id), fields_(std::move(f)) {}

    const std::vector<PartitionField>& fields() const { return fields_; }

    bool IsPartitioned() const { return !fields_.empty(); }

    std::string ToJson() const;
    static PartitionSpec FromJson(const std::string& json);
};

// ──── SortOrder ────
// 简单场景下用空 sort order（unsorted）
struct SortField {
    int32_t  source_id = -1;
    std::string direction;       // "asc", "desc"
    std::string null_order;      // "nulls-first", "nulls-last"

    std::string ToJson() const;
    static SortField FromJson(const std::string& json);
};

struct SortOrder {
    int32_t order_id = 0;
    std::vector<SortField> fields_;

    bool IsUnsorted() const { return fields_.empty(); }

    std::string ToJson() const;
    static SortOrder FromJson(const std::string& json);
};

}  // namespace iceberg_lite
