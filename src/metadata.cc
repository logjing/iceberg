/**
 * iceberg_lite — TableMetadata JSON 序列化
 */

#include "iceberg_lite/metadata.h"

#include <chrono>
#include <sstream>

#include "nlohmann/json.hpp"

using json = nlohmann::json;

namespace iceberg_lite {

// ════════════════════════════════════════════
// Snapshot
// ════════════════════════════════════════════

std::string Snapshot::ToJson() const {
    json j;
    j["snapshot-id"] = snapshot_id;
    if (parent_snapshot_id >= 0) j["parent-snapshot-id"] = parent_snapshot_id;
    j["sequence-number"] = sequence_number;
    j["timestamp-ms"] = timestamp_ms;
    j["manifest-list"] = manifest_list;
    j["operation"] = operation;
    return j.dump();
}

Snapshot Snapshot::FromJson(const std::string& json_str) {
    json j = json::parse(json_str);
    Snapshot s;
    s.snapshot_id        = j["snapshot-id"].get<int64_t>();
    s.parent_snapshot_id = j.value("parent-snapshot-id", int64_t(-1));
    s.sequence_number    = j.value("sequence-number", int64_t(0));
    s.timestamp_ms       = j["timestamp-ms"].get<int64_t>();
    s.manifest_list      = j["manifest-list"].get<std::string>();
    s.operation          = j.value("operation", std::string("append"));
    return s;
}

// ════════════════════════════════════════════
// TableMetadata
// ════════════════════════════════════════════

std::string TableMetadata::ToJson() const {
    json j;

    j["format-version"]       = format_version;
    j["table-uuid"]           = table_uuid;
    j["location"]             = location;
    j["last-sequence-number"] = last_sequence_number;
    j["last-updated-ms"]      = last_updated_ms;

    // last-column-id: highest field id across all schemas
    {
        int32_t max_id = 0;
        for (auto& s : schemas_) {
            for (auto& f : s.fields()) {
                if (f->field_id > max_id) max_id = f->field_id;
            }
        }
        j["last-column-id"] = max_id;
    }

    // schemas
    {
        json arr = json::array();
        for (auto& s : schemas_) {
            arr.push_back(json::parse(s.ToJson()));
        }
        j["schemas"] = arr;
    }
    j["current-schema-id"] = current_schema_id;

    // partition-specs
    {
        json arr = json::array();
        for (auto& p : partition_specs_) {
            arr.push_back(json::parse(p.ToJson()));
        }
        j["partition-specs"] = arr;
    }
    j["default-spec-id"] = default_spec_id;

    // sort-orders
    {
        json arr = json::array();
        for (auto& so : sort_orders_) {
            arr.push_back(json::parse(so.ToJson()));
        }
        j["sort-orders"] = arr;
    }
    j["default-sort-order-id"] = default_sort_order_id;

    // snapshots
    {
        json arr = json::array();
        for (auto& s : snapshots_) {
            arr.push_back(json::parse(s.ToJson()));
        }
        j["snapshots"] = arr;
    }
    if (current_snapshot_id >= 0) {
        j["current-snapshot-id"] = current_snapshot_id;
    }

    // properties
    if (!properties_.empty()) {
        json props = json::object();
        for (auto& kv : properties_) {
            props[kv.first] = kv.second;
        }
        j["properties"] = props;
    }

    return j.dump(2);
}

TableMetadata TableMetadata::FromJson(const std::string& json_str) {
    json j = json::parse(json_str);
    TableMetadata m;

    m.format_version       = j.value("format-version", 2);
    m.table_uuid           = j["table-uuid"].get<std::string>();
    m.location             = j["location"].get<std::string>();
    m.last_sequence_number = j.value("last-sequence-number", int64_t(0));
    m.last_updated_ms      = j.value("last-updated-ms", int64_t(0));
    // last-column-id is computed, not stored separately
    (void)j.value("last-column-id", 0);

    // schemas
    for (auto& sj : j["schemas"]) {
        m.schemas_.push_back(Schema::FromJson(sj.dump()));
    }
    m.current_schema_id = j.value("current-schema-id", 0);

    // partition-specs
    if (j.contains("partition-specs")) {
        for (auto& pj : j["partition-specs"]) {
            m.partition_specs_.push_back(PartitionSpec::FromJson(pj.dump()));
        }
    }
    m.default_spec_id = j.value("default-spec-id", 0);

    // sort-orders
    if (j.contains("sort-orders")) {
        for (auto& soj : j["sort-orders"]) {
            m.sort_orders_.push_back(SortOrder::FromJson(soj.dump()));
        }
    }
    m.default_sort_order_id = j.value("default-sort-order-id", 0);

    // snapshots
    if (j.contains("snapshots")) {
        for (auto& sj : j["snapshots"]) {
            m.snapshots_.push_back(Snapshot::FromJson(sj.dump()));
        }
    }
    m.current_snapshot_id = j.value("current-snapshot-id", int64_t(-1));

    // properties
    if (j.contains("properties")) {
        for (auto& [key, val] : j["properties"].items()) {
            m.properties_.emplace_back(key, val.get<std::string>());
        }
    }

    return m;
}

}  // namespace iceberg_lite
