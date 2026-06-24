/**
 * iceberg_lite — Schema / PartitionSpec / SortOrder JSON 序列化
 */

#include "iceberg_lite/schema.h"

#include <sstream>

// 使用 nlohmann/json (单头文件)
#include "nlohmann/json.hpp"

using json = nlohmann::json;

namespace iceberg_lite {

// ──── 内部：Type → JSON ────
// Get the canonical Iceberg primitive type ID
static int PrimitiveTypeId(TypeKind kind) {
    switch (kind) {
        case TypeKind::kBoolean:     return 1;
        case TypeKind::kInt:         return 2;
        case TypeKind::kLong:        return 3;
        case TypeKind::kFloat:       return 4;
        case TypeKind::kDouble:      return 5;
        case TypeKind::kDate:        return 6;
        case TypeKind::kTime:        return 7;
        case TypeKind::kTimestamp:   return 8;
        case TypeKind::kTimestampTz: return 9;
        case TypeKind::kString:      return 10;
        case TypeKind::kBinary:      return 11;
        case TypeKind::kUuid:        return 12;
        case TypeKind::kFixed:       return 13;
        case TypeKind::kDecimal:     return 14;
        case TypeKind::kStruct:      return 15;
        case TypeKind::kList:        return 16;
        case TypeKind::kMap:         return 17;
    }
    return 0;
}

static json TypeToJson(const TypePtr& type, bool top_level = false) {
    json j;
    switch (type->kind) {
        case TypeKind::kBoolean:
        case TypeKind::kInt:
        case TypeKind::kLong:
        case TypeKind::kFloat:
        case TypeKind::kDouble:
        case TypeKind::kDate:
        case TypeKind::kTime:
        case TypeKind::kTimestamp:
        case TypeKind::kTimestampTz:
        case TypeKind::kString:
        case TypeKind::kBinary:
        case TypeKind::kUuid: {
            auto name = TypeKindName(type->kind);
            if (top_level) {
                j["type"] = name;
                j["id"] = PrimitiveTypeId(type->kind);
                j["name"] = name;
            } else {
                j = name;  // Simple string for nested types
            }
            break;
        }
        case TypeKind::kDecimal: {
            auto* d = static_cast<const DecimalType*>(type.get());
            j["type"] = "decimal";
            j["id"] = PrimitiveTypeId(TypeKind::kDecimal);
            j["name"] = "decimal";
            j["precision"] = d->precision;
            j["scale"] = d->scale;
            break;
        }
        case TypeKind::kFixed: {
            auto* f = static_cast<const FixedType*>(type.get());
            j["type"] = "fixed";
            j["id"] = PrimitiveTypeId(TypeKind::kFixed);
            j["name"] = "fixed";
            j["length"] = f->length;
            break;
        }
        case TypeKind::kList: {
            auto* l = static_cast<const ListType*>(type.get());
            j["type"] = "list";
            j["id"] = PrimitiveTypeId(TypeKind::kList);
            j["name"] = "list";
            j["element-id"] = l->element_field->field_id;
            j["element-required"] = l->element_field->required;
            j["element"] = TypeToJson(l->element_field->type);
            break;
        }
        case TypeKind::kMap: {
            auto* m = static_cast<const MapType*>(type.get());
            j["type"] = "map";
            j["id"] = PrimitiveTypeId(TypeKind::kMap);
            j["name"] = "map";
            j["key-id"] = m->key_field->field_id;
            j["key"] = TypeToJson(m->key_field->type);
            j["value-id"] = m->value_field->field_id;
            j["value-required"] = m->value_field->required;
            j["value"] = TypeToJson(m->value_field->type);
            break;
        }
        case TypeKind::kStruct: {
            auto* s = static_cast<const StructType*>(type.get());
            j["type"] = "struct";
            j["id"] = PrimitiveTypeId(TypeKind::kStruct);
            j["name"] = "struct";
            json fields_arr = json::array();
            for (auto& f : s->fields_) {
                json fj;
                fj["id"] = f->field_id;
                fj["name"] = f->name;
                fj["required"] = f->required;
                fj["type"] = TypeToJson(f->type);
                if (!f->doc.empty()) fj["doc"] = f->doc;
                fields_arr.push_back(fj);
            }
            j["fields"] = fields_arr;
            break;
        }
    }
    return j;
}

// ──── 内部：JSON → Type ────
static TypePtr TypeFromJson(const json& j) {
    if (!j.is_object()) {
        // 简单类型：直接是字符串 "int", "string" 等
        if (j.is_string()) {
            return TypeFromKind(TypeKindFromName(j.get<std::string>()));
        }
        return StringType::Get();
    }

    std::string type_name = j.value("type", "string");

    if (type_name == "struct") {
        auto fields = std::make_shared<StructType>();
        for (auto& fj : j["fields"]) {
            auto f = std::make_shared<NestedField>(
                fj["id"].get<int32_t>(),
                fj["name"].get<std::string>(),
                fj.value("required", false),
                TypeFromJson(fj["type"])
            );
            if (fj.contains("doc")) f->doc = fj["doc"].get<std::string>();
            fields->fields_.push_back(f);
        }
        return fields;
    }

    if (type_name == "list") {
        auto elem = std::make_shared<NestedField>(
            j["element-id"].get<int32_t>(),
            "element",
            j.value("element-required", false),
            TypeFromJson(j["element"])
        );
        return std::make_shared<ListType>(elem);
    }

    if (type_name == "map") {
        auto key = std::make_shared<NestedField>(
            j["key-id"].get<int32_t>(), "key", true,
            TypeFromJson(j["key"])
        );
        auto val = std::make_shared<NestedField>(
            j["value-id"].get<int32_t>(), "value",
            j.value("value-required", false),
            TypeFromJson(j["value"])
        );
        return std::make_shared<MapType>(key, val);
    }

    if (type_name == "decimal") {
        return std::make_shared<DecimalType>(
            j["precision"].get<int32_t>(),
            j["scale"].get<int32_t>()
        );
    }

    if (type_name == "fixed") {
        return std::make_shared<FixedType>(j["length"].get<int32_t>());
    }

    return TypeFromKind(TypeKindFromName(type_name));
}

// ════════════════════════════════════════════
// Schema
// ════════════════════════════════════════════

std::string Schema::ToJson() const {
    json j;
    j["type"] = "struct";
    j["schema-id"] = schema_id;
    json fields_arr = json::array();
    for (auto& f : fields_) {
        json fj;
        fj["id"] = f->field_id;
        fj["name"] = f->name;
        fj["required"] = f->required;
        fj["type"] = TypeToJson(f->type);
        if (!f->doc.empty()) fj["doc"] = f->doc;
        fields_arr.push_back(fj);
    }
    j["fields"] = fields_arr;
    return j.dump(2);
}

Schema Schema::FromJson(const std::string& json_str) {
    json j = json::parse(json_str);

    Schema s;
    s.schema_id = j.value("schema-id", 0);
    for (auto& fj : (j.contains("fields") ? j["fields"] : json::array())) {
        auto f = std::make_shared<NestedField>(
            fj["id"].get<int32_t>(),
            fj["name"].get<std::string>(),
            fj.value("required", false),
            TypeFromJson(fj["type"])
        );
        if (fj.contains("doc")) f->doc = fj["doc"].get<std::string>();
        s.fields_.push_back(f);
    }
    return s;
}

std::string Schema::ToString() const {
    std::ostringstream oss;
    oss << "table {\n";
    for (auto& f : fields_) {
        oss << "  " << f->field_id << ": " << f->name << ": "
            << (f->required ? "required " : "optional ")
            << f->type->ToString();
        if (!f->doc.empty()) oss << " (" << f->doc << ")";
        oss << "\n";
    }
    oss << "}";
    return oss.str();
}

// ════════════════════════════════════════════
// PartitionSpec
// ════════════════════════════════════════════

std::string PartitionSpec::ToJson() const {
    json j;
    j["spec-id"] = spec_id;
    json fields_arr = json::array();
    for (auto& pf : fields_) {
        json pj;
        pj["source-id"] = pf.source_id;
        pj["field-id"] = pf.field_id;
        pj["name"] = pf.name;
        pj["transform"] = pf.transform;
        fields_arr.push_back(pj);
    }
    j["fields"] = fields_arr;
    return j.dump(2);
}

PartitionSpec PartitionSpec::FromJson(const std::string& json_str) {
    json j = json::parse(json_str);

    PartitionSpec ps;
    ps.spec_id = j.value("spec-id", 0);
    for (auto& pj : (j.contains("fields") ? j["fields"] : json::array())) {
        PartitionField pf;
        pf.source_id = pj["source-id"].get<int32_t>();
        pf.field_id  = pj["field-id"].get<int32_t>();
        pf.name      = pj["name"].get<std::string>();
        pf.transform = pj["transform"].get<std::string>();
        ps.fields_.push_back(pf);
    }
    return ps;
}

// ════════════════════════════════════════════
// SortOrder
// ════════════════════════════════════════════

std::string SortField::ToJson() const {
    json j;
    j["source-id"] = source_id;
    j["direction"] = direction;
    j["null-order"] = null_order;
    return j.dump();
}

SortField SortField::FromJson(const std::string& json_str) {
    json j = json::parse(json_str);
    SortField sf;
    sf.source_id = j["source-id"].get<int32_t>();
    sf.direction = j["direction"].get<std::string>();
    sf.null_order = j["null-order"].get<std::string>();
    return sf;
}

std::string SortOrder::ToJson() const {
    json j;
    j["order-id"] = order_id;
    json fields_arr = json::array();
    for (auto& sf : fields_) {
        json f = json::parse(sf.ToJson());
        fields_arr.push_back(f);
    }
    j["fields"] = fields_arr;
    return j.dump(2);
}

SortOrder SortOrder::FromJson(const std::string& json_str) {
    json j = json::parse(json_str);
    SortOrder so;
    so.order_id = j.value("order-id", 0);
    for (auto& fj : (j.contains("fields") ? j["fields"] : json::array())) {
        so.fields_.push_back(SortField::FromJson(fj.dump()));
    }
    return so;
}

}  // namespace iceberg_lite
