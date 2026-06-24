#pragma once
/**
 * iceberg_lite — 轻量 Iceberg 类型系统 (C++17)
 *
 * 覆盖 Iceberg v2 规范中的基本类型，足够读写常见表。
 */

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace iceberg_lite {

// ──── 类型枚举 ────
enum class TypeKind : uint8_t {
    kBoolean = 0,
    kInt,
    kLong,
    kFloat,
    kDouble,
    kDecimal,
    kDate,
    kTime,
    kTimestamp,
    kTimestampTz,
    kString,
    kBinary,
    kFixed,
    kUuid,
    kList,
    kMap,
    kStruct,
};

inline const char* TypeKindName(TypeKind k) {
    switch (k) {
        case TypeKind::kBoolean:     return "boolean";
        case TypeKind::kInt:         return "int";
        case TypeKind::kLong:        return "long";
        case TypeKind::kFloat:       return "float";
        case TypeKind::kDouble:      return "double";
        case TypeKind::kDecimal:     return "decimal";
        case TypeKind::kDate:        return "date";
        case TypeKind::kTime:        return "time";
        case TypeKind::kTimestamp:   return "timestamp";
        case TypeKind::kTimestampTz: return "timestamptz";
        case TypeKind::kString:      return "string";
        case TypeKind::kBinary:      return "binary";
        case TypeKind::kFixed:       return "fixed";
        case TypeKind::kUuid:        return "uuid";
        case TypeKind::kList:        return "list";
        case TypeKind::kMap:         return "map";
        case TypeKind::kStruct:      return "struct";
    }
    return "unknown";
}

inline TypeKind TypeKindFromName(const std::string& name) {
    if (name == "boolean")     return TypeKind::kBoolean;
    if (name == "int")         return TypeKind::kInt;
    if (name == "long")        return TypeKind::kLong;
    if (name == "float")       return TypeKind::kFloat;
    if (name == "double")      return TypeKind::kDouble;
    if (name == "decimal")     return TypeKind::kDecimal;
    if (name == "date")        return TypeKind::kDate;
    if (name == "time")        return TypeKind::kTime;
    if (name == "timestamp")   return TypeKind::kTimestamp;
    if (name == "timestamptz") return TypeKind::kTimestampTz;
    if (name == "string")      return TypeKind::kString;
    if (name == "binary")      return TypeKind::kBinary;
    if (name == "fixed")       return TypeKind::kFixed;
    if (name == "uuid")        return TypeKind::kUuid;
    if (name == "list")        return TypeKind::kList;
    if (name == "map")         return TypeKind::kMap;
    if (name == "struct")      return TypeKind::kStruct;
    return TypeKind::kString;  // fallback
}

// ──── 前向声明 ────
struct Type;
using TypePtr = std::shared_ptr<Type>;

// ──── NestedField ────
struct NestedField {
    int32_t  field_id = -1;
    std::string name;
    bool     required = false;   // Iceberg: true = required, false = optional
    TypePtr  type;
    std::string doc;

    NestedField() = default;
    NestedField(int32_t id, std::string n, bool req, TypePtr t, std::string d = "")
        : field_id(id), name(std::move(n)), required(req), type(std::move(t)), doc(std::move(d)) {}
};

using NestedFieldPtr = std::shared_ptr<NestedField>;

// ──── Type 基类 ────
struct Type {
    TypeKind kind;

    explicit Type(TypeKind k) : kind(k) {}
    virtual ~Type() = default;

    virtual std::string ToString() const { return TypeKindName(kind); }

    // 复合类型的子字段（List/Map/Struct 覆写）
    virtual std::vector<NestedFieldPtr> fields() const { return {}; }
};

// ──── 基本类型 ────
#define ICEBERG_PRIMITIVE_TYPE(cls, k)                           \
    struct cls : Type {                                          \
        cls() : Type(TypeKind::k) {}                             \
        std::string ToString() const override { return TypeKindName(TypeKind::k); } \
        static std::shared_ptr<cls> Get() {                      \
            static auto inst = std::make_shared<cls>();          \
            return inst;                                         \
        }                                                        \
    }

ICEBERG_PRIMITIVE_TYPE(BooleanType,     kBoolean);
ICEBERG_PRIMITIVE_TYPE(IntType,         kInt);
ICEBERG_PRIMITIVE_TYPE(LongType,        kLong);
ICEBERG_PRIMITIVE_TYPE(FloatType,       kFloat);
ICEBERG_PRIMITIVE_TYPE(DoubleType,      kDouble);
ICEBERG_PRIMITIVE_TYPE(DateType,        kDate);
ICEBERG_PRIMITIVE_TYPE(TimeType,        kTime);
ICEBERG_PRIMITIVE_TYPE(TimestampType,   kTimestamp);
ICEBERG_PRIMITIVE_TYPE(TimestampTzType, kTimestampTz);
ICEBERG_PRIMITIVE_TYPE(StringType,      kString);
ICEBERG_PRIMITIVE_TYPE(BinaryType,      kBinary);
ICEBERG_PRIMITIVE_TYPE(UuidType,        kUuid);

#undef ICEBERG_PRIMITIVE_TYPE

// ──── DecimalType ────
struct DecimalType : Type {
    int32_t precision = 10;
    int32_t scale     = 0;

    DecimalType() : Type(TypeKind::kDecimal) {}
    DecimalType(int32_t p, int32_t s) : Type(TypeKind::kDecimal), precision(p), scale(s) {}

    std::string ToString() const override {
        return std::string("decimal(") + std::to_string(precision) + "," +
               std::to_string(scale) + ")";
    }
};

// ──── FixedType ────
struct FixedType : Type {
    int32_t length = 0;

    FixedType() : Type(TypeKind::kFixed) {}
    explicit FixedType(int32_t len) : Type(TypeKind::kFixed), length(len) {}

    std::string ToString() const override {
        return std::string("fixed[") + std::to_string(length) + "]";
    }
};

// ──── ListType ────
struct ListType : Type {
    NestedFieldPtr element_field;

    ListType() : Type(TypeKind::kList) {}
    explicit ListType(NestedFieldPtr elem)
        : Type(TypeKind::kList), element_field(std::move(elem)) {}

    std::vector<NestedFieldPtr> fields() const override {
        return {element_field};
    }

    TypePtr element_type() const { return element_field->type; }
};

// ──── MapType ────
struct MapType : Type {
    NestedFieldPtr key_field;
    NestedFieldPtr value_field;

    MapType() : Type(TypeKind::kMap) {}
    MapType(NestedFieldPtr k, NestedFieldPtr v)
        : Type(TypeKind::kMap), key_field(std::move(k)), value_field(std::move(v)) {}

    std::vector<NestedFieldPtr> fields() const override {
        return {key_field, value_field};
    }
};

// ──── StructType ────
struct StructType : Type {
    std::vector<NestedFieldPtr> fields_;

    StructType() : Type(TypeKind::kStruct) {}
    explicit StructType(std::vector<NestedFieldPtr> f)
        : Type(TypeKind::kStruct), fields_(std::move(f)) {}

    std::vector<NestedFieldPtr> fields() const override { return fields_; }
};

// ──── 辅助函数 ────
inline TypePtr TypeFromKind(TypeKind k) {
    switch (k) {
        case TypeKind::kBoolean:     return BooleanType::Get();
        case TypeKind::kInt:         return IntType::Get();
        case TypeKind::kLong:        return LongType::Get();
        case TypeKind::kFloat:       return FloatType::Get();
        case TypeKind::kDouble:      return DoubleType::Get();
        case TypeKind::kDate:        return DateType::Get();
        case TypeKind::kTime:        return TimeType::Get();
        case TypeKind::kTimestamp:   return TimestampType::Get();
        case TypeKind::kTimestampTz: return TimestampTzType::Get();
        case TypeKind::kString:      return StringType::Get();
        case TypeKind::kBinary:      return BinaryType::Get();
        case TypeKind::kUuid:        return UuidType::Get();
        default:                     return StringType::Get();  // fallback
    }
}

}  // namespace iceberg_lite
