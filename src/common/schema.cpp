#include "cspark/common/schema.hpp"
#include <set>
#include <stdexcept>
#include <tuple>

namespace cspark {
bool operator==(const DataType &a, const DataType &b) {
    return std::tie(a.kind, a.precision, a.scale) == std::tie(b.kind, b.precision, b.scale);
}
bool operator!=(const DataType &a, const DataType &b) { return !(a == b); }
DataType widened_integer_type(DataType type) {
    switch(type.kind) {
    case TypeKind::TinyInt: case TypeKind::UTinyInt: return {TypeKind::SmallInt};
    case TypeKind::USmallInt: return {TypeKind::Integer};
    case TypeKind::UInteger: return {TypeKind::BigInt};
    case TypeKind::UBigInt: return {TypeKind::Decimal,20,0};
    default: return type;
    }
}
std::string type_sql(const DataType &type) {
    if (type.kind == TypeKind::Decimal) {
        if (type.precision == 0 || type.precision > 38 || type.scale > type.precision)
            throw std::invalid_argument("invalid DECIMAL precision/scale");
        return "DECIMAL(" + std::to_string(type.precision) + "," + std::to_string(type.scale) + ")";
    }
    if (type.precision || type.scale) throw std::invalid_argument("precision/scale on non-DECIMAL type");
    switch (type.kind) {
    case TypeKind::BigInt: return "BIGINT";
    case TypeKind::Date: return "DATE";
    case TypeKind::Uuid: return "UUID";
    case TypeKind::Blob: return "BLOB";
    case TypeKind::Timestamp: return "TIMESTAMP";
    case TypeKind::Time: return "TIME";
    case TypeKind::TimestampTz: return "TIMESTAMP WITH TIME ZONE";
    case TypeKind::TinyInt: return "TINYINT";
    case TypeKind::UTinyInt: return "UTINYINT";
    case TypeKind::USmallInt: return "USMALLINT";
    case TypeKind::UInteger: return "UINTEGER";
    case TypeKind::UBigInt: return "UBIGINT";
    case TypeKind::Integer: return "INTEGER";
    case TypeKind::SmallInt: return "SMALLINT";
    case TypeKind::Double: return "DOUBLE";
    case TypeKind::Float: return "FLOAT";
    case TypeKind::Boolean: return "BOOLEAN";
    case TypeKind::Varchar: return "VARCHAR";
    default: throw std::invalid_argument("unsupported type");
    }
}
bool operator==(const ColumnField &a, const ColumnField &b) {
    return a.id == b.id && a.name == b.name && a.type == b.type && a.nullable == b.nullable;
}
void validate_schema(const Schema &schema) {
    if (schema.empty() || schema.size() > 10000) throw std::invalid_argument("invalid schema width");
    std::set<uint32_t> ids;
    std::set<std::string> names;
    for (const auto &column : schema) {
        type_sql(column.type);
        if (!column.id || column.name.empty() || column.name.find('\0') != std::string::npos ||
            !ids.insert(column.id).second || !names.insert(column.name).second)
            throw std::invalid_argument("invalid/duplicate column ID or name");
    }
}
const ColumnField &find_column(const Schema &schema, const std::string &name) {
    for (const auto &column : schema) if (column.name == name) return column;
    throw std::invalid_argument("unknown column " + name);
}
std::string sql_identifier(const std::string &name) {
    if (name.empty() || name.find('\0') != std::string::npos) throw std::invalid_argument("invalid identifier");
    std::string result = "\"";
    for (char c : name) { result += c; if (c == '"') result += c; }
    return result + "\"";
}
std::string describe_schema(const Schema &schema) {
    validate_schema(schema);
    std::string result;
    for (const auto &column : schema) {
        if (!result.empty()) result += ", ";
        result += std::to_string(column.id) + ":" + sql_identifier(column.name) + " " + type_sql(column.type) +
            (column.nullable ? " NULL" : " NOT NULL");
    }
    return result;
}
Schema raw_schema() { return {{1, "user_id", {}}, {2, "amount", {}}}; }
Schema partial_sum_schema() { return {{1, "user_id", {}}, {2, "partial_sum", {TypeKind::Decimal, 38, 0}}}; }
Schema total_schema() { return {{1, "user_id", {}}, {2, "total", {TypeKind::Decimal, 38, 0}}}; }
Schema joined_schema() { return {{1, "user_id", {}}, {2, "left_amount", {}}, {3, "right_amount", {}}}; }
} // namespace cspark
