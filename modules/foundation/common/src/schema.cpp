#include "lemo/common/schema.hpp"
#include <set>
#include <stdexcept>
#include <tuple>
#include <sstream>
#include <iomanip>
#include <charconv>
#include <algorithm>

namespace lemo {
bool operator==(const StorageType &a, const StorageType &b) {
    return std::tie(a.kind, a.precision, a.scale, a.child_names, a.children) ==
        std::tie(b.kind, b.precision, b.scale, b.child_names, b.children);
}
bool operator!=(const StorageType &a, const StorageType &b) { return !(a == b); }
LogicalType widened_integer_type(LogicalType type) {
    switch(type.kind) {
    case LogicalTypeId::TinyInt: case LogicalTypeId::UTinyInt: return {LogicalTypeId::SmallInt};
    case LogicalTypeId::USmallInt: return {LogicalTypeId::Integer};
    case LogicalTypeId::UInteger: return {LogicalTypeId::BigInt};
    case LogicalTypeId::UBigInt: return {LogicalTypeId::Decimal,20,0};
    default: return type;
    }
}
namespace {
void check_storage_tree(const StorageType &type, unsigned depth, size_t &nodes) {
    if (depth > 32 || ++nodes > 10000) throw std::invalid_argument("storage type tree limit");
    if (type.kind == StorageTypeId::InternalList) {
        if (type.precision || type.scale || type.children.size() != 1 || !type.child_names.empty())
            throw std::invalid_argument("invalid internal LIST storage");
        check_storage_tree(type.children[0], depth + 1, nodes);
        return;
    }
    if (type.kind != StorageTypeId::InternalStruct) {
        validate_table_scalar(type);
        return;
    }
    if (type.precision || type.scale || type.children.empty() || type.children.size() != type.child_names.size())
        throw std::invalid_argument("invalid internal STRUCT storage");
    std::set<std::string> names;
    for (size_t i = 0; i < type.children.size(); ++i) {
        const auto &name = type.child_names[i];
        std::string folded = name;
        for (auto &c : folded) if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
        if (name.empty() || name.size() > 65536 || name.find('\0') != std::string::npos || !names.insert(folded).second)
            throw std::invalid_argument("invalid internal STRUCT field name");
        check_storage_tree(type.children[i], depth + 1, nodes);
    }
}
void write_children(std::ostream &out, const StorageType &type) {
    if (type.kind == StorageTypeId::InternalList) {
        const auto &child = type.children.at(0);
        out << ' ' << unsigned(child.kind) << ' ' << child.precision << ' ' << child.scale;
        write_children(out, child);
        return;
    }
    if (type.kind != StorageTypeId::InternalStruct) return;
    out << ' ' << type.children.size();
    for (size_t i = 0; i < type.children.size(); ++i) {
        const auto &child = type.children[i];
        out << ' ' << std::quoted(type.child_names[i]) << ' ' << unsigned(child.kind) << ' ' << child.precision << ' ' << child.scale;
        write_children(out, child);
    }
}
uint32_t storage_number(std::istream &in, uint32_t maximum) {
    std::string token; uint32_t value = 0;
    if (!(in >> token)) throw std::invalid_argument("missing storage type number");
    auto parsed = std::from_chars(token.data(), token.data() + token.size(), value);
    if (parsed.ec != std::errc{} || parsed.ptr != token.data() + token.size() || value > maximum)
        throw std::invalid_argument("invalid storage type number");
    return value;
}
void read_children(std::istream &in, StorageType &type, unsigned depth, size_t &nodes) {
    if (depth > 32 || ++nodes > 10000) throw std::invalid_argument("storage type tree limit");
    if (type.kind == StorageTypeId::InternalList) {
        StorageType child;
        child.kind = static_cast<StorageTypeId>(storage_number(in, max_storage_type_id));
        child.precision = storage_number(in, 38); child.scale = storage_number(in, 38);
        read_children(in, child, depth + 1, nodes);
        type.children.push_back(std::move(child));
        return;
    }
    if (type.kind != StorageTypeId::InternalStruct) return;
    const auto count = storage_number(in, 10000);
    if (!count || count > 10000 - nodes) throw std::invalid_argument("storage type field limit");
    for (uint32_t i = 0; i < count; ++i) {
        std::string name;
        in >> std::ws;
        if (in.peek() != '"' || !(in >> std::quoted(name))) throw std::invalid_argument("invalid storage field name");
        StorageType child;
        child.kind = static_cast<StorageTypeId>(storage_number(in, max_storage_type_id));
        child.precision = storage_number(in, 38); child.scale = storage_number(in, 38);
        read_children(in, child, depth + 1, nodes);
        type.child_names.push_back(std::move(name)); type.children.push_back(std::move(child));
    }
}
}
bool internal_storage_type(const StorageType &type) { return type.kind == StorageTypeId::InternalStruct || type.kind == StorageTypeId::InternalList; }
void validate_storage_type(const StorageType &type) {
    size_t nodes = 0;
    check_storage_tree(type, 0, nodes);
}
std::string storage_type_suffix(const StorageType &type) {
    validate_storage_type(type);
    std::ostringstream out; write_children(out, type); return out.str();
}
void read_storage_type_suffix(std::istream &in, StorageType &type) {
    type.child_names.clear(); type.children.clear();
    size_t nodes = 0; read_children(in, type, 0, nodes);
    validate_storage_type(type);
}
std::string type_sql(const StorageType &type) {
    validate_storage_type(type);
    if (type.kind == StorageTypeId::InternalList) return type_sql(type.children.at(0)) + "[]";
    if (type.kind == StorageTypeId::InternalStruct) {
        std::string result = "STRUCT(";
        for (size_t i = 0; i < type.children.size(); ++i) {
            if (i) result += ", ";
            result += sql_identifier(type.child_names[i]) + " " + type_sql(type.children[i]);
        }
        return result + ")";
    }
    return type_sql(logical_scalar_type(type));
}
std::string type_sql(const LogicalType &type) {
    validate_table_scalar(type);
    if (type.kind == LogicalTypeId::Decimal)
        return "DECIMAL(" + std::to_string(type.precision) + "," + std::to_string(type.scale) + ")";
    switch (type.kind) {
    case LogicalTypeId::BigInt: return "BIGINT";
    case LogicalTypeId::Date: return "DATE";
    case LogicalTypeId::Uuid: return "UUID";
    case LogicalTypeId::Blob: return "BLOB";
    case LogicalTypeId::Timestamp: return "TIMESTAMP";
    case LogicalTypeId::Time: return "TIME";
    case LogicalTypeId::TimestampTz: return "TIMESTAMP WITH TIME ZONE";
    case LogicalTypeId::TinyInt: return "TINYINT";
    case LogicalTypeId::UTinyInt: return "UTINYINT";
    case LogicalTypeId::USmallInt: return "USMALLINT";
    case LogicalTypeId::UInteger: return "UINTEGER";
    case LogicalTypeId::UBigInt: return "UBIGINT";
    case LogicalTypeId::Integer: return "INTEGER";
    case LogicalTypeId::SmallInt: return "SMALLINT";
    case LogicalTypeId::Double: return "DOUBLE";
    case LogicalTypeId::Float: return "FLOAT";
    case LogicalTypeId::Boolean: return "BOOLEAN";
    case LogicalTypeId::Varchar: return "VARCHAR";
    default: throw std::invalid_argument("unsupported type");
    }
}
namespace {
template <typename Fields, typename Validate>
void validate_fields(const Fields &schema, Validate validate) {
    if (schema.empty() || schema.size() > 10000) throw std::invalid_argument("invalid schema width");
    std::set<uint32_t> ids;
    std::set<std::string> names;
    for (const auto &column : schema) {
        validate(column.type);
        if (!column.id || column.name.empty() || column.name.find('\0') != std::string::npos ||
            !ids.insert(column.id).second || !names.insert(column.name).second)
            throw std::invalid_argument("invalid/duplicate column ID or name");
    }
}
template <typename Fields>
const auto &lookup(const Fields &schema, const std::string &name) {
    for (const auto &column : schema) if (column.name == name) return column;
    throw std::invalid_argument("unknown column " + name);
}
}
void validate_schema(const LogicalSchema &schema) {
    validate_fields(schema, [](const LogicalType &type) { validate_table_scalar(type); });
}
void validate_storage_schema(const StorageSchema &schema) {
    validate_fields(schema, validate_storage_type);
}
void validate_table_storage_schema(const StorageSchema &schema) {
    validate_fields(schema, [](const StorageType &type) { validate_table_scalar(type); });
}
const LogicalField &find_column(const LogicalSchema &schema, const std::string &name) { return lookup(schema, name); }
const StorageField &find_column(const StorageSchema &schema, const std::string &name) { return lookup(schema, name); }
std::string sql_identifier(const std::string &name) {
    if (name.empty() || name.find('\0') != std::string::npos) throw std::invalid_argument("invalid identifier");
    std::string result = "\"";
    for (char c : name) { result += c; if (c == '"') result += c; }
    return result + "\"";
}
template <typename Fields>
static std::string describe(const Fields &schema) {
    std::string result;
    for (const auto &column : schema) {
        if (!result.empty()) result += ", ";
        result += std::to_string(column.id) + ":" + sql_identifier(column.name) + " " + type_sql(column.type) +
            (column.nullable ? " NULL" : " NOT NULL");
    }
    return result;
}
std::string describe_schema(const LogicalSchema &schema) {
    validate_schema(schema);
    return describe(schema);
}
std::string describe_schema(const StorageSchema &schema) {
    validate_storage_schema(schema);
    return describe(schema);
}
} // namespace lemo
