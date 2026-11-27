#include "lemo/common/schema.hpp"
#include <set>
#include <stdexcept>
#include <tuple>
#include <sstream>
#include <iomanip>
#include <charconv>
#include <algorithm>

namespace lemo {
bool operator==(const DataType &a, const DataType &b) {
    return std::tie(a.kind, a.precision, a.scale, a.child_names, a.children) ==
        std::tie(b.kind, b.precision, b.scale, b.child_names, b.children);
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
namespace {
void check_storage_tree(const DataType &type, unsigned depth, size_t &nodes) {
    if (depth > 32 || ++nodes > 10000) throw std::invalid_argument("storage type tree limit");
    if (type.kind == TypeKind::InternalList) {
        if (type.precision || type.scale || type.children.size() != 1 || !type.child_names.empty())
            throw std::invalid_argument("invalid internal LIST storage");
        check_storage_tree(type.children[0], depth + 1, nodes);
        return;
    }
    if (type.kind != TypeKind::InternalStruct) {
        if (!type.children.empty() || !type.child_names.empty()) throw std::invalid_argument("scalar storage has children");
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
void write_children(std::ostream &out, const DataType &type) {
    if (type.kind == TypeKind::InternalList) {
        const auto &child = type.children.at(0);
        out << ' ' << unsigned(child.kind) << ' ' << child.precision << ' ' << child.scale;
        write_children(out, child);
        return;
    }
    if (type.kind != TypeKind::InternalStruct) return;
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
void read_children(std::istream &in, DataType &type, unsigned depth, size_t &nodes) {
    if (depth > 32 || ++nodes > 10000) throw std::invalid_argument("storage type tree limit");
    if (type.kind == TypeKind::InternalList) {
        DataType child;
        child.kind = static_cast<TypeKind>(storage_number(in, unsigned(TypeKind::InternalList)));
        child.precision = storage_number(in, 38); child.scale = storage_number(in, 38);
        read_children(in, child, depth + 1, nodes);
        type.children.push_back(std::move(child));
        return;
    }
    if (type.kind != TypeKind::InternalStruct) return;
    const auto count = storage_number(in, 10000);
    if (!count || count > 10000 - nodes) throw std::invalid_argument("storage type field limit");
    for (uint32_t i = 0; i < count; ++i) {
        std::string name;
        in >> std::ws;
        if (in.peek() != '"' || !(in >> std::quoted(name))) throw std::invalid_argument("invalid storage field name");
        DataType child;
        child.kind = static_cast<TypeKind>(storage_number(in, unsigned(TypeKind::InternalList)));
        child.precision = storage_number(in, 38); child.scale = storage_number(in, 38);
        read_children(in, child, depth + 1, nodes);
        type.child_names.push_back(std::move(name)); type.children.push_back(std::move(child));
    }
}
}
bool internal_storage_type(const DataType &type) { return type.kind == TypeKind::InternalStruct || type.kind == TypeKind::InternalList; }
std::string storage_type_suffix(const DataType &type) {
    size_t nodes = 0; check_storage_tree(type, 0, nodes);
    std::ostringstream out; write_children(out, type); return out.str();
}
void read_storage_type_suffix(std::istream &in, DataType &type) {
    type.child_names.clear(); type.children.clear();
    size_t nodes = 0; read_children(in, type, 0, nodes);
    nodes = 0; check_storage_tree(type, 0, nodes);
    (void)type_sql(type);
}
std::string type_sql(const DataType &type) {
    size_t nodes = 0; check_storage_tree(type, 0, nodes);
    if (type.kind == TypeKind::InternalList) return type_sql(type.children.at(0)) + "[]";
    if (type.kind == TypeKind::InternalStruct) {
        std::string result = "STRUCT(";
        for (size_t i = 0; i < type.children.size(); ++i) {
            if (i) result += ", ";
            result += sql_identifier(type.child_names[i]) + " " + type_sql(type.children[i]);
        }
        return result + ")";
    }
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
void validate_storage_schema(const Schema &schema) {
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
void validate_schema(const Schema &schema) {
    validate_storage_schema(schema);
    for (const auto &field : schema)
        if (internal_storage_type(field.type)) throw std::invalid_argument("internal storage is not a public schema type");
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
    validate_storage_schema(schema);
    std::string result;
    for (const auto &column : schema) {
        if (!result.empty()) result += ", ";
        result += std::to_string(column.id) + ":" + sql_identifier(column.name) + " " + type_sql(column.type) +
            (column.nullable ? " NULL" : " NOT NULL");
    }
    return result;
}
} // namespace lemo
