#pragma once

#include "cspark/common/schema.hpp"
#include <duckdb/common/types.hpp>
#include <stdexcept>

namespace cspark {
class UnsupportedTypeEncoding : public std::invalid_argument {
public:
    explicit UnsupportedTypeEncoding(const duckdb::LogicalType &type)
        : std::invalid_argument("unsupported encoded DuckDB type: " + type.ToString()) {}
};
// DataType is the engine-free ingress/wire/storage encoding. Backend plans use
// LogicalType directly; these conversions do not infer or widen SQL types.
duckdb::LogicalType decode_duckdb_type(const DataType &encoded);
DataType encode_duckdb_type(const duckdb::LogicalType &type);
// Restricted internal storage; does not expand public type encoding.
DataType encode_duckdb_storage_type(const duckdb::LogicalType &type);
bool same_duckdb_types(const std::vector<duckdb::LogicalType> &left,
    const std::vector<duckdb::LogicalType> &right);

struct DuckDBColumn {
    uint32_t id;
    std::string name;
    duckdb::LogicalType type;
    bool nullable = true;
};
using DuckDBSchema = std::vector<DuckDBColumn>;
DuckDBSchema decode_duckdb_schema(const Schema &encoded);
Schema encode_duckdb_schema(const DuckDBSchema &schema);
} // namespace cspark
