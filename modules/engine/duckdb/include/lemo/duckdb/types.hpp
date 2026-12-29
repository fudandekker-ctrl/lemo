#pragma once

#include "lemo/common/schema.hpp"
#include <duckdb/common/types.hpp>
#include <stdexcept>

namespace lemo {
class UnsupportedTypeEncoding : public std::invalid_argument {
public:
    explicit UnsupportedTypeEncoding(const duckdb::LogicalType &type)
        : std::invalid_argument("unsupported encoded DuckDB type: " + type.ToString()) {}
};
// The engine's complete LogicalType is the computation type. No Lemo
// counterpart to DuckDB PhysicalType is needed.
using ComputeType = duckdb::LogicalType;
ComputeType decode_duckdb_type(const StorageType &encoded);
duckdb::LogicalType decode_duckdb_type(const LogicalType &encoded);
LogicalType encode_duckdb_type(const duckdb::LogicalType &type);
// Check exact scalar carrier compatibility without constructing a public field.
bool is_duckdb_storage_scalar(const duckdb::LogicalType &type);
// Restricted internal storage; does not expand public type encoding.
StorageType encode_duckdb_storage_type(const duckdb::LogicalType &type);
bool same_duckdb_types(const std::vector<duckdb::LogicalType> &left,
    const std::vector<duckdb::LogicalType> &right);

struct DuckDBColumn {
    uint32_t id;
    std::string name;
    duckdb::LogicalType type;
    bool nullable = true;
};
using DuckDBSchema = std::vector<DuckDBColumn>;
DuckDBSchema decode_duckdb_schema(const LogicalSchema &encoded);
DuckDBSchema decode_duckdb_schema(const StorageSchema &encoded);
LogicalSchema encode_duckdb_schema(const DuckDBSchema &schema);
} // namespace lemo
