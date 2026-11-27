#pragma once
#include <cstdint>
#include <string>
#include <vector>
#include <iosfwd>

namespace lemo {
// Stable engine-free ingress, protocol and persisted-schema representation.
// Backend computational plans use duckdb::LogicalType (duckdb/types.hpp).
enum class TypeKind { BigInt, Decimal, Boolean, Varchar, Date, Integer, Double, SmallInt, Float, Uuid, Blob, Timestamp, Time, TimestampTz, TinyInt, UTinyInt, USmallInt, UInteger, UBigInt, InternalStruct, InternalList, Last = UBigInt };
struct DataType {
    TypeKind kind = TypeKind::BigInt;
    uint32_t precision = 0;
    uint32_t scale = 0;
    // Internal Task storage only; never a public SQL/PG type.
    std::vector<std::string> child_names = {};
    std::vector<DataType> children = {};
};
// Scalar wire text is unchanged; internal nested storage adds a recursive suffix.
std::string storage_type_suffix(const DataType &type);
void read_storage_type_suffix(std::istream &in, DataType &type);
bool internal_storage_type(const DataType &type);
bool operator==(const DataType &a, const DataType &b);
bool operator!=(const DataType &a, const DataType &b);
std::string type_sql(const DataType &type);
// Exact signed/DECIMAL domain for compact and unsigned integers.
DataType widened_integer_type(DataType type);
struct ColumnField {
    uint32_t id;
    std::string name;
    DataType type;
    bool nullable = true;
};
using Schema = std::vector<ColumnField>;
bool operator==(const ColumnField &a, const ColumnField &b);
void validate_schema(const Schema &schema);
void validate_storage_schema(const Schema &schema);
const ColumnField &find_column(const Schema &schema, const std::string &name);
std::string describe_schema(const Schema &schema);
std::string sql_identifier(const std::string &name);
} // namespace lemo
