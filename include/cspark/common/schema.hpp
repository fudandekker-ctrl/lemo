#pragma once
#include <cstdint>
#include <string>
#include <vector>

namespace cspark {
// Stable engine-free ingress, protocol and persisted-schema representation.
// Backend computational plans use duckdb::LogicalType (duckdb/types.hpp).
enum class TypeKind { BigInt, Decimal, Boolean, Varchar, Date, Integer, Double, SmallInt, Float, Uuid, Blob, Timestamp, Time, TimestampTz, TinyInt, UTinyInt, USmallInt, UInteger, UBigInt, Last = UBigInt };
struct DataType {
    TypeKind kind = TypeKind::BigInt;
    uint32_t precision = 0;
    uint32_t scale = 0;
};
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
const ColumnField &find_column(const Schema &schema, const std::string &name);
std::string describe_schema(const Schema &schema);
std::string sql_identifier(const std::string &name);
Schema raw_schema();
Schema partial_sum_schema();
Schema total_schema();
Schema joined_schema();
} // namespace cspark
