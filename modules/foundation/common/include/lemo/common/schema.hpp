#pragma once
#include "lemo/common/table_types.hpp"
#include <iosfwd>

namespace lemo {
std::string storage_type_suffix(const StorageType &type);
void read_storage_type_suffix(std::istream &in, StorageType &type);
bool internal_storage_type(const StorageType &type);
std::string type_sql(const StorageType &type);
std::string type_sql(const LogicalType &type);
LogicalType widened_integer_type(LogicalType type);
void validate_schema(const LogicalSchema &schema);
void validate_storage_type(const StorageType &type);
void validate_storage_schema(const StorageSchema &schema);
void validate_table_storage_schema(const StorageSchema &schema);
const LogicalField &find_column(const LogicalSchema &schema, const std::string &name);
const StorageField &find_column(const StorageSchema &schema, const std::string &name);
std::string describe_schema(const LogicalSchema &schema);
std::string describe_schema(const StorageSchema &schema);
std::string sql_identifier(const std::string &name);
} // namespace lemo
