#pragma once
#include "lemo/plan/logical.hpp"
#include "lemo/storage/parquet.hpp"
#include <string_view>

namespace lemo {
// Reads each local Parquet file's schema, rejects unsupported/mixed structures.
// Ordinal field IDs are query-local until a persistent catalog owns their identity.
TableDefinition discover_parquet_table(const std::vector<std::filesystem::path> &files, std::string_view source_name = {});
} // namespace lemo
