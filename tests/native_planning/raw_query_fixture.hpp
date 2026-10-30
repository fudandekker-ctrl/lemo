#pragma once
#include "cspark/native_planning/query.hpp"

namespace cspark {
// Test reference parser over fixed sources; production accepts PG-owned values.
ExecutionPlan compile_native_sql(const std::string &sql, const TableCatalog &fixed,
    uint32_t buckets, const NativePlanningOptions &options = {});
} // namespace cspark
