#pragma once
#include "cspark/master/planning.hpp"
#include "cspark/frontend/sql.hpp"

namespace cspark {
// Entry-layer convenience composition of frontend binding and master planning.
ExecutionPlan compile_sql(const std::string &sql, const TableCatalog &tables,
                          uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Auto, ScanPlanningOptions scan = {});
} // namespace cspark
