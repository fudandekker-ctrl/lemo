#pragma once

#include "lemo/execution/datasources/v2/merge_rows_exec.hpp"
#include <duckdb.hpp>
#include <duckdb/planner/logical_operator.hpp>
#include <optional>

namespace lemo {
// Checked MERGE requires the complete target row ID group in one Task.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_merge_actions(
    duckdb::Connection &, const execution::datasources::v2::MergeRowsExec &,
    duckdb::unique_ptr<duckdb::LogicalOperator>, duckdb::TableIndex unnest_index,
    duckdb::TableIndex projection_index, std::optional<duckdb::TableIndex> cardinality_index);
}
