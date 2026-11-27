#pragma once
#include "lemo/execution/local_table_scan_exec.hpp"
#include <duckdb.hpp>
#include <duckdb/planner/logical_operator.hpp>
#include <optional>
namespace lemo {
// The Stage/Task owner chooses this exact slice; no default full-collection scan
// or partition-count heuristic is installed by the Task-local compiler.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_local_table_scan(duckdb::Connection &,
    const execution::LocalTableScanExec &, uint64_t offset, uint64_t count, duckdb::TableIndex,
    std::optional<duckdb::TableIndex> zero_column_projection = {});
} // namespace lemo
