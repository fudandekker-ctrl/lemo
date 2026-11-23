#pragma once
#include "cspark/execution/local_table_scan_exec.hpp"
#include <duckdb.hpp>
#include <duckdb/planner/logical_operator.hpp>
namespace cspark {
// The Stage/Task owner chooses this exact slice; no default full-collection scan
// or partition-count heuristic is installed by the Task-local compiler.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_local_table_scan(duckdb::Connection &,
    const execution::LocalTableScanExec &, uint64_t offset, uint64_t count, duckdb::TableIndex);
} // namespace cspark
