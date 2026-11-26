#pragma once
#include "lemo/execution/replicate_rows_exec.hpp"
#include <duckdb/planner/logical_operator.hpp>
#include <duckdb/main/connection.hpp>
namespace lemo {
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_replicate_rows(duckdb::Connection &,
    const execution::ReplicateRowsExec &, duckdb::unique_ptr<duckdb::LogicalOperator>,
    duckdb::TableIndex parameters, duckdb::TableIndex range, duckdb::TableIndex projection);
}
