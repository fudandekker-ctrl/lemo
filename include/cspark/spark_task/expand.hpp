#pragma once
#include "cspark/execution/expand_exec.hpp"
#include <duckdb.hpp>
#include <duckdb/planner/logical_operator.hpp>
namespace cspark {
// Allocate both indexes from the owning Task's single index domain.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_expand(duckdb::Connection &,
    const execution::ExpandExec &,duckdb::unique_ptr<duckdb::LogicalOperator>,duckdb::TableIndex unnest_index,duckdb::TableIndex projection_index);
} // namespace cspark
