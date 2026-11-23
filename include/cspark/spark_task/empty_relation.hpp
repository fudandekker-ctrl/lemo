#pragma once
#include "cspark/execution/empty_relation_exec.hpp"
#include <duckdb.hpp>
#include <duckdb/planner/logical_operator.hpp>
namespace cspark {
// Only the selected Task's native empty input. No source reads, partition-count
// decisions, RDD/driver collection or fallback evaluation of the retained LP.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_empty_relation(
    const execution::EmptyRelationExec &, duckdb::TableIndex);
} // namespace cspark
