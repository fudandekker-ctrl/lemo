#pragma once
#include "lemo/execution/expand_exec.hpp"
#include <duckdb.hpp>
#include <duckdb/planner/logical_operator.hpp>
namespace lemo {
// Allocate both indexes from the owning Task's single index domain.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_expand(duckdb::Connection &,
    const execution::ExpandExec &,duckdb::unique_ptr<duckdb::LogicalOperator>,duckdb::TableIndex unnest_index,duckdb::TableIndex projection_index);
// Storage-only witness for an actual zero-business-column Expand. This returns
// the sealed format-82 shape, not a business schema or a row-domain certificate.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_expand_row_witness(duckdb::Connection &,
    const execution::ExpandExec &, duckdb::unique_ptr<duckdb::LogicalOperator>,
    duckdb::TableIndex unnest_index, duckdb::TableIndex projection_index, duckdb::TableIndex seal_index);
} // namespace lemo
