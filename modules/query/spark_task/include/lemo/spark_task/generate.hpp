#pragma once
#include "lemo/execution/generate_exec.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/planner/logical_operator.hpp>

namespace lemo {
// Array/Map Explode/PosExplode, array-of-struct Inline and bound Stack. Validation is repeated on the actual region;
// no connection, evaluator or row objects are retained by the physical plan.
void validate_native_collection_generate(const execution::GenerateExec &);
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_collection_generate(
    duckdb::Connection &, const execution::GenerateExec &,
    duckdb::unique_ptr<duckdb::LogicalOperator>, duckdb::TableIndex capture,
    duckdb::TableIndex parameters, duckdb::TableIndex series, duckdb::TableIndex output);
}
