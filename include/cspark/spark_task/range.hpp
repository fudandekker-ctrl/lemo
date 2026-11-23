#pragma once
#include "cspark/execution/range_exec.hpp"
#include <duckdb.hpp>
#include <duckdb/planner/logical_operator.hpp>
namespace cspark {
struct NativeRangeIndexes {
    duckdb::TableIndex seed;
    duckdb::TableIndex parameters;
    duckdb::TableIndex output;
};
// The Stage/Task owner selects the partition and supplies three fresh indexes
// from its shared allocation domain. This builds one complete native input;
// it neither generates rows in C++ nor selects/merges Task partitions.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_range(duckdb::Connection &,
    const execution::RangeExec &, int32_t partition, NativeRangeIndexes);
} // namespace cspark
