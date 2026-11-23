#pragma once
#include <optional>
#include <cstdint>
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/sort_exec.hpp"
#include "cspark/execution/limit.hpp"
#include <duckdb.hpp>
#include <duckdb/planner/logical_operator.hpp>
namespace cspark {
// Source slice(from,until) bounds, shared by metadata and native lowering.
struct NativeLimitBounds { std::optional<uint64_t> count; uint64_t skip=0; };
class NativeCollectLimitBinding;
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_collect_limit(
    const NativeCollectLimitBinding &,duckdb::unique_ptr<duckdb::LogicalOperator>);
NativeLimitBounds native_limit_bounds(const execution::BaseLimitExec &);
// Input is the native subtree for the exact planned child. Project's index is
// allocated by the whole-Task owner and must not collide with that subtree.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_project(duckdb::Connection &,
    const execution::ProjectExec &,duckdb::unique_ptr<duckdb::LogicalOperator>,duckdb::TableIndex);
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_filter(duckdb::Connection &,
    const execution::FilterExec &,duckdb::unique_ptr<duckdb::LogicalOperator>);
// Sort executes locally; global OrderedDistribution must already be satisfied.
// Spark's forced-spill testing hook has no implicit DuckDB equivalent.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_sort(duckdb::Connection &,
    const execution::SortExec &,duckdb::unique_ptr<duckdb::LogicalOperator>);
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_limit(
    const execution::BaseLimitExec &,duckdb::unique_ptr<duckdb::LogicalOperator>);
} // namespace cspark

namespace cspark {
class NativeTakeOrderedBinding;
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_take_ordered(duckdb::Connection &,
    const NativeTakeOrderedBinding &,duckdb::unique_ptr<duckdb::LogicalOperator>,duckdb::TableIndex);
}
