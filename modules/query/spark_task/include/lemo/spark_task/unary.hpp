#pragma once
#include <optional>
#include <cstdint>
#include <functional>
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/limit.hpp"
#include <duckdb.hpp>
#include <duckdb/planner/logical_operator.hpp>
namespace lemo {
namespace execution::native_scalar { class NativeScalarEvalExec; }
// Source slice(from,until) bounds, shared by metadata and native lowering.
struct NativeLimitBounds { std::optional<uint64_t> count; uint64_t skip=0; };
class NativeCollectLimitBinding;
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_collect_limit(
    const NativeCollectLimitBinding &,duckdb::unique_ptr<duckdb::LogicalOperator>);
NativeLimitBounds native_limit_bounds(const execution::BaseLimitExec &);
// Input is the native subtree for the exact planned child. Project's index is
// allocated by the whole-Task owner and must not collide with that subtree.
// input_types_resolved is only for a just-validated, unchanged child in the
// closed-region builder. Other callers retain full recursive type resolution.
bool projects_merge_target_id(const execution::ProjectExec &);
bool is_merge_target_id_project(const execution::SparkPlan::Ptr &);
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_merge_target_id(
    duckdb::Connection &, const execution::ProjectExec &, duckdb::unique_ptr<duckdb::LogicalOperator>,
    duckdb::TableIndex window_index, duckdb::TableIndex projection_index);
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_project(duckdb::Connection &,
    const execution::ProjectExec &,duckdb::unique_ptr<duckdb::LogicalOperator>,duckdb::TableIndex,
    bool input_types_resolved = false);
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_scalar_eval(duckdb::Connection &,
    execution::PlanningBorrow<const execution::native_scalar::NativeScalarEvalExec>, duckdb::unique_ptr<duckdb::LogicalOperator>,
    const std::function<duckdb::TableIndex()> &);
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_filter(duckdb::Connection &,
    const execution::FilterExec &,duckdb::unique_ptr<duckdb::LogicalOperator>, bool input_types_resolved = false);
// Sort executes locally; global OrderedDistribution must already be satisfied.
// Spark's forced-spill testing hook has no implicit DuckDB equivalent.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_sort(duckdb::Connection &,
    const execution::SortExec &,duckdb::unique_ptr<duckdb::LogicalOperator>);
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_limit(
    const execution::BaseLimitExec &,duckdb::unique_ptr<duckdb::LogicalOperator>);
} // namespace lemo

namespace lemo {
class NativeTakeOrderedBinding;
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_take_ordered(duckdb::Connection &,
    const NativeTakeOrderedBinding &,duckdb::unique_ptr<duckdb::LogicalOperator>,duckdb::TableIndex);
}
