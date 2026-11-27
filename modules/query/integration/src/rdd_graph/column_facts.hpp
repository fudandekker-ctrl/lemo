#pragma once
#include "lemo/execution/planning_heap.hpp"
#include "lemo/catalyst/expressions/expr_id.hpp"
#include "lemo/plan/physical_types.hpp"
#include <unordered_map>
#include <vector>
namespace lemo { class NativeBatchPlanningRDD; class NativeAggregateStateBinding; }
namespace lemo::native_rdd_execution_detail {
namespace p = physical;
namespace e = execution;
namespace c = catalyst;
struct Region;
struct OrderFact { duckdb::LogicalType type; p::ComparisonSemantics comparison; };
struct ColumnFacts {
    std::unordered_map<c::ExprId,p::HashContract,c::ExprIdHash> hash_columns;
    std::unordered_map<c::ExprId,OrderFact,c::ExprIdHash> order_columns;
    std::unordered_map<c::ExprId,e::PlanningBorrow<const NativeAggregateStateBinding>,c::ExprIdHash> state_columns;
    std::unordered_map<c::ExprId,c::ExprId,c::ExprIdHash> direct_aliases;
};
void collect_column_facts(const e::PlanningBorrow<const NativeBatchPlanningRDD> &,
    const std::vector<Region> &, ColumnFacts &);
} // namespace lemo::native_rdd_execution_detail
