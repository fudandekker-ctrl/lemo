#pragma once
#include "cspark/native_planning/distribution.hpp"
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_materialized_cte.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <algorithm>
#include <functional>
#include <limits>
#include <map>
#include <optional>
#include <set>

namespace cspark::native_query_detail {
// Output consumption, not a promise about every expression below this node.
// Unknown is deliberately distinct from Complete; Filter cannot translate an
// output prefix into an input row count. None is the merge identity only.
enum class DemandKind { None, Prefix, Unknown, Complete };
struct EvaluationDemand {
    DemandKind kind = DemandKind::None;
    uint64_t rows = 0;
    bool finite_origin = false;
    bool may_skip = false;
};
inline bool finite_demand(EvaluationDemand demand) {
    return demand.kind == DemandKind::Prefix || demand.finite_origin;
}
inline EvaluationDemand merge_demand(EvaluationDemand a, EvaluationDemand b) {
    if (a.kind == DemandKind::None) return b;
    if (b.kind == DemandKind::None) return a;
    if (a.kind == DemandKind::Complete && b.kind == DemandKind::Complete)
        return {DemandKind::Complete, 0, a.finite_origin && b.finite_origin};
    if (a.kind == DemandKind::Complete) return a;
    if (b.kind == DemandKind::Complete) return b;
    if (a.kind == DemandKind::Unknown || b.kind == DemandKind::Unknown)
        return {DemandKind::Unknown, 0, finite_demand(a) || finite_demand(b), a.may_skip && b.may_skip};
    return {DemandKind::Prefix, std::max(a.rows, b.rows), true, a.may_skip && b.may_skip};
}
struct EvaluationDemands {
    std::map<const duckdb::LogicalOperator *, EvaluationDemand> outputs;
    std::map<uint64_t, EvaluationDemand> shared;
    std::set<const duckdb::LogicalOperator *> closures;
};
inline bool evaluation_sensitive(duckdb::LogicalOperator &node) {
    bool result = false;
    duckdb::LogicalOperatorVisitor::EnumerateExpressions(node, [&](duckdb::unique_ptr<duckdb::Expression> *expression) {
        // CanThrow includes casts/arithmetic, not just an explicit error().
        result |= (*expression)->CanThrow() || (*expression)->IsVolatile();
    });
    return result;
}
// An ungrouped aggregate emits one row even when its input is empty.
// Filters, slices and general CTE reads cannot prove that same lower bound.
inline bool one_row_aggregate_product(const duckdb::LogicalOperator &node) {
    using K = duckdb::LogicalOperatorType;
    switch (node.type) {
    case K::LOGICAL_AGGREGATE_AND_GROUP_BY: {
        const auto &aggregate = node.Cast<duckdb::LogicalAggregate>();
        return aggregate.groups.empty() && aggregate.grouping_functions.empty() &&
            aggregate.grouping_sets.size() <= 1 &&
            (aggregate.grouping_sets.empty() || aggregate.grouping_sets.front().empty());
    }
    case K::LOGICAL_PROJECTION:
        return node.children.size() == 1 && one_row_aggregate_product(*node.children.front());
    case K::LOGICAL_MATERIALIZED_CTE:
        return node.children.size() == 2 &&
            node.Cast<duckdb::LogicalMaterializedCTE>().correlated_columns.empty() &&
            one_row_aggregate_product(*node.children[1]);
    case K::LOGICAL_CROSS_PRODUCT:
        return node.children.size() == 2 && one_row_aggregate_product(*node.children[0]) &&
            one_row_aggregate_product(*node.children[1]);
    default:
        return false;
    }
}
inline std::optional<uint64_t> complete_shared_read(duckdb::LogicalOperator *input) {
    using K = duckdb::LogicalOperatorType;
    while (input->type == K::LOGICAL_PROJECTION || input->type == K::LOGICAL_FILTER) {
        if (input->children.size() != 1 || evaluation_sensitive(*input)) return {};
        input = input->children.front().get();
    }
    if (input->type != K::LOGICAL_CTE_REF) return {};
    const auto &read = input->Cast<duckdb::LogicalCTERef>();
    if (read.is_recurring || read.correlated_columns) return {};
    return read.cte_index.index;
}
inline std::optional<uint64_t> shared_hash_join_input(duckdb::LogicalComparisonJoin &join) {
    namespace d = duckdb;
    if (join.join_type != d::JoinType::INNER || join.children.size() != 2 ||
        join.HasSideEffects() || join.HasVolatileExpressions()) return {};
    const auto left = complete_shared_read(join.children.front().get());
    if (!left || left != complete_shared_read(join.children.back().get())) return {};
    const bool hashable = std::any_of(join.conditions.begin(), join.conditions.end(), [](const auto &condition) {
        if (!condition.IsComparison() ||
            (condition.GetComparisonType() != d::ExpressionType::COMPARE_EQUAL &&
             condition.GetComparisonType() != d::ExpressionType::COMPARE_NOT_DISTINCT_FROM)) return false;
        const auto &lhs = condition.GetLHS();
        const auto &rhs = condition.GetRHS();
        return lhs.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
            rhs.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
            lhs.GetReturnType().EqualsIncludingCollation(rhs.GetReturnType()) &&
            native_join_hash_type(lhs.GetReturnType(), true);
    });
    return hashable ? left : std::nullopt;
}
inline EvaluationDemands evaluation_demands(duckdb::LogicalOperator &root) {
    namespace d = duckdb;
    using K = d::LogicalOperatorType;
    EvaluationDemands result;
    std::vector<d::LogicalOperator *> controls;
    std::function<void(d::LogicalOperator &, EvaluationDemand)> visit = [&](d::LogicalOperator &node, EvaluationDemand demand) {
        result.outputs[&node] = demand;
        const bool control = node.type == K::LOGICAL_LIMIT || node.type == K::LOGICAL_MATERIALIZED_CTE;
        if (control) controls.push_back(&node);
        if (demand.kind != DemandKind::Complete && evaluation_sensitive(node)) {
            if (!controls.empty() && finite_demand(demand)) result.closures.insert(controls.back());
        }
        if (node.type == K::LOGICAL_CTE_REF) {
            const auto index = node.Cast<d::LogicalCTERef>().cte_index.index;
            result.shared[index] = merge_demand(result.shared[index], demand);
        } else if (node.type == K::LOGICAL_MATERIALIZED_CTE && node.children.size() == 2) {
            // Read demands include nested producers in the continuation. Resolve
            // them before visiting this producer; never use its first reader.
            visit(*node.children[1], demand);
            const auto index = node.Cast<d::LogicalMaterializedCTE>().table_index.index;
            const auto found = result.shared.find(index);
            visit(*node.children[0], found == result.shared.end() ? EvaluationDemand{DemandKind::Unknown, 0} : found->second);
        } else {
            EvaluationDemand child{DemandKind::Unknown, 0, finite_demand(demand), true};
            if (node.type == K::LOGICAL_PROJECTION) child = demand;
            else if (node.type == K::LOGICAL_FILTER) {
                child.may_skip = demand.may_skip;
                if (demand.kind == DemandKind::Complete) child = demand;
            } else if (node.type == K::LOGICAL_UNION) {
                if (demand.kind == DemandKind::Complete) child = demand;
            } else if (node.type == K::LOGICAL_CROSS_PRODUCT && !demand.may_skip &&
                       ((demand.kind == DemandKind::Complete && demand.finite_origin) ||
                        (demand.kind == DemandKind::Prefix && demand.rows > 0)) &&
                       one_row_aggregate_product(node) &&
                       !node.HasSideEffects() && !node.HasVolatileExpressions()) {
                // A requested product row must consume the sole row of each
                // branch. Leave guarded or possibly empty products unchanged.
                child = {DemandKind::Complete, 0, true};
            } else if (node.type == K::LOGICAL_ORDER_BY || node.type == K::LOGICAL_TOP_N ||
                       node.type == K::LOGICAL_AGGREGATE_AND_GROUP_BY) {
                // A blocking reader needs all rows only if it is reached. An
                // unconsumed UNION branch cannot force a shared producer full.
                if (demand.kind == DemandKind::Complete) child = demand;
                else if (!demand.may_skip && finite_demand(demand) &&
                    !(demand.kind == DemandKind::Prefix && !demand.rows)) child = {DemandKind::Complete, 0};
            } else if (node.type == K::LOGICAL_WINDOW || node.type == K::LOGICAL_DISTINCT) {
                if (demand.kind == DemandKind::Complete) child = demand;
            }
            else if (node.type == K::LOGICAL_LIMIT) {
                const auto &limit = node.Cast<d::LogicalLimit>();
                if (limit.limit_val.Type() == d::LimitNodeType::CONSTANT_VALUE &&
                    (limit.offset_val.Type() == d::LimitNodeType::CONSTANT_VALUE || limit.offset_val.Type() == d::LimitNodeType::UNSET)) {
                    auto rows = limit.limit_val.GetConstantValue();
                    const auto offset = limit.offset_val.Type() == d::LimitNodeType::UNSET ? 0 : limit.offset_val.GetConstantValue();
                    if (demand.kind == DemandKind::Prefix) rows = std::min<uint64_t>(rows, demand.rows);
                    if (!rows) child = {DemandKind::Prefix, 0, true, true};
                    else if (rows <= std::numeric_limits<uint64_t>::max() - offset)
                        // Complete demand inferred for an outer product must
                        // not remove the evaluation guard below an inner slice.
                        child = {DemandKind::Prefix, rows + offset, true,
                            demand.may_skip || (demand.kind == DemandKind::Complete && demand.finite_origin)};
                } else if (limit.limit_val.Type() == d::LimitNodeType::UNSET && demand.kind == DemandKind::Complete)
                    child = demand;
            }
            if (node.type == K::LOGICAL_COMPARISON_JOIN && demand.kind == DemandKind::Complete && !demand.may_skip) {
                // A reached hash build scans its entire read before probing. If
                // both sides read one CTE, build-side choice cannot change that
                // producer demand. Keep ordinary per-branch evaluation guards.
                if (const auto index = shared_hash_join_input(node.Cast<d::LogicalComparisonJoin>()))
                    result.shared[*index] = merge_demand(result.shared[*index], demand);
            }
            for (auto &input : node.children) visit(*input, child);
        }
        if (control) controls.pop_back();
    };
    visit(root, {DemandKind::Complete, 0});
    return result;
}
} // namespace cspark::native_query_detail
