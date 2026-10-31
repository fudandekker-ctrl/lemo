#pragma once
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_materialized_cte.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <algorithm>
#include <functional>
#include <limits>
#include <map>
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
    if (a.kind == DemandKind::Complete || b.kind == DemandKind::Complete) return {DemandKind::Complete, 0};
    if (a.kind == DemandKind::Unknown || b.kind == DemandKind::Unknown)
        return {DemandKind::Unknown, 0, finite_demand(a) || finite_demand(b), a.may_skip && b.may_skip};
    return {DemandKind::Prefix, std::max(a.rows, b.rows), true, a.may_skip && b.may_skip};
}
struct EvaluationDemands {
    std::map<const duckdb::LogicalOperator *, EvaluationDemand> outputs;
    std::map<uint64_t, EvaluationDemand> shared;
    std::set<const duckdb::LogicalOperator *> closures;
    bool unclosed_effect = false;
};
inline bool evaluation_sensitive(duckdb::LogicalOperator &node) {
    bool result = false;
    duckdb::LogicalOperatorVisitor::EnumerateExpressions(node, [&](duckdb::unique_ptr<duckdb::Expression> *expression) {
        // CanThrow includes casts/arithmetic, not just an explicit error().
        result |= (*expression)->CanThrow() || (*expression)->IsVolatile();
    });
    return result;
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
            if (controls.empty()) result.unclosed_effect = true;
            else if (finite_demand(demand)) result.closures.insert(controls.back());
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
            } else if (node.type == K::LOGICAL_ORDER_BY || node.type == K::LOGICAL_TOP_N ||
                       node.type == K::LOGICAL_AGGREGATE_AND_GROUP_BY) {
                // A blocking reader needs all rows only if it is reached. An
                // unconsumed UNION branch cannot force a shared producer full.
                if (demand.kind == DemandKind::Complete || (!demand.may_skip && finite_demand(demand) &&
                    !(demand.kind == DemandKind::Prefix && !demand.rows))) child = {DemandKind::Complete, 0};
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
                        child = {DemandKind::Prefix, rows + offset, true, demand.may_skip};
                } else if (limit.limit_val.Type() == d::LimitNodeType::UNSET && demand.kind == DemandKind::Complete)
                    child = demand;
            }
            for (auto &input : node.children) visit(*input, child);
        }
        if (control) controls.pop_back();
    };
    visit(root, {DemandKind::Complete, 0});
    return result;
}
} // namespace cspark::native_query_detail
