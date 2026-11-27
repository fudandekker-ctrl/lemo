#pragma once
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/detail/row_domains.hpp"
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <duckdb/planner/operator/logical_materialized_cte.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <algorithm>
#include <functional>
#include <set>
#include <vector>

namespace lemo::native_query_detail {
namespace grouping_cte_scope_detail {
namespace d = duckdb;
using Path = std::vector<size_t>;
using Scope = std::set<uint64_t>;

inline bool public_boundary(d::LogicalOperator &node) {
    try { (void)native_intermediate_schema(node.types); }
    catch (const std::invalid_argument &) { return false; }
    return true;
}

inline bool has_state(d::LogicalOperator &node) {
    for (const auto &type : node.types) if (type.IsAggregateState()) return true;
    bool found = false;
    d::LogicalOperatorVisitor::EnumerateExpressions(node, [&](d::unique_ptr<d::Expression> *expression) {
        d::ExpressionIterator::EnumerateExpression(*expression, [&](d::Expression &value) {
            found = found || value.GetReturnType().IsAggregateState();
        });
    });
    if (found) return true;
    for (auto &child : node.children) if (has_state(*child)) return true;
    return false;
}

// Preserve lexical CTE visibility: an owner is visible only in child 1, never
// its own non-recursive producer. Binding witnesses do not authorize a free CTE.
inline bool valid_scope(d::LogicalOperator &node, const Scope &visible,
                        lemo::detail::RowWitnesses &produced, lemo::detail::RowWitnesses &referenced) {
    using K = d::LogicalOperatorType;
    if (node.type == K::LOGICAL_DELIM_JOIN || node.type == K::LOGICAL_DELIM_GET ||
        node.type == K::LOGICAL_RECURSIVE_CTE) return false;
    if (node.type == K::LOGICAL_CTE_REF) {
        const auto &ref = node.Cast<d::LogicalCTERef>();
        if (ref.is_recurring || ref.correlated_columns || !visible.count(ref.cte_index.index)) return false;
    }
    bool valid = true;
    for (const auto &binding : node.GetColumnBindings()) produced.insert(binding);
    d::LogicalOperatorVisitor::EnumerateExpressions(node, [&](d::unique_ptr<d::Expression> *expression) {
        d::ExpressionIterator::EnumerateExpression(*expression, [&](d::Expression &value) {
            if (value.IsVolatile() || value.GetExpressionClass() == d::ExpressionClass::BOUND_SUBQUERY)
                valid = false;
            if (value.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF) {
                const auto &ref = value.Cast<d::BoundColumnRefExpression>();
                if (ref.Depth()) valid = false;
                referenced.insert(ref.Binding());
            }
        });
    });
    if (!valid) return false;
    if (node.type == K::LOGICAL_MATERIALIZED_CTE) {
        auto &owner = node.Cast<d::LogicalMaterializedCTE>();
        if (node.children.size() != 2 || !owner.correlated_columns.empty() ||
            visible.count(owner.table_index.index)) return false;
        if (!valid_scope(*node.children[0], visible, produced, referenced)) return false;
        auto continuation_scope = visible;
        continuation_scope.insert(owner.table_index.index);
        return valid_scope(*node.children[1], continuation_scope, produced, referenced);
    }
    for (auto &child : node.children)
        if (!valid_scope(*child, visible, produced, referenced)) return false;
    return true;
}

inline bool business_producer(d::LogicalOperator &node, const Scope &visible) {
    if (!public_boundary(node) || has_state(node) || node.HasSideEffects()) return false;
    lemo::detail::RowWitnesses produced, referenced;
    if (!valid_scope(node, visible, produced, referenced)) return false;
    for (const auto &binding : referenced) if (!produced.count(binding)) return false;
    return true;
}

inline bool grouping_kernel(d::LogicalOperator &node) {
    if (node.type != d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) return false;
    const auto &aggregate = node.Cast<d::LogicalAggregate>();
    if (aggregate.grouping_sets.size() > 1 || !aggregate.grouping_functions.empty()) return true;
    for (const auto &expression : node.expressions)
        if (expression->GetExpressionClass() == d::ExpressionClass::BOUND_AGGREGATE &&
            expression->Cast<d::BoundAggregateExpression>().StateExportMode() ==
                d::AggregateStateExportMode::STATE_EXPORT) return true;
    return false;
}

inline bool complete_chain(d::LogicalOperatorType kind) {
    using K = d::LogicalOperatorType;
    return kind == K::LOGICAL_PROJECTION || kind == K::LOGICAL_FILTER ||
        kind == K::LOGICAL_UNION || kind == K::LOGICAL_ORDER_BY || kind == K::LOGICAL_WINDOW;
}

inline bool complete_target(d::LogicalOperator &node, d::LogicalOperator *target, bool complete = false) {
    if (&node == target) return complete;
    for (size_t i = 0; i < node.children.size(); ++i) {
        const bool owner_continuation = node.type == d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && i == 1;
        const bool child_complete = (grouping_kernel(node) && i == 0) ||
            (complete && (complete_chain(node.type) || owner_continuation));
        if (complete_target(*node.children[i], target, child_complete)) return true;
    }
    return false;
}

// Only the existing complete UNION input family is normalized. Already moved
// business owners may wrap that UNION; keep their producers inside this scope.
inline bool union_input(d::LogicalOperator &node) {
    auto *current = &node;
    if (!public_boundary(node) || has_state(node)) return false;
    while (current->type == d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
        if (current->children.size() != 2 ||
            !current->Cast<d::LogicalMaterializedCTE>().correlated_columns.empty() ||
            !public_boundary(*current->children[0])) return false;
        current = current->children[1].get();
    }
    return current->type == d::LogicalOperatorType::LOGICAL_UNION &&
        current->Cast<d::LogicalSetOperation>().setop_all;
}

inline void read_paths(d::LogicalOperator &node, uint64_t index, Path path, std::vector<Path> &reads) {
    if (node.type == d::LogicalOperatorType::LOGICAL_CTE_REF &&
        node.Cast<d::LogicalCTERef>().cte_index.index == index) reads.push_back(path);
    for (size_t i = 0; i < node.children.size(); ++i) {
        auto child_path = path;
        child_path.push_back(i);
        read_paths(*node.children[i], index, std::move(child_path), reads);
    }
}

inline d::unique_ptr<d::LogicalOperator> *at(d::unique_ptr<d::LogicalOperator> &root, const Path &path) {
    auto *position = &root;
    for (auto index : path) position = &(*position)->children[index];
    return position;
}

inline size_t normalize(d::unique_ptr<d::LogicalOperator> &root, const Scope &visible) {
    using K = d::LogicalOperatorType;
    size_t changes = 0;
    const bool owner = root->type == K::LOGICAL_MATERIALIZED_CTE && root->children.size() == 2;
    for (size_t i = 0; i < root->children.size(); ++i) {
        auto child_scope = visible;
        if (owner && i == 1)
            child_scope.insert(root->Cast<d::LogicalMaterializedCTE>().table_index.index);
        changes += normalize(root->children[i], child_scope);
    }
    if (!owner || !root->Cast<d::LogicalMaterializedCTE>().correlated_columns.empty() ||
        !business_producer(*root->children[0], visible)) return changes;
    const auto index = root->Cast<d::LogicalMaterializedCTE>().table_index.index;
    if (visible.count(index)) return changes;
    std::vector<Path> reads;
    read_paths(*root->children[1], index, {}, reads);
    if (reads.empty()) return changes;
    Path common = reads.front();
    for (const auto &read : reads) {
        size_t shared = 0;
        while (shared < common.size() && shared < read.size() && common[shared] == read[shared]) ++shared;
        common.resize(shared);
    }
    // The nearest admissible ancestor covers every occurrence, including reads
    // in a previously moved owner's producer. No producer is copied or rebound.
    for (;;) {
        auto *target = at(root->children[1], common);
        if (union_input(**target) && complete_target(*root->children[1], target->get())) {
            const auto before = root->GetColumnBindings();
            const auto after = root->children[1]->GetColumnBindings();
            if (before != after || root->types != root->children[1]->types) return changes;
            auto moving = std::move(root);
            auto continuation = std::move(moving->children[1]);
            target = at(continuation, common);
            moving->children[1] = std::move(*target);
            // LogicalMaterializedCTE returns child 1's types and bindings.
            moving->types = moving->children[1]->types;
            *target = std::move(moving);
            root = std::move(continuation);
            return changes + 1;
        }
        if (common.empty()) break;
        common.pop_back();
    }
    return changes;
}
} // namespace grouping_cte_scope_detail

// DuckDB 2.0.0 plan_cte.cpp keeps one producer and distinct consumer scans;
// GroupingSetsOptimizer keeps its export/combine state CTEs in the native body.
// Adopt only lexical owner relocation around an already complete UNION input.
// Preserve STOP_WHEN_UNCONSUMED, scalar guards and producer expressions intact;
// reject volatile/side-effect producers (RUN_TO_COMPLETION may be observable).
// This is called only by the selected grouping physical builder, not registered
// as a relational optimizer rule. No arbitrary CTE inlining or type conversion.
inline size_t normalize_grouping_cte_scopes(duckdb::unique_ptr<duckdb::LogicalOperator> &root) {
    return grouping_cte_scope_detail::normalize(root, {});
}
} // namespace lemo::native_query_detail
