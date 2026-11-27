#include "evaluation_demand.hpp"
#include "lemo/native_planning/physical.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "lemo/native_planning/detail/row_domains.hpp"
#include "cte_scopes.hpp"
#include "physical_builder.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include "lemo/native_planning/range.hpp"
#include <duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/function/scalar/compressed_materialization_utils.hpp>
#include <duckdb/planner/operator/logical_cross_product.hpp>
#include <lemo/native_planning/state.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/scalar/generic_common.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>

#include <duckdb/main/client_context.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/result_modifier.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_distinct.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_materialized_cte.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_any_join.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>

#include "physical_closed.hpp"

namespace lemo::native_physical {
bool ClosedRegionBuilder::scalar_cardinality_guard(d::LogicalOperator &node) {
    using K = d::LogicalOperatorType;
    if (node.type != K::LOGICAL_PROJECTION || node.expressions.size() != 1 || node.children.size() != 1 ||
        node.expressions[0]->GetExpressionClass() != d::ExpressionClass::BOUND_CASE ||
        node.children[0]->type != K::LOGICAL_AGGREGATE_AND_GROUP_BY) return false;
    auto &aggregate = node.children[0]->Cast<d::LogicalAggregate>();
    const auto &choice = node.expressions[0]->Cast<d::BoundCaseExpression>();
    if (!aggregate.groups.empty() || !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size() > 1 ||
        aggregate.expressions.size() != 2 ||
        choice.CaseChecks().size() != 1 || aggregate.children.size() != 1 ||
        !owns_subquery_expression(node) || !native_subquery_repeatable(*ctx_.connection.context, node)) return false;
    for (size_t i = 0; i < 2; ++i) {
        if (aggregate.expressions[i]->GetExpressionClass() != d::ExpressionClass::BOUND_AGGREGATE) return false;
        const auto &call = aggregate.expressions[i]->Cast<d::BoundAggregateExpression>();
        if (call.Function().GetName().GetIdentifierName() != (i ? "count_star" : "first") ||
            call.GetChildren().size() != (i ? 0 : 1) ||
            call.IsDistinct() || call.GetFilter() || call.GetOrderBys()) return false;
    }
    const auto references = [&](const d::Expression &expression, size_t index) {
        if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return false;
        const auto &column = expression.Cast<d::BoundColumnRefExpression>();
        return column.Depth() == 0 && column.Binding() == aggregate.GetColumnBindings().at(index);
    };
    const auto &when = *choice.CaseChecks()[0].when_expr;
    const auto &then = *choice.CaseChecks()[0].then_expr;
    if (!d::BoundComparisonExpression::IsComparison(when) ||
        when.GetExpressionType() != d::ExpressionType::COMPARE_GREATERTHAN ||
        then.GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION ||
        !references(choice.Else(), 0)) return false;
    if (then.Cast<d::BoundFunctionExpression>().Function().GetStability() == d::FunctionStability::CONSISTENT)
        return false;
    const auto &comparison = when.Cast<d::BoundFunctionExpression>();
    const auto &one = d::BoundComparisonExpression::Right(comparison);
    if (!references(d::BoundComparisonExpression::Left(comparison), 1) ||
        one.GetExpressionClass() != d::ExpressionClass::BOUND_CONSTANT ||
        one.Cast<d::BoundConstantExpression>().GetValue() != d::Value::BIGINT(1)) return false;
    return true;
}

bool ClosedRegionBuilder::simplify_single_row_scalar_reads(d::LogicalOperator &root) {
    using K = d::LogicalOperatorType;
    std::set<uint64_t> single_row_ctes;
    const auto direct_field = [](d::LogicalOperator &input, const d::Expression &value) {
        if (value.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return false;
        const auto &ref = value.Cast<d::BoundColumnRefExpression>();
        const auto fields = input.GetColumnBindings();
        return ref.Depth() == 0 && fields.size() == 1 && ref.Binding() == fields.front() &&
            input.types.size() == 1 && value.GetReturnType().EqualsIncludingCollation(input.types.front());
    };
    bool changed = false;
    const auto visit = [&](const auto &self, d::LogicalOperator &node) -> void {
        if (node.type == K::LOGICAL_MATERIALIZED_CTE && node.children.size() == 2) {
            auto &cte = node.Cast<d::LogicalMaterializedCTE>();
            self(self, *node.children[0]);
            const bool single = cte.correlated_columns.empty() && !cte.filter_dependency &&
                native_query_detail::one_row_aggregate_product(*node.children[0]);
            const bool registered = single && single_row_ctes.insert(cte.table_index.index).second;
            self(self, *node.children[1]);
            if (registered) single_row_ctes.erase(cte.table_index.index);
            return;
        }
        for (auto &child : node.children) self(self, *child);
        if (single_row_ctes.empty() || !scalar_cardinality_guard(node)) return;
        auto &aggregate = node.children[0]->Cast<d::LogicalAggregate>();
        auto &first = aggregate.expressions[0]->Cast<d::BoundAggregateExpression>();
        auto &input = *aggregate.children.front();
        const auto &value = *first.GetChildren().front();
        const auto &type = value.GetReturnType();
        if (type.id() == d::LogicalTypeId::SQLNULL || !direct_field(input, value) ||
            !type.EqualsIncludingCollation(node.expressions.front()->GetReturnType())) return;
        auto *read = &input;
        while (read->type == K::LOGICAL_PROJECTION && read->children.size() == 1 &&
               read->expressions.size() == 1 && direct_field(*read->children.front(), *read->expressions.front()))
            read = read->children.front().get();
        if (read->type != K::LOGICAL_CTE_REF) return;
        const auto &ref = read->Cast<d::LogicalCTERef>();
        if (ref.is_recurring || ref.correlated_columns || !single_row_ctes.count(ref.cte_index.index)) return;

        // Only the pinned FIRST/COUNT overloads implement DuckDB's scalar guard.
        bool builtin = false;
        ctx_.connection.context->RunFunctionInTransaction([&] {
            auto &context = *ctx_.connection.context;
            auto &first_entry = d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(context, "system", "main", "first");
            auto &count_entry = d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(context, "system", "main", "count_star");
            auto &count = aggregate.expressions[1]->Cast<d::BoundAggregateExpression>();
            builtin = first.Function().GetDefinition() ==
                first_entry.functions.GetFunctionByArguments(context, {type}) &&
                count.Function().GetDefinition() == count_entry.functions.GetFunctionByArguments(context, {});
        });
        if (!builtin) return;

        // The reader returns the producer's sole row, including when the
        // aggregate value is NULL. Preserve its original reader and output binding.
        auto replacement = value.Copy();
        replacement->SetAlias(node.expressions.front()->GetAlias());
        node.expressions.front() = std::move(replacement);
        auto reader = std::move(aggregate.children.front());
        node.children.front() = std::move(reader);
        changed = true;
    };
    visit(visit, root);
    return changed;
}

// A positive proof for the pinned uncorrelated scalar lowering, not a general
// exemption for trees containing FIRST/error. The original native guard remains
// one complete computation; only its ordinary ancestors may become PP nodes.
ScalarBoundarySelection ClosedRegionBuilder::separable_scalar_ancestors(d::LogicalOperator &root) {
    using K = d::LogicalOperatorType;
    ScalarBoundarySelection selection;
    auto &ancestors = selection.ordinary;
    std::vector<const d::LogicalOperator *> parents;
    bool safe = ctx_.closed_input_pushdown && ctx_.evaluation.closures.empty() && native_subquery_repeatable(*ctx_.connection.context, root);
    size_t scalars = 0;
    d::shared_ptr<const d::ScalarFunction> double_multiply;
    const auto proven_double_multiply = [&](const d::Expression &expression) {
        if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION ||
            expression.GetReturnType() != d::LogicalType::DOUBLE) return false;
        const auto &call = expression.Cast<d::BoundFunctionExpression>();
        const auto &function = call.Function();
        if (function.GetName() != d::Identifier("*") || call.GetChildren().size() != 2 ||
            call.GetChildren()[0]->GetReturnType() != d::LogicalType::DOUBLE ||
            call.GetChildren()[1]->GetReturnType() != d::LogicalType::DOUBLE) return false;
        if (!double_multiply) ctx_.connection.context->RunFunctionInTransaction([&] {
            auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(
                *ctx_.connection.context, "system", "main", "*");
            double_multiply = entry.functions.GetFunctionByArguments(
                *ctx_.connection.context, {d::LogicalType::DOUBLE, d::LogicalType::DOUBLE});
        });
        // The pinned DOUBLE callback is plain floating-point multiplication.
        // The generic error flag is conservative; operands still need their own proof.
        if (function.GetDefinition() != double_multiply ||
            function != d::BoundScalarFunction(double_multiply)) return false;
        using Callback = void (*)(d::DataChunk &, d::ExpressionState &, d::Vector &);
        const auto actual = function.GetFunctionCallback();
        const auto expected = double_multiply->GetFunctionCallback();
        if (actual.target_type() != expected.target_type() || call.BindInfo()) return false;
        const auto actual_callback = actual.target<Callback>();
        const auto expected_callback = expected.target<Callback>();
        // Match the existing count-finalizer check for hidden DuckDB RTTI on
        // Apple Silicon. The pinned DOUBLE overload retains its catalog callback.
        return actual_callback && expected_callback ? *actual_callback == *expected_callback :
            !actual_callback && !expected_callback;
    };
    const auto pure = [&](d::LogicalOperator &node, bool retains_complete_evaluation = false) {
        bool result = true;
        d::LogicalOperatorVisitor::EnumerateExpressions(node, [&](d::unique_ptr<d::Expression> *expression) {
            d::ExpressionIterator::EnumerateExpression(*expression, [&](d::Expression &value) {
                result &= (!value.CanThrow() || retains_complete_evaluation ||
                           proven_integral_compression_cast(value) || proven_double_multiply(value)) &&
                    !value.IsVolatile() &&
                    value.GetExpressionClass() != d::ExpressionClass::BOUND_CASE &&
                    value.GetExpressionClass() != d::ExpressionClass::BOUND_SUBQUERY;
                if (value.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF)
                    result &= value.Cast<d::BoundColumnRefExpression>().Depth() == 0;
            });
        });
        return result;
    };
    const auto scalar = [&](d::LogicalOperator &node, bool &complete_input) {
        if (!scalar_cardinality_guard(node) || !closed_input(node, true, true, true)) return false;
        auto &aggregate = node.children[0]->Cast<d::LogicalAggregate>();
        // Guard recognition above checks the pinned callback/message. Its input
        // may not hide another guard, a finite/conditional domain or effects.
        std::function<bool(d::LogicalOperator &, bool)> input_safe = [&](d::LogicalOperator &input, bool after_distinct) {
            if (input.type != K::LOGICAL_GET && input.type != K::LOGICAL_FILTER &&
                input.type != K::LOGICAL_PROJECTION && input.type != K::LOGICAL_EMPTY_RESULT &&
                input.type != K::LOGICAL_AGGREGATE_AND_GROUP_BY && input.type != K::LOGICAL_DISTINCT) return false;
            if (input.type == K::LOGICAL_AGGREGATE_AND_GROUP_BY) {
                const auto &group = input.Cast<d::LogicalAggregate>();
                if (group.groups.empty() || !group.grouping_functions.empty() || group.grouping_sets.size() > 1 ||
                    (!group.grouping_sets.empty() && group.grouping_sets.front().size() != group.groups.size()) ||
                    !closed_input(input, false)) return false;
            }
            if (input.type == K::LOGICAL_DISTINCT) {
                const auto &distinct = input.Cast<d::LogicalDistinct>();
                if (after_distinct || distinct.distinct_type != d::DistinctType::DISTINCT ||
                    distinct.order_by || !closed_input(input, true)) return false;
                after_distinct = true;
                complete_input = true;
            }
            if (owns_subquery_expression(input) ||
                !pure(input, after_distinct && input.type == K::LOGICAL_PROJECTION) || input.HasSideEffects()) return false;
            for (auto &child : input.children) if (!input_safe(*child, after_distinct)) return false;
            return true;
        };
        return input_safe(*aggregate.children[0], false);
    };
    std::function<void(d::LogicalOperator &, bool)> visit = [&](d::LogicalOperator &node, bool scalar_build) {
        if (!safe) return;
        bool complete_input = false;
        if (scalar(node, complete_input)) {
            // A scalar on the native build side is an eager dependency. Do not
            // extract a possibly skipped probe expression or a correlated input.
            safe &= scalar_build;
            if (complete_input) selection.complete_input_guards.insert(&node);
            ++scalars;
            return;
        }
        // Checked expressions stay in their native operator. A possibly skipped
        // output requires the entire path to its complete consumer to remain one
        // inlined native tree. Master verifies that proof after Exchange selection.
        const auto demand = ctx_.evaluation.outputs.find(&node);
        const bool expression_owner = node.type == K::LOGICAL_PROJECTION || node.type == K::LOGICAL_FILTER ||
            node.type == K::LOGICAL_COMPARISON_JOIN;
        bool routing_safe = true;
        if (node.type == K::LOGICAL_COMPARISON_JOIN) {
            for (const auto &condition : node.Cast<d::LogicalComparisonJoin>().conditions)
                if (condition.IsComparison() &&
                    (condition.GetComparisonType() == d::ExpressionType::COMPARE_EQUAL ||
                     condition.GetComparisonType() == d::ExpressionType::COMPARE_NOT_DISTINCT_FROM) &&
                    (condition.GetLHS().CanThrow() || condition.GetRHS().CanThrow())) routing_safe = false;
        }
        if (owns_subquery_expression(node) || !routing_safe || !pure(node, expression_owner)) { safe = false; return; }
        if (!pure(node)) {
            const bool complete = demand != ctx_.evaluation.outputs.end() &&
                demand->second.kind == native_query_detail::DemandKind::Complete && !demand->second.may_skip;
            if (!complete) {
                const d::LogicalOperator *producer = &node;
                bool reached_complete = false;
                for (auto it = parents.rbegin(); it != parents.rend(); ++it) {
                    selection.inline_dependencies.emplace_back(producer,*it);
                    producer = *it;
                    const auto consumer = ctx_.evaluation.outputs.find(producer);
                    if (consumer != ctx_.evaluation.outputs.end() &&
                        consumer->second.kind == native_query_detail::DemandKind::Complete && !consumer->second.may_skip) {
                        reached_complete = true;
                        break;
                    }
                }
                if (!reached_complete) { safe = false; return; }
            }
        }
        // An ordinary PP cut must not expose a private/unsupported intermediate
        // that the old complete computation could keep inside DuckDB.
        try { check_materialized_types(node.types); }
        catch (const std::invalid_argument &) { safe = false; return; }
        bool join = false;
        switch (node.type) {
        case K::LOGICAL_GET: case K::LOGICAL_EMPTY_RESULT:
        case K::LOGICAL_EXPRESSION_GET:
        case K::LOGICAL_PROJECTION: case K::LOGICAL_FILTER:
        case K::LOGICAL_AGGREGATE_AND_GROUP_BY: case K::LOGICAL_ORDER_BY: case K::LOGICAL_WINDOW:
            break;
        case K::LOGICAL_DISTINCT: {
            const auto &distinct = node.Cast<d::LogicalDistinct>();
            if (distinct.distinct_type != d::DistinctType::DISTINCT || distinct.order_by) {
                safe = false;
                return;
            }
            break;
        }
        case K::LOGICAL_UNION:
            if (!node.Cast<d::LogicalSetOperation>().setop_all) { safe = false; return; }
            break;
        case K::LOGICAL_TOP_N:
            if (!node.Cast<d::LogicalTopN>().limit) { safe = false; return; }
            break;
        case K::LOGICAL_COMPARISON_JOIN: {
            const auto type = node.Cast<d::LogicalComparisonJoin>().join_type;
            if (type != d::JoinType::INNER && type != d::JoinType::SEMI) { safe = false; return; }
            join = true;
            break;
        }
        case K::LOGICAL_CROSS_PRODUCT: join = true; break;
        default: safe = false; return;
        }
        if (node.HasSideEffects() && node.type == K::LOGICAL_GET) { safe = false; return; }
        ancestors.insert(&node);
        parents.push_back(&node);
        for (size_t i = 0; i < node.children.size(); ++i) visit(*node.children[i], join && i == 1);
        parents.pop_back();
    };
    visit(root, false);
    if (!safe || !scalars) return {};
    return selection;
}

// Proofs for the closed grouping region's public output. These come from
// known expression semantics, not the caller's requested NOT NULL metadata.
} // namespace lemo::native_physical
