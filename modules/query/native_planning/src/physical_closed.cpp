#include "evaluation_demand.hpp"
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/physical.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "row_domains.hpp"
#include "cte_scopes.hpp"
#include "evaluation_demand.hpp"
#include "physical_builder.hpp"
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
#include <duckdb/planner/operator/logical_filter.hpp>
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
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>

#include "physical_closed.hpp"

namespace lemo::native_physical {
bool ClosedRegionBuilder::has_order(d::LogicalOperator &op) {
        if (op.type == d::LogicalOperatorType::LOGICAL_ORDER_BY || op.type == d::LogicalOperatorType::LOGICAL_TOP_N) return true;
        for (auto &child : op.children) if (has_order(*child)) return true;
        return false;
    }
// A scalar-cardinality guard is part of its closed evaluation domain. Inspect
// only this operator's expressions: an ordinary Project/Filter above a closed
// child remains an explicit physical node rather than swallowing the subtree.
bool ClosedRegionBuilder::owns_subquery_expression(d::LogicalOperator &op) {
    bool found = false;
    d::LogicalOperatorVisitor::EnumerateExpressions(op, [&](d::unique_ptr<d::Expression> *expression) {
        d::ExpressionIterator::EnumerateExpression(*expression, [&](d::Expression &value) {
            if (value.GetExpressionClass() == d::ExpressionClass::BOUND_AGGREGATE) {
                const auto &call = value.Cast<d::BoundAggregateExpression>();
                if (call.Function().GetName().GetIdentifierName() == "first") {
                    require(call.GetChildren().size() == 1 &&
                        call.GetReturnType() == call.GetChildren()[0]->GetReturnType() &&
                        !call.IsDistinct() && !call.GetFilter() && !call.GetOrderBys(),
                        "native scalar FIRST signature");
                    found = true;
                }
            }
            if (value.GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION) return;
            const auto &call = value.Cast<d::BoundFunctionExpression>();
            if (call.Function().GetName().GetIdentifierName() != "error" || call.GetChildren().size() != 1 ||
                call.GetChildren()[0]->GetExpressionClass() != d::ExpressionClass::BOUND_CONSTANT) return;
            const auto &message = call.GetChildren()[0]->Cast<d::BoundConstantExpression>().GetValue();
            if (message.type() != d::LogicalType::VARCHAR || message.IsNull()) return;
            const auto text = message.GetValue<d::string>();
            if (text.rfind("More than one row returned by a subquery", 0) != 0) return;
            require(text ==
                "More than one row returned by a subquery used as an expression - scalar subqueries can only return a single row.\n\nUse \"SET scalar_subquery_error_on_multiple_rows=false\" to revert to previous behavior of returning a random row.",
                "native scalar error identity");
            found = true;
        });
    });
    return found;
}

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
bool ClosedRegionBuilder::closed_grouping_nonnull(const Expression &expression, const NativeQueryBlock &block) {
    if (!expression) return false;
    if (expression->kind == ExpressionKind::Cast && expression->children.size() == 1)
        return closed_grouping_nonnull(expression->children.front(), block);
    if (expression->kind != ExpressionKind::Scalar) return false;
    if (expression->name == "__cspark_native_grouping") return true;
    if (expression->name != "__cspark_native_aggregate" || !expression->children.empty() ||
        expression->integer <= 0 || static_cast<uint64_t>(expression->integer) > block.aggregates.size()) return false;
    const auto &aggregate = block.aggregates[static_cast<size_t>(expression->integer - 1)];
    return aggregate.function == "count" || aggregate.function == "count_star";
}

// Preserve established input and intrinsic output proofs across direct aliases.
// Exact leaf identity prevents a source binding from bypassing an internal Join
// that can null-extend it. The public Schema is never a proof.

bool ClosedRegionBuilder::closed_output_nonnull(d::LogicalOperator &op, size_t ordinal, const ClosedLeafProofs &leaves) {
    using K = d::LogicalOperatorType;
    const auto outputs = op.GetColumnBindings();
    if (ordinal >= outputs.size()) return false;
    const auto leaf = leaves.find(&op);
    if (leaf != leaves.end())
        return ordinal < leaf->second.size() && !leaf->second[ordinal].nullable &&
            op.types.at(ordinal).EqualsIncludingCollation(leaf->second[ordinal].type);
    if (op.type == K::LOGICAL_WINDOW && op.children.size() == 1) {
        const auto prefix = op.children.front()->GetColumnBindings().size();
        if (ordinal >= prefix) {
            const auto index = ordinal - prefix;
            return index < op.expressions.size() &&
                op.expressions[index]->GetExpressionClass() == d::ExpressionClass::BOUND_WINDOW &&
                window_nonnull(op.expressions[index]->Cast<d::BoundWindowExpression>());
        }
    }
    if (op.type == K::LOGICAL_AGGREGATE_AND_GROUP_BY) {
        const auto &aggregate = op.Cast<d::LogicalAggregate>();
        if (ordinal < aggregate.groups.size()) return false;
        const auto index = ordinal - aggregate.groups.size();
        if (index >= aggregate.expressions.size()) return false;
        const auto &expression = *aggregate.expressions[index];
        if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_AGGREGATE) return false;
        const auto &call = expression.Cast<d::BoundAggregateExpression>();
        return aggregate_nonnull(call);
    }
    if (op.children.size() != 1) return false;
    auto binding = outputs[ordinal];
    if (op.type == K::LOGICAL_PROJECTION) {
        const auto &expression = *op.expressions.at(ordinal);
        if (intrinsic_nonnull(expression)) return true;
        const auto &source = builtin_count_state_finalize(expression, ctx_.count_finalizer) ?
            *expression.Cast<d::BoundFunctionExpression>().GetChildren()[0] : expression;
        if (source.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return false;
        const auto &reference = source.Cast<d::BoundColumnRefExpression>();
        if (reference.Depth()) return false;
        binding = reference.Binding();
    } else if (op.type != K::LOGICAL_FILTER && op.type != K::LOGICAL_LIMIT &&
               op.type != K::LOGICAL_ORDER_BY && op.type != K::LOGICAL_TOP_N && op.type != K::LOGICAL_WINDOW) return false;
    auto &child = *op.children.front();
    const auto inputs = child.GetColumnBindings();
    const auto found = std::find(inputs.begin(), inputs.end(), binding);
    return found != inputs.end() && closed_output_nonnull(child, found - inputs.begin(), leaves);
}

bool ClosedRegionBuilder::consumes_all_rows(d::LogicalOperatorType kind) {
    return kind==d::LogicalOperatorType::LOGICAL_PROJECTION || kind==d::LogicalOperatorType::LOGICAL_FILTER ||
        kind==d::LogicalOperatorType::LOGICAL_ORDER_BY || kind==d::LogicalOperatorType::LOGICAL_UNION ||
        kind==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY || kind==d::LogicalOperatorType::LOGICAL_WINDOW;
}
// A materialized input must be a self-contained business-typed subtree. Internal
// state, correlation and scalar demand guards remain owned by the closed body.
bool ClosedRegionBuilder::closed_input(d::LogicalOperator &root, bool full_input, bool private_intermediates,
                  bool preserve_scalar_guards, bool retain_evaluation) {
    // A private grouping-input region has a public boundary, but owns every
    // intermediate type inside it. No internal aggregate state enters a wire Schema.
    try {
        for (auto type : root.types) {
            // Finite native closures may expose an existing lossless native-value
            // codec, but may not turn aggregate states into business results.
            if (private_intermediates && retain_evaluation && native_value_codec_type(type) && !type.IsAggregateState())
                type = d::LogicalType::BLOB;
            check_materialized_types({type});
        }
    } catch (const std::invalid_argument &) { return false; }
    std::set<uint64_t> local_ctes;
    std::function<void(d::LogicalOperator &)> owners=[&](d::LogicalOperator &node) {
        if(node.type==d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE)
            local_ctes.insert(node.Cast<d::LogicalMaterializedCTE>().table_index.index);
        for(auto &child:node.children) owners(*child);
    };
    owners(root);
    detail::RowWitnesses produced,referenced;
    bool safe=true;
    std::function<void(d::LogicalOperator &,bool)> inspect=[&](d::LogicalOperator &node,bool demand) {
        if(!private_intermediates)
            try {check_materialized_types(node.types);}catch(const std::invalid_argument &){safe=false;return;}
        using K=d::LogicalOperatorType;
        switch(node.type) {
        case K::LOGICAL_GET:case K::LOGICAL_PROJECTION:case K::LOGICAL_FILTER:case K::LOGICAL_ORDER_BY:
        case K::LOGICAL_LIMIT:case K::LOGICAL_TOP_N:case K::LOGICAL_AGGREGATE_AND_GROUP_BY:
        case K::LOGICAL_COMPARISON_JOIN:case K::LOGICAL_ANY_JOIN:case K::LOGICAL_CROSS_PRODUCT:
        case K::LOGICAL_UNION:case K::LOGICAL_INTERSECT:case K::LOGICAL_EXCEPT:case K::LOGICAL_DISTINCT:
        case K::LOGICAL_WINDOW:case K::LOGICAL_EXPRESSION_GET:case K::LOGICAL_EMPTY_RESULT:case K::LOGICAL_DUMMY_SCAN:
        case K::LOGICAL_MATERIALIZED_CTE:case K::LOGICAL_CTE_REF:break;
        case K::LOGICAL_CHUNK_GET:if(!private_intermediates){safe=false;return;}break;
        case K::LOGICAL_DELIM_JOIN:case K::LOGICAL_DELIM_GET:
            if(!(private_intermediates && full_input && preserve_scalar_guards)){safe=false;return;}break;
        default:safe=false;return;
        }
        if(node.type==K::LOGICAL_UNION && !node.Cast<d::LogicalSetOperation>().setop_all) {safe=false;return;}

        // A complete private input keeps FIRST/COUNT/error and SINGLE at their
        // original native position. Ordinary cuts may not extract such guards.
        const bool guarded_domain=private_intermediates && full_input && preserve_scalar_guards;
        if((node.type==d::LogicalOperatorType::LOGICAL_DELIM_JOIN || node.type==d::LogicalOperatorType::LOGICAL_DELIM_GET ||
            owns_subquery_expression(node)) && !guarded_domain) {safe=false;return;}
        if(node.type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
            const auto type=node.Cast<d::LogicalComparisonJoin>().join_type;
            if((type==d::JoinType::SINGLE && !guarded_domain) || (type==d::JoinType::MARK && !private_intermediates)) {safe=false;return;}
        }
        if(node.type==d::LogicalOperatorType::LOGICAL_CTE_REF) {
            const auto &ref=node.Cast<d::LogicalCTERef>();
            if(ref.is_recurring || ref.correlated_columns ||
                (!local_ctes.count(ref.cte_index.index) && !ctx_.has_shared(ref.cte_index.index))) {safe=false;return;}
        }
        if(node.type==d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
            !node.Cast<d::LogicalMaterializedCTE>().correlated_columns.empty()) {safe=false;return;}
        if(node.type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
            const auto &aggregate=node.Cast<d::LogicalAggregate>();
            if(!private_intermediates && (!aggregate.grouping_functions.empty() || aggregate.grouping_sets.size()>1)) {safe=false;return;}
        }
        for(const auto &binding:node.GetColumnBindings()) produced.insert(binding);
        d::LogicalOperatorVisitor::EnumerateExpressions(node,[&](d::unique_ptr<d::Expression> *expression) {
            d::ExpressionIterator::EnumerateExpression(*expression,[&](d::Expression &value) {
                // Ordinary PP materialization may split descendants into tasks, so
                // demand must reach each expression. A private complete region
                // retains the original internal demand/guard placement intact.
                // CMHelper::CreateDefaultStatsAwareCast marks only optimizer-
                // generated casts whose input domain was proven by native stats.
                // Keep that cast unchanged; an ordinary user cast has no CM bind
                // identity and still requires its original evaluation domain.
                if(!demand && !retain_evaluation && !(private_intermediates && full_input) &&
                    (value.IsVolatile() || (value.CanThrow() && !proven_integral_compression_cast(value)))) safe=false;
                if(value.GetExpressionClass()==d::ExpressionClass::BOUND_SUBQUERY) safe=false;
                if(value.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF) {
                    const auto &ref=value.Cast<d::BoundColumnRefExpression>();
                    if(ref.Depth()) safe=false;referenced.insert(ref.Binding());
                }
            });
        });
        const bool plain_distinct = node.type == K::LOGICAL_DISTINCT &&
            node.Cast<d::LogicalDistinct>().distinct_type == d::DistinctType::DISTINCT &&
            !node.Cast<d::LogicalDistinct>().order_by;
        for(auto &child:node.children) inspect(*child,demand && (consumes_all_rows(node.type) || plain_distinct));
    };
    inspect(root,full_input);
    for(const auto &binding:referenced) if(!produced.count(binding)) {safe=false;}
    return safe;
}

// Closed-region qualification: only explicitly recognized native
// subquery closures use this path. Every external source/shared-read occurrence
// is a separate physical input; the closed DuckDB domain is evaluated once.
bool ClosedRegionBuilder::evaluation_closure(d::LogicalOperator &op) {
    using K = d::LogicalOperatorType;
    // A selected correctness domain, never a failed-build fallback. Keep all
    // local CTE ownership inside it. Other effects/types/order need proofs.
    bool limits = true;
    std::function<void(d::LogicalOperator &)> inspect = [&](d::LogicalOperator &node) {
        if (node.type == K::LOGICAL_LIMIT) {
            const auto &limit = node.Cast<d::LogicalLimit>();
            const auto constant = [](const d::BoundLimitNode &value) {
                return value.Type() == d::LimitNodeType::CONSTANT_VALUE || value.Type() == d::LimitNodeType::UNSET;
            };
            limits &= !limit.unpruned_offset.IsValid() && constant(limit.limit_val) && constant(limit.offset_val);
        }
        for (auto &child : node.children) inspect(*child);
    };
    inspect(op);
    return limits && (op.type == K::LOGICAL_LIMIT || op.type == K::LOGICAL_MATERIALIZED_CTE) &&
        !op.HasSideEffects() && !has_order(op) &&
        // Only the closed region boundary is transported. Native window/aggregate
        // intermediates (for example SUM(BIGINT)'s HUGEINT) stay inside DuckDB.
        // Retain the complete native scalar/correlation guard inside this
        // one finite domain; no outer or inner expression crosses its Limit.
        closed_input(op, true, true, native_subquery_graph(op) && native_subquery_repeatable(*ctx_.connection.context, op), true);
}

// Ordering and windows over a self-contained root own one complete local row domain.
// Retain its ordering, peer selection and final projection in that domain.
bool ClosedRegionBuilder::independent_ordered(d::LogicalOperator &root) {
    bool window = false;
    const auto inspect = [&](const auto &self, d::LogicalOperator &node) -> void {
        window |= node.type == d::LogicalOperatorType::LOGICAL_WINDOW;
        for (auto &child : node.children) self(self, *child);
    };
    inspect(inspect, root);
    return (window || has_order(root)) && !root.HasSideEffects() && !root.HasVolatileExpressions() &&
        native_fragment_sources(root).empty() && closed_input(root, true, true, true);
}

// An optimizer-generated aggregate may deduplicate native tuples before its
// scalar result is available. Such tuples are task-local values, not Shuffle
// keys. Select a closed domain before lowering any of its private boundaries.
bool ClosedRegionBuilder::private_aggregate_family(d::LogicalOperator &op) {
    using K = d::LogicalOperatorType;
    if (op.type != K::LOGICAL_PROJECTION && op.type != K::LOGICAL_AGGREGATE_AND_GROUP_BY &&
        op.type != K::LOGICAL_MATERIALIZED_CTE && op.type != K::LOGICAL_CROSS_PRODUCT) return false;
    if (op.HasSideEffects() || op.HasVolatileExpressions() || has_order(op)) return false;
    bool aggregate = false, private_value = false, state = false;
    const auto inspect = [&](const auto &self, d::LogicalOperator &node) -> void {
        aggregate |= node.type == K::LOGICAL_AGGREGATE_AND_GROUP_BY;
        for (const auto &type : node.types) {
            state |= type.IsAggregateState();
            if (native_value_codec_type(type)) continue;
            try { check_materialized_types({type}); }
            catch (const UnsupportedTypeEncoding &) { private_value = true; }
        }
        for (auto &child : node.children) self(self, *child);
    };
    inspect(inspect, op);
    return aggregate && private_value && !state && closed_input(op, true, true, true);
}

// Preserve the upstream compress/aggregate/restore island as one computation.
// This recognizes an existing LP shape; it does not rewrite expressions or
// select a different aggregate algorithm. Only business types cross its edges.
bool ClosedRegionBuilder::compressed_aggregate_family(d::LogicalOperator &op) {
    using K = d::LogicalOperatorType;
    if (op.type != K::LOGICAL_PROJECTION || op.children.size() != 1) return false;
    auto &aggregate = *op.children[0];
    if (aggregate.type != K::LOGICAL_AGGREGATE_AND_GROUP_BY || aggregate.children.size() != 1) return false;
    const auto &groups = aggregate.Cast<d::LogicalAggregate>();
    if (groups.groups.empty() || !groups.grouping_functions.empty() || groups.grouping_sets.size() > 1) return false;
    if (!groups.grouping_sets.empty()) {
        const auto &set = groups.grouping_sets.front();
        if (set.size() != groups.groups.size()) return false;
        for (size_t i = 0; i < groups.groups.size(); ++i) if (!set.count(d::ProjectionIndex(i))) return false;
    }
    auto &compressed = *aggregate.children[0];
    if (compressed.type != K::LOGICAL_PROJECTION || compressed.children.size() != 1) return false;
    try { check_materialized_types(op.types); check_materialized_types(compressed.children[0]->types); }
    catch (const std::invalid_argument &) { return false; }
    // Every private input slot must be produced by native string compression;
    // ordinary HUGEINT/UHUGEINT calculations are not admitted by this family.
    const auto input_bindings = compressed.GetColumnBindings();
    for (size_t i = 0; i < compressed.types.size(); ++i) {
        if (compressed.types[i] != d::LogicalType::UHUGEINT) continue;
        const auto &value = *compressed.expressions.at(i);
        if (value.GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION) return false;
        const auto &call = value.Cast<d::BoundFunctionExpression>();
        if (d::CMUtils::GetExpressionType(call) != d::CMExpressionType::COMPRESS ||
            call.GetChildren().size() != 1 || call.GetChildren()[0]->GetReturnType() != d::LogicalType::VARCHAR)
            return false;
    }
    for (const auto &expression : aggregate.expressions) {
        try { check_materialized_types({expression->GetReturnType()}); }
        catch (const std::invalid_argument &) { return false; }
    }
    for (const auto &group : groups.groups) {
        if (group->GetReturnType() != d::LogicalType::UHUGEINT) continue;
        if (group->GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return false;
        const auto &ref = group->Cast<d::BoundColumnRefExpression>();
        if (ref.Depth() || std::find(input_bindings.begin(),input_bindings.end(),ref.Binding()) == input_bindings.end())
            return false;
    }
    bool compress = false, restore = false, private_type = false, valid = true;
    for (auto *node : {&op, &aggregate, &compressed}) {
        for (const auto &type : node->types) {
            if (type.id() == d::LogicalTypeId::UHUGEINT) private_type = true;
            else try { check_materialized_types({type}); }
            catch (const std::invalid_argument &) { valid = false; }
        }
        d::LogicalOperatorVisitor::EnumerateExpressions(*node, [&](d::unique_ptr<d::Expression> *expression) {
            if ((*expression)->IsVolatile()) valid = false;
            // Pinned CM functions can be marked fallible (compression asserts
            // its statistics in debug builds). Their original calls remain
            // inside the complete aggregate domain, with no new evaluation.
            if (node->type == K::LOGICAL_PROJECTION && (*expression)->CanThrow()) {
                const auto *call = (*expression)->GetExpressionClass() == d::ExpressionClass::BOUND_FUNCTION ?
                    &(*expression)->Cast<d::BoundFunctionExpression>() : nullptr;
                if (!call || d::CMUtils::GetExpressionType(*call) == d::CMExpressionType::NONE ||
                    call->GetChildren().size() != 1 ||
                    call->GetChildren()[0]->GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF)
                    valid = false;
            }
            d::ExpressionIterator::EnumerateExpression(*expression, [&](d::Expression &value) {
                if (value.GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION) return;
                const auto &call = value.Cast<d::BoundFunctionExpression>();
                const auto kind = d::CMUtils::GetExpressionType(call);
                if (kind == d::CMExpressionType::COMPRESS && call.GetReturnType() == d::LogicalType::UHUGEINT &&
                    call.GetChildren().size() == 1 && call.GetChildren()[0]->GetReturnType() == d::LogicalType::VARCHAR)
                    compress = true;
                if (kind == d::CMExpressionType::DECOMPRESS && call.GetReturnType() == d::LogicalType::VARCHAR &&
                    call.GetChildren().size() == 1 && call.GetChildren()[0]->GetReturnType() == d::LogicalType::UHUGEINT)
                    restore = true;
            });
        });
    }
    return valid && private_type && compress && restore && closed_input(op, true, true);
}

// DuckDB's mixed DISTINCT rewrite shares the business input through a CTE,
// then cross-products one-row global aggregate branches. Keep the wide SUM
// and every consumer inside that native domain until the checked public CAST.
bool ClosedRegionBuilder::shared_global_aggregate_finalize(d::LogicalOperator &root) {
    using K = d::LogicalOperatorType;
    if (root.type != K::LOGICAL_MATERIALIZED_CTE || root.HasSideEffects() || root.HasVolatileExpressions()) return false;
    bool wide_sum = false;
    std::function<bool(d::LogicalOperator &)> scalar = [&](d::LogicalOperator &node) {
        if (node.type == K::LOGICAL_PROJECTION && node.children.size() == 1)
            return scalar(*node.children[0]);
        if (node.type == K::LOGICAL_MATERIALIZED_CTE && node.children.size() == 2) {
            if (!node.Cast<d::LogicalMaterializedCTE>().correlated_columns.empty() ||
                !closed_input(*node.children[0],true)) return false;
            return scalar(*node.children[1]);
        }
        if (node.type == K::LOGICAL_CROSS_PRODUCT && node.children.size() == 2)
            return scalar(*node.children[0]) && scalar(*node.children[1]);
        if (node.type != K::LOGICAL_AGGREGATE_AND_GROUP_BY || node.children.size() != 1) return false;
        const auto &aggregate = node.Cast<d::LogicalAggregate>();
        if (!aggregate.groups.empty() || !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size() > 1)
            return false;
        try { check_materialized_types(node.children[0]->types); }
        catch (const UnsupportedTypeEncoding &) { return false; }
        for (const auto &value : aggregate.expressions) {
            if (value->GetExpressionClass() != d::ExpressionClass::BOUND_AGGREGATE) return false;
            if (value->GetReturnType() != d::LogicalType::HUGEINT) {
                try { check_materialized_types({value->GetReturnType()}); }
                catch (const UnsupportedTypeEncoding &) { return false; }
                continue;
            }
            const auto &call = value->Cast<d::BoundAggregateExpression>();
            const auto name = call.Function().GetName().GetIdentifierName();
            if ((name != "sum" && name != "sum_no_overflow") || call.GetChildren().size() != 1) return false;
            const auto type = call.GetChildren()[0]->GetReturnType().id();
            if (type != d::LogicalTypeId::TINYINT && type != d::LogicalTypeId::SMALLINT &&
                type != d::LogicalTypeId::INTEGER && type != d::LogicalTypeId::BIGINT) return false;
            wide_sum = true;
        }
        return true;
    };
    return scalar(root) && wide_sum;
}

// Keep native wide SUM and its already-bound final projections together.
// Global finalization owns at most one row after slicing; grouped retains Hash
// and separately proves complete consumption of any fallible projections.
bool ClosedRegionBuilder::aggregate_finalize_family(d::LogicalOperator &op, bool grouped) {
    using K = d::LogicalOperatorType;
    if (op.type != K::LOGICAL_PROJECTION || op.children.size() != 1 || op.HasSideEffects()) return false;
    auto *input = &op;
    while (input->children.size() == 1 && (input->type == K::LOGICAL_PROJECTION ||
        (!grouped && input->type == K::LOGICAL_LIMIT))) {
        if (input->type == K::LOGICAL_LIMIT) {
            const auto &limit = input->Cast<d::LogicalLimit>();
            const auto constant = [](const d::BoundLimitNode &value) {
                return value.Type() == d::LimitNodeType::CONSTANT_VALUE || value.Type() == d::LimitNodeType::UNSET;
            };
            // Keep the original control in place: offset may suppress the
            // aggregate's one row before a fallible final projection runs.
            if (limit.unpruned_offset.IsValid() || !constant(limit.limit_val) || !constant(limit.offset_val)) return false;
        }
        for (const auto &expression : input->expressions) if (expression->IsVolatile()) return false;
        for (const auto &type : input->types) {
            if (type == d::LogicalType::HUGEINT) continue;
            try { check_materialized_types({type}); }
            catch (const std::invalid_argument &) { return false; }
        }
        input = input->children[0].get();
    }
    auto &aggregate = *input;
    if (!grouped && shared_global_aggregate_finalize(aggregate)) {
        try { check_materialized_types(op.types); }
        catch (const UnsupportedTypeEncoding &) { return false; }
        return closed_input(op,true,true);
    }
    if (aggregate.type != K::LOGICAL_AGGREGATE_AND_GROUP_BY || aggregate.children.size() != 1) return false;
    const auto &aggregate_op = aggregate.Cast<d::LogicalAggregate>();
    if (grouped != !aggregate_op.groups.empty() || !aggregate_op.grouping_functions.empty() || aggregate_op.grouping_sets.size() > 1) return false;
    if (!aggregate_op.grouping_sets.empty()) {
        const auto &set = aggregate_op.grouping_sets.front();
        if (set.size() != aggregate_op.groups.size()) return false;
        for (size_t i = 0; i < aggregate_op.groups.size(); ++i) if (!set.count(d::ProjectionIndex(i))) return false;
    }
    for (const auto &group : aggregate_op.groups) {
        if (group->GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
            group->Cast<d::BoundColumnRefExpression>().Depth()) return false;
    }
    if (grouped) for (const auto &group : aggregate_op.groups)
        if (!native_join_hash_type(group->GetReturnType(),true)) return false;
    try { check_materialized_types(op.types); check_materialized_types(aggregate.children[0]->types); }
    catch (const std::invalid_argument &) { return false; }
    bool wide_sum = false;
    for (const auto &expression : aggregate.expressions) {
        if (expression->GetExpressionClass() != d::ExpressionClass::BOUND_AGGREGATE || expression->IsVolatile()) return false;
        if (expression->GetReturnType() != d::LogicalType::HUGEINT) {
            try { check_materialized_types({expression->GetReturnType()}); }
            catch (const std::invalid_argument &) { return false; }
            continue;
        }
        const auto &call = expression->Cast<d::BoundAggregateExpression>();
        const auto name = call.Function().GetName().GetIdentifierName();
        if ((name != "sum" && name != "sum_no_overflow") || call.GetChildren().size() != 1) return false;
        const auto input_type = call.GetChildren()[0]->GetReturnType().id();
        if (input_type != d::LogicalTypeId::TINYINT && input_type != d::LogicalTypeId::SMALLINT &&
            input_type != d::LogicalTypeId::INTEGER && input_type != d::LogicalTypeId::BIGINT) return false;
        wide_sum = true;
    }
    return wide_sum && closed_input(op, true, true);
}
bool ClosedRegionBuilder::global_aggregate_finalize_family(d::LogicalOperator &op) { return aggregate_finalize_family(op,false); }
bool ClosedRegionBuilder::grouped_aggregate_finalize_family(d::LogicalOperator &op) { return aggregate_finalize_family(op,true); }
std::optional<uint64_t> ClosedRegionBuilder::input_rows_upper(d::LogicalOperator &op) {
    using K = d::LogicalOperatorType;
    if (op.type == K::LOGICAL_GET && op.children.empty() && ctx_.source_rows) return ctx_.source_rows(op);
    if (op.type == K::LOGICAL_EMPTY_RESULT) return 0;
    if (op.type == K::LOGICAL_FILTER && op.children.size() == 1 &&
        op.children.front()->type == K::LOGICAL_COMPARISON_JOIN) {
        auto &join = op.children.front()->Cast<d::LogicalComparisonJoin>();
        if (join.join_type == d::JoinType::LEFT) {
            // For LEFT JOIN ... ON l.k = r.k WHERE r.k IS NULL, a matched
            // right key cannot be NULL. The filter only keeps unmatched rows.
            for (const auto &predicate : op.expressions) {
                if (predicate->GetExpressionType() != d::ExpressionType::OPERATOR_IS_NULL ||
                    predicate->GetExpressionClass() != d::ExpressionClass::BOUND_OPERATOR) continue;
                const auto &args = predicate->Cast<d::BoundOperatorExpression>().GetChildren();
                if (args.size() != 1 || args.front()->GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) continue;
                const auto binding = args.front()->Cast<d::BoundColumnRefExpression>().Binding();
                for (const auto &condition : join.conditions) {
                    if (condition.IsComparison() && condition.GetComparisonType() == d::ExpressionType::COMPARE_EQUAL &&
                        condition.GetRHS().GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
                        condition.GetRHS().Cast<d::BoundColumnRefExpression>().Binding() == binding)
                        return input_rows_upper(*join.children.front());
                }
            }
        }
    }
    if ((op.type == K::LOGICAL_PROJECTION || op.type == K::LOGICAL_FILTER) && op.children.size() == 1)
        return input_rows_upper(*op.children.front());
    if (op.type != K::LOGICAL_COMPARISON_JOIN || op.children.size() != 2) return {};
    const auto type = op.Cast<d::LogicalComparisonJoin>().join_type;
    if (type == d::JoinType::SEMI || type == d::JoinType::ANTI) return input_rows_upper(*op.children[0]);
    if (type != d::JoinType::INNER && type != d::JoinType::LEFT && type != d::JoinType::RIGHT) return {};
    auto left = input_rows_upper(*op.children[0]), right = input_rows_upper(*op.children[1]);
    if (!left || !right) return {};
    if (type == d::JoinType::LEFT) *right = std::max<uint64_t>(*right, 1);
    if (type == d::JoinType::RIGHT) *left = std::max<uint64_t>(*left, 1);
    if (*right && *left > UINT64_MAX / *right) return {};
    return *left * *right;
}

bool ClosedRegionBuilder::sensitive_finalize_projection(d::LogicalOperator &op) {
    using K = d::LogicalOperatorType;
    auto *aggregate = &op;
    while (aggregate->type == K::LOGICAL_PROJECTION && aggregate->children.size() == 1)
        aggregate = aggregate->children.front().get();
    std::optional<uint64_t> rows;
    if (aggregate->type == K::LOGICAL_AGGREGATE_AND_GROUP_BY && aggregate->children.size() == 1) {
        const auto pure_input = [&](auto &self, d::LogicalOperator &input) -> bool {
            bool sensitive = false;
            d::LogicalOperatorVisitor::EnumerateExpressions(input, [&](d::unique_ptr<d::Expression> *expression) {
                const auto &value = **expression;
                sensitive |= value.IsVolatile() ||
                    (value.CanThrow() && !proven_integral_compression_cast(value));
            });
            if (sensitive) return false;
            return std::all_of(input.children.begin(), input.children.end(),
                               [&](const auto &child) { return self(self, *child); });
        };
        if (pure_input(pure_input, *aggregate->children.front())) {
            const auto &group = aggregate->Cast<d::LogicalAggregate>();
            uint64_t row_limit = INT64_MAX;
            const auto bounded_aggregate = [&](const auto &expression) {
                if (expression->GetExpressionClass() != d::ExpressionClass::BOUND_AGGREGATE) return false;
                const auto &call = expression->template Cast<d::BoundAggregateExpression>();
                const auto &function = call.Function();
                if (function.GetCatalogName() != d::Identifier("system") ||
                    function.GetSchemaName() != d::Identifier("main")) return false;
                const auto name = function.GetName().GetIdentifierName();
                const auto &args = call.GetChildren();
                if (call.IsDistinct() || call.GetOrderBys() || call.IsVolatile() ||
                    (call.GetFilter() && (call.GetFilter()->CanThrow() || call.GetFilter()->IsVolatile()))) return false;
                // COUNT cannot exceed the same verified row bound.
                if (name == "count_star" && args.empty()) return call.GetReturnType() == d::LogicalType::BIGINT;
                if (args.size() != 1 || args.front()->CanThrow() || args.front()->IsVolatile()) return false;
                const auto &type = args.front()->GetReturnType();
                if (name == "count") return call.GetReturnType() == d::LogicalType::BIGINT;
                if (name == "min" || name == "max")
                    return type.EqualsIncludingCollation(call.GetReturnType()) && native_join_hash_type(type, true);

                const bool integer_sum = (name == "sum" || name == "sum_no_overflow") &&
                    call.GetReturnType() == d::LogicalType::HUGEINT;
                const bool integer_avg = name == "avg" && call.GetReturnType() == d::LogicalType::DOUBLE;
                if (integer_sum || integer_avg) {
                    if (type == d::LogicalType::SMALLINT) {
                        // DuckDB accumulates SMALLINT SUM/AVG in a signed 64-bit state.
                        constexpr uint64_t max_magnitude = uint64_t(INT16_MAX) + 1;
                        row_limit = uint64_t(INT64_MAX) / max_magnitude;
                        return true;
                    }
                    return type == d::LogicalType::INTEGER || type == d::LogicalType::BIGINT;
                }
                // At most INT64_MAX summands of at most 19 decimal digits
                // fit in DECIMAL(38) in the original unscaled units.
                return (name == "sum" || name == "sum_no_overflow") &&
                    type.id() == d::LogicalTypeId::DECIMAL && d::DecimalType::GetWidth(type) >= 5 &&
                    d::DecimalType::GetWidth(type) <= 19 &&
                    call.GetReturnType() == d::LogicalType::DECIMAL(38, d::DecimalType::GetScale(type));
            };
            if (std::all_of(group.expressions.begin(), group.expressions.end(), bounded_aggregate)) {
                rows = input_rows_upper(*aggregate->children.front());
                if (rows && *rows > row_limit) rows.reset();
            }
        }
    }

    const auto aggregate_result = [&](const d::Expression *value, d::LogicalOperator *input)
        -> const d::BoundAggregateExpression * {
        while (input->type == K::LOGICAL_PROJECTION) {
            if (value->GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return nullptr;
            const auto binding = value->Cast<d::BoundColumnRefExpression>().Binding();
            const auto outputs = input->GetColumnBindings();
            const auto pos = std::find(outputs.begin(), outputs.end(), binding);
            if (pos == outputs.end()) return nullptr;
            value = input->expressions.at(pos - outputs.begin()).get();
            input = input->children.front().get();
        }
        if (input != aggregate || value->GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF)
            return nullptr;
        const auto binding = value->Cast<d::BoundColumnRefExpression>().Binding();
        const auto &group = aggregate->Cast<d::LogicalAggregate>();
        if (binding.table_index != group.aggregate_index || binding.column_index.GetIndex() >= group.expressions.size())
            return nullptr;
        return &group.expressions[binding.column_index.GetIndex()]->Cast<d::BoundAggregateExpression>();
    };
    const auto default_cast = [](const d::Expression &value, const d::LogicalType &source, const d::LogicalType &target) {
        if (value.GetReturnType() != target || !d::BoundCastExpression::IsCast(value)) return false;
        const auto &cast = value.Cast<d::BoundFunctionExpression>();
        if (!d::BoundCastExpression::HasValidBindData(cast) || d::BoundCastExpression::IsTryCast(cast) ||
            d::BoundCastExpression::SourceType(cast) != source) return false;
        d::CastFunctionSet casts;
        d::GetCastFunctionInput input;
        return d::BoundCastExpression::GetBoundCast(cast).Equals(casts.GetCastFunction(source, target, input));
    };
    const auto safe_average = [&](const d::Expression &value, d::LogicalOperator *input) {
        if (value.GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION ||
            value.GetReturnType() != d::LogicalType::DOUBLE) return false;
        const auto &divide = value.Cast<d::BoundFunctionExpression>();
        const auto &args = divide.GetChildren();
        const auto &function = divide.Function();
        if (function.GetCatalogName() != d::Identifier("system") ||
            function.GetSchemaName() != d::Identifier("main") ||
            function.GetName() != d::Identifier("/") || args.size() != 2 ||
            !default_cast(*args[0], d::LogicalType::HUGEINT, d::LogicalType::DOUBLE) ||
            !default_cast(*args[1], d::LogicalType::BIGINT, d::LogicalType::DOUBLE)) return false;
        const auto *sum = aggregate_result(&d::BoundCastExpression::Child(args[0]->Cast<d::BoundFunctionExpression>()), input);
        const auto *count = aggregate_result(&d::BoundCastExpression::Child(args[1]->Cast<d::BoundFunctionExpression>()), input);
        if (!sum || !count || sum->GetReturnType() != d::LogicalType::HUGEINT ||
            count->GetReturnType() != d::LogicalType::BIGINT) return false;
        const auto sum_name = sum->Function().GetName().GetIdentifierName();
        const auto count_name = count->Function().GetName().GetIdentifierName();
        // DuckDB lowers a shared AVG to SUM/COUNT. When SUM is non-NULL, a
        // count of the same input (or of all its rows) must be positive.
        if ((sum_name != "sum" && sum_name != "sum_no_overflow") ||
            !d::Expression::Equals(sum->GetFilter(), count->GetFilter())) return false;
        return (count_name == "count_star" && count->GetChildren().empty()) ||
            (count_name == "count" && count->GetChildren().size() == 1 &&
             sum->GetChildren().front()->Equals(*count->GetChildren().front()));
    };

    for (auto *node = &op; node->type == K::LOGICAL_PROJECTION && node->children.size() == 1;
         node = node->children.front().get()) {
        for (const auto &expression : node->expressions) {
            if (!expression->CanThrow() && !expression->IsVolatile()) continue;
            if (!rows || expression->IsVolatile()) return true;
            auto *input = node->children.front().get();
            if (safe_average(*expression, input)) continue;
            // INT64_MAX signed BIGINT values cannot exceed 2^126 in
            // magnitude, which fits HUGEINT and DECIMAL(38,0).
            if (!default_cast(*expression, d::LogicalType::HUGEINT, d::LogicalType::DECIMAL(38, 0))) return true;
            const auto &cast = expression->Cast<d::BoundFunctionExpression>();
            const auto *sum = aggregate_result(&d::BoundCastExpression::Child(cast), input);
            if (!sum || sum->GetReturnType() != d::LogicalType::HUGEINT) return true;
        }
    }
    return false;
}

bool ClosedRegionBuilder::contains_sensitive_aggregate_finalize(d::LogicalOperator &op) {
    if (grouped_aggregate_finalize_family(op) && sensitive_finalize_projection(op)) return true;
    for (auto &child : op.children) if (contains_sensitive_aggregate_finalize(*child)) return true;
    return false;
}
bool ClosedRegionBuilder::needs_aggregate_demand_closure(d::LogicalOperator &op) {
    if (grouped_aggregate_finalize_family(op) && sensitive_finalize_projection(op)) {
        const auto demand = ctx_.evaluation.outputs.find(&op);
        if (demand == ctx_.evaluation.outputs.end() || demand->second.kind != native_query_detail::DemandKind::Complete)
            return true;
    }
    for (auto &child : op.children) if (needs_aggregate_demand_closure(*child)) return true;
    return false;
}

// A CTE wrapper exposes precisely its continuation's bindings. Only move its
// scope through direct-reference projections and reached blocking order shells;
// no expression, producer, reader, Join or Limit is reordered or duplicated.
bool ClosedRegionBuilder::normalize_aggregate_demand_scope(d::unique_ptr<d::LogicalOperator> &root) {
    using K = d::LogicalOperatorType;
    bool changed = false;
    for (auto &child : root->children) changed |= normalize_aggregate_demand_scope(child);
    if (root->type != K::LOGICAL_MATERIALIZED_CTE || root->children.size() != 2 ||
        root->HasSideEffects() || root->HasVolatileExpressions() ||
        contains_private_aggregate_state(*root) ||
        !needs_aggregate_demand_closure(*root->children[0])) return changed;
    const auto &next = *root->children[1];
    bool transparent = next.type == K::LOGICAL_ORDER_BY;
    if (next.type == K::LOGICAL_TOP_N) {
        const auto &top = next.Cast<d::LogicalTopN>();
        transparent = top.limit > 0 && !top.offset && !top.unpruned_offset.IsValid() && !top.dynamic_filter;
    } else if (next.type == K::LOGICAL_PROJECTION) {
        transparent = true;
        for (const auto &expression : next.expressions)
            transparent &= expression->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
                !expression->Cast<d::BoundColumnRefExpression>().Depth();
    }
    if (!transparent || next.children.size() != 1) return changed;
    const auto bindings = root->GetColumnBindings();
    auto owner = std::move(root);
    auto shell = std::move(owner->children[1]);
    owner->children[1] = std::move(shell->children[0]);
    shell->children[0] = std::move(owner);
    root = std::move(shell);
    root->ResolveOperatorTypes();
    require(root->GetColumnBindings() == bindings, "CTE demand scope changed output bindings");
    (void)normalize_aggregate_demand_scope(root->children[0]);
    return true;
}

bool ClosedRegionBuilder::aggregate_demand_closure(d::LogicalOperator &op) {
    using K = d::LogicalOperatorType;
    if (op.type != K::LOGICAL_COMPARISON_JOIN && op.type != K::LOGICAL_ANY_JOIN &&
        op.type != K::LOGICAL_CROSS_PRODUCT && op.type != K::LOGICAL_MATERIALIZED_CTE) return false;
    if (op.HasSideEffects() || op.HasVolatileExpressions() || has_order(op)) return false;
    if (op.type == K::LOGICAL_MATERIALIZED_CTE &&
        !contains_sensitive_aggregate_finalize(*op.children[0])) return false;
    bool selected = false;
    std::function<bool(d::LogicalOperator &)> inspect = [&](d::LogicalOperator &node) {
        if (grouped_aggregate_finalize_family(node) && sensitive_finalize_projection(node)) {
            selected = true; return true;
        }
        try { check_materialized_types(node.types); }
        catch (const std::invalid_argument &) { return false; }
        for (auto &child : node.children) if (!inspect(*child)) return false;
        return true;
    };
    return inspect(op) && selected && closed_input(op,true,true);
}

p::OutputRef ClosedRegionBuilder::closed_subquery(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                             const std::vector<uint32_t> &path,
                             const NativeQueryBlock *grouping,
                             ClosedRegionKind kind, bool complete_scalar_input) {
    require(kind >= ClosedRegionKind::Subquery && kind <= ClosedRegionKind::PrivateAggregate, "unknown closed region kind");
    const bool grouping_private_state = kind == ClosedRegionKind::PrivateGroupingState;
    const bool grouping_private_input = kind == ClosedRegionKind::GroupingInput;
    const bool evaluation_domain = kind == ClosedRegionKind::Evaluation;
    const bool compression_domain = kind == ClosedRegionKind::Compression;
    const bool aggregate_finalize_domain = kind == ClosedRegionKind::GlobalAggregateFinalize;
    const bool grouped_finalize_domain = kind == ClosedRegionKind::GroupedAggregateFinalize;
    const bool aggregate_demand_domain = kind == ClosedRegionKind::AggregateDemand;
    const bool independent_ordered_domain = kind == ClosedRegionKind::IndependentOrdered;
    const bool private_aggregate_domain = kind == ClosedRegionKind::PrivateAggregate;
    const bool scalar_guard_over_empty = kind == ClosedRegionKind::Subquery &&
        op.type == d::LogicalOperatorType::LOGICAL_PROJECTION && owns_subquery_expression(op) &&
        native_fragment_sources(op).empty();
    require(!complete_scalar_input || (kind == ClosedRegionKind::Subquery &&
        op.type == d::LogicalOperatorType::LOGICAL_PROJECTION && owns_subquery_expression(op)),
        "unproven complete scalar input");
    require(bool(grouping) == (kind == ClosedRegionKind::GroupingSets), "closed grouping mode/block mismatch");
    require(!private_aggregate_domain || private_aggregate_family(op), "unproven private aggregate domain");
    require(!independent_ordered_domain || (path.empty() && independent_ordered(op)),
        "unproven independent ordered region domain");
    require(!aggregate_demand_domain || (!grouping && !grouping_private_state && !grouping_private_input &&
        !evaluation_domain && !compression_domain && !aggregate_finalize_domain && !grouped_finalize_domain &&
        aggregate_demand_closure(op)), "unproven aggregate demand domain");
    if (aggregate_demand_domain) {
        const auto demand = ctx_.evaluation.outputs.find(&op);
        require(demand != ctx_.evaluation.outputs.end() && demand->second.kind == native_query_detail::DemandKind::Complete,
            "aggregate demand owner is not completely consumed");
    }
    require(!grouped_finalize_domain || (!grouping && !grouping_private_state && !grouping_private_input &&
        !evaluation_domain && !compression_domain && !aggregate_finalize_domain && grouped_aggregate_finalize_family(op)),
        "unproven grouped aggregate finalization domain");
    d::LogicalAggregate *grouped_aggregate = nullptr;
    d::LogicalOperator *grouped_input = nullptr;
    if (grouped_finalize_domain) {
        const auto demand = ctx_.evaluation.outputs.find(&op);
        if (sensitive_finalize_projection(op) && (demand == ctx_.evaluation.outputs.end() ||
            demand->second.kind != native_query_detail::DemandKind::Complete))
            unavailable("grouped aggregate finalization requires complete output demand");
        auto *node = &op;
        while (node->type == d::LogicalOperatorType::LOGICAL_PROJECTION) node = node->children[0].get();
        grouped_aggregate = &node->Cast<d::LogicalAggregate>();
        grouped_input = node->children[0].get();
    }
    require(!aggregate_finalize_domain || (!grouping && !grouping_private_state && !grouping_private_input &&
        !evaluation_domain && !compression_domain && global_aggregate_finalize_family(op)),
        "unproven global aggregate finalization domain");
    require(!compression_domain || (!grouping && !grouping_private_state && !grouping_private_input &&
        !evaluation_domain && compressed_aggregate_family(op)), "unproven compressed aggregate domain");
    require(!evaluation_domain || (!grouping && !grouping_private_state && !grouping_private_input && evaluation_closure(op)),
        "unproven evaluation demand closure");
    require(!(grouping_private_state && grouping_private_input) &&
        !(grouping && (grouping_private_state || grouping_private_input)),
        "conflicting closed grouping region modes");
    const bool private_grouping = grouping_private_state || grouping_private_input;
    if(grouping_private_state && !private_grouping_state_family(op))
        unavailable("unrecognized private GroupingSets state domain");
    if(grouping_private_input && !closed_input(op,true,true,true))
        unavailable("unproven private GroupingSets input domain");
    struct Leaf {
        std::vector<uint32_t> path;
        p::OutputRef producer;
        NativeFragmentSource proxy;
        d::vector<d::ColumnBinding> bindings;
        const d::LogicalOperator *node;
    };
    std::vector<Leaf> leaves;
    struct GroupKernel {d::LogicalAggregate *node;std::vector<uint32_t> indices;};
    std::vector<GroupKernel> kernels;
    std::map<d::ColumnBinding,d::ColumnBinding,detail::RowBindingLess> origins;
    // Compression is not value/type identity. Keep this separate proof only
    // for the business grouping key contract; the native codec still owns the
    // compressed representation and its inverse inside the closed region.
    std::map<d::ColumnBinding,d::ColumnBinding,detail::RowBindingLess> compressed_origins;
    const auto compressed_group_input = [](const d::Expression &expression) -> std::optional<d::ColumnBinding> {
        if(expression.GetExpressionClass()!=d::ExpressionClass::BOUND_FUNCTION) return {};
        const auto &call=expression.Cast<d::BoundFunctionExpression>();
        if (proven_integral_compression_cast(expression)) {
            const auto &input = call.GetChildren().front()->Cast<d::BoundColumnRefExpression>();
            // DuckDB marks both directions. Only the narrower CAST introduces
            // the private integral key that must stay inside this region.
            if (!input.Depth() &&
                d::GetTypeIdSize(call.GetReturnType().InternalType()) < d::GetTypeIdSize(input.GetReturnType().InternalType()))
                return input.Binding();
            return {};
        }
        if(d::CMUtils::GetExpressionType(call)!=d::CMExpressionType::COMPRESS ||
            call.GetChildren().empty() ||
            call.GetChildren()[0]->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
            call.Function().GetReturnType()!=call.GetReturnType()) return {};
        const auto &input=call.GetChildren()[0]->Cast<d::BoundColumnRefExpression>();
        if(input.Depth()) return {};
        std::string suffix;
        unsigned result_width=0;
        switch(call.GetReturnType().id()) {
        case d::LogicalTypeId::UTINYINT:suffix="utinyint";result_width=8;break;
        case d::LogicalTypeId::USMALLINT:suffix="usmallint";result_width=16;break;
        case d::LogicalTypeId::UINTEGER:suffix="uinteger";result_width=32;break;
        case d::LogicalTypeId::UBIGINT:suffix="ubigint";result_width=64;break;
        case d::LogicalTypeId::UHUGEINT:suffix="uhugeint";result_width=128;break;
        default:return {};
        }
        const auto &arguments=call.Function().GetArguments();
        const auto name=call.Function().GetName().GetIdentifierName();
        if(name=="__internal_compress_string_"+suffix) {
            if(call.GetChildren().size()!=1 || arguments.size()!=1 ||
                arguments[0]!=d::LogicalType::VARCHAR || input.GetReturnType()!=d::LogicalType::VARCHAR) return {};
        } else if(name=="__internal_compress_integral_"+suffix) {
            unsigned input_width=0;
            switch(input.GetReturnType().id()) {
            case d::LogicalTypeId::TINYINT:case d::LogicalTypeId::UTINYINT:input_width=8;break;
            case d::LogicalTypeId::SMALLINT:case d::LogicalTypeId::USMALLINT:input_width=16;break;
            case d::LogicalTypeId::INTEGER:case d::LogicalTypeId::UINTEGER:input_width=32;break;
            case d::LogicalTypeId::BIGINT:case d::LogicalTypeId::UBIGINT:input_width=64;break;
            case d::LogicalTypeId::HUGEINT:case d::LogicalTypeId::UHUGEINT:input_width=128;break;
            default:return {};
            }
            // CMIntegralCompressFun uses a strictly narrower unsigned result
            // and a constant min in the original integer domain. It is not a
            // cast or general arithmetic equivalence, and stays in native code.
            if(result_width>=input_width || result_width>64 || call.GetChildren().size()!=2 ||
                arguments.size()!=2 || arguments[0]!=input.GetReturnType() || arguments[1]!=input.GetReturnType() ||
                call.GetChildren()[1]->GetReturnType()!=input.GetReturnType() ||
                call.GetChildren()[1]->GetExpressionClass()!=d::ExpressionClass::BOUND_CONSTANT) return {};
            const auto &minimum=call.GetChildren()[1]->Cast<d::BoundConstantExpression>().GetValue();
            if(minimum.IsNull() || minimum.type()!=input.GetReturnType()) return {};
        } else return {};
        return input.Binding();
    };
    std::map<uint64_t,d::LogicalOperator *> ctes;
    std::function<void(d::LogicalOperator &)> cte_owners=[&](d::LogicalOperator &node) {
        if(node.type==d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE)
            ctes.emplace(node.Cast<d::LogicalMaterializedCTE>().table_index.index,node.children[0].get());
        for(auto &child:node.children) cte_owners(*child);
    };
    cte_owners(op);
    std::function<void(d::LogicalOperator &)> lineage=[&](d::LogicalOperator &node) {
        const auto outputs=node.GetColumnBindings();
        const auto edge=[&](d::ColumnBinding target,const d::Expression &expression) {
            if(expression.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF) {
                const auto &ref=expression.Cast<d::BoundColumnRefExpression>();
                if(!ref.Depth() && !(target==ref.Binding())) origins.emplace(target,ref.Binding());
            }
        };
        if(node.type==d::LogicalOperatorType::LOGICAL_PROJECTION)
            for(size_t i=0;i<node.expressions.size();++i) {
                edge(outputs.at(i),*node.expressions[i]);
                if(const auto input=compressed_group_input(*node.expressions[i]))
                    compressed_origins.emplace(outputs.at(i),*input);
            }
        else if(node.type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
            auto &aggregate=node.Cast<d::LogicalAggregate>();
            bool ordinary=aggregate.grouping_sets.empty();
            if(aggregate.grouping_sets.size()==1) {
                ordinary=aggregate.grouping_sets.front().size()==aggregate.groups.size();
                for(size_t i=0;ordinary && i<aggregate.groups.size();++i)
                    ordinary=aggregate.grouping_sets.front().count(d::ProjectionIndex(i));
            }
            if(ordinary) for(size_t i=0;i<aggregate.groups.size();++i)
                edge({aggregate.group_index,d::ProjectionIndex(i)},*aggregate.groups[i]);
        } else if(node.type==d::LogicalOperatorType::LOGICAL_CTE_REF) {
            const auto found=ctes.find(node.Cast<d::LogicalCTERef>().cte_index.index);
            if(found!=ctes.end()) {
                const auto source=found->second->GetColumnBindings();
                require(source.size()==outputs.size(),"closed CTE lineage width differs");
                for(size_t i=0;i<source.size();++i) origins.emplace(outputs[i],source[i]);
            }
        }
        for(auto &child:node.children) lineage(*child);
    };
    lineage(op);
    const auto compressed_boundary = [&](d::LogicalOperator &node) {
        for(auto binding:node.GetColumnBindings()) {
            detail::RowWitnesses seen;
            while(seen.insert(binding).second) {
                if(compressed_origins.count(binding)) return true;
                const auto origin=origins.find(binding);
                if(origin==origins.end()) break;
                binding=origin->second;
            }
        }
        return false;
    };
    const bool sourcefree_domain = native_fragment_sources(op).empty();
    std::function<bool(d::LogicalOperator &, std::set<uint64_t> *)> has_fixed_input =
        [&](d::LogicalOperator &node, std::set<uint64_t> *followed_ctes) {
            if (node.type == d::LogicalOperatorType::LOGICAL_GET && !native_generator_graph(node)) return true;
            // A mixed closed domain can materialize a pure VALUES build using
            // ordinary PP constructors. Keep a self-contained root's seed local
            // so its independent once-only contract remains intact.
            if (!sourcefree_domain && node.type == d::LogicalOperatorType::LOGICAL_EXPRESSION_GET) return true;
            if (node.type == d::LogicalOperatorType::LOGICAL_CTE_REF) {
                const auto index = node.Cast<d::LogicalCTERef>().cte_index.index;
                if (ctx_.has_shared(index)) return true;
                const auto owner = ctes.find(index);
                return followed_ctes && owner != ctes.end() && followed_ctes->insert(index).second &&
                    has_fixed_input(*owner->second, followed_ctes);
            }
            return std::any_of(node.children.begin(), node.children.end(), [&](const auto &child) {
                return has_fixed_input(*child, followed_ctes);
            });
        };
    p::SubqueryMode mode = p::SubqueryMode::Scalar;
    bool has_mark = false;
    std::function<void(d::LogicalOperator &, std::vector<uint32_t>,bool,std::optional<size_t>,bool)> collect =
        [&](d::LogicalOperator &node, std::vector<uint32_t> position,bool input_domain,std::optional<size_t> branch,bool full_demand) {
            if (position.size() > 256 || path.size() + position.size() > 256)
                unavailable("closed subquery region depth limit");
            if (node.type == d::LogicalOperatorType::LOGICAL_DELIM_JOIN || node.type == d::LogicalOperatorType::LOGICAL_DELIM_GET)
                mode = p::SubqueryMode::Delim;
            if (node.type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
                node.type == d::LogicalOperatorType::LOGICAL_DELIM_JOIN) {
                const auto type = node.Cast<d::LogicalComparisonJoin>().join_type;
                has_mark = has_mark || type == d::JoinType::MARK;
                if (mode != p::SubqueryMode::Delim) {
                    if (type == d::JoinType::MARK) mode = p::SubqueryMode::Mark;
                    else if (type == d::JoinType::SINGLE && mode != p::SubqueryMode::Mark) mode = p::SubqueryMode::Single;
                }
            }
            const bool external_source = node.type == d::LogicalOperatorType::LOGICAL_GET && !native_generator_graph(node);
            // Native statistics may replace a complete build by a typed empty
            // result. Reuse the existing EmptyNode input contract rather than
            // losing the independent probe domain when that scan disappears.
            // A self-contained ordered root owns its native empty leaves too.
            // Extracting one would invent an external input for a SourceFree region.
            // For a source-free scalar guard, retaining the typed empty leaf
            // also retains the proof that a grouped input consumes no rows.
            const bool external_empty = !independent_ordered_domain && !scalar_guard_over_empty &&
                node.type == d::LogicalOperatorType::LOGICAL_EMPTY_RESULT;
            const bool external_shared = node.type == d::LogicalOperatorType::LOGICAL_CTE_REF &&
                ctx_.has_shared(node.Cast<d::LogicalCTERef>().cte_index.index);
            // A state-producing CTE and every state-bearing descendant stay in
            // this one native domain. Neither SharedRead nor ordinary PP may
            // materialize its private state, even behind a finalized projection.
            const bool retained_state=private_grouping && contains_private_aggregate_state(node);
            // Even an encodable unsigned compression result is an internal
            // representation, not the original business grouping key. Retain
            // the compression Projection (and identity aliases) in this body.
            const bool retained_compression=grouping && input_domain && compressed_boundary(node);
            const bool selected_grouped_input=grouped_finalize_domain && &node==grouped_input;
            const bool retained_demand=aggregate_demand_domain && contains_sensitive_aggregate_finalize(node);
            const bool eligible=!retained_state && !retained_compression && !retained_demand && !position.empty() &&
                (!grouped_finalize_domain || selected_grouped_input) &&
                (grouping ? input_domain : has_fixed_input(node, nullptr));
            // Finite demand still owns throwing/volatile expressions and guards.
            // Only pure Filter/Project inputs may cross that boundary; the full
            // descendant proof uses incomplete demand, never the parent's Limit.
            const auto join_type = node.type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN ?
                node.Cast<d::LogicalComparisonJoin>().join_type :
                node.type == d::LogicalOperatorType::LOGICAL_ANY_JOIN ?
                    node.Cast<d::LogicalAnyJoin>().join_type : d::JoinType::INVALID;
            const bool ordinary_join = node.type == d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT ||
                join_type == d::JoinType::INNER || join_type == d::JoinType::LEFT || join_type == d::JoinType::RIGHT ||
                join_type == d::JoinType::OUTER || join_type == d::JoinType::SEMI || join_type == d::JoinType::ANTI;
            const bool safe_evaluation_input = ordinary_join ||
                (ctx_.closed_input_pushdown && (node.type == d::LogicalOperatorType::LOGICAL_FILTER ||
                                               node.type == d::LogicalOperatorType::LOGICAL_PROJECTION));
            const bool subtree=selected_grouped_input ||
                (!grouped_finalize_domain && (!evaluation_domain || safe_evaluation_input) &&
                 eligible && closed_input(node,(grouping || complete_scalar_input) && full_demand));
            // Select this finite domain before building it, rather than catching a
            // failed ordinary build. Its complete output is the one GroupingSets
            // input; private intermediate values remain inside native execution.
            const bool grouping_input=eligible && grouping && !subtree &&
                closed_input(node,full_demand,true,true);
            if (!retained_state && !retained_compression && (external_source || external_empty || external_shared || subtree || grouping_input)) {
                auto source_path = path; source_path.insert(source_path.end(), position.begin(), position.end());
                const auto producer = grouping_input ? closed_subquery(node,draft,source_path,nullptr,ClosedRegionKind::GroupingInput) :
                    (subtree || external_empty) ? ctx_.services.build(node,draft,source_path) : external_source ? ctx_.source(node, draft, source_path) :
                    *ctx_.shared(node, draft, source_path);
                auto proxy = ctx_.proxy(node);
                leaves.push_back({std::move(position), producer, std::move(proxy),node.GetColumnBindings(),&node});
                return;
            }
            if (evaluation_domain && ordinary_join) {
                std::set<uint64_t> followed_ctes;
                if (has_fixed_input(node, &followed_ctes))
                    unavailable("JOIN has no safe distributed plan: finite evaluation would require a single join task");
            }
            bool child_domain=input_domain;
            bool child_demand=full_demand && consumes_all_rows(node.type);
            if(grouping && !input_domain && node.type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
                auto &aggregate=node.Cast<d::LogicalAggregate>();
                std::vector<uint32_t> indices;
                if(aggregate.groups.size()==grouping->groups.size())
                    for(size_t i=0;i<aggregate.groups.size();++i) indices.push_back(i);
                else if(branch && *branch<grouping->grouping_sets.size() &&
                    aggregate.groups.size()==grouping->grouping_sets[*branch].size()) {
                    indices=grouping->grouping_sets[*branch];std::sort(indices.begin(),indices.end());
                }
                if(!indices.empty()) kernels.push_back({&aggregate,std::move(indices)});
                child_domain=true;child_demand=true;
            }
            for (size_t i = 0; i < node.children.size(); ++i) {
                auto child = position; child.push_back(i);
                auto occurrence=branch;
                if(grouping && !input_domain && node.type==d::LogicalOperatorType::LOGICAL_UNION &&
                    node.children.size()==grouping->grouping_sets.size()) occurrence=i;
                bool producer=grouping && !input_domain && node.type==d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && i==0;
                if(producer) try{check_materialized_types(node.children[i]->types);}catch(const std::invalid_argument &){producer=false;}
                collect(*node.children[i], std::move(child),child_domain||producer,occurrence,child_demand||producer);
            }
        };
    // Select only an actual materialized outer subtree. Ancestor/global
    // operations and ambiguous source occurrences cannot become a stream.
    const d::LogicalOperator *probe_node=nullptr;
    if(!grouping && !grouping_private_state && !grouping_private_input && !evaluation_domain && !compression_domain &&
        !aggregate_finalize_domain && !grouped_finalize_domain && !independent_ordered_domain) {
        if(const auto probe_path=native_subquery_probe_path(*ctx_.connection.context, op)) {
            auto *candidate=&op;for(auto side:*probe_path)candidate=candidate->children.at(side).get();
            probe_node=candidate;
        }
    }
    collect(op, {},false,{},complete_scalar_input);
    std::optional<uint32_t> stream_port;
    if(probe_node && leaves.size()>=2)for(size_t side=0;side<leaves.size();++side)
        if(leaves[side].node==probe_node)stream_port=side;
    if (grouped_finalize_domain) require(leaves.size()==1 && leaves[0].bindings==grouped_input->GetColumnBindings(),
        "grouped finalization must retain exactly its original aggregate input");
    if (leaves.empty() && grouping) unavailable("source-free GroupingSets input is not connected");
    if (grouping && leaves.size()!=1)
        unavailable("GroupingSets requires one proven complete materialized input domain");
    if(grouping && grouping->grouping_sets.empty()) unavailable("GroupingSets requires explicit occurrences");
    p::Columns columns;
    const auto types = boundary_types(op);
    std::vector<std::optional<size_t>> public_slots(types.size());
    if(grouping) {
        require(grouping->projections.size()==ctx_.grouping_outputs.size(),"GroupingSets public binding width differs");
        const auto bindings=op.GetColumnBindings();
        for(size_t i=0;i<ctx_.grouping_outputs.size();++i) {
            const auto found=std::find(bindings.begin(),bindings.end(),ctx_.grouping_outputs[i]);
            require(found!=bindings.end(),"GroupingSets public binding is outside closed output");
            public_slots[found-bindings.begin()]=i;
        }
    }
    ClosedLeafProofs leaf_proofs;
    for (const auto &leaf : leaves) {
        const auto &input = draft.plan().output(leaf.producer).columns;
        require(input.size() == leaf.bindings.size(), "closed leaf NULL proof width differs");
        require(leaf_proofs.emplace(leaf.node,input).second, "ambiguous closed leaf NULL proof");
    }
    for (size_t i = 0; i < types.size(); ++i) {
        const auto slot=public_slots[i];
        const bool nonnull=closed_output_nonnull(op,i,leaf_proofs) ||
            (grouping && slot && !grouping->output_schema[*slot].nullable &&
             closed_grouping_nonnull(grouping->projections[*slot].expression,*grouping));
        columns.push_back({ctx_.services.value_id(), "__closed_" + std::to_string(i),
            types[i], !nonnull, boundary_role(op.types[i]), comparison(op.types[i])});
    }
    const auto ref = ctx_.services.region_id();
    p::NodeDescription description{ctx_.services.node_id(), {}, {ctx_.services.output(columns)}, {ref},
        {{}, grouped_finalize_domain ? "native grouped aggregate and final projection" :
            evaluation_domain ? "closed evaluation demand domain" :
            grouping ? "closed GroupingSets complete source domain" : "closed native subquery complete source domain"}};
    NativeRegionInfo info{ref, description.id, description.outputs, {}, {}};
    info.source_leaf_inputs = true;
    info.independent_evaluation = leaves.empty();
    d::vector<d::unique_ptr<d::QueryNode>> queries;
    for (size_t side = 0; side < leaves.size(); ++side) {
        const auto &leaf = leaves[side];
        p::InputPort input; input.port = side; input.producer = leaf.producer;
        input.columns = draft.plan().output(leaf.producer).columns;
        input.domain = stream_port ? (side==*stream_port?p::ConsumptionDomain::PerPartition:p::ConsumptionDomain::ReplicatedBuild) :
            grouped_finalize_domain ? p::ConsumptionDomain::CoPartitioned : p::ConsumptionDomain::Complete;
        for (size_t i = 0; i < input.columns.size(); ++i)
            input.bindings.push_back({static_cast<uint32_t>(i), static_cast<uint32_t>(i), input.columns[i].value});
        description.inputs.push_back(input);
        info.inputs.push_back({input.port, input.producer, leaf.proxy});
        queries.push_back(ctx_.connection.TableFunction(native_source_function(leaf.proxy.port))->GetQueryNode());
    }
    NativeLogicalPlan body;
    ctx_.connection.context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*ctx_.connection.context);
        d::LogicalPlanStatement statement(op.Copy(*ctx_.connection.context));
        auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
        for (size_t side = 0; side < leaves.size(); ++side) {
            auto *target = &bound.plan;
            std::vector<d::unique_ptr<d::LogicalOperator> *> ancestors;
            std::vector<d::vector<d::ColumnBinding>> old_children;
            for(auto index:leaves[side].path) {
                ancestors.push_back(target);old_children.push_back((*target)->children[index]->GetColumnBindings());
                target=&(*target)->children[index];
            }
            const auto before = (*target)->GetColumnBindings();
            auto child_binder = d::Binder::CreateBinder(*ctx_.connection.context, binder.get());
            auto child = child_binder->Bind(*queries[side]); child.plan->ResolveOperatorTypes();
            const auto after = child.plan->GetColumnBindings();
            require(before.size() == after.size(), "closed subquery source width differs");
            const auto &input = description.inputs[side];
            for (size_t i = 0; i < after.size(); ++i)
                info.bindings.push_back({ref, {input.producer, static_cast<uint32_t>(i), input.columns[i].value},
                    after[i], NativeBindingDirection::Input, input.port, static_cast<uint32_t>(i)});
            *target = std::move(child.plan);
            for(size_t depth=ancestors.size();depth>0;--depth) {
                auto &parent=*ancestors[depth-1];const auto index=leaves[side].path[depth-1];
                const auto actual=parent->children[index]->GetColumnBindings();const auto &old=old_children[depth-1];
                require(old.size()==actual.size(),"closed input replacement changed ancestor width");
                d::BindingReplacementGraph replacements;
                for(size_t i=0;i<old.size();++i)
                    if(!(old[i]==actual[i]) && std::find(old.begin(),old.begin()+i,old[i])==old.begin()+i)
                        replacements.Add(old[i],actual[i]);
                d::ColumnBindingRewrite::ApplyToChild(parent,index,old,replacements);
            }
        }
        bound.plan->ResolveOperatorTypes();
        d::Planner::VerifyPlan(*ctx_.connection.context, bound.plan);
        body = native_plan(std::move(bound.plan), columns);
    });
    ctx_.services.remember(std::move(info), std::move(body), op.GetColumnBindings());
    const p::OutputRef result{description.id, 0};
    if (grouped_finalize_domain) {
        p::AggregateSpec spec; spec.computation=ref; spec.buckets=ctx_.buckets;
        for (const auto &group:grouped_aggregate->groups)
            spec.groups.push_back(ctx_.services.value_ref(*group,*grouped_input,leaves.front().producer,draft));
        p::HashContract contract{"v2.0.0", "duckdb_hash", "unsigned_hash_modulo", {}, {}};
        for (const auto &key : spec.groups) {
            const auto &column = draft.plan().output(key.output).columns.at(key.ordinal);
            contract.key_types.push_back(column.type);
            contract.comparisons.push_back(column.comparison);
        }
        spec.hash = std::move(contract);
        auto node=std::make_unique<p::CompleteAggregateNode>(description,std::move(spec));
        ctx_.services.freeze(*node); draft.add_node(std::move(node));
    } else if (grouping) {
        p::GroupingSetsSpec spec;
        spec.aggregate.computation = ref;
        spec.aggregate.buckets = 1;
        spec.sets = grouping->grouping_sets; // Preserve order and duplicate occurrences.
        // The owned ordinary GROUP BY has the same implicit full-key set as
        // DuckDB's LogicalAggregate. Keep explicit empty/duplicate sets intact.
        if (spec.sets.empty()) {
            spec.sets.emplace_back();
            for (uint32_t i = 0; i < grouping->groups.size(); ++i) spec.sets.back().push_back(i);
        }
        std::function<bool(const Expression &,const Expression &)> same_expression=[&](const Expression &left,const Expression &right) {
            if(!left || !right) return left==right;
            if(left->kind!=right->kind || left->type!=right->type || left->nullable!=right->nullable ||
                left->relation_id!=right->relation_id || left->column_id!=right->column_id || left->qualifier!=right->qualifier ||
                left->name!=right->name || left->integer!=right->integer || left->children.size()!=right->children.size()) return false;
            for(size_t i=0;i<left->children.size();++i) if(!same_expression(left->children[i],right->children[i])) return false;
            return true;
        };
        std::vector<std::optional<p::PhysicalValueRef>> group_keys(grouping->groups.size());
        const auto resolve=[&](d::ColumnBinding binding) -> std::optional<p::PhysicalValueRef> {
            detail::RowWitnesses seen;
            for(;;) {
                if(!seen.insert(binding).second) throw p::InvalidPhysicalPlan("cyclic closed input lineage");
                for(const auto &leaf:leaves) {
                    const auto found=std::find(leaf.bindings.begin(),leaf.bindings.end(),binding);
                    if(found!=leaf.bindings.end()) {
                        const auto slot=static_cast<uint32_t>(found-leaf.bindings.begin());
                        return p::PhysicalValueRef{leaf.producer,slot,draft.plan().output(leaf.producer).columns.at(slot).value};
                    }
                }
                const auto found=origins.find(binding);
                if(found!=origins.end()) {binding=found->second;continue;}
                const auto compressed=compressed_origins.find(binding);
                if(compressed==compressed_origins.end()) return {};
                binding=compressed->second;
            }
        };
        for(const auto &kernel:kernels) for(size_t j=0;j<kernel.indices.size();++j) {
            const auto &expression=*kernel.node->groups[j];
            std::optional<d::ColumnBinding> input;
            if(expression.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF) {
                const auto &column=expression.Cast<d::BoundColumnRefExpression>();
                if(!column.Depth()) input=column.Binding();
            } else input=compressed_group_input(expression);
            if(!input) continue;
            const auto key=resolve(*input);if(!key) continue;
            const auto index=kernel.indices[j];const auto &column=draft.plan().output(key->output).columns.at(key->ordinal);
            require(column.type.EqualsIncludingCollation(decode_duckdb_type(grouping->groups[index]->type)),"GroupingSets bound group type differs");
            if(group_keys[index]) require(group_keys[index]->output==key->output && group_keys[index]->ordinal==key->ordinal &&
                group_keys[index]->value==key->value,"GroupingSets group has ambiguous input identity");
            else group_keys[index]=key;
        }
        for(const auto &key:group_keys) {
            if(!key) unavailable("GroupingSets key has no proven materialized input binding");
            spec.aggregate.groups.push_back(*key);
        }
        std::function<void(const Expression &)> grouping_functions = [&](const Expression &expression) {
            if (!expression) return;
            if (expression->kind == ExpressionKind::Scalar && expression->name == "__cspark_native_grouping") {
                std::vector<uint32_t> keys;
                for (const auto &argument : expression->children) {
                    std::optional<uint32_t> found;
                    for (size_t i = 0; i < grouping->groups.size(); ++i)
                        if (same_expression(argument, grouping->groups[i])) { found = static_cast<uint32_t>(i); break; }
                    if (!found) unavailable("closed GROUPING argument is not a direct group key");
                    keys.push_back(*found);
                }
                spec.grouping_functions.push_back(std::move(keys));
            }
            for (const auto &child : expression->children) grouping_functions(child);
        };
        for (size_t slot = 0; slot < columns.size(); ++slot) {
            if(!public_slots[slot]) continue;
            const auto &expression = grouping->projections[*public_slots[slot]].expression;
            for (const auto &group : grouping->groups)
                if (same_expression(expression, group)) {
                    spec.synthetic_null_outputs.push_back(columns[slot].value);
                    break;
                }
            grouping_functions(expression);
        }
        grouping_functions(grouping->having);
        for (const auto &order : grouping->order) grouping_functions(order.expression);
        ctx_.set_grouping(ref, spec);
        draft.add_node(std::make_unique<p::GroupingSetsAggregateNode>(description, std::move(spec)));
    } else if (independent_ordered_domain) {
        require(leaves.empty(), "independent ordered region has external inputs");
        p::SingleRegionSpec spec;
        spec.reason = p::SingleRegionReason::SourceFree;
        spec.computation = ref;
        spec.closure_reason = "self-contained native ordered root";
        spec.semantic_families = {"source_free_ordered"};
        auto closed_node = std::make_unique<p::SingleRegionNode>(description, std::move(spec));
        ctx_.services.freeze(*closed_node); draft.add_node(std::move(closed_node));
    } else if(evaluation_domain || (aggregate_demand_domain && !stream_port)) {
        p::SingleRegionSpec spec;
        spec.reason = p::SingleRegionReason::ClosedEvaluation;
        spec.computation = ref;
        spec.closure_reason = aggregate_demand_domain ? "retain aggregate activation and all local consumers" :
            "retain finite consumption and all local shared consumers";
        spec.semantic_families = {aggregate_demand_domain ? "aggregate_demand" : "evaluation_demand"};
        auto closed_node = std::make_unique<p::SingleRegionNode>(description, std::move(spec));
        ctx_.services.freeze(*closed_node); draft.add_node(std::move(closed_node));
    } else if(private_grouping || compression_domain || aggregate_finalize_domain || (private_aggregate_domain && !stream_port)) {
        p::SingleRegionSpec spec;
        spec.reason=p::SingleRegionReason::ClosedNativeRegion;
        spec.computation=ref;
        spec.closure_reason=private_aggregate_domain ? "native aggregate with private intermediate values" :
            aggregate_finalize_domain ? "native global aggregate and final projection" :
            compression_domain ? "native string compression aggregate and restore" :
            grouping_private_state ? "private native GroupingSets state cascade" :
            "complete native GroupingSets input domain";
        spec.semantic_families={private_aggregate_domain ? "private_aggregate" :
            aggregate_finalize_domain ? "global_aggregate_finalize" :
            compression_domain ? "compressed_aggregate" :
            grouping_private_state ? "grouping_sets_state" : "grouping_sets_input"};
        auto closed_node=std::make_unique<p::SingleRegionNode>(description,std::move(spec));
        ctx_.services.freeze(*closed_node);draft.add_node(std::move(closed_node));
    } else {
        p::ClosedSubquerySpec spec; spec.mode = mode; spec.computation = ref;spec.stream_port=stream_port;
        spec.null_aware = has_mark; spec.reject_multiple_rows = true;
        spec.independent_evaluation = leaves.empty();
        auto closed_node = std::make_unique<p::ClosedSubqueryNode>(description, std::move(spec));
        ctx_.services.freeze(*closed_node); draft.add_node(std::move(closed_node));
    }
    return result;
}

p::OutputRef ClosedRegionBuilder::build_closed_grouping(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                    const std::vector<uint32_t> &path, const NativeQueryBlock &block) {
    return closed_subquery(op, draft, path, &block, ClosedRegionKind::GroupingSets);
}

// Closed-domain proof for native private aggregate state cascades.
// DuckDB v2.0.0 GroupingSetsOptimizer::TryRewriteGroupingSets owns this
// export/combine/finalize cascade. Its aggregate states are private values,
// never a public task Schema or a user-visible shared materialization.
bool ClosedRegionBuilder::contains_private_aggregate_state(d::LogicalOperator &root) {
    for (const auto &type : root.types) if (type.IsAggregateState()) return true;
    bool found = false;
    d::LogicalOperatorVisitor::EnumerateExpressions(root, [&](d::unique_ptr<d::Expression> *expression) {
        d::ExpressionIterator::EnumerateExpression(*expression, [&](d::Expression &value) {
            found = found || value.GetReturnType().IsAggregateState();
        });
    });
    if (found) return true;
    for (auto &child : root.children) if (contains_private_aggregate_state(*child)) return true;
    return false;
}

bool ClosedRegionBuilder::private_grouping_state_family(d::LogicalOperator &root) {
    using K = d::LogicalOperatorType;
    // The CTE owner is the finite boundary. Do not absorb an outer Window,
    // Filter, Project, Sort or Limit merely because it contains private state.
    if (root.type != K::LOGICAL_MATERIALIZED_CTE || root.children.size() != 2 ||
        !contains_private_aggregate_state(root)) return false;
    if (!closed_input(root, true, true)) return false;
    size_t exports = 0, combines = 0, finalizers = 0, unions = 0;
    bool valid = true;
    std::function<void(d::LogicalOperator &)> inspect = [&](d::LogicalOperator &node) {
        if (!valid) return;
        if (node.type == K::LOGICAL_UNION) {
            if (!node.Cast<d::LogicalSetOperation>().setop_all) { valid = false; return; }
            ++unions;
        }
        // Only the optimizer's relational cascade may carry state. Ordinary
        // business-typed input subtrees remain independent finite domains.
        if (contains_private_aggregate_state(node)) {
            switch (node.type) {
            case K::LOGICAL_MATERIALIZED_CTE: case K::LOGICAL_CTE_REF:
            case K::LOGICAL_AGGREGATE_AND_GROUP_BY: case K::LOGICAL_PROJECTION:
            case K::LOGICAL_UNION: break;
            default: valid = false; return;
            }
        }
        d::LogicalOperatorVisitor::EnumerateExpressions(node, [&](d::unique_ptr<d::Expression> *expression) {
            d::ExpressionIterator::EnumerateExpression(*expression, [&](d::Expression &value) {
                if (value.GetExpressionClass() == d::ExpressionClass::BOUND_AGGREGATE &&
                    value.GetReturnType().IsAggregateState()) {
                    const auto &call = value.Cast<d::BoundAggregateExpression>();
                    if (call.StateExportMode() == d::AggregateStateExportMode::STATE_EXPORT) ++exports;
                    else if (call.Function().GetName().GetIdentifierName() == "combine_aggr" &&
                        call.GetChildren().size() == 1 &&
                        call.GetChildren().front()->GetReturnType() == call.GetReturnType()) ++combines;
                    else valid = false;
                } else if (value.GetExpressionClass() == d::ExpressionClass::BOUND_FUNCTION) {
                    const auto &call = value.Cast<d::BoundFunctionExpression>();
                    bool state_argument = false;
                    for (const auto &argument : call.GetChildren())
                        state_argument = state_argument || argument->GetReturnType().IsAggregateState();
                    if (state_argument) {
                        if (call.Function().GetName().GetIdentifierName() == "finalize" &&
                            call.GetChildren().size() == 1 && !call.GetReturnType().IsAggregateState()) ++finalizers;
                        else valid = false;
                    }
                } else if (value.GetReturnType().IsAggregateState() &&
                    value.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) valid = false;
            });
        });
        for (auto &child : node.children) inspect(*child);
    };
    inspect(root);
    return valid && exports && combines && finalizers && unions;
}

}
