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
} // namespace lemo::native_physical
