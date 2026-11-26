#include "physical_session_internal.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/native_planning/distribution.hpp"
#include "cte_scopes.hpp"
#include "evaluation_demand.hpp"
#include <duckdb/storage/statistics/numeric_stats.hpp>
#include <duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/operator/logical_cross_product.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_distinct.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_any_join.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>

namespace lemo {
using namespace native_physical;
using namespace native_session_detail;

bool NativePlanningSession::Impl::proven_integral_join_key(const d::Expression &expression, d::LogicalOperator &input) const {
    const auto column_stats = [&](const auto &self, d::ColumnBinding binding,
                                  d::LogicalOperator &node) -> d::unique_ptr<d::BaseStatistics> {
        using K = d::LogicalOperatorType;
        if (node.children.size() == 1 && (node.type == K::LOGICAL_FILTER || node.type == K::LOGICAL_PROJECTION)) {
            if (node.HasSideEffects() || native_query_detail::evaluation_sensitive(node)) return nullptr;
            if (node.type == K::LOGICAL_PROJECTION) {
                const auto bindings = node.GetColumnBindings();
                const auto found = std::find(bindings.begin(), bindings.end(), binding);
                if (found == bindings.end()) return nullptr;
                const auto &value = *node.expressions.at(found - bindings.begin());
                if (value.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return nullptr;
                const auto &column = value.Cast<d::BoundColumnRefExpression>();
                if (column.Depth()) return nullptr;
                binding = column.Binding();
            }
            return self(self, binding, *node.children.front());
        }
        if (node.type != K::LOGICAL_GET || !node.children.empty()) return nullptr;
        auto &get = node.Cast<d::LogicalGet>();
        const auto sources = native_fragment_sources(node);
        if (sources.size() != 1 || !fixed_sources.count(sources[0].port) ||
            !get.function.statistics || get.dynamic_filters || get.table_filters.HasFilters()) return nullptr;
        const auto bindings = get.GetColumnBindings();
        if (std::find(bindings.begin(), bindings.end(), binding) == bindings.end()) return nullptr;
        const auto &column = get.GetColumnIndex(binding);
        if (!column.HasPrimaryIndex() || column.IsVirtualColumn() || column.HasChildren()) return nullptr;
        return get.function.statistics(*connection->context, get.bind_data.get(), column.GetPrimaryIndex());
    };
    const auto prove = [&](const auto &self, d::unique_ptr<d::Expression> &value) -> d::unique_ptr<d::BaseStatistics> {
        if (!value->GetReturnType().IsIntegral() || value->GetReturnType().HasAlias() ||
            value->IsVolatile() || value->HasSubquery()) return nullptr;
        if (value->GetExpressionClass() == d::ExpressionClass::BOUND_CONSTANT)
            return d::BaseStatistics::FromConstant(value->Cast<d::BoundConstantExpression>().GetValue()).ToUnique();
        if (value->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF) {
            const auto &column = value->Cast<d::BoundColumnRefExpression>();
            return column.Depth() ? nullptr : column_stats(column_stats, column.Binding(), input);
        }
        if (value->GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION) return nullptr;
        auto &call = value->Cast<d::BoundFunctionExpression>();
        if (d::BoundCastExpression::IsCast(*value)) {
            if (!d::BoundCastExpression::HasValidBindData(call) || call.GetChildren().size() != 1 ||
                !call.GetChildren()[0]->GetReturnType().IsIntegral() ||
                call.GetChildren()[0]->GetReturnType().HasAlias()) return nullptr;
            auto bounds = self(self, call.GetChildrenMutable()[0]);
            if (!bounds || !d::NumericStats::HasMinMax(*bounds)) return nullptr;
            d::CastFunctionSet casts; d::GetCastFunctionInput cast_input;
            if (!d::BoundCastExpression::GetBoundCast(call).Equals(casts.GetCastFunction(
                    call.GetChildren()[0]->GetReturnType(), value->GetReturnType(), cast_input))) return nullptr;
            const auto lower = d::NumericStats::Min(*bounds).TryCastAs(*connection->context, value->GetReturnType());
            const auto upper = d::NumericStats::Max(*bounds).TryCastAs(*connection->context, value->GetReturnType());
            if (!lower || !upper) return nullptr;
            auto result = d::NumericStats::CreateUnknown(value->GetReturnType());
            d::NumericStats::SetMin(result, *lower); d::NumericStats::SetMax(result, *upper);
            return result.ToUnique();
        }
        const auto &function = call.Function();
        const auto name = function.GetName().GetIdentifierName();
        if ((name != "+" && name != "-" && name != "*") || call.GetChildren().size() != 2 ||
            function.GetCatalogName() != d::Identifier("system") ||
            function.GetSchemaName() != d::Identifier("main") || !function.HasStatisticsCallback()) return nullptr;
        d::vector<d::LogicalType> types;
        d::vector<d::BaseStatistics> stats;
        for (auto &child : call.GetChildrenMutable()) {
            if (child->GetReturnType() != value->GetReturnType()) return nullptr;
            auto bounded = self(self, child);
            if (!bounded || !d::NumericStats::HasMinMax(*bounded)) return nullptr;
            types.push_back(child->GetReturnType()); stats.push_back(bounded->Copy());
        }
        auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection->context,
            d::QualifiedName("system", "main", function.GetName()));
        const auto builtin = entry.functions.GetFunctionByArguments(*connection->context, types);
        if (function.GetDefinition() != builtin || function.HasInitStateCallback() || call.BindInfo() ||
            function.GetStatisticsCallback() != builtin->GetStatisticsCallback()) return nullptr;
        d::FunctionStatisticsInput statistics(call, call.BindInfo().get(), stats, &value);
        auto result = function.GetStatisticsCallback()(*connection->context, statistics);
        // This exact pinned callback returns NULL bounds on possible
        // overflow. Full result bounds are the safety proof; its private
        // execution specialization is not a portable cross-DSO RTTI key.
        // Keep the original checked Worker expression unchanged.
        if (!result || !d::NumericStats::HasMinMax(*result)) return nullptr;
        return result;
    };
    auto copy = expression.Copy();
    return bool(prove(prove, copy));
}

bool NativePlanningSession::Impl::proven_join_key_cast(const d::Expression &expression, d::LogicalOperator &input) const {
    using K = d::LogicalOperatorType;
    if (!d::BoundCastExpression::IsCast(expression)) return false;
    const auto &cast = expression.Cast<d::BoundFunctionExpression>();
    if (!d::BoundCastExpression::HasValidBindData(cast)) return false;
    const auto &operand = d::BoundCastExpression::Child(cast);
    const auto &source_type = operand.GetReturnType();
    const auto &target_type = expression.GetReturnType();
    // DuckDB conservatively marks every cast to DECIMAL as fallible.
    // Its invertibility proof is sufficient for numeric widening only;
    // verify the bound default implementation and preserve the operand's
    // demand before allowing this key to be materialized independently.
    if (!source_type.HasAlias() && !target_type.HasAlias() &&
        target_type.id() == d::LogicalTypeId::DECIMAL &&
        (source_type.IsIntegral() || source_type.id() == d::LogicalTypeId::DECIMAL) &&
        !operand.CanThrow() && !operand.IsVolatile() && !operand.HasSubquery() &&
        d::BoundCastExpression::CastIsInvertible(source_type, target_type)) {
        d::CastFunctionSet casts;
        d::GetCastFunctionInput cast_input;
        if (d::BoundCastExpression::GetBoundCast(cast).Equals(
                casts.GetCastFunction(source_type, target_type, cast_input))) return true;
    }
    const bool decimal = source_type.id() == d::LogicalTypeId::DECIMAL &&
        target_type.id() == d::LogicalTypeId::DECIMAL;
    const bool date = source_type == d::LogicalType::DATE && target_type == d::LogicalType::TIMESTAMP;
    if ((!decimal && !date) || source_type.HasAlias() || target_type.HasAlias() ||
        operand.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return false;
    auto binding = operand.Cast<d::BoundColumnRefExpression>().Binding();
    auto *node = &input;
    bool aggregate_key = false;
    bool has_count = false;
    auto input_type = source_type;
    while (node->children.size() == 1 && (node->type == K::LOGICAL_FILTER || node->type == K::LOGICAL_PROJECTION ||
            (!aggregate_key && node->type == K::LOGICAL_AGGREGATE_AND_GROUP_BY))) {
        // A safe key does not make a skipped payload or filter safe to run.
        if (node->HasSideEffects()) return false;
        if (native_query_detail::evaluation_sensitive(*node) &&
            (node->type != K::LOGICAL_PROJECTION ||
             std::any_of(node->expressions.begin(), node->expressions.end(), [](const auto &value) {
                 return value->IsVolatile() || (value->CanThrow() && !proven_integral_compression_cast(*value));
             }))) return false;
        if (node->type == K::LOGICAL_PROJECTION) {
            const auto bindings = node->GetColumnBindings();
            const auto it = std::find(bindings.begin(), bindings.end(), binding);
            if (it == bindings.end()) return false;
            const auto &value = *node->expressions.at(it - bindings.begin());
            if (value.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return false;
            const auto &reference = value.Cast<d::BoundColumnRefExpression>();
            if (reference.Depth()) return false;
            binding = reference.Binding();
        } else if (node->type == K::LOGICAL_AGGREGATE_AND_GROUP_BY) {
            const auto &aggregate = node->Cast<d::LogicalAggregate>();
            if (aggregate.groups.empty() || aggregate.grouping_sets.size() > 1 ||
                !aggregate.grouping_functions.empty() || binding.table_index != aggregate.aggregate_index)
                return false;
            const auto outputs = node->GetColumnBindings();
            const auto output = std::find(outputs.begin(), outputs.end(), binding);
            if (output == outputs.end()) return false;
            const auto ordinal = static_cast<size_t>(output - outputs.begin()) - aggregate.groups.size();
            if (ordinal >= aggregate.expressions.size()) return false;
            // The entire aggregate moves with the key. Its siblings
            // may only be safe native extrema or bounded COUNT over direct columns.
            for (size_t i = 0; i < aggregate.expressions.size(); ++i) {
                const auto &call = aggregate.expressions[i]->Cast<d::BoundAggregateExpression>();
                const auto &name = call.Function().GetName();
                if (call.GetFilter() || call.GetOrderBys() || call.IsDistinct() || call.GetChildren().size() != 1)
                    return false;
                const bool sum_key = decimal && i == ordinal;
                const bool count = decimal && i != ordinal && name == d::Identifier("count");
                if (sum_key) {
                    if (name != d::Identifier("sum") || call.GetReturnType() != source_type ||
                        d::DecimalType::GetWidth(source_type) != 38) return false;
                } else if (!count && name != d::Identifier("min") && name != d::Identifier("max")) {
                    return false;
                }
                auto &entry = d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(
                    *connection->context, d::QualifiedName("system", "main", name));
                const auto signature = sum_key ? d::LogicalType(d::LogicalTypeId::DECIMAL) : d::LogicalType::ANY;
                const auto builtin = entry.functions.GetFunctionByArguments(*connection->context, {signature});
                const auto &child = *call.GetChildren().front();
                const auto &child_type = child.GetReturnType();
                if (call.Function().GetDefinition() != builtin ||
                    child.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return false;
                if (sum_key) {
                    if (child_type.id() != d::LogicalTypeId::DECIMAL || child_type.HasAlias() ||
                        d::DecimalType::GetScale(child_type) != d::DecimalType::GetScale(source_type)) return false;
                } else if (count) {
                    if (call.GetReturnType() != d::LogicalType::BIGINT) return false;
                    has_count = true;
                } else if ((date ? child_type != d::LogicalType::DATE : child_type.id() != d::LogicalTypeId::DECIMAL) ||
                           child_type.HasAlias() || child_type != call.GetReturnType()) {
                    return false;
                }
                const auto &reference = child.Cast<d::BoundColumnRefExpression>();
                if (reference.Depth()) return false;
                if (i == ordinal) {
                    binding = reference.Binding();
                    input_type = child_type;
                }
            }
            aggregate_key = true;
        }
        node = node->children.front().get();
    }
    if (node->type != K::LOGICAL_GET || !node->children.empty()) return false;
    const auto bindings = node->GetColumnBindings();
    if (std::find(bindings.begin(), bindings.end(), binding) == bindings.end()) return false;
    const auto &get = node->Cast<d::LogicalGet>();
    if (get.dynamic_filters || get.table_filters.HasFilters()) return false;
    const auto &index = get.GetColumnIndex(binding);
    if (!index.HasPrimaryIndex() || index.IsVirtualColumn() || index.HasChildren()) return false;
    const auto sources = native_fragment_sources(*node);
    if (sources.size() != 1) return false;
    const auto port = sources.front().port;
    const auto fixed = fixed_sources.find(port);
    const auto proxy = proxies.find(port);
    const auto ordinal = index.GetPrimaryIndex();
    if (fixed == fixed_sources.end() || proxy == proxies.end() || ordinal >= proxy->second.schema.size() ||
        !fixed->second.statistics || !fixed->second.statistics->rows_known) return false;
    const auto &field = proxy->second.schema[ordinal];
    const auto &schema = fixed->second.schema;
    const auto logical = std::find_if(schema.begin(), schema.end(), [&](const auto &column) {
        return column.name == field.name && column.type == field.type;
    });
    if (logical == schema.end() || decode_duckdb_type(field.type) != input_type) return false;
    const auto &columns = fixed->second.statistics->columns;
    const auto stats = columns.find(logical->id);
    if (stats == columns.end()) return false;
    if (date) {
        if (!statistics_has_exact_range(stats->second, field.type)) return false;
        const auto fits_date = [&](int64_t day) {
            return bool(d::Value::DATE(d::date_t(static_cast<int32_t>(day))).TryCastAs(*connection->context, target_type));
        };
        // An extremum is NULL or an input date. Finite dates map
        // monotonically to midnight over the representable interval.
        return fits_date(*stats->second.minimum) && fits_date(*stats->second.maximum);
    }
    if (!statistics_has_exact_decimal_range(stats->second, field.type)) return false;
    auto lower = stats->second.decimal_range->minimum;
    auto upper = stats->second.decimal_range->maximum;
    if (aggregate_key) {
        const auto &table = fixed->second;
        uint64_t rows = 0;
        const auto count_file = [&](const std::string &location) {
            const auto file = table.file_statistics.find(location);
            if (file == table.file_statistics.end() || !file->second.rows_known ||
                file->second.rows > UINT64_MAX - rows) return false;
            rows += file->second.rows;
            return true;
        };
        for (const auto &file : table.files)
            if (!count_file(file.string())) return false;
        for (const auto &uri : table.object_uris)
            if (!count_file(uri)) return false;
        if (!rows || rows != table.statistics->rows || (has_count && rows > uint64_t(INT64_MAX))) return false;

        // Bound every partial as well as final sum, regardless of grouping,
        // NULLs or accumulation order. Divide before multiplying.
        lower = std::min<__int128>(lower, 0);
        upper = std::max<__int128>(upper, 0);
        __int128 limit = 1;
        for (int digit = 0; digit < 38; ++digit) limit *= 10;
        --limit;
        if (input_type.InternalType() == d::PhysicalType::INT16)
            limit = INT64_MAX;
        if (-lower > limit / rows || upper > limit / rows) return false;
        lower *= rows;
        upper *= rows;
    }
    const auto fits = [&](const __int128 endpoint) {
        const auto bits = static_cast<unsigned __int128>(endpoint);
        const d::hugeint_t native(static_cast<int64_t>(bits >> 64), static_cast<uint64_t>(bits));
        const auto decimal = d::Value::DECIMAL(native, d::DecimalType::GetWidth(source_type), d::DecimalType::GetScale(source_type));
        return bool(decimal.TryCastAs(*connection->context, target_type));
    };
    // DuckDB decimal rescaling (including rounding when reducing scale)
    // has a contiguous accepted value interval. Use the native checked
    // cast on the endpoints and retain that same cast on the Worker.
    return fits(lower) && fits(upper);
}

d::BindingReplacementGraph NativePlanningSession::Impl::materialize_keys(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder,bool windows_only) {
    const auto before = op->GetColumnBindings();
    for (size_t side=0;side<op->children.size();++side) {
        const auto child_before=op->children[side]->GetColumnBindings();
        const auto replacements=materialize_keys(op->children[side],binder,windows_only);
        if (!replacements.Empty()) d::ColumnBindingRewrite::ApplyToChild(op,side,child_before,replacements);
    }
    op->ResolveOperatorTypes();
    std::vector<d::unique_ptr<d::Expression> *> keys;
    const auto orders=[&](d::vector<d::BoundOrderByNode> &items) {
        for (auto &item : items) keys.push_back(&item.expression);
    };
    if (!windows_only && op->type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
        op->Cast<d::LogicalComparisonJoin>().conditions.empty()) {
        const auto type = op->Cast<d::LogicalComparisonJoin>().join_type;
        if (type == d::JoinType::INNER || type == d::JoinType::LEFT ||
            type == d::JoinType::RIGHT || type == d::JoinType::OUTER) {
            // The pinned native physical planner executes a zero-condition
            // comparison Join as CrossProduct. Preserve its visible maps
            // explicitly while exposing that same relational domain to PP.
            const auto visible = op->GetColumnBindings();
            const auto types = op->types;
            auto cross = d::make_uniq<d::LogicalCrossProduct>(std::move(op->children[0]), std::move(op->children[1]));
            cross->ResolveOperatorTypes();
            d::vector<d::unique_ptr<d::Expression>> fields;
            for (size_t i = 0; i < visible.size(); ++i)
                fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(types[i], visible[i]));
            auto restore = d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(), std::move(fields));
            restore->children.push_back(std::move(cross)); restore->ResolveOperatorTypes();
            op = std::move(restore);
            const auto after = op->GetColumnBindings();
            require(before.size() == after.size(), "zero-condition Join changed visible width");
            d::BindingReplacementGraph replacements;
            for (size_t i = 0; i < before.size(); ++i)
                if (std::find(before.begin(), before.begin() + i, before[i]) == before.begin() + i)
                    replacements.Add(before[i], after[i]);
            return replacements;
        }
    }
    const auto kind=op->type;
    if (!windows_only && kind == d::LogicalOperatorType::LOGICAL_ANY_JOIN &&
        op->Cast<d::LogicalAnyJoin>().join_type == d::JoinType::OUTER &&
        !full_join_predicate_can_partition(*op))
        unavailable("FULL JOIN has no safe distributed plan: condition cannot be partitioned safely");
    if (!windows_only && kind==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
        auto &join=op->Cast<d::LogicalComparisonJoin>();
        const auto visible=op->GetColumnBindings(); const auto visible_types=op->types;
        std::vector<std::vector<d::unique_ptr<d::Expression> *>> join_keys(2);
        bool proven_full_key = join.join_type == d::JoinType::OUTER &&
            join_construction.prepare_full_join_keys;
        const auto local_key=[&](const d::Expression &expression,d::LogicalOperator &child,
                                bool eager_native_build_key) {
            if (expression.IsVolatile() || expression.HasSubquery() ||
                (expression.CanThrow() && (!expression.IsConsistent() ||
                 (!eager_native_build_key &&
                  ((join.join_type != d::JoinType::INNER && !proven_full_key) ||
                   !(proven_join_key_cast(expression, child) || proven_integral_join_key(expression, child))))))) return false;
            const auto bindings=child.GetColumnBindings();
            bool local=true,referenced=false;
            d::ExpressionIterator::VisitExpressionClass(expression,d::ExpressionClass::BOUND_COLUMN_REF,[&](const d::Expression &value) {
                const auto &ref=value.Cast<d::BoundColumnRefExpression>(); referenced=true;
                local &= !ref.Depth() && std::find(bindings.begin(),bindings.end(),ref.Binding())!=bindings.end();
            });
            return local && referenced;
        };
        if (proven_full_key) {
            // Individual buckets can have an empty build. Every operand
            // that could fail must be proven total before adding a route.
            // Non-key comparisons stay in the native Join.
            proven_full_key = std::all_of(join.conditions.begin(), join.conditions.end(), [&](const auto &condition) {
                if (!condition.IsComparison()) {
                    const auto &predicate = condition.GetJoinExpression();
                    return !predicate.CanThrow() && predicate.IsConsistent() && !predicate.IsVolatile() &&
                        !predicate.HasSubquery();
                }
                const auto &left = condition.GetLHS();
                const auto &right = condition.GetRHS();
                if (!left.IsConsistent() || !right.IsConsistent() || left.IsVolatile() || right.IsVolatile() ||
                    left.HasSubquery() || right.HasSubquery()) return false;
                if (left.CanThrow() && !local_key(left, *op->children[0], false)) return false;
                if (right.CanThrow() && !local_key(right, *op->children[1], false)) return false;
                return true;
            });
        }
        // Materialize every safe local equality in its existing order.
        // Residual predicates remain native; no expression CSE or predicate pushdown.
        for (auto &condition:join.conditions) {
            if (join.join_type==d::JoinType::MARK || join.join_type==d::JoinType::SINGLE) break;
            if (!condition.IsComparison() ||
                (condition.GetComparisonType()!=d::ExpressionType::COMPARE_EQUAL &&
                 condition.GetComparisonType()!=d::ExpressionType::COMPARE_NOT_DISTINCT_FROM)) continue;
            auto &left=condition.LeftReference(); auto &right=condition.RightReference();
            if (!left->GetReturnType().EqualsIncludingCollation(right->GetReturnType()) ||
                !native_join_hash_type(left->GetReturnType(),true) ||
                !local_key(*left,*op->children[0],false) ||
                // DuckDB v2.0.0 builds RHS keys before probing LHS. For an
                // ordinary Inner equijoin this preserves the original eager
                // key domain, including errors when the probe is empty.
                // Probe keys can be skipped for an empty build: keep their
                // CanThrow guard. FULL requires a proof on either side.
                !local_key(*right,*op->children[1],join.join_type==d::JoinType::INNER)) continue;
            join_keys[0].push_back(&left); join_keys[1].push_back(&right);
        }
        const bool ordinary = join.join_type == d::JoinType::INNER || join.join_type == d::JoinType::LEFT ||
            join.join_type == d::JoinType::RIGHT || join.join_type == d::JoinType::OUTER ||
            join.join_type == d::JoinType::SEMI || join.join_type == d::JoinType::ANTI;
        const bool arbitrary = std::any_of(join.conditions.begin(), join.conditions.end(),
            [](const auto &condition) { return !condition.IsComparison(); });
        if (ordinary && join_keys[0].empty() && arbitrary && join.left_projection_map.empty() &&
            join.right_projection_map.empty() && full_join_predicate_can_partition(*op)) {
            // Keep the original bound conjunction. The Any Join route
            // already preserves a partitioned stream and complete build.
            auto any = d::make_uniq<d::LogicalAnyJoin>(join.join_type);
            any->condition = d::JoinCondition::CreateExpression(std::move(join.conditions));
            any->children = std::move(join.children);
            any->ResolveOperatorTypes();
            require(any->GetColumnBindings() == visible && any->types == visible_types,
                    "comparison to Any Join changed visible columns");
            op = std::move(any);
            return {};
        }
        // Check before any ancestor can retain a closed native region
        // and bypass ordinary Join lowering.
        if (join.join_type == d::JoinType::OUTER && join_keys[0].empty() &&
            !full_join_predicate_can_partition(*op))
            unavailable("FULL JOIN has no safe distributed plan: no usable Hash key and predicate safety is unproven");
        d::BindingReplacementGraph inputs;
        bool changed=false;
        for (size_t side=0;side<2;++side) {
            if(std::none_of(join_keys[side].begin(),join_keys[side].end(),[](const auto *selected){
                return (*selected)->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF;
            })) continue;
            const auto original=op->children[side]->GetColumnBindings();
            const auto types=op->children[side]->types;
            const auto table=binder.GenerateTableIndex();
            d::vector<d::unique_ptr<d::Expression>> expressions;
            for (size_t i=0;i<original.size();++i)
                expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(types[i],original[i]));
            for(auto *selected:join_keys[side]) {
                auto &key=*selected;
                if(key->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF) continue;
                const auto type=key->GetReturnType();
                const d::ColumnBinding slot(table,d::ProjectionIndex(expressions.size()));
                expressions.push_back(std::move(key));
                key=d::make_uniq<d::BoundColumnRefExpression>(type,slot);
            }
            auto projection=d::make_uniq<d::LogicalProjection>(table,std::move(expressions));
            projection->children.push_back(std::move(op->children[side]));projection->ResolveOperatorTypes();
            const auto projected=projection->GetColumnBindings();
            d::BindingReplacementGraph replacements;
            for (size_t i=0;i<original.size();++i)
                if (std::find(original.begin(),original.begin()+i,original[i])==original.begin()+i) {
                    replacements.Add(original[i],projected[i]);inputs.Add(original[i],projected[i]);
                }
            op->children[side]=std::move(projection);
            d::ColumnBindingRewrite::ApplyToChild(op,side,original,replacements);changed=true;
        }
        if (changed) {
            op->ResolveOperatorTypes();
            d::vector<d::unique_ptr<d::Expression>> restore;
            for (size_t i=0;i<visible.size();++i)
                restore.push_back(d::make_uniq<d::BoundColumnRefExpression>(visible_types[i],inputs.Resolve(visible[i])));
            auto projection=d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(restore));
            projection->children.push_back(std::move(op));projection->ResolveOperatorTypes();op=std::move(projection);
        }
    }
    if (!windows_only && kind==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
        for (auto &group : op->Cast<d::LogicalAggregate>().groups) keys.push_back(&group);
    } else if (!windows_only && kind==d::LogicalOperatorType::LOGICAL_ORDER_BY) orders(op->Cast<d::LogicalOrder>().orders);
    else if (!windows_only && kind==d::LogicalOperatorType::LOGICAL_TOP_N) orders(op->Cast<d::LogicalTopN>().orders);
    else if (!windows_only && kind==d::LogicalOperatorType::LOGICAL_DISTINCT) {
        auto &distinct=op->Cast<d::LogicalDistinct>();
        for (auto &target : distinct.distinct_targets) keys.push_back(&target);
        if (distinct.order_by) orders(distinct.order_by->orders);
    } else if (kind==d::LogicalOperatorType::LOGICAL_WINDOW && !op->expressions.empty() &&
        (!windows_only || std::all_of(op->expressions.begin(),op->expressions.end(),[&](const auto &e) {
            return same_window_spec(op->expressions.front()->template Cast<d::BoundWindowExpression>(),
                e->template Cast<d::BoundWindowExpression>());
        }))) {
        auto &window=op->expressions.front()->Cast<d::BoundWindowExpression>();
        for (auto &partition : window.PartitionsMutable()) keys.push_back(&partition);
        orders(window.OrderByMutable());
    }
    const auto direct=[](const d::Expression &expression) {
        return expression.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF;
    };
    const bool needs=std::any_of(keys.begin(),keys.end(),[&](const auto *key) { return !direct(**key); });
    if (needs) {
        require(op->children.size()==1,"key materialization requires one input");
        const auto visible=op->GetColumnBindings(); const auto visible_types=op->types;
        const auto child_before=op->children[0]->GetColumnBindings();
        const auto input_types=op->children[0]->types;
        const auto table=binder.GenerateTableIndex();
        d::vector<d::unique_ptr<d::Expression>> window_partitions;
        if (kind==d::LogicalOperatorType::LOGICAL_WINDOW)
            for (const auto &partition : op->expressions.front()->Cast<d::BoundWindowExpression>().Partitions())
                window_partitions.push_back(partition->Copy());
        d::vector<d::unique_ptr<d::Expression>> expressions;
        for (size_t i=0;i<child_before.size();++i)
            expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(input_types[i],child_before[i]));
        for (auto *key : keys) {
            if (direct(**key)) continue;
            if ((kind==d::LogicalOperatorType::LOGICAL_WINDOW || kind==d::LogicalOperatorType::LOGICAL_DISTINCT) &&
                (*key)->IsVolatile())
                unavailable("volatile Window/Distinct key materialization is not connected");
            const auto type=(*key)->GetReturnType();
            const d::ColumnBinding binding(table,d::ProjectionIndex(expressions.size()));
            // RANGE endpoints embed their ORDER operand. Keep the live
            // endpoint bound to the same materialized value, not a second AST.
            const bool window_order=kind==d::LogicalOperatorType::LOGICAL_WINDOW &&
                std::any_of(op->expressions.front()->Cast<d::BoundWindowExpression>().OrderBy().begin(),
                    op->expressions.front()->Cast<d::BoundWindowExpression>().OrderBy().end(),
                    [&](const d::BoundOrderByNode &order) { return &order.expression==key; });
            if (window_order) {
                for (auto &item : op->expressions) {
                    auto &window=item->Cast<d::BoundWindowExpression>();
                    const auto range=[](d::WindowBoundary bound) {
                        return bound==d::WindowBoundary::EXPR_PRECEDING_RANGE ||
                            bound==d::WindowBoundary::EXPR_FOLLOWING_RANGE;
                    };
                    const d::BoundColumnRefExpression value(type,binding);
                    const d::Expression *operand = key->get();
                    // Binder may widen ORDER (e.g. DECIMAL) while endpoint
                    // arithmetic still consumes its original type. Reuse the
                    // one materialized value only when every cast is invertible.
                    while (d::BoundCastExpression::IsCast(*operand)) {
                        const auto &cast = operand->Cast<d::BoundFunctionExpression>();
                        const auto &child = d::BoundCastExpression::Child(cast);
                        if (d::BoundCastExpression::IsTryCast(cast) ||
                            !d::BoundCastExpression::CastIsInvertible(child.GetReturnType(), cast.GetReturnType())) {
                            operand = key->get(); break;
                        }
                        operand = &child;
                    }
                    const auto replace_order = [&](d::unique_ptr<d::Expression> &endpoint) {
                        auto replaced = d::ExpressionIterator::ReplaceExpression(*endpoint, **key, value);
                        if (operand != key->get()) {
                            auto original_type = d::BoundCastExpression::AddCastToType(
                                *connection->context, value.Copy(), operand->GetReturnType());
                            replaced = d::ExpressionIterator::ReplaceExpression(*replaced, *operand, *original_type);
                        }
                        endpoint = std::move(replaced);
                    };
                    if (range(window.WindowStart()) && window.StartExpr()) replace_order(window.StartExprMutable());
                    if (range(window.WindowEnd()) && window.EndExpr()) replace_order(window.EndExprMutable());
                }
            }
            expressions.push_back(std::move(*key));
            *key=d::make_uniq<d::BoundColumnRefExpression>(type,binding);
        }
        // split_windows already formed identical non-volatile key specs.
        // Their shared sort/partition definition uses the same computed slots.
        if (kind==d::LogicalOperatorType::LOGICAL_WINDOW) {
            const auto &first=op->expressions.front()->Cast<d::BoundWindowExpression>();
            for (size_t i=1;i<op->expressions.size();++i) {
                auto &window=op->expressions[i]->Cast<d::BoundWindowExpression>();
                require(window.OrderBy().size()==first.OrderBy().size(),"Window order group width changed");
                // Partition equivalence ignores order and duplicate counts.
                for (auto &partition : window.PartitionsMutable()) {
                    const auto found=std::find_if(window_partitions.begin(),window_partitions.end(),
                        [&](const auto &original) { return d::Expression::Equals(*partition,*original); });
                    require(found!=window_partitions.end(),"Window partition group changed");
                    partition=first.Partitions()[found-window_partitions.begin()]->Copy();
                }
                for (size_t j=0;j<first.OrderBy().size();++j)
                    window.OrderByMutable()[j].expression=first.OrderBy()[j].expression->Copy();
            }
        }
        auto projection=d::make_uniq<d::LogicalProjection>(table,std::move(expressions));
        projection->children.push_back(std::move(op->children[0]));projection->ResolveOperatorTypes();
        d::BindingReplacementGraph inputs;
        const auto projected=projection->GetColumnBindings();
        for (size_t i=0;i<child_before.size();++i)
            if (std::find(child_before.begin(),child_before.begin()+i,child_before[i])==child_before.begin()+i)
                inputs.Add(child_before[i],projected[i]);
        op->children[0]=std::move(projection);
        d::ColumnBindingRewrite::ApplyToChild(op,0,child_before,inputs);
        op->ResolveOperatorTypes();
        // Only the consumer's original columns escape this construction.
        // Hidden keys remain available within its native region.
        d::vector<d::unique_ptr<d::Expression>> restore;
        for (size_t i=0;i<visible.size();++i)
            restore.push_back(d::make_uniq<d::BoundColumnRefExpression>(visible_types[i],inputs.Resolve(visible[i])));
        auto result=d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(restore));
        result->children.push_back(std::move(op));result->ResolveOperatorTypes();op=std::move(result);
    }
    const auto after=op->GetColumnBindings();
    require(before.size()==after.size(),"key materialization changes output width");
    d::BindingReplacementGraph replacements;
    for (size_t i=0;i<before.size();++i)
        if (!(before[i]==after[i]) && std::find(before.begin(),before.begin()+i,before[i])==before.begin()+i)
            replacements.Add(before[i],after[i]);
    return replacements;
}

} // namespace lemo
