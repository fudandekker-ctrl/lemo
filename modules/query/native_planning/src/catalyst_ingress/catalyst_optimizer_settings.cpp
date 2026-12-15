#include "lemo/native_planning/catalyst_normalize_floating.hpp"
/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/native_planning/catalyst_optimizer_settings.hpp"
#include "lemo/native_planning/catalyst_optimizer_read.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_case_conversion.hpp"
#include "lemo/native_planning/catalyst_concat.hpp"
#include "lemo/native_planning/catalyst_like.hpp"
#include "lemo/native_planning/catalyst_string_predicate.hpp"
#include "lemo/native_planning/catalyst_string_unary.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/native_planning/catalyst_least.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/catalyst_set_operations.hpp"
#include "lemo/native_planning/catalyst_map.hpp"
#include "lemo/native_planning/catalyst_current_time.hpp"
#include "lemo/native_planning/catalyst_special_datetime.hpp"
#include "lemo/native_planning/catalyst_as_of_join.hpp"
#include "lemo/native_planning/catalyst_inline_table.hpp"
#include "lemo/native_planning/catalyst_collation.hpp"
#include "lemo/native_planning/catalyst_value_window.hpp"
#include "lemo/native_planning/catalyst_optimizer_primitives.hpp"
#include "lemo/native_planning/catalyst_decimal_aggregates.hpp"
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "lemo/configuration/config_helpers.hpp"
#include <set>
#include <cmath>
namespace lemo {
namespace c = catalyst;
namespace {
c::ConstantEvaluator make_constant_evaluator(c::PlanningOwnerAccess &access, NativePlanningConnection connection) {
    using Captures = std::tuple<c::QualifiedNative<NativePlanningConnection>>;
    const Captures captures{c::qualify_native(std::move(connection))};
    return c::ConstantEvaluator::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, const c::Expression::Ptr &expression) {
        const auto connection = std::get<0>(stored).get().get();
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).evaluate_for_folding(expression);
    });
}
c::EliminateLimitsOptions::LeastBinder make_least_binder(c::PlanningOwnerAccess &access, NativePlanningConnection connection) {
    using Captures = std::tuple<c::QualifiedNative<NativePlanningConnection>>;
    const Captures captures{c::qualify_native(std::move(connection))};
    return c::EliminateLimitsOptions::LeastBinder::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, const c::PlanningBorrow<const c::Least> &expression) {
        const auto connection = std::get<0>(stored).get().get();
        return bind_native_least(*connection, expression);
    });
}
c::ExprUtils::GroupingTypeCheck make_grouping_type_check(c::PlanningOwnerAccess &access, NativePlanningConnection connection) {
    using Captures = std::tuple<c::QualifiedNative<NativePlanningConnection>>;
    const Captures captures{c::qualify_native(std::move(connection))};
    return c::ExprUtils::GroupingTypeCheck::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, const duckdb::LogicalType &type) {
        const auto connection = std::get<0>(stored).get().get();
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).check_grouping_type(type);
    });
}
c::CastSupport::CastFactory make_cast_factory(c::PlanningOwnerAccess &access, NativePlanningConnection connection) {
    using Captures = std::tuple<c::QualifiedNative<NativePlanningConnection>>;
    const Captures captures{c::qualify_native(std::move(connection))};
    return c::CastSupport::CastFactory::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, c::Expression::Ptr child, duckdb::LogicalType target) {
        const auto connection = std::get<0>(stored).get().get();
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).bind_cast(
            c::NodeFactory<c::Cast>::make(access, std::move(child), std::move(target)));
    });
}
c::DefaultLiteralFactory make_default_literal(c::PlanningOwnerAccess &access) {
    return c::DefaultLiteralFactory::make(access, std::tuple<>{},
        [](c::PlanningOwnerAccess &, const std::tuple<> &, const c::Expression::Ptr &key) {
            return native_null_safe_join_default_literal(key);
        });
}
c::StatisticsOptions complete_statistics_options(c::StatisticsOptions options, bool cbo_enabled,
        c::ConstantEvaluator evaluator, c::DistinctKeyOptions distinct_keys) {
    options.cbo_enabled = cbo_enabled;
    options.constant_evaluator = std::move(evaluator);
    options.distinct_keys = std::move(distinct_keys);
    return options;
}
} // namespace
NativeOptimizerLocalServices make_native_optimizer_local_services(
        c::PlanningOwnerAccess &access, NativePlanningConnection connection) {
    (void)connection.get();
    return {c::NodeFactory<NativeLocalRelationEvaluator>::make(access, connection),
        make_cast_factory(access, connection),
        {make_constant_evaluator(access, connection), make_least_binder(access, connection)},
        make_grouping_type_check(access, connection)};
}
c::StatisticsOptions make_native_read_statistics_options(c::PlanningOwnerAccess &access,
        NativePlanningConnection connection, c::NativeSQLConfLease conf) {
    (void)connection.get();
    const bool cbo_enabled = conf.get()->cbo_enabled();
    c::DistinctKeyOptions distinct_keys;
    distinct_keys.default_literal = make_default_literal(access);
    return complete_statistics_options({}, cbo_enabled, make_constant_evaluator(access, std::move(connection)),
        std::move(distinct_keys));
}
c::OptimizerSettings make_native_read_optimizer_settings(c::PlanningOwnerAccess &access,
        NativePlanningConnection connection_lease, c::PlanningBorrow<const c::CatalogManager> manager,
        c::PlanningBorrow<const c::HintErrorHandler> hints, c::NativeSQLConfLease conf_lease,
        c::LeftSemiAntiPushDownOptions semi_anti_push_down, NativeReadCacheLeaf cache_leaf) {
    (void)connection_lease.get();
    const auto query_conf = conf_lease.get();
    if (!manager || !hints)
        throw std::invalid_argument("native read optimizer requires connection, catalog, hints and SQLConf");
    using Captures = std::tuple<c::QualifiedNative<NativePlanningConnection>>;
    const Captures captures{c::qualify_native(connection_lease)};
    const auto case_sensitive = query_conf->case_sensitive_analysis();
    const auto ansi = query_conf->ansi_enabled();
    const auto in_set_threshold = query_conf->optimizer_in_set_conversion_threshold();
    const auto legacy_empty_in = query_conf->legacy_null_in_empty_behavior();
    const auto cbo_enabled = query_conf->cbo_enabled();
    const auto join_reorder_enabled = query_conf->join_reorder_enabled();
    const auto dp_threshold = query_conf->join_reorder_dp_threshold();
    const auto card_weight = query_conf->join_reorder_card_weight();
    const auto dp_star_filter = query_conf->join_reorder_dp_star_filter();
    const auto fact_ratio = query_conf->star_schema_ft_ratio();
    c::OptimizerSettings result;
    result.rule_executor = c::planning_rule_executor_settings_from_sql_conf(access, conf_lease);
    c::OptimizerServices::Arguments native;
    native.partition_expression_options.num_shuffle_partitions = query_conf->num_shuffle_partitions();
    native.constant_evaluator = make_constant_evaluator(access, connection_lease);
    native.bind_least = make_least_binder(access, connection_lease);
    native.associative_arithmetic = decltype(native.associative_arithmetic)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, c::PlanningBorrow<const c::BinaryArithmetic> request) {
            return bind_native_binary_arithmetic(*std::get<0>(stored).get().get(), request);
        });
    native.unwrap_comparison = decltype(native.unwrap_comparison)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, c::PlanningBorrow<const c::BinaryComparison> request) {
            return CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).bind_comparison(request);
        });
    native.unwrap_in = decltype(native.unwrap_in)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, c::PlanningBorrow<const c::In> request) {
            return CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).bind_in(request);
        });
    native.unwrap_in_set = decltype(native.unwrap_in_set)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, c::PlanningBorrow<const c::InSet> request) {
            return CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).bind_in_set(request);
        });
    native.unwrap_numeric_literal = decltype(native.unwrap_numeric_literal)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, c::PlanningBorrow<const c::Cast> conversion,
                c::PlanningBorrow<const c::Literal> literal) {
            return CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).unwrap_numeric_literal(conversion, literal);
        });
    native.unwrap_numeric_qualification = decltype(native.unwrap_numeric_qualification)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, c::PlanningBorrow<const c::Cast> conversion) {
            return CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).can_unwrap_numeric_cast(conversion);
        });
    native.unwrap_temporal_literal = decltype(native.unwrap_temporal_literal)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, c::PlanningBorrow<const c::Cast> conversion,
                c::PlanningBorrow<const c::Literal> literal) {
            return CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).unwrap_temporal_literal(conversion, literal);
        });
    native.empty_aggregate = decltype(native.empty_aggregate)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, const c::AggregateFunction &function) {
        const auto connection = std::get<0>(stored).get().get();
        const auto *native_function = dynamic_cast<const c::NativeAggregateFunction *>(&function);
        if (!native_function)
            throw c::UnsupportedOptimizerPath("native empty aggregate evaluator requires NativeAggregateFunction");
        return evaluate_native_aggregate_empty_result(*connection, *native_function);
    });
    result.grouping_type_check = make_grouping_type_check(access, connection_lease);
    native.cast = make_cast_factory(access, connection_lease);
    native.simplify_casts.is_safe_numeric_widening = decltype(native.simplify_casts.is_safe_numeric_widening)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const duckdb::LogicalType &source,
                const duckdb::LogicalType &target) {
            return CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).is_safe_numeric_widening(source, target);
        });
    native.simplify_casts.bind_cast = decltype(native.simplify_casts.bind_cast)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::Cast> &request) {
            return CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).bind_cast(request);
        });
    // Classification reads the owned definition; only binding needs a Connection.
    native.null_propagation.is_count = decltype(native.null_propagation.is_count)::make(access, std::tuple<>{},
        [](c::PlanningOwnerAccess &, const std::tuple<> &, const c::AggregateFunction &function) {
            return native_count_role(function) == NativeCountRole::Arguments;
        });
    native.null_propagation.count = decltype(native.null_propagation.count)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, c::Expression::Ptr input)
                -> c::PlanningBorrow<const c::AggregateFunction> {
            return bind_native_count(*std::get<0>(stored).get().get(), std::move(input));
        });
    native.null_propagation_options.ansi_enabled = ansi;
    native.eliminate_offsets.evaluate = native.constant_evaluator;
    native.eliminate_offsets.arithmetic_mode = ansi ? c::EvalMode::Ansi : c::EvalMode::Legacy;
    native.eliminate_offsets.bind_add = decltype(native.eliminate_offsets.bind_add)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, const c::PlanningBorrow<const c::Add> &expression) {
        const auto connection = std::get<0>(stored).get().get();
        return access.cast<const c::Add>(bind_native_binary_arithmetic(*connection, expression));
    });
    native.limit_push_down.bind_add = native.eliminate_offsets.bind_add;
    native.limit_push_down.arithmetic_mode = native.eliminate_offsets.arithmetic_mode;
    native.limit_push_down.projection = native.alias_projection;
    native.decimal_aggregates = c::NodeFactory<NativeDecimalAggregateBackend>::make(access, connection_lease);
    native.format_expressions = c::NodeFactory<NativeFormatOptimizerBackend>::make(access, connection_lease);
    native.collapse_project.constant_evaluator = native.constant_evaluator;
    native.collapse_project.equality = decltype(native.collapse_project.equality)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, const c::Expression::Ptr &left, const c::Expression::Ptr &right) {
        const auto connection = std::get<0>(stored).get().get();
        return access.cast<const c::EqualTo>(
            CatalystExpressionCompiler(*connection, c::AttributeSeq({})).bind_equality(c::NodeFactory<c::EqualTo>::make(access, left, right)));
    });
    native.distinct_aggregates.equality = native.collapse_project.equality;
    native.distinct_aggregates.max = decltype(native.distinct_aggregates.max)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::Expression::Ptr &child)
                -> c::PlanningBorrow<const c::AggregateFunction> {
            return bind_native_max(*std::get<0>(stored).get().get(), child);
        });
    native.distinct_aggregates.first = decltype(native.distinct_aggregates.first)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::Expression::Ptr &child, bool ignore_nulls)
                -> c::PlanningBorrow<const c::AggregateFunction> {
            return bind_native_first(*std::get<0>(stored).get().get(), child, ignore_nulls);
        });
    native.collapse_project.null_safe_equality = decltype(native.collapse_project.null_safe_equality)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, const c::Expression::Ptr &left, const c::Expression::Ptr &right) {
        const auto connection = std::get<0>(stored).get().get();
        return access.cast<const c::EqualNullSafe>(
            CatalystExpressionCompiler(*connection, c::AttributeSeq({})).bind_equality(c::NodeFactory<c::EqualNullSafe>::make(access, left, right)));
    });
    native.collapse_project.map_keys = decltype(native.collapse_project.map_keys)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, const c::CreateMap &map, const c::Expression::Ptr &key) {
        const auto connection = std::get<0>(stored).get().get();
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).map_lookup_rewrite_keys_safe(map, key);
    });
    native.case_conversion = decltype(native.case_conversion)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::CaseConversionExpression &outer,
                const c::CaseConversionExpression &inner) {
            if (!can_collapse_native_case_conversion(outer, inner)) return false;
            const auto connection = std::get<0>(stored).get().get();
            // A removable inner node must not hide an obsolete native definition.
            (void)restore_native_case_conversion(*connection, outer);
            (void)restore_native_case_conversion(*connection, inner);
            return true;
        });
    native.combine_concats.can_flatten = decltype(native.combine_concats.can_flatten)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::Concat &outer, const c::Concat &inner) {
            if (!can_flatten_native_concat(outer, inner)) return false;
            const auto connection = std::get<0>(stored).get().get();
            (void)restore_native_concat(*connection, outer);
            (void)restore_native_concat(*connection, inner);
            return true;
        });
    native.combine_concats.can_distribute_cast = decltype(native.combine_concats.can_distribute_cast)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::Concat &outer, const c::Cast &cast,
                const c::Concat &inner) {
            const auto connection = std::get<0>(stored).get().get();
            if (!can_distribute_native_concat_cast(*connection, outer, cast, inner)) return false;
            (void)restore_native_concat(*connection, outer);
            (void)restore_native_concat(*connection, inner);
            return true;
        });
    native.combine_concats.bind_concat = decltype(native.combine_concats.bind_concat)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::Concat &original,
                c::Expression::Children children) {
            return bind_native_concat(*std::get<0>(stored).get().get(), std::move(children), original.function()->kind());
        });
    native.like_simplification.validate_source = decltype(native.like_simplification.validate_source)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, const c::Expression::Ptr &expression) {
            const auto connection = std::get<0>(stored).get().get();
            if (const auto like = access.cast<const c::Like>(expression)) {
                (void)restore_native_like(*connection, *like);
                return;
            }
            const auto multi = access.cast<const c::MultiLikeBase>(expression);
            if (!multi) throw std::invalid_argument("LikeSimplification source must be Like or MultiLike");
            (void)restore_native_multi_like(*connection, *multi);
        });
    native.like_simplification.bind_string_predicate = decltype(native.like_simplification.bind_string_predicate)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::StringPredicate> &request) {
            return bind_native_string_predicate(*std::get<0>(stored).get().get(), request);
        });
    native.like_simplification.bind_length = decltype(native.like_simplification.bind_length)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::Length> &request) {
            return bind_native_string_unary(*std::get<0>(stored).get().get(), request);
        });
    native.like_simplification.bind_comparison = decltype(native.like_simplification.bind_comparison)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::BinaryComparison> &request) {
            return CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).bind_comparison(request);
        });
    native.like_simplification.bind_multi = decltype(native.like_simplification.bind_multi)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::MultiLikeBase> &request) {
            return bind_native_multi_like(*std::get<0>(stored).get().get(), request);
        });
    native.in_set_conversion_threshold = in_set_threshold;
    native.optimize_in.equality = native.collapse_project.equality;
    native.optimize_in.in = decltype(native.optimize_in.in)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::In> &request) {
            return CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).bind_in(request);
        });
    native.optimize_in.in_set = decltype(native.optimize_in.in_set)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::InSet> &request) {
            return CatalystExpressionCompiler(*std::get<0>(stored).get().get(), c::AttributeSeq({})).bind_in_set(request);
        });
    native.infer_filters.constraints.null_safe_equality = native.collapse_project.null_safe_equality;
    native.prune_filters.constraints = native.infer_filters.constraints;
    native.prune_filters.conjunction = native.predicate_comparisons;
    native.infer_filters.conjunction = native.predicate_comparisons;
    native.infer_filters.projection = native.alias_projection;
    native.join_condition_equality = native.collapse_project.null_safe_equality;
    native.scalar_subqueries.evaluator = native.constant_evaluator;
    native.eliminate_outer_join.evaluate = native.constant_evaluator;
    native.eliminate_outer_join.constraints = native.infer_filters.constraints;
    native.local_relations = c::NodeFactory<NativeLocalRelationEvaluator>::make(access, connection_lease);
    // Native LocalTable now retains zero-field row multiplicity through its
    // private witness scan and the existing collection input pipeline.
    native.materialize_nonempty_zero_column_relations = true;
    native.set_operations = c::NodeFactory<NativeSetOperationBackend>::make(access, connection_lease);
    native.normalize_floating_numbers.default_literal = make_default_literal(access);
    native.distinct_keys.default_literal = native.normalize_floating_numbers.default_literal;
    native.eliminate_outer_join.distinct_keys = native.distinct_keys;
    native.normalize_floating_numbers.bind_normalize = decltype(native.normalize_floating_numbers.bind_normalize)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::NormalizeNaNAndZero> &expression) {
            return bind_native_normalize_nan_and_zero(*std::get<0>(stored).get().get(),expression);
        });
    native.normalize_floating_numbers.bind_comparison = decltype(native.normalize_floating_numbers.bind_comparison)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::BinaryComparison> &expression) {
            return CatalystExpressionCompiler(*std::get<0>(stored).get().get(),c::AttributeSeq({})).bind_equality(expression);
        });
    native.window_functions = make_native_window_functions_backend(access, connection_lease);
    native.window_group_limit.backend = native.window_functions;
    native.update_fields_binder = decltype(native.update_fields_binder)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, const c::PlanningBorrow<const c::UpdateFields> &expression) {
        const auto connection = std::get<0>(stored).get().get();
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).bind_update_fields(expression);
    });
    native.finish_analysis.hint_errors = std::move(hints);
    native.finish_analysis.map_sort = c::NodeFactory<NativeMapSortBackend>::make(access, connection_lease);
    native.finish_analysis.current_time = c::NodeFactory<NativeCurrentTimeProvider>::make(access, connection_lease);
    native.finish_analysis.special_datetime = c::NodeFactory<NativeSpecialDatetimeConverter>::make(access, connection_lease);
    native.finish_analysis.as_of_join = c::NodeFactory<NativeAsOfJoinBackend>::make(access, connection_lease);
    native.finish_analysis.inline_tables = c::NodeFactory<NativeInlineTableEvaluator>::make(access, connection_lease);
    native.finish_analysis.collation_join = c::NodeFactory<NativeCollationJoinBackend>::make(access, connection_lease);
    result.subquery_collapse_project = native.collapse_project;
    // Subquery rules use the same query-owned native bindings as ordinary
    // expressions. Domain equality must retain NULL-safe equality and the
    // exact operands; an unbound Catalyst comparison is not executable proof.
    native.decorrelation.domain.bind_comparison = decltype(native.decorrelation.domain.bind_comparison)::make(access, captures,
        [](c::PlanningOwnerAccess &owner, const Captures &stored, c::PlanningBorrow<const c::BinaryComparison> request) {
            auto &connection=*std::get<0>(stored).get().get();
            CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
            // Native ROW_NUMBER is int8; Spark's Limit/Offset descriptions are
            // int4. This is the integral widening allowed by the rule service.
            if(request->left()->data_type()==duckdb::LogicalType::BIGINT &&
                    request->right()->data_type()==duckdb::LogicalType::INTEGER) {
                auto right=compiler.bind_cast(c::NodeFactory<c::Cast>::make(owner,
                    request->right(),duckdb::LogicalType::BIGINT));
                request=c::CurrentAccess::get().cast<const c::BinaryComparison>(request->with_new_children({request->left(),right}));
            }
            return compiler.bind_comparison(request);
        });
    const auto subquery_flag=[&](const char *key,bool fallback) {
        return internal::config::ConfigHelpers::to_boolean(
            query_conf->get_conf_string(key,std::string(fallback?"true":"false")).value(),key);
    };
    native.decorrelation.domain.decorrelate_set_ops_enabled=subquery_flag("spark.sql.optimizer.decorrelateSetOps.enabled",true);
    native.decorrelation.decorrelate_join_predicate_enabled=subquery_flag("spark.sql.optimizer.decorrelateJoinPredicate.enabled",true);
    native.decorrelation.decorrelate_union_or_set_op_under_limit_enabled=subquery_flag("spark.sql.optimizer.decorrelateUnionOrSetOpUnderLimit.enabled",true);
    native.pullup_correlated_predicates.decorrelate_inner_query_enabled=subquery_flag("spark.sql.optimizer.decorrelateInnerQuery.enabled",true);
    native.pullup_correlated_predicates.legacy_scalar_subquery_count_bug_handling=subquery_flag("spark.sql.legacy.scalarSubqueryCountBugBehavior",false);
    native.pullup_correlated_predicates.scalar_subquery_use_single_join=subquery_flag("spark.sql.optimizer.scalarSubqueryUseSingleJoin",true);
    native.pullup_correlated_predicates.legacy_exists_in_incorrect_count_handling=subquery_flag("spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled",false);
    native.pullup_correlated_predicates.decorrelate_predicate_subqueries_in_join_condition=subquery_flag("spark.sql.optimizer.decorrelatePredicateSubqueriesInJoinPredicate.enabled",true);
    result.prevent_constant_folding_for_count_bug=subquery_flag("spark.sql.optimizer.decorrelateSubqueryPreventConstantHoldingForCountBug.enabled",true);
    native.optimize_one_row_relation_subquery=subquery_flag("spark.sql.optimizer.optimizeOneRowRelationSubquery",true);
    native.always_inline_one_row_relation_subquery=subquery_flag("spark.sql.optimizer.optimizeOneRowRelationSubquery.alwaysInline",true);
    native.pull_out_nested_data_outer_ref_expressions_enabled=subquery_flag("spark.sql.optimizer.pullOutNestedDataOuterRefExpressions.enabled",true);
    native.predicate_subqueries.legacy_exists_in_incorrect_count_handling=native.pullup_correlated_predicates.legacy_exists_in_incorrect_count_handling;
    native.predicate_subqueries.decorrelate_predicate_subqueries_in_join_condition=native.pullup_correlated_predicates.decorrelate_predicate_subqueries_in_join_condition;
    native.predicate_subqueries.optimize_uncorrelated_in_subqueries_in_join_condition=subquery_flag("spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled",true);
    native.predicate_subqueries.wrap_exists_in_aggregate_function=subquery_flag("spark.sql.optimizer.wrapExistsInAggregateFunction",true);
    native.scalar_subqueries.legacy_duplicate_between_input=subquery_flag("spark.sql.legacy.duplicateBetweenInput",false);
    native.scalar_subqueries.legacy_incorrect_count_handling=subquery_flag("spark.sql.optimizer.decorrelateSubqueryLegacyIncorrectCountHandling.enabled",false);
    native.predicate_subqueries.domain = native.decorrelation.domain;
    native.scalar_subqueries.domain = native.decorrelation.domain;
    native.predicate_subqueries.first = decltype(native.predicate_subqueries.first)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, c::Expression::Ptr child)
                -> c::PlanningBorrow<const c::AggregateFunction> {
            return bind_native_first(*std::get<0>(stored).get().get(), std::move(child), false);
        });
    native.decorrelation.eval_aggregate_on_zero_tuples = decltype(native.decorrelation.eval_aggregate_on_zero_tuples)::make(access,
        std::tuple<c::ConstantEvaluator>{native.constant_evaluator},
        [](c::PlanningOwnerAccess &, const std::tuple<c::ConstantEvaluator> &stored, const c::Aggregate &aggregate) {
            return c::RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(aggregate, std::get<0>(stored));
        });
    native.decorrelation.row_number = decltype(native.decorrelation.row_number)::make(access, captures,
        [](c::PlanningOwnerAccess &owner, const Captures &stored, c::Expression::Children partitions,
                c::SortOrder::Ordering orders) -> c::PlanningBorrow<const c::WindowExpression> {
            auto &connection=*std::get<0>(stored).get().get();
            CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
            // A correlation key is constant inside its partition, so it does
            // not choose a particular row for an otherwise unordered slice.
            if(orders.empty() && !partitions.empty())
                orders.push_back(c::NodeFactory<c::SortOrder>::make(owner,partitions.front(),
                    c::SortDirection::ascending(),c::NullOrdering::nulls_first()));
            for(auto &order:orders)order=compiler.bind_order(order);
            auto function=bind_native_ranking_window(connection,c::NodeFactory<c::RowNumber>::make(owner));
            auto frame=c::NodeFactory<c::SpecifiedWindowFrame>::make(owner,c::RowFrame,
                c::NodeFactory<c::UnboundedPreceding>::make(owner),c::NodeFactory<c::CurrentRow>::make(owner));
            auto spec=c::NodeFactory<c::WindowSpecDefinition>::make(owner,partitions,orders,frame);
            return c::NodeFactory<c::WindowExpression>::make(owner,function,spec);
        });
    using OffsetCaptures=std::tuple<decltype(native.eliminate_offsets.bind_add),c::EvalMode>;
    native.decorrelation.add_offset_limit = decltype(native.decorrelation.add_offset_limit)::make(access,
        OffsetCaptures{native.eliminate_offsets.bind_add,native.eliminate_offsets.arithmetic_mode},
        [](c::PlanningOwnerAccess &owner, const OffsetCaptures &stored, c::Expression::Ptr offset,
                c::Expression::Ptr limit) -> c::Expression::Ptr {
            return std::get<0>(stored)(c::NodeFactory<c::Add>::make(owner,offset,limit,std::get<1>(stored)));
        });
    // One query snapshot reaches every first reader of the LP stats cache.
    // Install it after native evaluators/projection evidence are complete.
    auto statistics = complete_statistics_options(native.statistics, cbo_enabled,
        native.constant_evaluator, native.distinct_keys);
    native.statistics = statistics;
    semi_anti_push_down.default_literal = native.distinct_keys.default_literal;
    semi_anti_push_down.join_selection.statistics = statistics;
    semi_anti_push_down.conjunction = native.predicate_comparisons;
    native.semi_anti_push_down = std::move(semi_anti_push_down);
    native.join_reorder.star_schema.statistics = statistics;
    native.reorder_join.star_schema.statistics = statistics;
    native.join_reorder.join_reorder_enabled = join_reorder_enabled;
    native.join_reorder.dp_threshold = dp_threshold;
    native.join_reorder.cardinality_weight = card_weight;
    native.join_reorder.dp_star_filter = dp_star_filter;
    native.join_reorder.star_schema.fact_table_ratio = fact_ratio;
    native.reorder_join.star_schema.fact_table_ratio = fact_ratio;
    result.services = c::NodeFactory<c::OptimizerServices>::make(access, std::move(native));
    using ProofCaptures = std::tuple<c::QualifiedNative<NativePlanningConnection>, c::QualifiedNative<c::NativeSQLConfLease>,
        bool, bool, bool, bool, int32_t, double, bool, double, int32_t, bool, NativeReadCacheLeaf>;
    const ProofCaptures proof{c::qualify_native(connection_lease), c::qualify_native(conf_lease), case_sensitive, ansi,
        cbo_enabled, join_reorder_enabled, dp_threshold, card_weight, dp_star_filter, fact_ratio, in_set_threshold, legacy_empty_in,
        std::move(cache_leaf)};
    result.validate_read_plan = decltype(result.validate_read_plan)::make(access, proof,
        [](c::PlanningOwnerAccess &, const ProofCaptures &stored, const c::LogicalPlan::Ptr &plan, c::OptimizerReadPhase phase) {
        const auto connection = std::get<0>(stored).get().get();
        const auto query_conf = std::get<1>(stored).get().get();
        const auto case_sensitive = std::get<2>(stored), ansi = std::get<3>(stored);
        const auto cbo_enabled = std::get<4>(stored), join_reorder_enabled = std::get<5>(stored);
        const auto dp_threshold = std::get<6>(stored);
        const auto card_weight = std::get<7>(stored);
        const auto dp_star_filter = std::get<8>(stored);
        const auto fact_ratio = std::get<9>(stored);
        const auto in_set_threshold = std::get<10>(stored);
        const auto legacy_empty_in = std::get<11>(stored);
        if (sql::internal::SQLConf::get() != query_conf)
            throw c::UnsupportedOptimizerPath("native read optimizer requires its query SQLConf scope");
        if (query_conf->case_sensitive_analysis() != case_sensitive || query_conf->ansi_enabled() != ansi)
            throw c::UnsupportedOptimizerPath("native read optimizer semantic SQLConf changed after assembly");
        if (query_conf->optimizer_in_set_conversion_threshold() != in_set_threshold ||
            query_conf->legacy_null_in_empty_behavior() != legacy_empty_in)
            throw c::UnsupportedOptimizerPath("native read optimizer IN SQLConf changed after assembly");
        if (query_conf->cbo_enabled() != cbo_enabled || query_conf->join_reorder_enabled() != join_reorder_enabled ||
            query_conf->join_reorder_dp_threshold() != dp_threshold ||
            query_conf->join_reorder_card_weight() != card_weight ||
            query_conf->join_reorder_dp_star_filter() != dp_star_filter ||
            !(query_conf->star_schema_ft_ratio() == fact_ratio ||
                (std::isnan(query_conf->star_schema_ft_ratio()) && std::isnan(fact_ratio))))
            throw c::UnsupportedOptimizerPath("native read optimizer CBO SQLConf changed after assembly");
            validate_native_optimizer_read_plan(*connection, plan, phase, std::get<12>(stored));
    });
    return result;
}
} // namespace lemo
