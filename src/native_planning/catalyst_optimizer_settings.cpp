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
#include "cspark/native_planning/catalyst_optimizer_settings.hpp"
#include "cspark/native_planning/catalyst_optimizer_read.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_least.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/native_planning/catalyst_set_operations.hpp"
#include "cspark/native_planning/catalyst_map.hpp"
#include "cspark/native_planning/catalyst_current_time.hpp"
#include "cspark/native_planning/catalyst_special_datetime.hpp"
#include "cspark/native_planning/catalyst_as_of_join.hpp"
#include "cspark/native_planning/catalyst_inline_table.hpp"
#include "cspark/native_planning/catalyst_collation.hpp"
#include "cspark/native_planning/catalyst_value_window.hpp"
#include "cspark/catalyst/optimizer/optimizer_services.hpp"
#include "cspark/configuration/config_helpers.hpp"
#include <set>
#include <cmath>
namespace cspark {
namespace c = catalyst;
c::OptimizerSettings make_native_read_optimizer_settings(std::shared_ptr<duckdb::Connection> connection,
        std::shared_ptr<c::CatalogManager> manager, std::shared_ptr<c::HintErrorHandler> hints,
        std::shared_ptr<sql::internal::SQLConf> query_conf) {
    if (!connection || !manager || !hints || !query_conf)
        throw std::invalid_argument("native read optimizer requires connection, catalog, hints and SQLConf");
    const auto case_sensitive = query_conf->case_sensitive_analysis();
    const auto ansi = query_conf->ansi_enabled();
    const auto cbo_enabled = query_conf->cbo_enabled();
    const auto join_reorder_enabled = query_conf->join_reorder_enabled();
    const auto dp_threshold = query_conf->join_reorder_dp_threshold();
    const auto card_weight = query_conf->join_reorder_card_weight();
    const auto dp_star_filter = query_conf->join_reorder_dp_star_filter();
    const auto fact_ratio = query_conf->star_schema_ft_ratio();
    const auto check_exclusions = [query_conf] {
        std::set<std::string> configured;
        if (const auto raw = query_conf->optimizer_excluded_rules()) {
            const auto names = internal::config::ConfigHelpers::string_to_seq(*raw);
            configured.insert(names.begin(), names.end());
        }
        for (const auto *name : {"OptimizeRand", "ReorderAssociativeOperator", "EliminateSerialization",
                "UnwrapCastInBinaryComparison", "OptimizeCsvJsonExprs", "NullPropagation", "PushFoldableIntoBranches"})
            if (!configured.count(std::string("org.apache.spark.sql.catalyst.optimizer.") + name))
                throw c::UnsupportedOptimizerPath(std::string("native read caller must explicitly exclude ") + name);
    };
    check_exclusions();
    c::OptimizerSettings result;
    result.rule_executor = c::rule_executor_settings_from_sql_conf(query_conf);
    auto native = std::make_shared<c::OptimizerServices>();
    native->constant_evaluator = [connection](const c::Expression::Ptr &expression) {
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).evaluate_for_folding(expression);
    };
    native->bind_least = [connection](const std::shared_ptr<const c::Least> &expression) {
        return bind_native_least(*connection, expression);
    };
    native->empty_aggregate = [connection](const c::AggregateFunction &function) {
        const auto *native_function = dynamic_cast<const c::NativeAggregateFunction *>(&function);
        if (!native_function)
            throw c::UnsupportedOptimizerPath("native empty aggregate evaluator requires NativeAggregateFunction");
        return evaluate_native_aggregate_empty_result(*connection, *native_function);
    };
    result.grouping_type_check = [connection](const duckdb::LogicalType &type) {
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).check_grouping_type(type);
    };
    native->cast = [connection](c::Expression::Ptr child, duckdb::LogicalType target) {
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).bind_cast(
            std::make_shared<c::Cast>(std::move(child), std::move(target)));
    };
    native->eliminate_offsets.evaluate = native->constant_evaluator;
    native->eliminate_offsets.arithmetic_mode = ansi ? c::EvalMode::Ansi : c::EvalMode::Legacy;
    native->eliminate_offsets.bind_add = [connection](const std::shared_ptr<const c::Add> &expression) {
        return std::dynamic_pointer_cast<const c::Add>(bind_native_binary_arithmetic(*connection, expression));
    };
    native->limit_push_down.bind_add = native->eliminate_offsets.bind_add;
    native->limit_push_down.arithmetic_mode = native->eliminate_offsets.arithmetic_mode;
    native->limit_push_down.projection = native->alias_projection;
    native->collapse_project.constant_evaluator = native->constant_evaluator;
    native->collapse_project.equality = [connection](const c::Expression::Ptr &left, const c::Expression::Ptr &right) {
        return std::dynamic_pointer_cast<const c::EqualTo>(
            CatalystExpressionCompiler(*connection, c::AttributeSeq({})).bind_equality(std::make_shared<c::EqualTo>(left, right)));
    };
    native->collapse_project.null_safe_equality = [connection](const c::Expression::Ptr &left, const c::Expression::Ptr &right) {
        return std::dynamic_pointer_cast<const c::EqualNullSafe>(
            CatalystExpressionCompiler(*connection, c::AttributeSeq({})).bind_equality(std::make_shared<c::EqualNullSafe>(left, right)));
    };
    native->collapse_project.map_keys = [connection](const c::CreateMap &map, const c::Expression::Ptr &key) {
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).map_lookup_rewrite_keys_safe(map, key);
    };
    native->infer_filters.constraints.null_safe_equality = native->collapse_project.null_safe_equality;
    native->prune_filters.constraints = native->infer_filters.constraints;
    native->prune_filters.conjunction = native->predicate_comparisons;
    native->infer_filters.conjunction = native->predicate_comparisons;
    native->infer_filters.projection = native->alias_projection;
    native->join_condition_equality = native->collapse_project.null_safe_equality;
    native->scalar_subqueries.evaluator = native->constant_evaluator;
    native->eliminate_outer_join.evaluate = native->constant_evaluator;
    native->local_relations = std::make_shared<NativeLocalRelationEvaluator>(connection);
    native->set_operations = std::make_shared<NativeSetOperationBackend>(connection);
    native->window_functions = make_native_window_functions_backend(connection);
    native->update_fields_binder = [connection](const std::shared_ptr<const c::UpdateFields> &expression) {
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).bind_update_fields(expression);
    };
    native->finish_analysis.hint_errors = std::move(hints);
    native->finish_analysis.map_sort = std::make_shared<NativeMapSortBackend>(connection);
    native->finish_analysis.current_time = std::make_shared<NativeCurrentTimeProvider>(connection);
    native->finish_analysis.special_datetime = std::make_shared<NativeSpecialDatetimeConverter>(connection);
    native->finish_analysis.as_of_join = std::make_shared<NativeAsOfJoinBackend>(connection);
    native->finish_analysis.inline_tables = std::make_shared<NativeInlineTableEvaluator>(connection);
    native->finish_analysis.collation_join = std::make_shared<NativeCollationJoinBackend>(connection);
    result.subquery_collapse_project = native->collapse_project;
    // One query snapshot reaches every first reader of the LP stats cache.
    // Install it after native evaluators/projection evidence are complete.
    auto statistics = native->statistics;
    statistics.cbo_enabled = cbo_enabled;
    statistics.constant_evaluator = native->constant_evaluator;
    statistics.distinct_keys = native->distinct_keys;
    native->statistics = statistics;
    native->join_reorder.star_schema.statistics = statistics;
    native->reorder_join.star_schema.statistics = statistics;
    native->join_reorder.join_reorder_enabled = join_reorder_enabled;
    native->join_reorder.dp_threshold = dp_threshold;
    native->join_reorder.cardinality_weight = card_weight;
    native->join_reorder.dp_star_filter = dp_star_filter;
    native->join_reorder.star_schema.fact_table_ratio = fact_ratio;
    native->reorder_join.star_schema.fact_table_ratio = fact_ratio;
    result.services = std::move(native);
    result.validate_read_plan = [connection, query_conf, case_sensitive, ansi, check_exclusions, cbo_enabled, join_reorder_enabled,
            dp_threshold, card_weight, dp_star_filter, fact_ratio](
            const c::LogicalPlan::Ptr &plan, c::OptimizerReadPhase phase) {
        if (sql::internal::SQLConf::get() != query_conf)
            throw c::UnsupportedOptimizerPath("native read optimizer requires its query SQLConf scope");
        if (query_conf->case_sensitive_analysis() != case_sensitive || query_conf->ansi_enabled() != ansi)
            throw c::UnsupportedOptimizerPath("native read optimizer semantic SQLConf changed after assembly");
        if (query_conf->cbo_enabled() != cbo_enabled || query_conf->join_reorder_enabled() != join_reorder_enabled ||
            query_conf->join_reorder_dp_threshold() != dp_threshold ||
            query_conf->join_reorder_card_weight() != card_weight ||
            query_conf->join_reorder_dp_star_filter() != dp_star_filter ||
            !(query_conf->star_schema_ft_ratio() == fact_ratio ||
                (std::isnan(query_conf->star_schema_ft_ratio()) && std::isnan(fact_ratio))))
            throw c::UnsupportedOptimizerPath("native read optimizer CBO SQLConf changed after assembly");
        check_exclusions();
        validate_native_optimizer_read_plan(*connection, plan, phase);
    };
    return result;
}
} // namespace cspark
