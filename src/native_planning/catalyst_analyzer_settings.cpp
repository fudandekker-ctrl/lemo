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
#include "cspark/native_planning/catalyst_analyzer_settings.hpp"
#include "cspark/native_planning/catalyst_analyzer_read.hpp"
#include "cspark/native_planning/catalyst_collation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_type_coercion.hpp"
#include "cspark/duckdb/semantic.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include "cspark/catalyst/analysis/analyzer_resolution_services.hpp"
#include "cspark/catalyst/analysis/function_resolution.hpp"
#include "cspark/catalyst/analysis/relation_resolution.hpp"
#include <utility>
namespace cspark {
namespace {
namespace c = catalyst;
// Preserve typed callbacks rather than retaining an untyped owner beside them.
// A helper copied out of AnalyzerSettings therefore remains independently safe.
template<class Result, class... Args>
std::function<Result(Args...)> own_connection(const std::shared_ptr<duckdb::Connection> &owner,
        std::function<Result(Args...)> callback) {
    if (!callback) throw std::invalid_argument("native Analyzer helper callback is unavailable");
    return [owner, callback = std::move(callback)](Args... args) -> Result {
        return callback(std::forward<Args>(args)...);
    };
}
} // namespace
c::AnalyzerSettings make_native_read_analyzer_settings(
        std::shared_ptr<duckdb::Connection> connection,
        std::shared_ptr<c::CatalogManager> catalog_manager,
        std::shared_ptr<c::HintErrorHandler> hint_error_handler,
        std::shared_ptr<sql::internal::SQLConf> query_conf,
        c::AttributeSeq::Resolver names,
        std::shared_ptr<const c::FunctionRegistry> internal_registry) {
    if (!connection || !catalog_manager || !hint_error_handler || !query_conf || !names)
        throw std::invalid_argument("native read Analyzer requires connection, catalog, hints, SQLConf and resolver");
    const auto case_sensitive = query_conf->case_sensitive_analysis();
    const auto ansi = query_conf->ansi_enabled();
    if (!names("a", "a") || names("a", "A") == case_sensitive)
        throw std::invalid_argument("native Analyzer resolver disagrees with query SQLConf");
    if (query_conf->analyzer_max_iterations() <= 0)
        throw std::invalid_argument("native Analyzer requires positive maximum iterations");
    c::AnalyzerSettings result;
    // Uses the real host testing observation and original registered entries;
    // a missing runtime fails here, never by installing a fabricated runtime.
    result.rule_executor = c::rule_executor_settings_from_sql_conf(query_conf);
    result.hint_error_handler = std::move(hint_error_handler);
    result.internal_function_registry = internal_registry;
    result.resolver_guard.case_sensitive_analysis = case_sensitive;
    result.single_pass_resolver.name_scope.name_comparator = names;
    result.hints.resolver = names;
    result.check_analysis.name_comparator = names;
    result.check_analysis.grouping_type_check = [connection](const duckdb::LogicalType &type) {
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).check_grouping_type(type);
    };
    result.check_analysis.ordering_type_check = [connection](const duckdb::LogicalType &type) -> c::TypeCheckResult {
        // Real native type dispatch/collation preparation over zero rows. This
        // proves ordering capability without evaluating a query expression.
        (void)prepare_native_order_key(*connection,duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,0));
        return {};
    };
    result.check_analysis.set_operation_types_compatible = [connection](
            const duckdb::LogicalType &left, const duckdb::LogicalType &right, bool is_union) {
        // CheckAnalysis.scala compares Union columns after resolution, without
        // widening them here. The read profile only admits exactly aligned
        // native types; other set operators still require their own proof.
        if (!is_union)
            throw c::UnsupportedAnalysisPath("native read set-operation compatibility requires Union");
        if (!left.IsComplete() || !right.IsComplete() || !left.EqualsIncludingCollation(right)) return false;
        const auto common = find_native_set_operation_type(*connection, {left, right}, true);
        return common.EqualsIncludingCollation(left);
    };
    result.check_analysis.constant_evaluator = [connection](const c::Expression::Ptr &expression) {
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).evaluate_for_folding(expression);
    };
    result.update_fields_binder = [connection](const std::shared_ptr<const c::UpdateFields> &expression) {
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).bind_update_fields(expression);
    };
    auto services = std::make_shared<c::AnalyzerResolutionServices>();
    services->columns.name_comparator = names;
    c::RelationResolutionSettings relation_settings;
    // No time-travel or unresolved relation enters this proven read domain.
    // Do not eagerly query an unavailable timezone qualifier or substitute UTC.
    // Expansion of this domain must supply the real query-conf zone provider.
    relation_settings.session_time_zone.clear();
    services->relations = std::make_shared<c::RelationResolution>(catalog_manager, names,
        c::LookupCatalogSettings{}, std::move(relation_settings));
    services->functions = std::make_shared<c::FunctionResolution>(catalog_manager, services->relations, internal_registry);
    services->default_collation = std::make_shared<c::ApplyDefaultCollationToStringType>();
    services->collation_type_casts = std::make_shared<c::CollationTypeCasts>(
        own_connection(connection, make_native_collation_type_coercion(*connection)));
    services->collation = std::make_shared<c::CollationRulesRunner>(services->default_collation, services->collation_type_casts);
    services->cast = [connection](c::Expression::Ptr child, duckdb::LogicalType target) {
        // bind_cast uses a native type-only reference probe. Empty AttributeSeq
        // does not bind/evaluate the child's actual references or hide scope errors;
        // the mandatory read verifier proves those against each logical input.
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).bind_cast(
            std::make_shared<c::Cast>(std::move(child), std::move(target)));
    };
    auto implicit = native_implicit_type_coercion_bindings(*connection);
    implicit.common = own_connection(connection, std::move(implicit.common));
    implicit.implicit = own_connection(connection, std::move(implicit.implicit));
    implicit.concrete = own_connection(connection, std::move(implicit.concrete));
    implicit.cast = own_connection(connection, std::move(implicit.cast));
    services->implicit_casts = std::make_shared<c::ImplicitTypeCoercion>(std::move(implicit));
    // The first read domain excludes mixed-type/temporal coercion producers.
    // Both actual source helper variants are available; no coercion is faked.
    auto ordinary = native_string_promotion_type_coercion_bindings(*connection);
    ordinary.comparison_type = own_connection(connection, std::move(ordinary.comparison_type));
    ordinary.cast = own_connection(connection, std::move(ordinary.cast));
    services->string_promotion = std::make_shared<c::StringPromotionTypeCoercion>(std::move(ordinary));
    auto strict = native_ansi_string_promotion_type_coercion_bindings(*connection);
    strict.wider_type = own_connection(connection, std::move(strict.wider_type));
    strict.binary_type = own_connection(connection, std::move(strict.binary_type));
    strict.cast = own_connection(connection, std::move(strict.cast));
    services->ansi_string_promotion = std::make_shared<c::AnsiStringPromotionTypeCoercion>(std::move(strict));
    services->validate_read_plan = [connection, query_conf, case_sensitive, ansi](const c::LogicalPlan::Ptr &plan) {
        if (sql::internal::SQLConf::get() != query_conf)
            throw c::UnsupportedAnalysisPath("native read Analyzer requires its query SQLConf scope");
        if (query_conf->case_sensitive_analysis() != case_sensitive ||
            query_conf->ansi_enabled() != ansi)
            throw c::UnsupportedAnalysisPath("native read Analyzer semantic SQLConf changed after assembly");
        validate_native_analyzer_read_plan(*connection, plan);
    };
    result.resolution_services = std::move(services);
    return result;
}
} // namespace cspark
