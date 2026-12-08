#include "lemo/configuration/config_helpers.hpp"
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
#include "lemo/native_planning/catalyst_analyzer_settings.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "lemo/catalyst/rules/planning_rules_settings.hpp"
#include "lemo/native_planning/catalyst_analyzer_read.hpp"
#include "lemo/native_planning/catalyst_collation.hpp"
#include "lemo/native_planning/catalyst_current_time.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_inline_table.hpp"
#include "lemo/native_planning/catalyst_type_coercion.hpp"
#include "lemo/duckdb/semantic.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include "lemo/catalyst/analysis/analyzer_resolution_services.hpp"
#include "lemo/catalyst/analysis/function_resolution.hpp"
#include "lemo/catalyst/analysis/stack_type_coercion.hpp"
#include "lemo/catalyst/analysis/relation_resolution.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <duckdb/common/types/timestamp.hpp>
#include <utility>
#include <set>
namespace lemo {
namespace {
namespace c = catalyst;
c::FunctionRegistry::Info describe_duckdb_function(c::PlanningOwnerAccess &access,
        duckdb::Connection &connection, const std::string &name) {
    const auto result = connection.Query(
        "SELECT function_name, coalesce(array_to_string(parameter_types, ', '), ''), "
        "varargs, return_type, description, array_to_string(examples, chr(10)) "
        "FROM system.main.duckdb_functions() WHERE database_name = 'system' AND schema_name = 'main' "
        "AND function_type <> 'pragma' AND lower(function_name) = lower(" + duckdb::Value(name).ToSQLString() + ")");
    if (!result || result->HasError())
        throw c::UnsupportedAnalysisPath(result ? result->GetError() : "DuckDB function catalog unavailable");
    std::string display;
    std::set<std::string> signatures, details;
    while (auto batch = result->Fetch()) {
        for (duckdb::idx_t row = 0; row < batch->size(); ++row) {
            if (display.empty()) display = batch->GetValue(0, row).GetValue<std::string>();
            auto parameters = batch->GetValue(1, row).GetValue<std::string>();
            if (const auto varargs = batch->GetValue(2, row); !varargs.IsNull()) {
                if (!parameters.empty()) parameters += ", ";
                parameters += varargs.GetValue<std::string>() + "...";
            }
            auto signature = display + "(" + parameters + ")";
            if (const auto result_type = batch->GetValue(3, row); !result_type.IsNull())
                signature += " -> " + result_type.GetValue<std::string>();
            signatures.insert(std::move(signature));
            for (const auto column : {4, 5})
                if (const auto value = batch->GetValue(column, row); !value.IsNull())
                    details.insert(value.GetValue<std::string>());
        }
    }
    if (display.empty()) return {};
    const auto join = [](const std::set<std::string> &lines) {
        std::string text;
        for (const auto &line : lines) {
            if (!text.empty()) text += '\n';
            text += line;
        }
        return text;
    };
    return c::NodeFactory<c::ExpressionInfo>::make(access, std::optional<std::string>{},
        std::optional<std::string>{}, display, std::optional<std::string>(join(signatures)), join(details));
}
} // namespace
c::AnalyzerSettings make_native_read_analyzer_settings(
        c::PlanningOwnerAccess &access,
        NativePlanningConnection connection_lease,
        c::PlanningBorrow<const c::CatalogManager> catalog_manager,
        c::PlanningBorrow<const c::HintErrorHandler> hint_error_handler,
        c::NativeSQLConfLease conf_lease,
        c::PlanningClosure<bool(const std::string &, const std::string &)> names,
        c::PlanningBorrow<const c::FunctionRegistry> internal_registry,
        c::RelationResolutionSettings::LookupPersistentView persistent_view_lookup, bool describe_functions) {
    (void)connection_lease.get();
    const auto query_conf = conf_lease.get();
    if (!catalog_manager || !hint_error_handler || !names)
        throw std::invalid_argument("native read Analyzer requires connection, catalog, hints, SQLConf and resolver");
    using Captures = std::tuple<c::QualifiedNative<NativePlanningConnection>>;
    const Captures captures{c::qualify_native(connection_lease)};
    const auto case_sensitive = query_conf->case_sensitive_analysis();
    const auto ansi = query_conf->ansi_enabled();
    if (!names("a", "a") || names("a", "A") == case_sensitive)
        throw std::invalid_argument("native Analyzer resolver disagrees with query SQLConf");
    if (query_conf->analyzer_max_iterations() <= 0)
        throw std::invalid_argument("native Analyzer requires positive maximum iterations");
    c::AnalyzerSettings result;
    // Uses the real host testing observation and original registered entries;
    // a missing runtime fails here, never by installing a fabricated runtime.
    result.rule_executor = c::planning_rule_executor_settings_from_sql_conf(access, conf_lease);
    const auto subquery_flag=[&](const char *key,bool fallback) {
        return internal::config::ConfigHelpers::to_boolean(
            query_conf->get_conf_string(key,std::string(fallback?"true":"false")).value(),key);
    };
    result.subquery_validation.scalar_subquery_use_single_join=subquery_flag("spark.sql.optimizer.scalarSubqueryUseSingleJoin",true);
    result.subquery_validation.decorrelate_inner_query_enabled=subquery_flag("spark.sql.optimizer.decorrelateInnerQuery.enabled",true);
    result.subquery_validation.decorrelate_inner_query_enabled_for_exists_in=!subquery_flag("spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled",false);
    result.subquery_validation.decorrelate_set_ops_enabled=subquery_flag("spark.sql.optimizer.decorrelateSetOps.enabled",true);
    result.subquery_validation.decorrelate_limit_enabled=subquery_flag("spark.sql.optimizer.decorrelateLimit.enabled",true);
    result.subquery_validation.decorrelate_offset_enabled=subquery_flag("spark.sql.optimizer.decorrelateOffset.enabled",true);

    result.hint_error_handler = std::move(hint_error_handler);
    result.internal_function_registry = internal_registry;
    result.resolver_guard.case_sensitive_analysis = case_sensitive;
    result.single_pass_resolver.name_scope.name_comparator = names;
    result.single_pass_resolver.union_ansi_enabled = ansi;
    result.single_pass_resolver.expression_types.ansi_enabled = ansi;
    result.single_pass_resolver.expression_types.zone = decltype(result.single_pass_resolver.expression_types.zone)::make(access, std::tuple<>{},
        [](c::PlanningOwnerAccess &, const std::tuple<> &) { return sql::internal::SQLConf::get()->session_local_time_zone(); });
    result.single_pass_resolver.expression_types.bind_cast = decltype(result.single_pass_resolver.expression_types.bind_cast)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::Cast> &cast, const std::string &zone) {
            const auto connection = std::get<0>(stored).get().get();
            duckdb::Value native_zone;
            connection->context->RunFunctionInTransaction([&] {
                if (!connection->context->TryGetCurrentSetting(duckdb::Identifier("TimeZone"), native_zone))
                    throw c::UnsupportedAnalysisPath("single-pass native session TimeZone is unavailable");
            });
            if (native_zone.IsNull() || native_zone.GetValue<std::string>() != zone)
                throw c::UnsupportedAnalysisPath("single-pass SQLConf and native Cast TimeZone are not qualified together");
            return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).bind_cast(cast);
        });
    result.single_pass_resolver.expression_types.bind_expression = decltype(result.single_pass_resolver.expression_types.bind_expression)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &stored, const c::Expression::Ptr &expression) -> c::Expression::Ptr {
            const auto connection = std::get<0>(stored).get().get();
            if (const auto structure = c::CurrentAccess::get().cast<const c::CreateNamedStruct>(expression))
                return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).bind_named_struct(structure);
            throw c::UnsupportedAnalysisPath("single-pass native expression binding is not qualified: " + expression->node_name());
        });
    result.hints.resolver = names;
    result.hints.parse_multipart_identifier = decltype(result.hints.parse_multipart_identifier)::make(
        access, std::tuple<>{},
        [](c::PlanningOwnerAccess &, const std::tuple<> &, const std::string &name) {
            auto parser = duckdb::Parser::GetBuiltinParser();
            const auto parsed = parser.ParseExpressionList(name);
            if (parsed.size() != 1 || parsed.front()->GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF ||
                !parsed.front()->GetAlias().empty())
                throw c::AnalysisException("INVALID_IDENTIFIER", "42601", {{"identifier", name}},
                    c::Origin{}, "Expected a single multipart identifier");
            const auto &names = parsed.front()->Cast<duckdb::ColumnRefExpression>().ColumnNames();
            std::vector<std::string> parts;
            parts.reserve(names.size());
            for (const auto &part : names) parts.push_back(part.GetIdentifierName());
            return parts;
        });
    result.check_analysis.name_comparator = names;
    result.check_analysis.native_bigint_slice_counts = true;
    result.check_analysis.grouping_type_check = decltype(result.check_analysis.grouping_type_check)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, const duckdb::LogicalType &type) {
        const auto connection = std::get<0>(stored).get().get();
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).check_grouping_type(type);
    });
    result.check_analysis.ordering_type_check = decltype(result.check_analysis.ordering_type_check)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, const duckdb::LogicalType &type) -> c::TypeCheckResult {
        const auto connection = std::get<0>(stored).get().get();
        // Real native type dispatch/collation preparation over zero rows. This
        // proves ordering capability without evaluating a query expression.
        (void)prepare_native_order_key(*connection,duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,0));
        return {};
    });
    result.check_analysis.set_operation_types_compatible = decltype(result.check_analysis.set_operation_types_compatible)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored,
            const duckdb::LogicalType &left, const duckdb::LogicalType &right, c::SetOperationTypeCheck operation) {
        const auto connection = std::get<0>(stored).get().get();
        // The bound set branches already use their common DuckDB type.
        if (operation == c::SetOperationTypeCheck::Other)
            throw c::UnsupportedAnalysisPath("native read set-operation compatibility requires UNION, INTERSECT DISTINCT or EXCEPT DISTINCT");
        if (!left.IsComplete() || !right.IsComplete() || !left.EqualsIncludingCollation(right)) return false;
        const auto common = find_native_set_operation_type(*connection, {left, right}, true);
        return common.EqualsIncludingCollation(left);
    });
    result.check_analysis.constant_evaluator = decltype(result.check_analysis.constant_evaluator)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, const c::Expression::Ptr &expression) {
        const auto connection = std::get<0>(stored).get().get();
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).evaluate_for_folding(expression);
    });
    result.single_pass_resolver.limit_evaluator = result.check_analysis.constant_evaluator;
    const auto inline_tables = c::NodeFactory<NativeInlineTableEvaluator>::make(access, connection_lease);
    result.single_pass_resolver.inline_tables = c::NodeFactory<c::EvaluateUnresolvedInlineTable>::make(access, inline_tables, inline_tables);
    result.update_fields_binder = decltype(result.update_fields_binder)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, const c::PlanningBorrow<const c::UpdateFields> &expression) {
        const auto connection = std::get<0>(stored).get().get();
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).bind_update_fields(expression);
    });
    c::AnalyzerResolutionServices::Arguments services;
    services.columns.name_comparator = names;
    const auto clock = c::NodeFactory<NativeCurrentTimeProvider>::make(access, connection_lease);
    using SnapshotClock = std::tuple<c::PlanningBorrow<const c::ComputeCurrentTime>>;
    services.snapshot_clock = decltype(services.snapshot_clock)::make(access,
        SnapshotClock{c::NodeFactory<c::ComputeCurrentTime>::make(access, clock)},
        [](c::PlanningOwnerAccess &owner, const SnapshotClock &values, c::Expression::Ptr expression) {
            const auto alias = c::NodeFactory<c::Alias>::make(owner, expression, "snapshot_timestamp");
            const auto row = c::NodeFactory<c::OneRowRelation>::make(owner);
            const auto project = c::NodeFactory<c::Project>::make(owner, c::Project::ProjectList{alias}, row);
            const auto resolved = owner.cast<const c::Project>(std::get<0>(values)->apply(project));
            const auto value = owner.cast<const c::Alias>(resolved->project_list()[0]);
            return value->child();
        });
    c::RelationResolutionSettings relation_settings;
    relation_settings.lookup_persistent_view = std::move(persistent_view_lookup);
    relation_settings.session_time_zone.clear();
    using TimestampBindings = std::tuple<decltype(result.single_pass_resolver.expression_types.bind_cast),
        c::ConstantEvaluator>;
    relation_settings.parse_timestamp = c::RelationResolutionSettings::ParseTimestamp::make(access,
        TimestampBindings{result.single_pass_resolver.expression_types.bind_cast, result.check_analysis.constant_evaluator},
        [](c::PlanningOwnerAccess &owner, const TimestampBindings &bindings, const std::string &text,
                const std::string &zone) -> std::optional<int64_t> {
            const auto literal = c::NodeFactory<c::Literal>::make(owner, duckdb::Value(text));
            const auto request = c::NodeFactory<c::Cast>::make(owner, literal, duckdb::LogicalType::TIMESTAMP_TZ, c::CastMode::Try);
            const auto bound = std::get<0>(bindings)(request,
                zone.empty() ? sql::internal::SQLConf::get()->session_local_time_zone() : zone);
            const auto evaluated = std::get<1>(bindings)(bound);
            if (const auto error = evaluated.error()) std::rethrow_exception(error);
            const auto value = evaluated.value();
            if (!value || value->type().id() != duckdb::LogicalTypeId::TIMESTAMP_TZ)
                throw c::UnsupportedAnalysisPath("TimeTravelSpec timestamp option was not evaluated as TIMESTAMP_TZ");
            if (value->IsNull()) return {};
            const auto timestamp = value->GetValue<duckdb::timestamp_tz_t>();
            if (!timestamp.IsFinite()) return {};
            return timestamp.value;
        });
    services.relations = c::NodeFactory<c::RelationResolution>::make(access, catalog_manager, names,
        c::LookupCatalogSettings{}, std::move(relation_settings));
    c::FunctionResolution::DescribeLookup describe;
    if (describe_functions) {
        describe = c::FunctionResolution::DescribeLookup::make(access, captures,
            [](c::PlanningOwnerAccess &owner, const Captures &state, const std::string &name) {
                return describe_duckdb_function(owner, *std::get<0>(state).get().get(), name);
            });
    }
    services.functions = c::NodeFactory<c::FunctionResolution>::make(access, catalog_manager, services.relations,
        internal_registry, c::LookupCatalogSettings{}, std::move(describe));
    services.default_collation = c::NodeFactory<c::ApplyDefaultCollationToStringType>::make(access);
    services.collation_type_casts = c::NodeFactory<c::CollationTypeCasts>::make(access,
        make_native_collation_type_coercion(access, connection_lease));
    services.collation = c::NodeFactory<c::CollationRulesRunner>::make(access, services.default_collation, services.collation_type_casts);
    services.cast = decltype(services.cast)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &stored, c::Expression::Ptr child, duckdb::LogicalType target) {
        const auto connection = std::get<0>(stored).get().get();
        // bind_cast uses a native type-only reference probe. Empty AttributeSeq
        // does not bind/evaluate the child's actual references or hide scope errors;
        // the mandatory read verifier proves those against each logical input.
        return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).bind_cast(
            c::NodeFactory<c::Cast>::make(access, std::move(child), std::move(target)));
    });
    result.single_pass_resolver.union_cast = services.cast;
    auto implicit = native_implicit_type_coercion_bindings(access, connection_lease);
    services.implicit_casts = c::NodeFactory<c::ImplicitTypeCoercion>::make(access, std::move(implicit));
    // The first read domain excludes mixed-type/temporal coercion producers.
    // Both actual source helper variants are available; no coercion is faked.
    auto ordinary = native_string_promotion_type_coercion_bindings(access, connection_lease);
    services.string_promotion = c::NodeFactory<c::StringPromotionTypeCoercion>::make(access, std::move(ordinary));
    auto strict = native_ansi_string_promotion_type_coercion_bindings(access, connection_lease);
    services.ansi_string_promotion = c::NodeFactory<c::AnsiStringPromotionTypeCoercion>::make(access, std::move(strict));
    services.stack = c::NodeFactory<c::StackTypeCoercion>::make(access,
        c::StackTypeCoercion::Binder::make(access, captures,
            [](c::PlanningOwnerAccess &, const Captures &stored, const c::PlanningBorrow<const c::Stack> &stack) {
                const auto connection = std::get<0>(stored).get().get();
                return CatalystExpressionCompiler(*connection, c::AttributeSeq({})).bind_stack(stack);
            }));
    using ProofCaptures = std::tuple<c::QualifiedNative<NativePlanningConnection>, c::QualifiedNative<c::NativeSQLConfLease>, bool, bool>;
    const ProofCaptures proof{c::qualify_native(connection_lease), c::qualify_native(conf_lease), case_sensitive, ansi};
    services.validate_read_plan = decltype(services.validate_read_plan)::make(access, proof,
        [](c::PlanningOwnerAccess &, const ProofCaptures &stored, const c::LogicalPlan::Ptr &plan) {
        const auto connection = std::get<0>(stored).get().get();
        const auto query_conf = std::get<1>(stored).get().get();
        const auto case_sensitive = std::get<2>(stored);
        const auto ansi = std::get<3>(stored);
        if (sql::internal::SQLConf::get() != query_conf)
            throw c::UnsupportedAnalysisPath("native read Analyzer requires its query SQLConf scope");
        if (query_conf->case_sensitive_analysis() != case_sensitive ||
            query_conf->ansi_enabled() != ansi)
            throw c::UnsupportedAnalysisPath("native read Analyzer semantic SQLConf changed after assembly");
        validate_native_analyzer_read_plan(*connection, plan);
    });
    result.resolution_services = c::NodeFactory<c::AnalyzerResolutionServices>::make(access, std::move(services));
    return result;
}
} // namespace lemo
