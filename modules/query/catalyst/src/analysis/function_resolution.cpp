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
#include "lemo/catalyst/analysis/function_resolution.hpp"
#include "lemo/catalyst/expressions/lambda_function.hpp"
#include "lemo/catalyst/expressions/aggregate/supports_ordering_within_group.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/expressions/window_functions.hpp"
#include "lemo/catalyst/catalog/function_catalog.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
namespace lemo::catalyst {
FunctionResolution::GCArgs FunctionResolution::prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> manager,PlanningBorrow<const RelationResolution> relations,PlanningBorrow<const FunctionRegistry> internal,LookupCatalogSettings settings, DescribeLookup describe) {
    auto lookup=prepare_lookup_base(access,std::move(settings));
    const auto session=manager?manager->v1_session_catalog():PlanningBorrow<const SessionCatalog>{};
    if (!manager || !relations || !session) throw std::invalid_argument("null FunctionResolution catalog dependency");
    return {std::move(lookup),{access.member(manager),access.member(relations),access.member(session),access.member(internal),
        FieldCodec<DescribeLookup>::store(access, describe)}};
}
FunctionRegistry::Info FunctionResolution::describe_builtin_or_temp(const std::string &name) const {
    const auto session = v1_session_catalog();
    if (auto info = session->lookup_registered_function_description(name)) return info;
    const auto lookup = describe_lookup();
    return lookup ? lookup(name) : FunctionRegistry::Info{};
}
bool FunctionResolution::has_current_function_catalog() const {
    auto access = CurrentAccess::get();
    try {
        return bool(access.cast<const FunctionCatalog>(catalog_manager()->current_catalog()));
    } catch (const UnsupportedMetadataOperation &) {
        // A bound read catalog can provide built-in descriptions without
        // installing a current catalog for persistent function lookup.
        return false;
    }
}
bool FunctionResolution::has_lambda_and_resolved_arguments(const Expression::Children &expressions) {
    bool lambda = false;
    for (const auto &expression : expressions) {
        if (!expression) throw std::invalid_argument("null function argument");
        if (CurrentAccess::get().cast<const LambdaFunction>(expression)) lambda = true;
        else if (!expression->resolved()) return false;
    }
    return lambda;
}
FunctionRegistry::Info FunctionResolution::lookup_builtin_or_temp_function(const std::vector<std::string> &name,
    PlanningBorrow<const UnresolvedFunction> unresolved) const {
    if (name.size() != 1) return {};
    if (unresolved && unresolved->is_internal()) {
        if (!internal_registry()) throw UnsupportedAnalysisPath("FunctionResolution internal registry is not configured");
        return internal_registry()->lookup_function(FunctionIdentifier(name.front()));
    }
    return v1_session_catalog()->lookup_builtin_or_temp_function(name.front());
}
FunctionRegistry::Info FunctionResolution::lookup_builtin_or_temp_table_function(const std::vector<std::string> &name) const {
    return name.size() == 1 ? v1_session_catalog()->lookup_builtin_or_temp_table_function(name.front()) : FunctionRegistry::Info{};
}
namespace {
[[noreturn]] void function_error(const std::string &condition, std::map<std::string,std::string> parameters) {
    const auto state = condition.find("INVALID_AGGREGATE_FILTER.") == 0 ? "42903" :
        condition.find("INVALID_WITHIN_GROUP_EXPRESSION.") == 0 ? "42K0K" : "42000";
    throw AnalysisException(condition, state, std::move(parameters), CurrentOrigin::get(), condition);
}
void unsupported_clause(const Expression &function, const std::string &syntax) {
    function_error("INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX",
        {{"prettyName",FunctionIdentifier(function.pretty_name()).quoted_string()},{"syntax",syntax}});
}
void check_unsupported_aggregate_clause(const Expression &function, const UnresolvedFunction &u) {
    if (u.is_distinct()) unsupported_clause(function,"DISTINCT");
    if (u.filter()) unsupported_clause(function,"FILTER CLAUSE");
    if (u.ignore_nulls()) unsupported_clause(function,"IGNORE NULLS");
}
std::string sql_expression(const Expression &expression) { return "\"" + expression.sql() + "\""; }
}
Expression::Ptr FunctionResolution::resolve_function(const PlanningBorrow<const UnresolvedFunction> &u) const {
    if (!u) throw std::invalid_argument("null function resolution input");
    return CurrentOrigin::with_origin(u->origin(), [&]() -> Expression::Ptr {
        if (auto expression = resolve_builtin_or_temp_function(u->name_parts(),u->arguments().to_vector(),u)) return expression;
        const auto expanded = relation_resolution()->expand_identifier(u->name_parts());
        const auto location = catalog_and_identifier(expanded);
        if (!location) throw std::logic_error("function identifier did not resolve to a catalog");
        const auto &[catalog,identifier] = *location;
        if (catalog_name_equals_ignore_case(catalog->name(),CatalogManager::SESSION_CATALOG_NAME)) return resolve_v1_function(*identifier,u->arguments().to_vector(),*u);
        return resolve_v2_function(catalog,*identifier,u->arguments().to_vector(),*u);
    });
}
Expression::Ptr FunctionResolution::resolve_builtin_or_temp_function(const std::vector<std::string> &name,
        const Expression::Children &arguments, const PlanningBorrow<const UnresolvedFunction> &u) const {
    if (!u) throw std::invalid_argument("missing unresolved function syntax");
    Expression::Ptr expression;
    if (name.size() == 1 && u->is_internal()) {
        if (!internal_registry()) throw UnsupportedAnalysisPath("FunctionResolution internal registry is not configured");
        expression = internal_registry()->lookup_function(FunctionIdentifier(name.front()),arguments);
    } else if (name.size() == 1) expression = v1_session_catalog()->resolve_builtin_or_temp_function(name.front(),arguments);
    return expression ? validate_function(std::move(expression),arguments.size(),*u) : Expression::Ptr{};
}
LogicalPlan::Ptr FunctionResolution::resolve_builtin_or_temp_table_function(const std::vector<std::string> &name,
        const Expression::Children &arguments) const {
    return name.size() == 1 ? v1_session_catalog()->resolve_builtin_or_temp_table_function(name.front(),arguments) : LogicalPlan::Ptr{};
}
Expression::Ptr FunctionResolution::resolve_v1_function(const Identifier &identifier, const Expression::Children &arguments,
        const UnresolvedFunction &u) const {
    if (identifier.name_space().size()>1) throw UnsupportedAnalysisPath("session function identifier with multipart namespace");
    FunctionIdentifier name(identifier.name(),identifier.name_space().empty() ? std::optional<std::string>{} : identifier.name_space().front());
    return validate_function(v1_session_catalog()->resolve_persistent_function(name,arguments),arguments.size(),u);
}
Expression::Ptr FunctionResolution::resolve_v2_function(const PlanningBorrow<const CatalogPlugin> &catalog, const Identifier &,
        const Expression::Children &, const UnresolvedFunction &) const {
    (void)as_function_catalog(catalog);
    throw UnsupportedAnalysisPath("V2 ScalarFunction/AggregateFunction descriptors and native binding");
}
Expression::Ptr FunctionResolution::validate_function(Expression::Ptr function, size_t num_args, const UnresolvedFunction &u) const {
    if (!function) throw std::logic_error("function builder returned null expression");
    (void)num_args; // String2TrimExpression and its source warning remain unsupported.
    const auto ordering = CurrentAccess::get().cast<const SupportsOrderingWithinGroup>(function);
    if (ordering && !CurrentAccess::get().cast<const AggregateFunction>(function))
        throw std::logic_error("SupportsOrderingWithinGroup requires AggregateFunction");
    const auto name = [&] { return FunctionIdentifier(function->pretty_name()).quoted_string(); };
    if (ordering && !ordering->is_distinct_supported() && u.is_distinct())
        function_error("INVALID_WITHIN_GROUP_EXPRESSION.DISTINCT_UNSUPPORTED",{{"funcName",name()}});
    if (ordering && ordering->is_ordering_mandatory() && !ordering->ordering_filled() && u.ordering_within_group().empty())
        function_error("INVALID_WITHIN_GROUP_EXPRESSION.WITHIN_GROUP_MISSING",{{"funcName",name()}});
    if (ordering && ordering->ordering_filled() && !u.ordering_within_group().empty())
        function_error("INVALID_WITHIN_GROUP_EXPRESSION.WRONG_NUM_ORDERINGS",{{"funcName",name()},{"expectedNum","0"},
            {"actualNum",std::to_string(u.ordering_within_group().size())}});
    if (!ordering && !u.ordering_within_group().empty()) unsupported_clause(*function,"WITHIN GROUP (ORDER BY ...)");
    // Spark handles window-only functions before ordinary aggregate wrapping.
    if (CurrentAccess::get().cast<const AggregateWindowFunction>(function) ||
        CurrentAccess::get().cast<const FrameLessOffsetWindowFunction>(function)) {
        // NthValue/Lead/Lag native builders must supply their specific IGNORE NULLS copying.
        if (u.is_distinct()) unsupported_clause(*function, "DISTINCT");
        if (u.filter()) unsupported_clause(*function, "FILTER clause");
        if (u.ignore_nulls()) unsupported_clause(*function, "IGNORE NULLS");
        return function;
    }
    if (auto aggregate = CurrentAccess::get().cast<const AggregateFunction>(function)) {
        if (ordering && !ordering->ordering_filled() && !u.ordering_within_group().empty()) {
            aggregate = ordering->with_ordering_within_group(u.ordering_within_group().to_vector());
            if (!aggregate) throw std::logic_error("WITHIN GROUP builder returned null aggregate");
        }
        if (u.filter()) {
            const auto &filter = **u.filter();
            const auto parameters = [&] { return std::map<std::string,std::string>{{"filterExpr",sql_expression(filter)}}; };
            if (!filter.deterministic()) function_error("INVALID_AGGREGATE_FILTER.NON_DETERMINISTIC",parameters());
            if (filter.data_type()!=duckdb::LogicalType::BOOLEAN) function_error("INVALID_AGGREGATE_FILTER.NOT_BOOLEAN",parameters());
            const auto nested = filter.find([](const Expression::Ptr &e) { return CurrentAccess::get().cast<const AggregateExpression>(e) != nullptr; });
            if (nested) { auto p=parameters();p.emplace("aggExpr",sql_expression(*nested));function_error("INVALID_AGGREGATE_FILTER.CONTAINS_AGGREGATE",std::move(p)); }
            const auto window = filter.find([](const Expression::Ptr &e) { return CurrentAccess::get().cast<const WindowExpression>(e) != nullptr; });
            if (window) { auto p=parameters();p.emplace("windowExpr",sql_expression(*window));function_error("INVALID_AGGREGATE_FILTER.CONTAINS_WINDOW_FUNCTION",std::move(p)); }
        }
        // First/Last/AnyValue ignore-null descriptors are not in the supported node domain.
        if (u.ignore_nulls()) unsupported_clause(*aggregate,"IGNORE NULLS");
        return aggregate->to_aggregate_expression(u.is_distinct(),u.filter());
    }
    // Window classification interfaces exist; concrete window/offset/PythonUDAF native builders are not yet supported.
    check_unsupported_aggregate_clause(*function,u);
    return function;
}
} // namespace lemo::catalyst
