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
#include "lemo/catalyst/catalog/session_catalog.hpp"
#include "lemo/catalyst/analysis/function_registry.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
namespace lemo::catalyst {
std::vector<FunctionIdentifier> SessionCatalog::list_builtin_functions() const {
    const auto scalars = builtin_registry();
    const auto tables = builtin_table_registry();
    if (!scalars || !tables)
        throw UnsupportedAnalysisPath("SHOW SYSTEM FUNCTIONS requires the builtin function registries");
    auto names = scalars->list_function();
    const auto table_names = tables->list_function();
    names.insert(names.end(), table_names.begin(), table_names.end());
    return names;
}
std::vector<FunctionIdentifier> SessionCatalog::list_temporary_functions() const {
    const auto scalars = function_registry();
    const auto tables = table_function_registry();
    const auto builtins = builtin_registry();
    const auto builtin_tables = builtin_table_registry();
    if (!scalars || !tables || !builtins || !builtin_tables)
        throw UnsupportedAnalysisPath("SHOW USER FUNCTIONS requires the session and builtin function registries");
    std::vector<FunctionIdentifier> names;
    const auto append = [&](const auto &registry) {
        for (const auto &id : registry->list_function()) {
            if (!id.database && !builtins->function_exists(id) && !builtin_tables->function_exists(id))
                names.push_back(id);
        }
    };
    append(scalars);
    append(tables);
    return names;
}
void SessionCatalog::drop_temporary_function(const std::string &name, bool ignore_if_missing) const {
    const auto scalars = function_registry();
    const auto builtins = builtin_registry();
    const auto tables = table_function_registry();
    if (!scalars || !builtins || !tables)
        throw UnsupportedAnalysisPath("DROP TEMPORARY FUNCTION requires the session function registries");

    const FunctionIdentifier identifier(name);
    if (builtins->function_exists(identifier))
        throw AnalysisException("_LEGACY_ERROR_TEMP_1255", "", {{"functionName", name}},
            CurrentOrigin::get(), "cannot drop a built-in function");
    if (!scalars->drop_function(identifier) && !tables->drop_function(identifier) && !ignore_if_missing)
        throw AnalysisException("ROUTINE_NOT_FOUND", "42883", {{"routineName", quote_resolution_name({name})}},
            CurrentOrigin::get(), "temporary function does not exist");
}
std::vector<CatalogTablePartition> SessionCatalog::list_partitions(const TableIdentifier &,
        const std::optional<std::map<std::string, std::string>> &) const {
    throw UnsupportedAnalysisPath("SessionCatalog.listPartitions requires the actual catalog provider");
}
std::vector<CatalogTablePartition> SessionCatalog::list_partitions_by_filter(const TableIdentifier &,
        const Expression::Children &) const {
    throw UnsupportedAnalysisPath("SessionCatalog.listPartitionsByFilter requires the actual catalog provider");
}
namespace {
std::string lower_operator_name(std::string name) {
    for (auto &c : name) {
        if (static_cast<unsigned char>(c) >= 128) throw UnsupportedAnalysisPath("SessionCatalog function Unicode ROOT case mapping");
        if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
    }
    return name;
}
// Source generic helper, shared by scalar and table functions. Its callbacks
// refer to the actual registry authorities, including view-context filtering.
template<class IsBuiltin, class Lookup> auto lookup_temp_func_with_view_context(
    const std::string &name, IsBuiltin is_builtin, Lookup lookup) -> decltype(lookup(FunctionIdentifier(name))) {
    using Result = decltype(lookup(FunctionIdentifier(name)));
    const FunctionIdentifier identifier(name);
    if (is_builtin(identifier)) return lookup(identifier);
    const auto context = AnalysisContext::get();
    const auto &references = context->values().referred_temp_function_names;
    if (!context->values().catalog_and_namespace.empty()) {
        // Raw source spelling, not registry's case-insensitive normalized key.
        return references->count(name) ? lookup(identifier) : Result{};
    }
    auto result = lookup(identifier);
    if (result) references->insert(name);
    return result;
}
template<class Registry, class IsBuiltin> auto resolve_builtin_or_temp_function_internal(
    const std::string &name, const Expression::Children &arguments, IsBuiltin is_builtin,
    const PlanningBorrow<const Registry> &registry) -> decltype(registry->lookup_function(FunctionIdentifier(name), arguments)) {
    using Result = decltype(registry->lookup_function(FunctionIdentifier(name), arguments));
    if (!registry->function_exists(FunctionIdentifier(name))) return Result{};
    return lookup_temp_func_with_view_context(name, is_builtin,
        [&](const FunctionIdentifier &identifier) { return registry->lookup_function(identifier, arguments); });
}
}
std::optional<PlanningBorrow<const TemporaryViewRelation>> SessionCatalog::get_raw_local_or_global_temp_view(
        const std::vector<std::string> &) const {
    throw UnsupportedAnalysisPath("SessionCatalog local/global temporary view lookup");
}
bool SessionCatalog::is_temp_view(const std::vector<std::string> &parts) const {
    return get_raw_local_or_global_temp_view(parts).has_value();
}
Expression::Ptr SessionCatalog::resolve_builtin_or_temp_function(const std::string &name, const Expression::Children &arguments) const {
    if (!function_registry() || !builtin_registry())
        throw UnsupportedAnalysisPath("SessionCatalog builtin/session function registries are not configured");
    return resolve_builtin_or_temp_function_internal(name, arguments,
        [&](const FunctionIdentifier &id) { return builtin_registry()->function_exists(id); },
        function_registry());
}
Expression::Ptr SessionCatalog::resolve_persistent_function(const FunctionIdentifier &, const Expression::Children &) const {
    throw UnsupportedAnalysisPath("SessionCatalog persistent function qualification/loading/registration");
}
Expression::Ptr SessionCatalog::lookup_function(const FunctionIdentifier &name, const Expression::Children &arguments) const {
    if (!name.database) {
        if (auto expression = resolve_builtin_or_temp_function(name.func_name, arguments)) return expression;
    }
    return resolve_persistent_function(name, arguments);
}
PlanningBorrow<const LogicalPlan> SessionCatalog::resolve_persistent_table_function(
        const FunctionIdentifier &, const Expression::Children &) const {
    // Source SessionCatalog uses the same persistent loader as scalar functions.
    // No external-catalog loader is installed here yet; do not fabricate a miss
    // or fall back to an unqualified temporary function.
    throw UnsupportedAnalysisPath("SessionCatalog persistent table function qualification/loading/registration");
}
PlanningBorrow<const LogicalPlan> SessionCatalog::resolve_builtin_or_temp_table_function(
        const std::string &name, const Expression::Children &arguments) const {
    if (!table_function_registry() || !builtin_table_registry())
        throw UnsupportedAnalysisPath("SessionCatalog builtin/session table function registries are not configured");
    return resolve_builtin_or_temp_function_internal(name, arguments,
        [&](const FunctionIdentifier &id) { return builtin_table_registry()->function_exists(id); },
        table_function_registry());
}
PlanningBorrow<const ExpressionInfo> SessionCatalog::lookup_builtin_or_temp_function(const std::string &name) const {
    const auto &operators = FunctionRegistry::builtin_operators();
    const auto found = operators.find(lower_operator_name(name));
    if (found != operators.end()) return found->second;
    if (!function_registry() || !builtin_registry()) throw UnsupportedAnalysisPath("SessionCatalog builtin/session function registries are not configured");
    return lookup_temp_func_with_view_context(name,
        [&](const FunctionIdentifier &id) { return builtin_registry()->function_exists(id); },
        [&](const FunctionIdentifier &id) { return function_registry()->lookup_function(id); });
}
PlanningBorrow<const ExpressionInfo> SessionCatalog::lookup_registered_function_description(const std::string &name) const {
    const auto &operators = FunctionRegistry::builtin_operators();
    const auto found = operators.find(lower_operator_name(name));
    if (found != operators.end()) return found->second;
    if (function_registry() && builtin_registry())
        if (auto info = lookup_builtin_or_temp_function(name)) return info;
    if (table_function_registry() && builtin_table_registry())
        return lookup_builtin_or_temp_table_function(name);
    return {};
}
PlanningBorrow<const ExpressionInfo> SessionCatalog::lookup_builtin_or_temp_table_function(const std::string &name) const {
    if (!table_function_registry() || !builtin_table_registry())
        throw UnsupportedAnalysisPath("SessionCatalog builtin/session table function registries are not configured");
    return lookup_temp_func_with_view_context(name,
        [&](const FunctionIdentifier &id) { return builtin_table_registry()->function_exists(id); },
        [&](const FunctionIdentifier &id) { return table_function_registry()->lookup_function(id); });
}
} // namespace lemo::catalyst
