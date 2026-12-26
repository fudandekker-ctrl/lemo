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
// Apache Spark 4.0.1 ShowFunctionsExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/show_functions_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/catalog/session_catalog.hpp"
#include "lemo/execution/command/command_string_result.hpp"
#include <set>
namespace lemo::execution::datasources::v2 {
ShowFunctionsExec::GCArgs ShowFunctionsExec::prepare(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
        Attributes output, PlanningBorrow<const catalyst::FunctionCatalog> catalog, std::vector<std::string> name_space,
        bool user_scope, bool system_scope, std::optional<std::string> pattern) {
    auto base = prepare_base(access);
    auto prepared_session = prepare_session(access, session);
    if (!catalog || !access.cast<const catalyst::CatalogPlugin>(catalog))
        throw std::invalid_argument("ShowFunctionsExec requires its actual FunctionCatalog plugin");
    StoredOutput stored;
    for (auto attribute : output) {
        if (!attribute) throw std::invalid_argument("null ShowFunctionsExec output attribute");
        stored.push_back(access.member(attribute));
    }
    return {std::move(base), prepared_session, Fields(std::make_tuple(std::move(stored), access.member(catalog),
        std::move(name_space), user_scope, system_scope, std::move(pattern)))};
}
std::string ShowFunctionsExec::arg_string(int32_t) const {
    return catalyst::CurrentAccess::get().cast<const catalyst::CatalogPlugin>(catalog())->name() +
        ", userScope=" + (user_scope() ? "true" : "false") + ", systemScope=" + (system_scope() ? "true" : "false") +
        ", pattern=" + (pattern() ? quote_json(*pattern()) : "None");
}
SparkPlan::JsonFields ShowFunctionsExec::json_fields() const {
    std::string attributes = "[", parts = "[";
    for (auto attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->to_json(); }
    for (const auto &part : name_space()) { if (parts.size() > 1) parts += ','; parts += quote_json(part); }
    return {{"output", attributes + ']'}, {"catalog", quote_json(catalyst::CurrentAccess::get().cast<const catalyst::CatalogPlugin>(catalog())->name())},
        {"namespace", parts + ']'}, {"userScope", user_scope() ? "true" : "false"}, {"systemScope", system_scope() ? "true" : "false"},
        {"pattern", pattern() ? quote_json(*pattern()) : "null"}};
}
SparkPlan::Ptr ShowFunctionsExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("ShowFunctionsExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<ShowFunctionsExec>::make(access, session(), output(), catalog(), name_space(), user_scope(), system_scope(), pattern());
}
SparkPlan::Ptr ShowFunctionsExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto attributes = rewrite.rewrite(output());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<ShowFunctionsExec>::make(access, session(), std::move(attributes), catalog(), name_space(), user_scope(), system_scope(), pattern());
}
bool ShowFunctionsExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const ShowFunctionsExec &>(plan);
    if (!catalyst::CurrentAccess::get().same_identity(catalog(), other.catalog()) || name_space() != other.name_space() ||
        user_scope() != other.user_scope() || system_scope() != other.system_scope() || pattern() != other.pattern()) return false;
    const auto ours = output(), theirs = other.output();
    if (ours.size() != theirs.size()) return false;
    for (size_t i = 0; i < ours.size(); ++i) if (!ours[i]->fast_equals(*theirs[i])) return false;
    return true;
}
size_t ShowFunctionsExec::parameter_hash() const {
    size_t hash = catalyst::CurrentAccess::get().identity_hash(catalog());
    for (const auto &part : name_space()) hash = hash * 31 + std::hash<std::string>{}(part);
    hash = (hash * 31 + size_t(user_scope())) * 31 + size_t(system_scope());
    hash = hash * 31 + size_t(pattern().has_value());
    if (pattern()) hash = hash * 31 + std::hash<std::string>{}(*pattern());
    for (auto attribute : output()) hash = hash * 31 + attribute->hash_code();
    return hash;
}
CollectedPlanResult::Ptr ShowFunctionsExec::run() const {
    if (!user_scope() && !system_scope()) return CollectedPlanResult::empty(output());
    const auto analyzer = session()->analyzer();
    if (!analyzer || !analyzer->catalog_manager() || !analyzer->catalog_manager()->v1_session_catalog())
        throw UnsupportedQueryExecutionPath("SHOW FUNCTIONS requires the session catalog");
    const auto registry = analyzer->catalog_manager()->v1_session_catalog();
    std::set<std::string> names;
    const auto append = [&](const std::vector<catalyst::FunctionIdentifier> &functions, bool operators) {
        std::vector<std::string> unquoted;
        for (const auto &id : functions) unquoted.push_back(id.unquoted_string());
        if (operators) {
            for (const auto &entry : catalyst::FunctionRegistry::builtin_operators()) unquoted.push_back(entry.first);
        }
        for (const auto &name : apply_pattern(std::move(unquoted))) names.insert(name);
    };
    if (system_scope()) append(registry->list_builtin_functions(), true);
    if (user_scope()) {
        append(registry->list_temporary_functions(), false);
        std::vector<std::string> persistent;
        for (const auto &id : catalog()->list_functions(name_space())) {
            if (!id) throw std::logic_error("SHOW FUNCTIONS received a null function identifier");
            persistent.push_back(id->name());
        }
        // Filter short names before qualifying only persistent functions.
        const auto matched = apply_pattern(std::move(persistent));
        if (!matched.empty()) {
            const auto plugin = catalyst::CurrentAccess::get().cast<const catalyst::CatalogPlugin>(catalog());
            std::vector<std::string> parts{plugin->name()};
            parts.insert(parts.end(), name_space().begin(), name_space().end());
            for (const auto &name : matched)
                names.insert(catalyst::Identifier::of(parts, name)->to_string());
        }
    }
    if (names.empty()) return CollectedPlanResult::empty(output());
    const auto runtime = session()->command_string_result_runtime();
    if (!runtime) throw UnsupportedQueryExecutionPath("SHOW FUNCTIONS requires a command string result runtime");
    return runtime->rows(std::vector<std::string>(names.begin(), names.end()));
}
std::vector<std::string> ShowFunctionsExec::apply_pattern(std::vector<std::string> names) const {
    return catalyst::filter_catalog_names(std::move(names), pattern().value_or("*"));
}
} // namespace lemo::execution::datasources::v2
