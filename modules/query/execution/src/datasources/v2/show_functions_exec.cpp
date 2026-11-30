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
    throw std::logic_error("ShowFunctionsExec execution is not implemented (definition-only translation)");
}
std::vector<std::string> ShowFunctionsExec::apply_pattern(const std::vector<std::string> &) const {
    throw std::logic_error("ShowFunctionsExec applyPattern is not implemented (definition-only translation)");
}
} // namespace lemo::execution::datasources::v2
