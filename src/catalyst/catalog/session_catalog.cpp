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
#include "cspark/catalyst/catalog/session_catalog.hpp"
#include "cspark/catalyst/analysis/function_registry.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
namespace cspark::catalyst {
namespace {
std::string lower_operator_name(std::string name) {
    for (auto &c : name) {
        if (static_cast<unsigned char>(c) >= 128) throw UnsupportedAnalysisPath("SessionCatalog function Unicode ROOT case mapping");
        if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
    }
    return name;
}
// Source generic helper, shared with table-function metadata when that registry
// is ported. Its callbacks refer to the actual registry authorities.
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
}
std::optional<std::shared_ptr<const TemporaryViewRelation>> SessionCatalog::get_raw_local_or_global_temp_view(
        const std::vector<std::string> &) const {
    throw UnsupportedAnalysisPath("SessionCatalog local/global temporary view lookup");
}
bool SessionCatalog::is_temp_view(const std::vector<std::string> &parts) const {
    return get_raw_local_or_global_temp_view(parts).has_value();
}
Expression::Ptr SessionCatalog::resolve_builtin_or_temp_function(const std::string &name, const Expression::Children &arguments) const {
    if (!function_registry || !builtin_registry_)
        throw UnsupportedAnalysisPath("SessionCatalog builtin/session function registries are not configured");
    std::lock_guard<std::recursive_mutex> lock(function_mutex_);
    if (!function_registry->function_exists(FunctionIdentifier(name))) return {};
    return lookup_temp_func_with_view_context(name,
        [&](const FunctionIdentifier &id) { return builtin_registry_->function_exists(id); },
        [&](const FunctionIdentifier &id) { return function_registry->lookup_function(id, arguments); });
}
Expression::Ptr SessionCatalog::resolve_persistent_function(const FunctionIdentifier &, const Expression::Children &) const {
    throw UnsupportedAnalysisPath("SessionCatalog persistent function qualification/loading/registration");
}
std::shared_ptr<const LogicalPlan> SessionCatalog::resolve_builtin_or_temp_table_function(
        const std::string &, const Expression::Children &) const {
    throw UnsupportedAnalysisPath("SessionCatalog TableFunctionRegistry expression resolution");
}
std::shared_ptr<const ExpressionInfo> SessionCatalog::lookup_builtin_or_temp_function(const std::string &name) const {
    const auto &operators = FunctionRegistry::builtin_operators();
    const auto found = operators.find(lower_operator_name(name));
    if (found != operators.end()) return found->second;
    if (!function_registry || !builtin_registry_) throw UnsupportedAnalysisPath("SessionCatalog builtin/session function registries are not configured");
    std::lock_guard<std::recursive_mutex> lock(function_mutex_);
    return lookup_temp_func_with_view_context(name,
        [&](const FunctionIdentifier &id) { return builtin_registry_->function_exists(id); },
        [&](const FunctionIdentifier &id) { return function_registry->lookup_function(id); });
}
std::shared_ptr<const ExpressionInfo> SessionCatalog::lookup_builtin_or_temp_table_function(const std::string &) const {
    throw UnsupportedAnalysisPath("SessionCatalog TableFunctionRegistry metadata lookup");
}
} // namespace cspark::catalyst
