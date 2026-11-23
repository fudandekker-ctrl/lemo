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
#include "cspark/catalyst/analysis/lookup_functions.hpp"
#include "cspark/catalyst/catalog/function_catalog.hpp"
#include <set>
namespace cspark::catalyst {
LookupFunctions::LookupFunctions(std::shared_ptr<CatalogManager> manager, std::shared_ptr<RelationResolution> relations,
    std::shared_ptr<FunctionResolution> functions, bool sensitive, LookupCatalogSettings settings)
    : Rule("org.apache.spark.sql.catalyst.analysis.Analyzer$LookupFunctions"), LookupCatalog(std::move(settings)),
      catalog_manager_(std::move(manager)), relation_resolution_(std::move(relations)), function_resolution_(std::move(functions)),
      case_sensitive_analysis_(sensitive) {
    if (!catalog_manager_ || !relation_resolution_ || !function_resolution_) throw std::invalid_argument("null LookupFunctions dependency");
}
std::vector<std::string> LookupFunctions::normalize_func_name(const std::vector<std::string> &name) const {
    auto result = name;
    if (!case_sensitive_analysis_) for (auto &part : result) for (auto &c : part) {
        if (static_cast<unsigned char>(c) >= 128) throw UnsupportedAnalysisPath("LookupFunctions Unicode ROOT case mapping");
        if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
    }
    return result;
}
LogicalPlan::Ptr LookupFunctions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null LookupFunctions plan");
    std::set<std::vector<std::string>> external_names;
    return plan->resolve_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::UNRESOLVED_FUNCTION);
    }, unknown_rule_id, [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        const auto function = std::dynamic_pointer_cast<const UnresolvedFunction>(expression);
        if (!function) return {};
        if (function_resolution_->lookup_builtin_or_temp_function(function->name_parts(), function)) return expression;
        const auto located = catalog_and_identifier(relation_resolution_->expand_identifier(function->name_parts()));
        const auto &catalog = located->first; const auto &id = located->second;
        auto full_name = id->name_space(); full_name.insert(full_name.begin(), catalog->name()); full_name.push_back(id->name());
        const auto normalized = normalize_func_name(full_name);
        if (external_names.count(normalized)) return expression;
        if (as_function_catalog(catalog)->function_exists(*id)) { external_names.insert(normalized); return expression; }
        auto catalog_path = catalog_manager_->current_namespace(); catalog_path.insert(catalog_path.begin(), catalog->name());
        std::string path;
        for (size_t i = 0; i < catalog_path.size(); ++i) { if (i) path += '.'; path += catalog_path[i]; }
        throw QueryCompilationErrors::unresolved_routine_error(function->name_parts(), {"system.builtin", "system.session", path}, function->origin());
    });
}
} // namespace cspark::catalyst
