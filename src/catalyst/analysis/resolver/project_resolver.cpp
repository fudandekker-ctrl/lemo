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
#include "cspark/catalyst/analysis/resolver/project_resolver.hpp"
#include "cspark/catalyst/analysis/resolver/resolver.hpp"
#include "cspark/catalyst/analysis/resolver/expression_resolver.hpp"
#include "cspark/catalyst/analysis/resolver/explicitly_unsupported_resolver_feature.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
namespace cspark::catalyst {
ProjectResolver::ProjectResolver(Resolver &operators, ExpressionResolver &expressions)
    : operator_resolver_(operators), expression_resolver_(expressions),
      is_lca_enabled_(operators.settings().name_scope.lateral_column_alias_implicit_enabled),
      scopes_(operators.get_name_scopes()) {}
LogicalPlan::Ptr ProjectResolver::resolve(const std::shared_ptr<const Project> &project) {
    auto result = scopes_.with_new_scope([&] {
        auto child = operator_resolver_.resolve(project->child());
        auto list = expression_resolver_.resolve_project_list(project->project_list(), project);
        LogicalPlan::Ptr resolved;
        if (list.has_aggregate_expressions) {
            if (list.has_lateral_column_alias)
                throw ExplicitlyUnsupportedResolverFeature("LateralColumnAlias in Aggregate");
            resolved = std::make_shared<Aggregate>(LogicalPlan::Expressions{}, list.expressions, child);
            if (list.has_attributes)
                throw AnalysisException("MISSING_GROUP_BY", "42803", {}, CurrentOrigin::get(), "Missing GROUP BY");
        } else {
            resolved = is_lca_enabled_ ? build_project_with_resolved_lcas(child, list.expressions) :
                std::make_shared<Project>(list.expressions, child);
        }
        return std::make_pair(resolved, list);
    });
    LogicalPlan::Attributes output;
    for (const auto &expression : result.second.expressions) output.push_back(expression->to_attribute());
    scopes_.overwrite_top(std::move(output));
    return result.first;
}
LogicalPlan::Ptr ProjectResolver::build_project_with_resolved_lcas(
    const LogicalPlan::Ptr &resolved_child, const std::vector<LogicalPlan::Named> &original_list) {
    const auto &levels = scopes_.top()->lca_registry().get_alias_dependency_levels();
    auto plan = resolved_child;
    std::vector<LogicalPlan::Named> current;
    for (const auto &attribute : scopes_.top()->output()) current.push_back(attribute);
    for (const auto &available : levels) {
        std::vector<LogicalPlan::Named> referenced;
        for (const auto &alias : available) {
            if (scopes_.top()->lca_registry().is_attribute_laterally_referenced(alias->to_attribute()))
                referenced.push_back(alias);
        }
        if (!referenced.empty()) {
            std::vector<LogicalPlan::Named> next;
            for (const auto &expression : current) next.push_back(expression->to_attribute());
            next.insert(next.end(), referenced.begin(), referenced.end());
            plan = std::make_shared<Project>(next, plan);
            current = std::move(next);
        }
    }
    auto final_list = original_list;
    for (auto &expression : final_list) {
        if (scopes_.top()->lca_registry().is_attribute_laterally_referenced(expression->to_attribute()))
            expression = expression->to_attribute();
    }
    return std::make_shared<Project>(std::move(final_list), plan);
}
} // namespace cspark::catalyst
