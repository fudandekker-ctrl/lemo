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
ProjectResolver::GCArgs ProjectResolver::prepare(PlanningOwnerAccess &access,PlanningBorrow<const NameScopeStack> scopes,PlanningBorrow<const ExpressionResolver> expressions,bool lca){
    if(!scopes || !expressions)throw std::invalid_argument("null ProjectResolver dependency");return {{access.member(scopes),access.member(expressions),lca}};
}
void ProjectResolver::Trace(cppgc::Visitor *v)const{PlanningHeapObject::Trace(v);TreeNodeResolver<Project,LogicalPlan,Resolver>::Trace(v);fields_.Trace(v);}
PlanningBorrow<const NameScopeStack> ProjectResolver::scopes()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
PlanningBorrow<const ExpressionResolver> ProjectResolver::expression_resolver()const{auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
void ProjectResolver::check_owner(PlanningBorrow<const Resolver> owner)const{
    auto access=CurrentAccess::get();(void)access.member(owner);
    if(!owner || !access.same_identity(owner->get_name_scopes(),scopes()) || !access.same_identity(owner->get_expression_resolver(),expression_resolver()) || is_lca_enabled()!=owner->settings().name_scope.lateral_column_alias_implicit_enabled)throw std::invalid_argument("ProjectResolver owner mismatch");
}
LogicalPlan::Ptr ProjectResolver::resolve(PlanningBorrow<const Resolver> owner,const PlanningBorrow<const Project> &project) const {
    check_owner(owner);
    auto result = scopes()->with_new_scope([&] {
        auto child = owner->resolve(project->child());
        auto list = expression_resolver()->resolve_project_list(std::vector<LogicalPlan::Named>(project->project_list().begin(),project->project_list().end()), project);
        LogicalPlan::Ptr resolved;
        if (list.has_aggregate_expressions) {
            if (list.has_lateral_column_alias)
                throw ExplicitlyUnsupportedResolverFeature("LateralColumnAlias in Aggregate");
            resolved = [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(planning_access,LogicalPlan::Expressions{}, list.expressions, child); }();
            if (list.has_attributes)
                throw AnalysisException("MISSING_GROUP_BY", "42803", {}, CurrentOrigin::get(), "Missing GROUP BY");
        } else {
            resolved = is_lca_enabled() ? build_project_with_resolved_lcas(child, list.expressions) :
                [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Project>::make(planning_access,list.expressions, child); }();
        }
        return std::make_pair(resolved, list);
    });
    LogicalPlan::Attributes output;
    for (const auto &expression : result.second.expressions) output.push_back(expression->to_attribute());
    scopes()->overwrite_top(std::move(output));
    return result.first;
}
LogicalPlan::Ptr ProjectResolver::build_project_with_resolved_lcas(
    const LogicalPlan::Ptr &resolved_child, const std::vector<LogicalPlan::Named> &original_list) const {
    const auto &levels = scopes()->top()->lca_registry()->get_alias_dependency_levels();
    auto plan = resolved_child;
    std::vector<LogicalPlan::Named> current;
    for (const auto &attribute : scopes()->top()->output()) current.push_back(attribute);
    for (const auto &available : levels) {
        std::vector<LogicalPlan::Named> referenced;
        for (const auto &alias : available) {
            if (scopes()->top()->lca_registry()->is_attribute_laterally_referenced(alias->to_attribute()))
                referenced.push_back(alias);
        }
        if (!referenced.empty()) {
            std::vector<LogicalPlan::Named> next;
            for (const auto &expression : current) next.push_back(expression->to_attribute());
            next.insert(next.end(), referenced.begin(), referenced.end());
            plan = [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Project>::make(planning_access,next, plan); }();
            current = std::move(next);
        }
    }
    auto final_list = original_list;
    for (auto &expression : final_list) {
        if (scopes()->top()->lca_registry()->is_attribute_laterally_referenced(expression->to_attribute()))
            expression = expression->to_attribute();
    }
    return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Project>::make(planning_access,std::move(final_list), plan); }();
}
} // namespace cspark::catalyst
