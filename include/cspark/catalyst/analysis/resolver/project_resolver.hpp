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
#pragma once
#include "cspark/catalyst/analysis/resolver/tree_node_resolver.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
class Resolver;
class ExpressionResolver;
class NameScopeStack;
class ProjectResolver : public execution::PlanningHeapObject,public TreeNodeResolver<Project,LogicalPlan,Resolver> {
    struct GCArgs{std::tuple<cppgc::Member<const NameScopeStack>,cppgc::Member<const ExpressionResolver>,bool> fields;};friend struct NodeFactory<ProjectResolver>;
    static GCArgs prepare(PlanningOwnerAccess &,PlanningBorrow<const NameScopeStack>,PlanningBorrow<const ExpressionResolver>,bool);
public:
    ProjectResolver(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *)const override;
    LogicalPlan::Ptr resolve(PlanningBorrow<const Resolver>,const PlanningBorrow<const Project> &)const override;
private:
    void check_owner(PlanningBorrow<const Resolver>)const;
    LogicalPlan::Ptr build_project_with_resolved_lcas(const LogicalPlan::Ptr &,const std::vector<LogicalPlan::Named> &)const;
    PlanningBorrow<const NameScopeStack> scopes()const;
    PlanningBorrow<const ExpressionResolver> expression_resolver()const;
    bool is_lca_enabled()const{return fields_.get<2>();}
    PlanningFields<cppgc::Member<const NameScopeStack>,cppgc::Member<const ExpressionResolver>,bool> fields_;
};
} // namespace cspark::catalyst
