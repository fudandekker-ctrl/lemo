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
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include "cspark/catalyst/analysis/resolver/tree_node_resolver.hpp"
#include "cspark/catalyst/analysis/resolver/resolves_expression_children.hpp"
namespace cspark::catalyst {
class ExpressionResolver;
class NameScopeStack;
class ExpressionIdAssigner;
class AliasResolver : public execution::PlanningHeapObject,public TreeNodeResolver<UnresolvedAlias,Expression,ExpressionResolver>,public ResolvesExpressionChildren {
    struct GCArgs{std::tuple<cppgc::Member<const NameScopeStack>,cppgc::Member<const ExpressionIdAssigner>> fields;};friend struct NodeFactory<AliasResolver>;
    static GCArgs prepare(PlanningOwnerAccess &,PlanningBorrow<const NameScopeStack>,PlanningBorrow<const ExpressionIdAssigner>);
public:
    AliasResolver(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *)const override;
    Expression::Ptr resolve(PlanningBorrow<const ExpressionResolver>,const PlanningBorrow<const UnresolvedAlias> &)const override;
    PlanningBorrow<const Alias> handle_resolved_alias(PlanningBorrow<const ExpressionResolver>,const PlanningBorrow<const Alias> &)const;
private:
    void check_owner(PlanningBorrow<const ExpressionResolver>)const;
    PlanningBorrow<const NameScopeStack> scopes()const;
    PlanningFields<cppgc::Member<const NameScopeStack>,cppgc::Member<const ExpressionIdAssigner>> fields_;
};
} // namespace cspark::catalyst
