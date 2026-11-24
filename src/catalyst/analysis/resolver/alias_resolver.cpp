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
#include "cspark/catalyst/analysis/resolver/alias_resolver.hpp"
#include "cspark/catalyst/analysis/resolver/expression_resolver.hpp"
#include "cspark/catalyst/analysis/resolver/explicitly_unsupported_resolver_feature.hpp"
#include "cspark/catalyst/analysis/alias_resolution.hpp"
namespace cspark::catalyst {
AliasResolver::GCArgs AliasResolver::prepare(PlanningOwnerAccess &access,PlanningBorrow<const NameScopeStack> scopes,PlanningBorrow<const ExpressionIdAssigner> assigner){
    if(!scopes || !assigner)throw std::invalid_argument("null AliasResolver dependency");return {{access.member(scopes),access.member(assigner)}};
}
void AliasResolver::Trace(cppgc::Visitor *v)const{PlanningHeapObject::Trace(v);TreeNodeResolver<UnresolvedAlias,Expression,ExpressionResolver>::Trace(v);fields_.Trace(v);}
PlanningBorrow<const NameScopeStack> AliasResolver::scopes()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
void AliasResolver::check_owner(PlanningBorrow<const ExpressionResolver> owner)const{
    auto access=CurrentAccess::get();(void)access.member(owner);
    if(!owner || !access.same_identity(owner->get_name_scopes(),access.local(fields_.get<0>())) || !access.same_identity(owner->get_expression_id_assigner(),access.local(fields_.get<1>())))throw std::invalid_argument("AliasResolver owner mismatch");
}
Expression::Ptr AliasResolver::resolve(PlanningBorrow<const ExpressionResolver> owner,const PlanningBorrow<const UnresolvedAlias> &unresolved) const {
    check_owner(owner);
    return scopes()->top()->lca_registry()->with_new_lca_scope([&] {
        auto with_children = with_resolved_children(unresolved, [&](const Expression::Ptr &child) {
            return owner->resolve(child);
        });
        auto named = AliasResolution::resolve(with_children);
        if (CurrentAccess::get().cast<const MultiAlias>(named))
            throw ExplicitlyUnsupportedResolverFeature("unsupported expression: MultiAlias");
        auto alias = CurrentAccess::get().cast<const Alias>(named);
        if (!alias) throw std::logic_error("AliasResolution result did not match Alias/MultiAlias");
        return CurrentAccess::get().cast<const Alias>(
            owner->get_expression_id_assigner()->map_expression(alias));
    });
}
PlanningBorrow<const Alias> AliasResolver::handle_resolved_alias(PlanningBorrow<const ExpressionResolver> owner,const PlanningBorrow<const Alias> &alias) const {
    check_owner(owner);
    return scopes()->top()->lca_registry()->with_new_lca_scope([&] {
        auto with_children = with_resolved_children(alias, [&](const Expression::Ptr &child) {
            return owner->resolve(child);
        });
        return CurrentAccess::get().cast<const Alias>(
            owner->get_expression_id_assigner()->map_expression(with_children));
    });
}
} // namespace cspark::catalyst
