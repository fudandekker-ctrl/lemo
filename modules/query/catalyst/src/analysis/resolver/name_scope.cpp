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
#include "lemo/catalyst/analysis/resolver/name_scope.hpp"
#include "lemo/catalyst/analysis/unresolved_star.hpp"
#include "lemo/catalyst/analysis/resolver/lateral_column_alias_registry_impl.hpp"
#include "lemo/catalyst/analysis/resolver/lateral_column_alias_prohibited_registry.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
namespace lemo::catalyst {
NameScope::GCArgs NameScope::prepare(PlanningOwnerAccess &access,std::vector<AttributePtr> output,NameScopeSettings settings){
    auto attributes=AttributeSeq::from_normal_output(output);
    if(!settings.name_comparator)throw std::invalid_argument("empty NameScope name comparator");
    StoredOutput stored;stored.reserve(output.size());for(const auto &attribute:output)stored.push_back(access.member(attribute));
    return {{std::move(stored),FieldCodec<NameScopeSettings>::store(access,std::move(settings)),FieldCodec<AttributeSeq>::store(access,std::move(attributes)),std::nullopt,std::nullopt,{}}};
}
PlanningBorrow<const LateralColumnAliasRegistry> NameScope::lca_registry()const{
    auto access=CurrentAccess::get();auto cached=access.local(fields_.get<5>());
    if(!cached){if(settings().lateral_column_alias_implicit_enabled)cached=NodeFactory<LateralColumnAliasRegistryImpl>::make(access,output());else cached=NodeFactory<LateralColumnAliasProhibitedRegistry>::make(access);fields_.get<5>()=access.member(cached);}return cached;
}
std::vector<PlanningBorrow<const NamedExpression>> NameScope::expand_star(const UnresolvedStar &star) const {
    const auto attributes = output();
    const auto lookup = attributes_for_resolution();
    const auto compare = settings().name_comparator;
    return star.expand_star(attributes, {}, [&](const auto &parts, const auto &comparator) {
        return lookup.resolve(parts, comparator);
    }, attributes, compare, true);
}
std::pair<std::vector<AttributePtr>,std::optional<AttributePtr>> NameScope::get_lca_candidates(const std::vector<std::string> &parts) const {
    const auto referenced=lca_registry()->get_attribute(parts.at(0));
    if (!referenced) return {};
    const auto local=AttributeSeq::from_normal_output({*referenced});
    return {local.get_candidates_for_resolution(parts,settings().name_comparator).first,referenced};
}
NameTarget NameScope::resolve_multipart_name(const std::vector<std::string> &parts,bool can_laterally_reference_column) const {
    auto candidates=attributes_for_resolution().get_candidates_for_resolution(parts,settings().name_comparator);
    std::optional<AttributePtr> referenced;
    if (candidates.first.empty() && can_laterally_reference_column) {
        auto lateral=get_lca_candidates(parts);candidates.first=std::move(lateral.first);referenced=std::move(lateral.second);
    }
    const auto resolved=attributes_for_resolution().resolve_candidates(parts,settings().name_comparator,candidates.first,candidates.second);
    if (resolved.size()==1) if (const auto alias=CurrentAccess::get().cast<const Alias>(resolved.front())) return {{alias->child()},alias->name(),referenced,output()};
    return {{resolved.begin(),resolved.end()},{},referenced,output()};
}
std::vector<AttributePtr> NameScope::find_attributes_by_name(const std::string &name) const {
    auto access=CurrentAccess::get();auto &cached=fields_.get<3>();
    if(!cached){Names names;for(const auto &attribute:output()){const auto key=IdentifierMap<bool>{}.map_key(attribute->name());names[key].push_back(access.member(attribute));}cached.emplace(std::move(names));}
    const auto key=IdentifierMap<bool>{}.map_key(name);const auto found=cached->find(key);return found==cached->end()?std::vector<AttributePtr>{}:FieldRead<StoredOutput>::read(access,found->second);
}
bool NameScope::has_attribute_with_id(const ExprId &id)const{
    auto &cached=fields_.get<4>();if(!cached){Ids ids;for(const auto &attribute:output())ids.insert(attribute->expr_id());cached.emplace(std::move(ids));}return cached->count(id);
}

} // namespace lemo::catalyst
