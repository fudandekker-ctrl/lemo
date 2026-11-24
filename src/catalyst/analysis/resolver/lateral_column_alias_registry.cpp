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
#include "cspark/catalyst/analysis/resolver/lateral_column_alias_registry_impl.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"
#include "cspark/catalyst/util/attribute_name_parser.hpp"
#include <algorithm>
namespace cspark::catalyst {
void LateralColumnAliasRegistry::throw_lca_resolution_not_enabled() {
    throw CatalystInternalError("Lateral column alias resolution is not enabled.",{});
}
LateralColumnAliasRegistryImpl::GCArgs LateralColumnAliasRegistryImpl::prepare(PlanningOwnerAccess &access,const std::vector<AttributePtr> &attributes){
    Available available;
    for(const auto &attribute:attributes){const auto name=IdentifierMap<bool>{}.map_key(attribute->name());available[name].emplace_back(access.member(attribute),0);}
    return {{std::vector<int>{},std::move(available),Referenced{},StoredLevels{}}};
}
LateralColumnAliasRegistry::AliasPtr LateralColumnAliasRegistryImpl::with_new_lca_scope(const std::function<AliasPtr()> &body) const {
    fields_.get<0>().push_back(0);
    struct Pop { std::vector<int> &stack;~Pop() { stack.pop_back(); } } pop{fields_.get<0>()};
    auto alias=body();
    if (!alias) throw std::invalid_argument("LCA scope returned null Alias");
    register_alias(alias);return alias;
}
std::optional<AttributePtr> LateralColumnAliasRegistryImpl::get_attribute(const std::string &name) const {
    const auto key=IdentifierMap<bool>{}.map_key(name);const auto &available=fields_.get<1>();const auto found=available.find(key);
    if(found==available.end())return {};const auto &list=found->second;
    if (list.size()>1) {
        auto parts=AttributeNameParser::parse_attribute_name(name);
        if (parts.size()>1 && parts.front()=="__auto_generated_subquery_name") parts.erase(parts.begin());
        throw AnalysisException("AMBIGUOUS_LATERAL_COLUMN_ALIAS","42702",
            {{"name",quote_resolution_name(parts)},{"n",std::to_string(list.size())}},CurrentOrigin::get(),"Ambiguous lateral column alias: "+name);
    }
    const auto &reference=list.at(0);
    if (!fields_.get<0>().empty()) {
        auto &level=fields_.get<0>().back();level=std::max(level,reference.second+1);
    }
    auto access=CurrentAccess::get();return access.local(reference.first);
}
void LateralColumnAliasRegistryImpl::mark_attribute_laterally_referenced(AttributePtr attribute) const {
    auto access=CurrentAccess::get();fields_.get<2>().insert(access.member(attribute));
}
bool LateralColumnAliasRegistryImpl::is_attribute_laterally_referenced(const AttributePtr &attribute) const {
    auto access=CurrentAccess::get();return fields_.get<2>().count(access.member(attribute));
}
void LateralColumnAliasRegistryImpl::register_alias(const AliasPtr &alias) const {
    add_alias_dependency(alias);register_attribute(alias->to_attribute(),fields_.get<0>().back());
}
void LateralColumnAliasRegistryImpl::register_attribute(AttributePtr attribute,int level) const {
    auto access=CurrentAccess::get();const auto name=IdentifierMap<bool>{}.map_key(attribute->name());
    fields_.get<1>()[name].emplace_back(access.member(attribute),level);
}
void LateralColumnAliasRegistryImpl::add_alias_dependency(const AliasPtr &alias) const {
    const auto level=static_cast<size_t>(fields_.get<0>().back());
    if (fields_.get<3>().size()<=level) fields_.get<3>().emplace_back();
    auto access=CurrentAccess::get();fields_.get<3>().at(level).push_back(access.member(alias));
}
} // namespace cspark::catalyst
