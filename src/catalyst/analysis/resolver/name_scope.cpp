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
#include "cspark/catalyst/analysis/resolver/name_scope.hpp"
#include "cspark/catalyst/analysis/resolver/lateral_column_alias_registry_impl.hpp"
#include "cspark/catalyst/analysis/resolver/lateral_column_alias_prohibited_registry.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
namespace cspark::catalyst {
NameScope::NameScope(std::vector<AttributePtr> output,NameScopeSettings settings)
    :output_(std::move(output)),settings_(std::move(settings)),attributes_for_resolution_(AttributeSeq::from_normal_output(output_)) {
    if (!settings_.name_comparator) throw std::invalid_argument("empty NameScope name comparator");
}
LateralColumnAliasRegistry &NameScope::lca_registry() const {
    std::call_once(lca_once_,[&] {
        if (settings_.lateral_column_alias_implicit_enabled) lca_registry_=std::make_unique<LateralColumnAliasRegistryImpl>(output_);
        else lca_registry_=std::make_unique<LateralColumnAliasProhibitedRegistry>();
    });
    return *lca_registry_;
}
std::vector<std::shared_ptr<const NamedExpression>> NameScope::expand_star(const UnresolvedStar &) const {
    throw UnsupportedAnalysisPath("UnresolvedStar/UnresolvedStarBase.expandStar");
}
std::pair<std::vector<AttributePtr>,std::optional<AttributePtr>> NameScope::get_lca_candidates(const std::vector<std::string> &parts) const {
    const auto referenced=lca_registry().get_attribute(parts.at(0));
    if (!referenced) return {};
    const auto local=AttributeSeq::from_normal_output({*referenced});
    return {local.get_candidates_for_resolution(parts,settings_.name_comparator).first,referenced};
}
NameTarget NameScope::resolve_multipart_name(const std::vector<std::string> &parts,bool can_laterally_reference_column) const {
    auto candidates=attributes_for_resolution_.get_candidates_for_resolution(parts,settings_.name_comparator);
    std::optional<AttributePtr> referenced;
    if (candidates.first.empty() && can_laterally_reference_column) {
        auto lateral=get_lca_candidates(parts);candidates.first=std::move(lateral.first);referenced=std::move(lateral.second);
    }
    const auto resolved=attributes_for_resolution_.resolve_candidates(parts,settings_.name_comparator,candidates.first,candidates.second);
    if (resolved.size()==1) if (const auto *alias=dynamic_cast<const Alias *>(resolved.front().get())) return {{alias->child()},alias->name(),referenced,output_};
    return {{resolved.begin(),resolved.end()},{},referenced,output_};
}
std::vector<AttributePtr> NameScope::find_attributes_by_name(const std::string &name) const {
    std::call_once(names_once_,[&] {
        auto index=std::make_unique<IdentifierMap<std::shared_ptr<std::vector<AttributePtr>>>>();
        for (const auto &attribute:output_) index->compute_if_absent(attribute->name(),[](const auto &) { return std::make_shared<std::vector<AttributePtr>>(); })->push_back(attribute);
        attributes_by_name_=std::move(index);
    });
    const auto result=attributes_by_name_->get(name);return result?**result:std::vector<AttributePtr>{};
}
bool NameScope::has_attribute_with_id(const ExprId &id) const {
    std::call_once(ids_once_,[&] { std::unordered_set<ExprId,ExprIdHash> ids;for (const auto &a:output_) ids.insert(a->expr_id());attribute_ids_=std::move(ids); });
    return attribute_ids_.count(id);
}
} // namespace cspark::catalyst
