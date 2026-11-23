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
LateralColumnAliasRegistryImpl::LateralColumnAliasRegistryImpl(const std::vector<AttributePtr> &attributes) {
    for (const auto &attribute:attributes) register_attribute(attribute);
}
LateralColumnAliasRegistry::AliasPtr LateralColumnAliasRegistryImpl::with_new_lca_scope(const std::function<AliasPtr()> &body) {
    current_attribute_dependency_level_stack_.push_back(0);
    struct Pop { std::vector<int> &stack;~Pop() { stack.pop_back(); } } pop{current_attribute_dependency_level_stack_};
    auto alias=body();
    if (!alias) throw std::invalid_argument("LCA scope returned null Alias");
    register_alias(alias);return alias;
}
std::optional<AttributePtr> LateralColumnAliasRegistryImpl::get_attribute(const std::string &name) {
    const auto references=available_attributes_.get(name);
    if (!references) return {};
    const auto &list=**references;
    if (list.size()>1) {
        auto parts=AttributeNameParser::parse_attribute_name(name);
        if (parts.size()>1 && parts.front()=="__auto_generated_subquery_name") parts.erase(parts.begin());
        throw AnalysisException("AMBIGUOUS_LATERAL_COLUMN_ALIAS","42702",
            {{"name",quote_resolution_name(parts)},{"n",std::to_string(list.size())}},CurrentOrigin::get(),"Ambiguous lateral column alias: "+name);
    }
    const auto &reference=list.at(0);
    if (!current_attribute_dependency_level_stack_.empty()) {
        auto &level=current_attribute_dependency_level_stack_.back();level=std::max(level,reference.dependency_level+1);
    }
    return reference.attribute;
}
void LateralColumnAliasRegistryImpl::mark_attribute_laterally_referenced(AttributePtr attribute) {
    referenced_aliases_.insert(std::move(attribute));
}
bool LateralColumnAliasRegistryImpl::is_attribute_laterally_referenced(const AttributePtr &attribute) const {
    return referenced_aliases_.count(attribute);
}
void LateralColumnAliasRegistryImpl::register_alias(const AliasPtr &alias) {
    add_alias_dependency(alias);register_attribute(alias->to_attribute(),current_attribute_dependency_level_stack_.back());
}
void LateralColumnAliasRegistryImpl::register_attribute(AttributePtr attribute,int level) {
    const auto list=available_attributes_.compute_if_absent(attribute->name(),[](const auto &) { return std::make_shared<std::vector<AliasReference>>(); });
    list->push_back({std::move(attribute),level});
}
void LateralColumnAliasRegistryImpl::add_alias_dependency(const AliasPtr &alias) {
    const auto level=static_cast<size_t>(current_attribute_dependency_level_stack_.back());
    if (alias_dependency_levels_.size()<=level) alias_dependency_levels_.emplace_back();
    alias_dependency_levels_.at(level).push_back(alias);
}
} // namespace cspark::catalyst
