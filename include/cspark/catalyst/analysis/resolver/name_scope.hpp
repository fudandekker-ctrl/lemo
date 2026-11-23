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
#include "cspark/catalyst/analysis/resolver/name_target.hpp"
#include "cspark/catalyst/analysis/resolver/identifier_map.hpp"
#include "cspark/catalyst/analysis/resolver/lateral_column_alias_registry.hpp"
#include "cspark/catalyst/expressions/bound_attribute.hpp"
#include <unordered_set>
namespace cspark::catalyst {
class UnresolvedStar;
struct NameScopeSettings {
    AttributeSeq::Resolver name_comparator=[](const std::string &a,const std::string &b) { return duckdb::Identifier(a)==duckdb::Identifier(b); };
    bool lateral_column_alias_implicit_enabled=true;
};
class NameScope {
public:
    explicit NameScope(std::vector<AttributePtr> output={},NameScopeSettings settings={});
    const std::vector<AttributePtr> &output() const { return output_; }
    LateralColumnAliasRegistry &lca_registry() const;
    std::vector<std::shared_ptr<const NamedExpression>> expand_star(const UnresolvedStar &) const;
    NameTarget resolve_multipart_name(const std::vector<std::string> &,bool can_laterally_reference_column=true) const;
    std::vector<AttributePtr> find_attributes_by_name(const std::string &) const;
    bool has_attribute_with_id(const ExprId &) const;
private:
    std::pair<std::vector<AttributePtr>,std::optional<AttributePtr>> get_lca_candidates(const std::vector<std::string> &) const;
    const std::vector<AttributePtr> output_;
    const NameScopeSettings settings_;
    const AttributeSeq attributes_for_resolution_;
    mutable std::once_flag names_once_,ids_once_,lca_once_;
    mutable std::unique_ptr<IdentifierMap<std::shared_ptr<std::vector<AttributePtr>>>> attributes_by_name_;
    mutable std::unordered_set<ExprId,ExprIdHash> attribute_ids_;
    mutable std::unique_ptr<LateralColumnAliasRegistry> lca_registry_;
};
class NameScopeStack {
public:
    explicit NameScopeStack(NameScopeSettings settings={}) : settings_(std::move(settings)),stack_{std::make_shared<NameScope>(std::vector<AttributePtr>{},settings_)} {}
    std::shared_ptr<NameScope> top() const { return stack_.back(); }
    void overwrite_top(std::vector<AttributePtr> output) { auto next=std::make_shared<NameScope>(std::move(output),settings_);stack_.back()=std::move(next); }
    template<class F> decltype(auto) with_new_scope(F &&body) {
        stack_.push_back(std::make_shared<NameScope>(std::vector<AttributePtr>{},settings_));
        struct Pop { std::vector<std::shared_ptr<NameScope>> &stack;~Pop() { stack.pop_back(); } } pop{stack_};
        return std::forward<F>(body)();
    }
private:
    const NameScopeSettings settings_;
    std::vector<std::shared_ptr<NameScope>> stack_;
};
} // namespace cspark::catalyst
