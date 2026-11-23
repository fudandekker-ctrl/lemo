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
#include "cspark/catalyst/analysis/resolver/lateral_column_alias_registry.hpp"
#include "cspark/catalyst/analysis/resolver/identifier_map.hpp"
#include <unordered_set>
namespace cspark::catalyst {
class LateralColumnAliasRegistryImpl final : public LateralColumnAliasRegistry {
public:
    explicit LateralColumnAliasRegistryImpl(const std::vector<AttributePtr> &);
    AliasPtr with_new_lca_scope(const std::function<AliasPtr()> &) override;
    std::optional<AttributePtr> get_attribute(const std::string &) override;
    const Levels &get_alias_dependency_levels() const override { return alias_dependency_levels_; }
    void mark_attribute_laterally_referenced(AttributePtr) override;
    bool is_attribute_laterally_referenced(const AttributePtr &) const override;
private:
    struct AliasReference { AttributePtr attribute;int dependency_level; };
    struct AttributeHash { size_t operator()(const AttributePtr &p) const { return p->hash_code(); } };
    struct AttributeEquals { bool operator()(const AttributePtr &a,const AttributePtr &b) const { return a->fast_equals(*b); } };
    void register_alias(const AliasPtr &);
    void register_attribute(AttributePtr,int dependency_level=0);
    void add_alias_dependency(const AliasPtr &);
    std::vector<int> current_attribute_dependency_level_stack_;
    IdentifierMap<std::shared_ptr<std::vector<AliasReference>>> available_attributes_;
    std::unordered_set<AttributePtr,AttributeHash,AttributeEquals> referenced_aliases_;
    Levels alias_dependency_levels_;
};
} // namespace cspark::catalyst
