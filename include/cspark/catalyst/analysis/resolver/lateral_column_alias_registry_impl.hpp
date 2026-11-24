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
struct LcaAttributeHash {
    size_t operator()(const cppgc::Member<const Attribute> &p)const{auto access=CurrentAccess::get();return access.local(p)->hash_code();}
};
struct LcaAttributeEquals {
    bool operator()(const cppgc::Member<const Attribute> &a,const cppgc::Member<const Attribute> &b)const{auto access=CurrentAccess::get();return access.local(a)->fast_equals(*access.local(b));}
};
template<>struct PlanningNativePolicy<LcaAttributeHash>:std::true_type{};
template<>struct PlanningNativePolicy<LcaAttributeEquals>:std::true_type{};
class LateralColumnAliasRegistryImpl final : public LateralColumnAliasRegistry {
    using AliasReference=std::pair<cppgc::Member<const Attribute>,int>;
    using Available=std::unordered_map<std::string,std::vector<AliasReference>>;
    using Referenced=std::unordered_set<cppgc::Member<const Attribute>,LcaAttributeHash,LcaAttributeEquals>;
    using StoredLevels=std::vector<std::vector<cppgc::Member<const Alias>>>;
    struct GCArgs{std::tuple<std::vector<int>,Available,Referenced,StoredLevels> fields;};
    friend struct NodeFactory<LateralColumnAliasRegistryImpl>;
    static GCArgs prepare(PlanningOwnerAccess &,const std::vector<AttributePtr> &);
public:
    LateralColumnAliasRegistryImpl(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LateralColumnAliasRegistry(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LateralColumnAliasRegistry::Trace(v);fields_.Trace(v);}
    AliasPtr with_new_lca_scope(const std::function<AliasPtr()> &)const override;
    std::optional<AttributePtr> get_attribute(const std::string &)const override;
    Levels get_alias_dependency_levels()const override{auto access=CurrentAccess::get();return FieldRead<StoredLevels>::read(access,fields_.get<3>());}
    void mark_attribute_laterally_referenced(AttributePtr)const override;
    bool is_attribute_laterally_referenced(const AttributePtr &)const override;
private:
    void register_alias(const AliasPtr &)const;
    void register_attribute(AttributePtr,int dependency_level=0)const;
    void add_alias_dependency(const AliasPtr &)const;
    mutable PlanningFields<std::vector<int>,Available,Referenced,StoredLevels> fields_;
};
} // namespace cspark::catalyst
