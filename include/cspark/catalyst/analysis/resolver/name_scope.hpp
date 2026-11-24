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
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/analysis/resolver/name_target.hpp"
#include "cspark/catalyst/analysis/resolver/identifier_map.hpp"
#include "cspark/catalyst/analysis/resolver/lateral_column_alias_registry.hpp"
#include "cspark/catalyst/expressions/bound_attribute.hpp"
#include <unordered_set>
#include "cspark/catalyst/expressions/planning_native_values.hpp"
namespace cspark::catalyst {
class UnresolvedStar;
struct NameScopeSettings {
    using NameComparator = PlanningClosure<bool(const std::string &, const std::string &)>;
    NameComparator name_comparator = [] {
        auto access = CurrentAccess::get();
        return NameComparator::make(access, std::tuple<>{},
            [](PlanningOwnerAccess &, const std::tuple<> &, const std::string &a, const std::string &b) {
                return duckdb::Identifier(a) == duckdb::Identifier(b);
            });
    }();
    bool lateral_column_alias_implicit_enabled=true;
};
class NameScopeSettingsStored {
    friend struct FieldCodec<NameScopeSettings>;
    friend struct FieldRead<NameScopeSettingsStored>;
    using S0 = typename FieldCodec<decltype(NameScopeSettings::name_comparator)>::Stored;
    using S1 = typename FieldCodec<decltype(NameScopeSettings::lateral_column_alias_implicit_enabled)>::Stored;
    using Fields = PlanningFields<S0, S1>;
    explicit NameScopeSettingsStored(std::tuple<S0, S1> &&values) noexcept : fields_(std::move(values)) {}
public:
    NameScopeSettingsStored(NameScopeSettingsStored &&) noexcept = default;
    NameScopeSettingsStored(const NameScopeSettingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<NameScopeSettingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const NameScopeSettingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const NameScopeSettingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<NameScopeSettings> {
    using Stored = NameScopeSettingsStored;
    static Stored store(PlanningOwnerAccess &access, NameScopeSettings value) {
        return Stored({FieldCodec<decltype(NameScopeSettings::name_comparator)>::store(access, std::move(value.name_comparator)),
            FieldCodec<decltype(NameScopeSettings::lateral_column_alias_implicit_enabled)>::store(access, std::move(value.lateral_column_alias_implicit_enabled))});
    }
};
template<> struct FieldRead<NameScopeSettingsStored> {
    using Local = NameScopeSettings;
    static Local read(PlanningOwnerAccess &access, const NameScopeSettingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(NameScopeSettings::name_comparator)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(NameScopeSettings::lateral_column_alias_implicit_enabled)>::Stored>::read(access, value.fields_.get<1>())};
    }
};

class NameScope final : public execution::PlanningHeapObject {
    using StoredOutput=std::vector<cppgc::Member<const Attribute>>;
    using Names=std::unordered_map<std::string,StoredOutput>;
    using Ids=std::unordered_set<ExprId,ExprIdHash>;
    struct GCArgs{std::tuple<StoredOutput,NameScopeSettingsStored,AttributeSeqStored,std::optional<Names>,std::optional<Ids>,cppgc::Member<const LateralColumnAliasRegistry>> fields;};
    friend struct NodeFactory<NameScope>;
    static GCArgs prepare(PlanningOwnerAccess &,std::vector<AttributePtr> = {},NameScopeSettings = {});
public:
    NameScope(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    std::vector<AttributePtr> output()const{auto access=CurrentAccess::get();return FieldRead<StoredOutput>::read(access,fields_.get<0>());}
    PlanningBorrow<const LateralColumnAliasRegistry> lca_registry()const;
    std::vector<PlanningBorrow<const NamedExpression>> expand_star(const UnresolvedStar &)const;
    NameTarget resolve_multipart_name(const std::vector<std::string> &,bool can_laterally_reference_column=true)const;
    std::vector<AttributePtr> find_attributes_by_name(const std::string &)const;
    bool has_attribute_with_id(const ExprId &)const;
private:
    NameScopeSettings settings()const{auto access=CurrentAccess::get();return FieldRead<NameScopeSettingsStored>::read(access,fields_.get<1>());}
    AttributeSeq attributes_for_resolution()const{auto access=CurrentAccess::get();return FieldRead<AttributeSeqStored>::read(access,fields_.get<2>());}
    std::pair<std::vector<AttributePtr>,std::optional<AttributePtr>> get_lca_candidates(const std::vector<std::string> &)const;
    mutable PlanningFields<StoredOutput,NameScopeSettingsStored,AttributeSeqStored,std::optional<Names>,std::optional<Ids>,cppgc::Member<const LateralColumnAliasRegistry>> fields_;
};
class NameScopeStack final : public execution::PlanningHeapObject {
    using Stack=std::vector<cppgc::Member<const NameScope>>;
    struct GCArgs{std::tuple<NameScopeSettingsStored,Stack> fields;};friend struct NodeFactory<NameScopeStack>;
    static GCArgs prepare(PlanningOwnerAccess &access,NameScopeSettings settings={}) {
        auto first=NodeFactory<NameScope>::make(access,std::vector<AttributePtr>{},settings);
        return {{FieldCodec<NameScopeSettings>::store(access,std::move(settings)),Stack{access.member(first)}}};
    }
public:
    NameScopeStack(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    PlanningBorrow<const NameScope> top()const{auto access=CurrentAccess::get();return access.local(fields_.get<1>().back());}
    void overwrite_top(std::vector<AttributePtr> output)const{auto access=CurrentAccess::get();auto next=NodeFactory<NameScope>::make(access,std::move(output),settings());fields_.get<1>().back()=access.member(next);}
    template<class F>decltype(auto)with_new_scope(F &&body)const{
        auto access=CurrentAccess::get();auto next=NodeFactory<NameScope>::make(access,std::vector<AttributePtr>{},settings());auto &stack=fields_.get<1>();stack.push_back(access.member(next));
        struct Pop{Stack &stack;~Pop(){stack.pop_back();}}pop{stack};return std::forward<F>(body)();
    }
private:
    NameScopeSettings settings()const{auto access=CurrentAccess::get();return FieldRead<NameScopeSettingsStored>::read(access,fields_.get<0>());}
    mutable PlanningFields<NameScopeSettingsStored,Stack> fields_;
};
} // namespace cspark::catalyst
