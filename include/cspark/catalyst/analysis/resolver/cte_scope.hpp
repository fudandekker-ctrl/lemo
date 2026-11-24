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
#include "cspark/catalyst/analysis/resolver/identifier_map.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include <functional>
namespace cspark::catalyst {
class CteScope final : public execution::PlanningHeapObject {
public:using Definition=PlanningBorrow<const CTERelationDef>;
private:
    using Definitions=std::vector<cppgc::Member<const CTERelationDef>>;
    using Visible=std::unordered_map<std::string,cppgc::Member<const CTERelationDef>>;
    struct GCArgs { std::tuple<bool,bool,Definitions,Visible> fields; };
    friend struct NodeFactory<CteScope>;
    static GCArgs prepare(PlanningOwnerAccess &,bool root,bool opaque){return {{root,opaque,Definitions{},Visible{}}};}
public:
    CteScope(PlanningOwnerAccess &access,GCArgs &&args) noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v) const override {PlanningHeapObject::Trace(v);fields_.Trace(v);}
    bool is_root()const{return fields_.get<0>();}bool is_opaque()const{return fields_.get<1>();}
    void register_cte(const std::string &,Definition)const;
    std::optional<Definition> get_cte(const std::string &name)const {
        auto access=CurrentAccess::get();const auto key=IdentifierMap<bool>{}.map_key(name);const auto &visible=fields_.get<3>();const auto found=visible.find(key);
        if(found==visible.end())return {};auto value=access.local(found->second);return value?std::optional<Definition>(value):std::nullopt;
    }
    void merge_child_scope(const CteScope &)const;
    std::vector<Definition> get_known_ctes()const {auto access=CurrentAccess::get();return FieldRead<Definitions>::read(access,fields_.get<2>());}
private:mutable PlanningFields<bool,bool,Definitions,Visible> fields_;
};
class CteRegistry final : public execution::PlanningHeapObject {
    using Stack=std::vector<cppgc::Member<const CteScope>>;
    struct GCArgs { std::tuple<Stack> fields; };
    friend struct NodeFactory<CteRegistry>;
    static GCArgs prepare(PlanningOwnerAccess &access){auto initial=NodeFactory<CteScope>::make(access,true,true);return {{Stack{access.member(initial)}}};}
public:
    CteRegistry(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    PlanningBorrow<const CteScope> current_scope()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>().back());}
    template<class F>decltype(auto) with_new_scope(bool root,bool opaque,F &&body)const{
        auto access=CurrentAccess::get();auto next=NodeFactory<CteScope>::make(access,root,opaque);auto &stack=fields_.get<0>();stack.push_back(access.member(next));
        bool closed=false;const auto finish=[&]{if(closed)return;auto child=access.local(stack.back());stack.pop_back();closed=true;current_scope()->merge_child_scope(*child);};
        try{if constexpr(std::is_void_v<std::invoke_result_t<F>>){std::forward<F>(body)();finish();}else{decltype(auto)result=std::forward<F>(body)();finish();return result;}}catch(...){finish();throw;}
    }
    template<class F>decltype(auto)with_new_scope(F &&body)const{return with_new_scope(false,false,std::forward<F>(body));}
    std::optional<CteScope::Definition> resolve_cte_name(const std::string &)const;
private:mutable PlanningFields<Stack> fields_;
};
} // namespace cspark::catalyst
