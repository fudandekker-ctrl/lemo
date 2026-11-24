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
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include <unordered_map>
namespace cspark::catalyst {
struct AnalyzerBridgeRelationHash {
    using Relation=PlanningBorrow<const UnresolvedRelation>;
    size_t operator()(const Relation &p) const { return p?p->hash_code():0; }
    size_t operator()(const cppgc::Member<const UnresolvedRelation> &p) const { auto access=CurrentAccess::get();return (*this)(access.local(p)); }
};
struct AnalyzerBridgeRelationEquals {
    using Relation=PlanningBorrow<const UnresolvedRelation>;
    bool operator()(const Relation &a,const Relation &b) const { return a==b || (a && b && a->fast_equals(*b)); }
    bool operator()(const cppgc::Member<const UnresolvedRelation> &a,const cppgc::Member<const UnresolvedRelation> &b) const { auto access=CurrentAccess::get();return (*this)(access.local(a),access.local(b)); }
};
template<> struct PlanningNativePolicy<AnalyzerBridgeRelationHash> : std::true_type {};
template<> struct PlanningNativePolicy<AnalyzerBridgeRelationEquals> : std::true_type {};
class AnalyzerBridgeState final : public execution::PlanningHeapObject {
public:
    using RelationHash=AnalyzerBridgeRelationHash;
    using RelationEquals=AnalyzerBridgeRelationEquals;
    using Relation=PlanningBorrow<const UnresolvedRelation>;
    using RelationsWithResolvedMetadata=std::unordered_map<Relation,LogicalPlan::Ptr,RelationHash,RelationEquals>;
private:
    using Entries=std::unordered_map<cppgc::Member<const UnresolvedRelation>,cppgc::Member<const LogicalPlan>,RelationHash,RelationEquals>;
    struct GCArgs { std::tuple<Entries> fields; };
    friend struct NodeFactory<AnalyzerBridgeState>;
    static GCArgs prepare(PlanningOwnerAccess &access,RelationsWithResolvedMetadata relations={}) {
        Entries stored;for (const auto &entry:relations) stored.emplace(access.member(entry.first),access.member(entry.second));
        return {{std::move(stored)}};
    }
public:
    AnalyzerBridgeState(PlanningOwnerAccess &access,GCArgs &&args) noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor);fields_.Trace(visitor); }
    std::vector<std::pair<Relation,LogicalPlan::Ptr>> metadata_entries()const{
        auto access=CurrentAccess::get();std::vector<std::pair<Relation,LogicalPlan::Ptr>> result;result.reserve(fields_.get<0>().size());
        for(const auto &entry:fields_.get<0>())result.emplace_back(access.local(entry.first),access.local(entry.second));return result;
    }
    RelationsWithResolvedMetadata relations_with_resolved_metadata() const {
        auto access=CurrentAccess::get();RelationsWithResolvedMetadata result;
        for (const auto &entry:fields_.get<0>()) result.emplace(access.local(entry.first),access.local(entry.second));return result;
    }
    void insert_or_assign(Relation relation,LogicalPlan::Ptr plan) const { auto access=CurrentAccess::get();fields_.get<0>().insert_or_assign(access.member(relation),access.member(plan)); }
private:mutable PlanningFields<Entries> fields_;
};
} // namespace cspark::catalyst
