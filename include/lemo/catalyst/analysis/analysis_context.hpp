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
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>
#include <map>
#include <set>
#include <tuple>
#include <limits>
#include "lemo/catalyst/analysis/time_travel_spec.hpp"

namespace lemo::catalyst {
class AnalyzerBridgeState;
class AnalysisContextSlot;
using AnalysisCacheStoredTime=std::tuple<size_t,int64_t,std::string>;
using AnalysisCacheStoredKey=std::pair<std::vector<std::string>,std::optional<AnalysisCacheStoredTime>>;
struct AnalysisCacheKeyLess { bool operator()(const AnalysisCacheStoredKey &a,const AnalysisCacheStoredKey &b) const { return a<b; } };
template<> struct PlanningNativePolicy<AnalysisCacheKeyLess> : std::true_type {};
class AnalysisRelationCache final : public execution::PlanningHeapObject {
public:
    using Names=std::vector<std::string>;
    using Key=std::pair<Names,std::optional<TimeTravelSpec>>;
private:
    // optional/variant comparison is index-first; the inactive payload is empty.
    using StoredTime=AnalysisCacheStoredTime;
    using StoredKey=AnalysisCacheStoredKey;
    using Entries=std::map<StoredKey,cppgc::Member<const LogicalPlan>,AnalysisCacheKeyLess>;
    struct GCArgs { std::tuple<Entries> fields; };
    friend struct NodeFactory<AnalysisRelationCache>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {{Entries{}}}; }
    static StoredKey store_key(const Key &key) {
        std::optional<StoredTime> time;
        if (key.second) { if (const auto *timestamp=std::get_if<AsOfTimestamp>(&*key.second)) time=StoredTime{0,timestamp->timestamp,{}};else time=StoredTime{1,0,std::get<AsOfVersion>(*key.second).version}; }
        return {key.first,std::move(time)};
    }
public:
    AnalysisRelationCache(PlanningOwnerAccess &access,GCArgs &&args) noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor);fields_.Trace(visitor); }
    std::optional<LogicalPlan::Ptr> lookup(const Key &key) const { auto access=CurrentAccess::get();const auto &entries=fields_.get<0>();const auto found=entries.find(store_key(key));if (found==entries.end()) return {};return access.local(found->second); }
    LogicalPlan::Ptr at(const Key &key) const { auto access=CurrentAccess::get();return access.local(fields_.get<0>().at(store_key(key))); }
    void insert_or_assign(const Key &key,LogicalPlan::Ptr plan) const { auto access=CurrentAccess::get();fields_.get<0>().insert_or_assign(store_key(key),access.member(plan)); }
    bool emplace(const Key &key,LogicalPlan::Ptr plan) const { auto access=CurrentAccess::get();return fields_.get<0>().emplace(store_key(key),access.member(plan)).second; }
    size_t size() const { return fields_.get<0>().size(); }
    bool empty() const { return fields_.get<0>().empty(); }
private:mutable PlanningFields<Entries> fields_;
};
// This exact container owns only strings, the standard comparator and allocator.
// No plugin policy, graph pointer or executable attachment can enter it.
template<> struct PlanningFieldTraits<std::set<std::string>> {
    static constexpr bool allowed = true;
    static constexpr bool graph_free = true;
    static void trace(cppgc::Visitor *, const std::set<std::string> &) noexcept {}
    static void pin_into(PlanningOwnerAccess &, const std::set<std::string> &) noexcept {}
};
class AnalysisFunctionNames final : public execution::PlanningHeapObject {
    struct GCArgs { std::tuple<std::set<std::string>> fields; };
    friend struct NodeFactory<AnalysisFunctionNames>;
    static GCArgs prepare(PlanningOwnerAccess &,std::set<std::string> names={}) { return {{std::move(names)}}; }
public:
    AnalysisFunctionNames(PlanningOwnerAccess &access,GCArgs &&args) noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor);fields_.Trace(visitor); }
    size_t count(const std::string &name) const { return fields_.get<0>().count(name); }
    bool insert(const std::string &name) const { return fields_.get<0>().insert(name).second; }
    bool empty() const { return fields_.get<0>().empty(); }
    size_t size() const { return fields_.get<0>().size(); }
    std::set<std::string> names() const { return fields_.get<0>(); }
    bool operator==(const std::set<std::string> &names) const { return fields_.get<0>()==names; }
private:mutable PlanningFields<std::set<std::string>> fields_;
};
class AnalysisContext : public execution::PlanningHeapObject {
public:
    using Ptr=PlanningBorrow<const AnalysisContext>;
    using Names=std::vector<std::string>;
    using RelationCacheKey=AnalysisRelationCache::Key;
    using RelationCache=AnalysisRelationCache;
    struct ViewMetadata { Names catalog_and_namespace;std::vector<Names> referred_temp_view_names;std::set<std::string> referred_temp_function_names;std::vector<Names> referred_temp_variable_names;std::optional<std::string> collation; };
    // Frame-local recipe only. The persistent representation is the tuple below.
    struct Values {
        Names catalog_and_namespace;
        int nested_view_depth=0,max_nested_view_depth=-1;
        PlanningBorrow<const RelationCache> relation_cache;
        std::vector<Names> referred_temp_view_names;
        PlanningBorrow<const AnalysisFunctionNames> referred_temp_function_names;
        std::vector<Names> referred_temp_variable_names;
        LogicalPlan::Ptr outer_plan;
        bool is_execute_immediate=false;
        std::optional<std::string> collation;
    };
private:
    using Fields=PlanningFields<Names,int,int,cppgc::Member<const RelationCache>,std::vector<Names>,cppgc::Member<const AnalysisFunctionNames>,std::vector<Names>,cppgc::Member<const LogicalPlan>,bool,std::optional<std::string>,cppgc::Member<const AnalyzerBridgeState>>;
    struct GCArgs { Fields fields; };
    friend struct NodeFactory<AnalysisContext>;
    static GCArgs prepare(PlanningOwnerAccess &,Values,PlanningBorrow<const AnalyzerBridgeState> = {});
    static GCArgs prepare(PlanningOwnerAccess &access) { return prepare(access,Values{}); }
public:
    AnalysisContext(PlanningOwnerAccess &access,GCArgs &&args) noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *) const override;
    Values values() const;
    void set_single_pass_resolver_bridge_state(PlanningBorrow<const AnalyzerBridgeState>) const;
    PlanningBorrow<const AnalyzerBridgeState> get_single_pass_resolver_bridge_state() const;
    static Ptr get();
    static void reset();
    template<class F> static decltype(auto) with_new_analysis_context(F &&action) { RestoreScope scope;reset();return std::forward<F>(action)(); }
    template<class F> static decltype(auto) with_outer_plan(LogicalPlan::Ptr plan,F &&action) {
        RestoreScope scope;auto previous=get();auto value=previous->values();value.outer_plan=std::move(plan);auto access=CurrentAccess::get();
        set(NodeFactory<AnalysisContext>::make(access,std::move(value),previous->get_single_pass_resolver_bridge_state()));return std::forward<F>(action)();
    }
    template<class F> static decltype(auto) with_execute_immediate_context(F &&action) {
        RestoreScope scope;auto previous=get();auto value=previous->values();value.is_execute_immediate=true;auto access=CurrentAccess::get();
        set(NodeFactory<AnalysisContext>::make(access,std::move(value),previous->get_single_pass_resolver_bridge_state()));return std::forward<F>(action)();
    }
    template<class F> static decltype(auto) with_analysis_context(const ViewMetadata &view,int configured_max_nested_view_depth,F &&action) {
        RestoreScope scope;const auto original=get()->values();Values value;auto access=CurrentAccess::get();
        if (original.nested_view_depth == std::numeric_limits<int>::max()) throw std::overflow_error("nested view depth exceeds Int domain");
        value.catalog_and_namespace=view.catalog_and_namespace;value.nested_view_depth=original.nested_view_depth+1;
        value.max_nested_view_depth=original.max_nested_view_depth==-1?configured_max_nested_view_depth:original.max_nested_view_depth;
        value.relation_cache=original.relation_cache;value.referred_temp_view_names=view.referred_temp_view_names;
        value.referred_temp_function_names=NodeFactory<AnalysisFunctionNames>::make(access,view.referred_temp_function_names);
        value.referred_temp_variable_names=view.referred_temp_variable_names;value.is_execute_immediate=original.is_execute_immediate;value.collation=view.collation;
        set(NodeFactory<AnalysisContext>::make(access,std::move(value)));return std::forward<F>(action)();
    }
private:
    class RestoreScope {
    public:
        RestoreScope();~RestoreScope();RestoreScope(const RestoreScope &)=delete;RestoreScope &operator=(const RestoreScope &)=delete;
    private:PlanningBorrow<const AnalysisContextSlot> slot_;Ptr previous_;
    };
    static void set(Ptr);
    mutable Fields fields_;
};
} // namespace lemo::catalyst
