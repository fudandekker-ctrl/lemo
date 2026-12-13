#include "gtest_runner.hpp"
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
#include "lemo/catalyst/plans/logical/stats_estimation/logical_plan_stats.hpp"
#include <iostream>

// Test-only visitor specializations probe the production cache trait. They do
// not stand in for BasicStatsPlanVisitor's unported operator estimators.
namespace lemo::catalyst {
class CachePlan : public execution::PlanningHeapObject, public LogicalPlanStats<CachePlan> {
    friend class OverriddenStatsPlan;
    using StoredChildren=std::vector<cppgc::Member<const CachePlan>>;
    struct GCArgs{std::tuple<StoredChildren,cppgc::Member<const CachePlan>,int,int,bool>fields;};
    friend struct NodeFactory<CachePlan>;
public:
    using Ptr=PlanningBorrow<const CachePlan>;
    using Children=std::vector<Ptr>;
private:
    static GCArgs prepare(PlanningOwnerAccess &access,Children children={},Ptr embedded={}){
        return {{FieldCodec<Children>::store(access,children),access.member(embedded),0,0,false}};
    }
public:
    CachePlan(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);LogicalPlanStats<CachePlan>::Trace(v);fields_.Trace(v);}
    Children children()const{auto access=CurrentAccess::get();return FieldRead<StoredChildren>::read(access,fields_.get<0>());}
    bool cached()const{return cached_statistics().has_value();}
    Ptr embedded()const{auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
    int &basic_calls()const{return fields_.get<2>();}int &size_calls()const{return fields_.get<3>();}
    bool &fail_next()const{return fields_.get<4>();}
    Statistics estimate(const StatisticsOptions &options) const {
        if (options.cbo_enabled) ++basic_calls();else ++size_calls();
        BigInt bytes=8;
        for(const auto &child:children())bytes+=child->stats(options).size_in_bytes;
        if(fail_next()){fail_next()=false;throw std::runtime_error("estimation failed");}
        return Statistics(bytes,options.cbo_enabled?std::optional<BigInt>(2):std::nullopt,{},options.cbo_enabled);
    }
private:mutable PlanningFields<StoredChildren,cppgc::Member<const CachePlan>,int,int,bool>fields_;
};
class OverriddenStatsPlan final : public CachePlan {
    struct GCArgs{CachePlan::GCArgs base;std::tuple<int>fields;};friend struct NodeFactory<OverriddenStatsPlan>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {CachePlan::prepare(access),std::tuple<int>(0)};}
public:
    OverriddenStatsPlan(PlanningOwnerAccess &access,GCArgs &&args)noexcept:CachePlan(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{CachePlan::Trace(v);fields_.Trace(v);}
    Statistics stats(const StatisticsOptions &)const override{++fields_.get<0>();return Statistics(42,BigInt(7));}
    int override_calls()const{return fields_.get<0>();}
private:mutable PlanningFields<int>fields_;
};
template<> class BasicStatsPlanVisitor<CachePlan> {
public:
    static Statistics visit(const CachePlan &plan, const StatisticsOptions &options) { return plan.estimate(options); }
};
template<> class SizeInBytesOnlyStatsPlanVisitor<CachePlan> {
public:
    static Statistics visit(const CachePlan &plan, const StatisticsOptions &options) { return plan.estimate(options); }
};
}
namespace {
using namespace lemo::catalyst;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
void first_configuration_and_invalidation() {
    const StatisticsOptions cbo{true}, bytes_only{false};
    auto leaf = make<CachePlan>();
    auto root = make<CachePlan>(CachePlan::Children{leaf});
    check(!root->cached() && !leaf->cached(), "construction must not estimate eagerly");
    auto initial = root->stats(bytes_only);
    check(initial.size_in_bytes == 16 && !initial.row_count && !initial.is_runtime, "size-only result cached unchanged");
    auto changed_configuration = root->stats(cbo);
    check(changed_configuration == initial && root->size_calls() == 1 && root->basic_calls() == 0, "new CBO configuration cannot change cached result");
    check(leaf->size_calls() == 1 && leaf->basic_calls() == 0, "cache hits cannot revisit children");
    root->invalidate_stats_cache();
    check(!root->cached() && !leaf->cached(), "ordinary children recursively invalidated");
    auto updated = root->stats(cbo);
    check(updated.row_count == 2 && updated.is_runtime && root->basic_calls() == 1 && leaf->basic_calls() == 1,
        "new configuration first applies after invalidation");
    check(root->stats(bytes_only) == updated && root->size_calls() == 1, "cache contract works in both config directions");
    root->invalidate_stats_cache();
    root->invalidate_stats_cache();
    check(!root->cached() && !leaf->cached(), "repeated invalidation is harmless");
}
void failure_and_shared_subtree() {
    const StatisticsOptions cbo{true}, bytes_only{false};
    auto leaf = make<CachePlan>();
    auto left = make<CachePlan>(CachePlan::Children{leaf});
    auto right = make<CachePlan>(CachePlan::Children{leaf});
    auto root = make<CachePlan>(CachePlan::Children{left, right});
    root->fail_next() = true;
    bool failed = false;
    try { root->stats(cbo); } catch (const std::runtime_error &error) { failed = std::string(error.what()) == "estimation failed"; }
    check(failed && !root->cached() && left->cached() && right->cached(), "exception cannot cache a partial parent result");
    check(leaf->basic_calls() == 1, "shared child computed once through its own cache");
    check(root->stats(bytes_only).size_in_bytes == 40 && root->size_calls() == 1 && root->basic_calls() == 1,
        "retry may use a new configuration after failure");
    check(left->basic_calls() == 1 && left->size_calls() == 0, "retry preserves already completed child caches");
    root->invalidate_stats_cache();
    check(!leaf->cached() && !left->cached() && !right->cached(), "shared graph invalidation reaches all ordinary descendants");
    root->stats(bytes_only);
    check(leaf->size_calls() == 1, "shared leaf still estimated once after invalidation");
}
void override_dispatch() {
    auto overridden = make<OverriddenStatsPlan>();
    auto root = make<CachePlan>(CachePlan::Children{overridden});
    check(root->stats({false}).size_in_bytes == 50 && overridden->override_calls() == 1,
        "non-final stats retains LogicalPlan override dispatch through ordinary children");
    root->invalidate_stats_cache();
    check(root->stats({true}).size_in_bytes == 50 && overridden->override_calls() == 2,
        "cache invalidation does not suppress explicit stats override");
    check(overridden->basic_calls() == 0 && overridden->size_calls() == 0, "override must not invoke default visitors");
}
void embedded_plan_boundary_and_protected_cache() {
    const StatisticsOptions cbo{true}, bytes_only{false};
    auto leaf = make<CachePlan>();
    auto embedded = make<CachePlan>();
    auto root = make<CachePlan>(CachePlan::Children{leaf}, embedded);
    embedded->stats(cbo); root->stats(bytes_only);
    root->invalidate_stats_cache();
    check(embedded->cached() && !leaf->cached() && !root->cached(), "embedded plan is not an ordinary child");
    check(embedded->stats(bytes_only).row_count == 2 && embedded->basic_calls() == 1 && embedded->size_calls() == 0,
        "embedded cache remains governed by its own invalidation");
    check(leaf->size_calls() == 1 && root->size_calls() == 1, "invalidation performs no estimation");
}
}

TEST(CatalystLogicalPlanStats, FirstConfigurationAndInvalidation) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { first_configuration_and_invalidation(); });
}

TEST(CatalystLogicalPlanStats, FailureAndSharedSubtree) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { failure_and_shared_subtree(); });
}

TEST(CatalystLogicalPlanStats, OverrideDispatch) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { override_dispatch(); });
}

TEST(CatalystLogicalPlanStats, EmbeddedPlanBoundaryAndProtectedCache) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { embedded_plan_boundary_and_protected_cache(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
