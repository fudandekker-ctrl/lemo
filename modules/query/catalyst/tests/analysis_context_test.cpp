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
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
#include <thread>

namespace {
using namespace lemo::catalyst;
using Context = AnalysisContext;
using Plan = LogicalPlan::Ptr;
template<class T,class... Args> auto make(Args&&... args) { auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...); }
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void fails(F action) {
    try { action(); } catch (const std::runtime_error &error) {
        check(std::string(error.what()) == "expected failure", "failure identity preserved"); return;
    }
    throw std::runtime_error("missing failure");
}
Context::ViewMetadata view(const char *name) {
    return {{"catalog", name}, {{name, "temp"}}, {std::string(name) + "_fn"}, {{name, "var"}}, "nocase"};
}
void nested_contexts() {
    Context::reset();
    auto initial = Context::get();
    auto plan = make<OneRowRelation>();
    Context::RelationCacheKey key{{"catalog", "namespace", "table"}, AsOfVersion{"v1"}};
    initial->values().relation_cache->emplace(key, plan);
    initial->values().referred_temp_function_names->insert("outer_fn");
    check(initial->values().max_nested_view_depth == -1 && initial->values().nested_view_depth == 0,
          "source context defaults");
    Context::with_outer_plan(plan, [&] {
        const auto outer = Context::get();
        check(outer->values().outer_plan == plan, "outer plan enters its scope");
        check(outer->values().relation_cache == initial->values().relation_cache, "outer scope shallow-copies cache");
        Context::with_execute_immediate_context([&] {
            const auto immediate = Context::get();
            check(immediate->values().is_execute_immediate && immediate->values().outer_plan == plan,
                  "execute immediate preserves outer plan");
            Context::with_analysis_context(view("first"), 7, [&] {
                auto first = Context::get();
                check(first->values().catalog_and_namespace == Context::Names({"catalog", "first"}) &&
                      first->values().nested_view_depth == 1 && first->values().max_nested_view_depth == 7,
                      "view namespace depth and first configured limit");
                check(first->values().relation_cache == initial->values().relation_cache &&
                      first->values().relation_cache->at(key) == plan, "view shares query relation cache");
                check(first->values().referred_temp_view_names == view("first").referred_temp_view_names &&
                      *first->values().referred_temp_function_names == view("first").referred_temp_function_names &&
                      first->values().referred_temp_variable_names == view("first").referred_temp_variable_names &&
                      first->values().collation == std::optional<std::string>{"nocase"}, "view restores its recorded metadata");
                check(first->values().is_execute_immediate && !first->values().outer_plan,
                      "view inherits immediate but does not inherit outer plan");
                first->values().referred_temp_function_names->insert("local_fn");
                check(initial->values().referred_temp_function_names->count("local_fn") == 0,
                      "view function references are separate from caller");
                Context::with_analysis_context(view("nested"), 99, [&] {
                    check(Context::get()->values().nested_view_depth == 2 && Context::get()->values().max_nested_view_depth == 7,
                          "nested view retains initial configured limit");
                    check(Context::get()->values().relation_cache == first->values().relation_cache,
                          "nested view keeps same relation authority");
                });
                check(Context::get() == first, "nested view restores exact previous context");
                fails([&] { Context::with_analysis_context(view("failure"), 99, [] { throw std::runtime_error("expected failure"); }); });
                check(Context::get() == first, "view failure restores exact context");
                auto result = Context::with_new_analysis_context([&] {
                    check(Context::get() != first && Context::get()->values().relation_cache->empty() &&
                          Context::get()->values().catalog_and_namespace.empty() && !Context::get()->values().outer_plan &&
                          !Context::get()->values().is_execute_immediate && !Context::get()->values().collation,
                          "new analysis resets ordinary context state");
                    check(Context::get()->values().relation_cache != first->values().relation_cache,
                          "new query cannot share old relation cache");
                    return 42;
                });
                check(result == 42 && Context::get() == first, "new analysis returns value and restores context");
                fails([&] { Context::with_new_analysis_context([] { throw std::runtime_error("expected failure"); }); });
                check(Context::get() == first, "new query failure restores caller");
            });
            check(Context::get() == immediate, "view restores execute immediate context");
        });
        check(Context::get() == outer && !outer->values().is_execute_immediate, "immediate context restored");
        fails([&] { Context::with_outer_plan({}, [] { throw std::runtime_error("expected failure"); }); });
        check(Context::get() == outer, "outer plan failure restores caller");
        fails([&] { Context::with_execute_immediate_context([] { throw std::runtime_error("expected failure"); }); });
        check(Context::get() == outer, "immediate failure restores caller");
    });
    check(Context::get() == initial && !initial->values().outer_plan, "all nested scopes restore original object");
    Context::reset();
    check(Context::get() != initial && Context::get()->values().relation_cache->empty(), "reset replaces ordinary state");
}
void cache_keys() {
    Context::reset(); auto cache = Context::get()->values().relation_cache;
    auto plan = make<OneRowRelation>();
    cache->emplace(Context::RelationCacheKey{{"cat", "table"}, {}}, plan);
    cache->emplace(Context::RelationCacheKey{{"cat", "table"}, AsOfVersion{"1"}}, plan);
    cache->emplace(Context::RelationCacheKey{{"cat", "table"}, AsOfTimestamp{1}}, plan);
    cache->emplace(Context::RelationCacheKey{{"other", "table"}, AsOfTimestamp{1}}, plan);
    check(cache->size() == 4, "qualified names version timestamp and absent time travel are distinct keys");
    check(cache->at({{"cat", "table"}, AsOfTimestamp{1}}) == plan, "cache uses frozen spec value equality");
}
class Observe final : public Rule<LogicalPlan> {
    struct GCArgs { std::string name;std::tuple<cppgc::Member<const QueryPlanningTracker>,bool> fields; };
    friend struct NodeFactory<Observe>;
    static GCArgs prepare(PlanningOwnerAccess &access,QueryPlanningTracker::Ptr tracker) {
        return {"ObserveContext",{access.member(tracker),false}};
    }
public:
    Observe(PlanningOwnerAccess &access,GCArgs &&args) noexcept : Rule(access,std::move(args.name)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { Rule::Trace(v);fields_.Trace(v); }
    void fail() const { fields_.get<1>()=true; }
    Ptr apply(const Ptr &plan) const override {
        auto access=CurrentAccess::get();
        check(QueryPlanningTracker::get() == access.local(fields_.get<0>()).operator->(), "tracker enters overridden execution");
        check(Context::get()->values().catalog_and_namespace.empty() && Context::get()->values().relation_cache->empty(),
              "inherited tracked call enters fresh analysis context");
        if (fields_.get<1>()) throw std::runtime_error("expected failure");
        return plan;
    }
private:
    mutable PlanningFields<cppgc::Member<const QueryPlanningTracker>,bool> fields_;
};
// The inherited tracked entry must dispatch through the derived execute wrapper.
class ScopedExecutor final : public RuleExecutor<LogicalPlan> {
    struct GCArgs { std::tuple<cppgc::Member<const Rule<LogicalPlan>>,int> fields; };
    friend struct NodeFactory<ScopedExecutor>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const Rule<LogicalPlan>> rule) { return {{access.member(rule),0}}; }
public:
    ScopedExecutor(PlanningOwnerAccess &access,GCArgs &&args) noexcept : RuleExecutor(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { RuleExecutor::Trace(v);fields_.Trace(v); }
    Ptr execute(const Ptr &plan) const override {
        ++fields_.get<1>();
        return Context::with_new_analysis_context([&] { return RuleExecutor::execute(plan); });
    }
    int calls() const { return fields_.get<1>(); }
protected:
    std::string name() const override { return "ScopedExecutor"; }
    std::vector<Batch> batches() const override { auto access=CurrentAccess::get();return {{"ContextProbe",once,{access.local(fields_.get<0>())}}}; }
private:
    mutable PlanningFields<cppgc::Member<const Rule<LogicalPlan>>,int> fields_;
};
void tracked_dispatch() {
    auto plan = make<OneRowRelation>(); auto tracker = make<QueryPlanningTracker>();
    auto observer=make<Observe>(tracker);auto executor=make<ScopedExecutor>(observer);
    const RuleExecutor<LogicalPlan> &base = *executor;
    Context::with_analysis_context(view("caller"), 3, [&] {
        auto caller = Context::get();
        check(base.execute_and_track(plan, *tracker) == plan && executor->calls() == 1,
              "base tracked entry dispatches through derived execute");
        check(Context::get() == caller && QueryPlanningTracker::get() == nullptr, "tracking and context scopes both restore");
        check(plan->resolved() && !plan->analyzed(), "rule execution alone does not mark analyzed");
        observer->fail();
        fails([&] { base.execute_and_track(plan, *tracker); });
        check(executor->calls() == 2 && Context::get() == caller && QueryPlanningTracker::get() == nullptr,
              "failure uses overridden entry and restores both scopes");
    });
}
void thread_isolation(lemo::execution::PlanningHeapHost &heap) {
    // Native callers dispatch to the same owner. Each native caller gets an
    // independent invocation frame; no borrowed graph handle crosses threads.
    auto parent=heap.export_root([](PlanningOwnerAccess &) {
        Context::reset();auto value=Context::get();value->values().referred_temp_function_names->insert("parent");return value;
    });
    std::exception_ptr failure;
    std::thread worker([&] {
        try {
            heap.invoke([&parent](PlanningOwnerAccess &access) {
                Context::with_new_analysis_context([&] { const auto initial=Context::get();
                check(initial!=access.borrow(parent) && initial->values().referred_temp_function_names->empty(), "new caller has independent initial context");
                Context::with_analysis_context(view("worker"),4,[&] {
                    Context::get()->values().referred_temp_function_names->insert("worker");
                    check(Context::get()->values().nested_view_depth==1,"caller-local nested view depth");
                });
                check(Context::get()==initial && Context::get()->values().catalog_and_namespace.empty(),"worker restores its own initial state");
                });
            });
        } catch (...) { failure=std::current_exception(); }
    });
    worker.join();if(failure)std::rethrow_exception(failure);
    heap.invoke([&](PlanningOwnerAccess &access) {
        auto value=access.borrow(parent);
        check(Context::get()==value && value->values().referred_temp_function_names->count("parent")==1 && value->values().referred_temp_function_names->count("worker")==0,"worker cannot mutate parent context");
    });
}
}

TEST(CatalystAnalysisContext, NestedContexts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { nested_contexts(); });
}

TEST(CatalystAnalysisContext, CacheKeys) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { cache_keys(); });
}

TEST(CatalystAnalysisContext, TrackedDispatch) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { tracked_dispatch(); });
}

TEST(CatalystAnalysisContext, ThreadIsolation) {
    lemo::execution::PlanningHeapHost heap;
    thread_isolation(heap);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
