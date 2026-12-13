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
#include "lemo/catalyst/plans/logical/detail/distinct_key_helpers.hpp"
#include <atomic>
#include <iostream>
#include <mutex>
#include <thread>

namespace lemo::catalyst {
class KeyPlan final : public execution::PlanningHeapObject, public LogicalPlanDistinctKeys<KeyPlan> {
    using Local=std::vector<ExpressionSet>;using Stored=typename FieldCodec<Local>::Stored;
    struct GCArgs{std::tuple<Stored,int,bool>fields;};friend struct NodeFactory<KeyPlan>;
    static GCArgs prepare(PlanningOwnerAccess &access,DistinctKeys keys){return {{FieldCodec<Local>::store(access,Local(keys.begin(),keys.end())),0,false}};}
public:
    KeyPlan(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);LogicalPlanDistinctKeys<KeyPlan>::Trace(v);fields_.Trace(v);}
    DistinctKeys keys()const{auto access=CurrentAccess::get();const auto values=FieldRead<Stored>::read(access,fields_.get<0>());return {values.begin(),values.end()};}
    int &calls()const{return fields_.get<1>();}bool &fail()const{return fields_.get<2>();}
private:mutable PlanningFields<Stored,int,bool>fields_;
};
template<> class DistinctKeyVisitor<KeyPlan> {
public:
    static DistinctKeys visit(const KeyPlan &plan, const DistinctKeyOptions &) {
        ++plan.calls();
        if (std::exchange(plan.fail(),false)) throw std::runtime_error("key inference failed");
        return plan.keys();
    }
};
}
namespace {
using namespace lemo::catalyst;
using namespace lemo::catalyst::detail;
using Expr = Expression::Ptr;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
class Probe final : public UnaryExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<bool>fields;};friend struct NodeFactory<Probe>;
    static GCArgs prepare(PlanningOwnerAccess &access,Expr child,bool random=false){return {capture_origin(),prepare_children(access,Children{child}),std::tuple<bool>(random)};}
public:
    Probe(PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{UnaryExpression::Trace(v);fields_.Trace(v);}
    bool nullable() const override { return child()->nullable(); }
    bool deterministic() const override { return !random() && child()->deterministic(); }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    std::string node_name() const override { return "Probe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &other) const override { return random() == dynamic_cast<const Probe &>(other).random(); }
    size_t parameter_hash() const override { return random(); }
    Ptr copy_with_children(Children children) const override { return make<Probe>(children.at(0), random()); }
private:
    bool random()const{return fields_.get<0>();}
    PlanningFields<bool>fields_;
};
void minimal_key_sets() {
    auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto b = make<AttributeReference>("b", duckdb::LogicalType::INTEGER);
    auto c = make<AttributeReference>("c", duckdb::LogicalType::INTEGER);
    const ExpressionSet ab({a, b}), ac({a, c}), only_a({a}), only_c({c});
    DistinctKeys keys{ab, ac};
    check(add_distinct_key(keys, only_a) == DistinctKeys{only_a}, "adding subset removes all supersets");
    check(add_distinct_key(keys, ExpressionSet({a, b, c})) == keys, "existing subset makes new key redundant");
    check(add_distinct_key(keys, ab) == keys, "duplicate does not grow key set");
    check(add_distinct_key(DistinctKeys{only_a}, only_c).size() == 2, "incomparable keys retained");
    const auto one_row = add_distinct_key(keys, ExpressionSet{});
    check(one_row.size() == 1 && one_row.count(ExpressionSet{}), "empty grouping key represents at most one row");
    check(add_distinct_key(one_row, ab) == one_row, "empty key dominates every nonempty key");
    check(DistinctKeys{}.empty() && !one_row.empty(), "no uniqueness information differs from empty grouping key");
    check(DistinctKeys{ab, ExpressionSet({b, a, a})}.size() == 1, "canonical key-set hashing is order independent");
}
void projection_and_aliases() {
    auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto b = make<AttributeReference>("b", duckdb::LogicalType::INTEGER);
    auto c = make<AttributeReference>("c", duckdb::LogicalType::INTEGER);
    auto d = make<Alias>(a, "aliased_a");
    auto e = make<Alias>(b, "aliased_b");
    const ExpressionSet ab({a, b});
    check(project_distinct_keys({ab}, {a}).empty(), "dropping part of composite key destroys uniqueness proof");
    check(project_distinct_keys({ab}, {a, b, c}) == DistinctKeys{ab}, "complete original key survives projection");
    check(project_distinct_keys({ab}, {a, b, d, e}) == DistinctKeys{ab, ExpressionSet({d->to_attribute(), e->to_attribute()})},
        "original and fully aliased keys both survive");
    check(project_distinct_keys({ab}, {a, e}) == DistinctKeys{ExpressionSet({a, e->to_attribute()})}, "partial aliases rewrite a composite key");
    check(project_distinct_keys({ExpressionSet{}}, {}) == DistinctKeys{ExpressionSet{}}, "global aggregate empty key survives empty projection");
    check(project_distinct_keys({}, {a, b}).empty(), "projection cannot invent uniqueness");
    auto cosmetic = a->with_name("renamed")->with_nullability(false);
    auto cosmetic_alias = make<Alias>(cosmetic, "alias");
    check(project_distinct_keys({ExpressionSet({a})}, {cosmetic_alias}) == DistinctKeys{ExpressionSet({cosmetic_alias->to_attribute()})},
        "alias matching uses canonical expression identity");
    auto unrelated = make<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    check(project_distinct_keys({ExpressionSet({a})}, {unrelated}).empty(), "same spelling with another ExprId is not a key");
    auto last_alias = make<Alias>(a, "last_alias");
    check(project_distinct_keys({ExpressionSet({a})}, {d, last_alias}) == DistinctKeys{ExpressionSet({last_alias->to_attribute()})},
        "duplicate aliases use source map's last representative; no invented alias combinations");
    auto f = make<Probe>(a);
    auto alias_f = make<Alias>(make<Probe>(a), "f");
    check(project_distinct_keys({ExpressionSet({f, b})}, {alias_f, b}) == DistinctKeys{ExpressionSet({alias_f->to_attribute(), b})},
        "deterministic expression key can be projected through canonical alias");
    auto random = make<Probe>(a, true);
    auto alias_random = make<Alias>(random, "random");
    check(project_distinct_keys({ExpressionSet({random})}, {alias_random}).empty(), "nondeterministic alias cannot establish uniqueness");
    check(project_distinct_keys({ExpressionSet({f})}, {d}).empty(), "nested alias rewrite alone does not make expression a projected attribute");
}
void lazy_configuration_and_retry() {
    auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    const DistinctKeys keys{ExpressionSet({a})};
    const DistinctKeyOptions enabled{}, disabled{false};
    auto off=make<KeyPlan>(keys);
    check(off->calls() == 0 && off->distinct_keys(disabled).empty() && off->calls() == 0, "disabled propagation does not invoke visitor");
    check(off->distinct_keys(enabled).empty() && off->calls() == 0, "lazy disabled value stays empty after config change");
    auto on=make<KeyPlan>(keys);
    check(on->distinct_keys(enabled) == keys && on->distinct_keys(disabled) == keys && on->calls() == 1, "first successful enabled call determines lazy value");
    auto failing=make<KeyPlan>(keys); failing->fail() = true;
    bool failed = false;
    try { failing->distinct_keys(enabled); } catch (const std::runtime_error &) { failed = true; }
    check(failed && failing->calls() == 1, "visitor error is propagated");
    check(failing->distinct_keys(disabled).empty() && failing->calls() == 1, "failed lazy initialization retries with current config");

}
void concurrent_owner_readers(lemo::execution::PlanningHeapHost &host){
    lemo::execution::PlanningRoot<const AttributeReference> attribute;
    auto root=host.export_root([&](PlanningOwnerAccess &access){
        auto a=make<AttributeReference>("concurrent",duckdb::LogicalType::INTEGER);attribute=access.export_root(a);
        return make<KeyPlan>(DistinctKeys{ExpressionSet({a})});
    });
    std::vector<std::thread>threads;std::atomic<int>correct{0};
    std::mutex failures_mutex;std::exception_ptr failure;
    for(int i=0;i<16;++i)threads.emplace_back([&]{try{
        const bool matches=host.invoke([&](PlanningOwnerAccess &access){
            auto plan=access.borrow(root);const DistinctKeys expected{ExpressionSet({access.borrow(attribute)})};
            return plan->distinct_keys({})==expected;
        });
        if(matches)++correct;
    }catch(...){std::lock_guard<std::mutex>lock(failures_mutex);if(!failure)failure=std::current_exception();}});
    for(auto &thread:threads)thread.join();if(failure)std::rethrow_exception(failure);
    const auto calls=host.invoke([&](PlanningOwnerAccess &access){return access.borrow(root)->calls();});
    check(correct==16 && calls==1,"Scala lazy val publishes one computation to all readers");
}

}

TEST(CatalystDistinctKeys, MinimalKeySets) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { minimal_key_sets(); });
}

TEST(CatalystDistinctKeys, ProjectionAndAliases) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { projection_and_aliases(); });
}

TEST(CatalystDistinctKeys, LazyConfigurationAndRetry) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { lazy_configuration_and_retry(); });
}

TEST(CatalystDistinctKeys, ConcurrentOwnerReaders) {
    lemo::execution::PlanningHeapHost host;
    concurrent_owner_readers(host);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
