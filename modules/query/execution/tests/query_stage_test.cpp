#include "gtest_runner.hpp"
#include "lemo/execution/adaptive/plan_adaptive_dynamic_pruning_filters.hpp"
#include "lemo/execution/dynamicpruning/plan_dynamic_pruning_filters.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/in_subquery_exec.hpp"
#include "lemo/execution/subquery_adaptive_broadcast_exec.hpp"
#include "lemo/execution/joins/hashed_relation_broadcast_mode.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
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
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/execution/adaptive/adaptive_planning_trace.hpp"
#include <string_view>
#include "lemo/execution/adaptive/broadcast_query_stage_exec.hpp"
#include "lemo/execution/adaptive/result_query_stage_exec.hpp"
#include "lemo/execution/adaptive/query_stage_id_generator.hpp"
#include <algorithm>
#include <array>
#include "lemo/execution/adaptive/logical_query_stage.hpp"
#include "lemo/execution/adaptive/logical_query_stage_strategy.hpp"
#include "lemo/execution/adaptive/aqe_propagate_empty_relation.hpp"
#include "lemo/execution/adaptive/dynamic_join_selection.hpp"
#include "lemo/execution/adaptive/adaptive_spark_plan_exec.hpp"
#include "lemo/execution/adaptive/adaptive_spark_plan_helper.hpp"
#include "lemo/execution/adaptive/insert_adaptive_spark_plan.hpp"
#include "lemo/execution/adaptive/invalid_aqe_plan_exception.hpp"
#include "lemo/execution/adaptive/stage_materialization_exception.hpp"
#include "lemo/execution/adaptive/aqe_utils.hpp"
#include "lemo/execution/adaptive/validate_spark_plan.hpp"
#include "lemo/execution/adaptive/adaptive_rules_holder.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/catalyst/plans/logical/return_answer.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "lemo/execution/adaptive/coalesce_shuffle_partitions.hpp"
#include "lemo/execution/reuse/reuse_exchange_and_subquery.hpp"
#include "lemo/execution/adaptive/shuffle_partitions_util.hpp"
#include "lemo/execution/adaptive/optimize_shuffle_with_local_read.hpp"
#include "lemo/execution/adaptive/optimize_skew_in_rebalance_partitions.hpp"
#include "lemo/execution/adaptive/optimize_skewed_join.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/plans/logical/empty_relation.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/analysis/planning_native_error.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/extended_analysis_exception.hpp"
#include "lemo/rdd/live_listener_bus.hpp"
#include "lemo/configuration/spark_conf.hpp"
#include <iostream>
#include <thread>
#include <atomic>
#include <type_traits>
#include <chrono>
#include <limits>

namespace stage_fixture { class Error; struct TestValue; class CountingPayload; class ShuffleRuntime; class BroadcastRuntime; }
namespace lemo::catalyst {
template<> struct NativeQualification<stage_fixture::Error> { static stage_fixture::Error prepare(stage_fixture::Error); static void validate(const stage_fixture::Error &) {} };
template<> struct NativeQualification<stage_fixture::TestValue> { static stage_fixture::TestValue prepare(stage_fixture::TestValue); static void validate(const stage_fixture::TestValue &) {} };
template<> struct NativeQualification<stage_fixture::CountingPayload> { static stage_fixture::CountingPayload prepare(stage_fixture::CountingPayload); static void validate(const stage_fixture::CountingPayload &) {} };
template<> struct NativeQualification<std::shared_ptr<stage_fixture::ShuffleRuntime>> {
    static std::shared_ptr<stage_fixture::ShuffleRuntime> prepare(std::shared_ptr<stage_fixture::ShuffleRuntime> value) { return value; }
    static void validate(const std::shared_ptr<stage_fixture::ShuffleRuntime> &);
};
template<> struct NativeQualification<std::shared_ptr<stage_fixture::BroadcastRuntime>> {
    static std::shared_ptr<stage_fixture::BroadcastRuntime> prepare(std::shared_ptr<stage_fixture::BroadcastRuntime> value) { return value; }
    static void validate(const std::shared_ptr<stage_fixture::BroadcastRuntime> &);
};
}
namespace stage_fixture {
namespace c = lemo::catalyst; namespace e = lemo::execution; namespace aq = e::adaptive;
using PP = e::SparkPlan::Ptr; using LP = c::LogicalPlan::Ptr;
using Attributes = e::SparkPlan::Attributes;
using Expressions = e::SparkPlan::Expressions;
using Children = e::SparkPlan::Children;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F &&action, int line = __builtin_LINE()) {
    bool rejected = false; try { action(); } catch (const std::exception &) { rejected = true; }
    if (!rejected)
        throw std::runtime_error("query_stage_test.cpp:" + std::to_string(line) +
            ": invalid planning materialization operation did not reject");
}
template<class T, class... Args> auto make(Args &&...args) {
    auto access = e::CurrentAccess::get();
    return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
template<class T, class U> auto cast(const e::PlanningBorrow<U> &value) { return e::CurrentAccess::get().cast<const T>(value); }
class Error final : public std::runtime_error, public c::PlanningNativeError<Error> {
public: using std::runtime_error::runtime_error;
};
struct TestValue { int value; };
template<class T> aq::NativeMaterializationResult native(T value) { return aq::NativeMaterializationResult::from(c::qualify_native(std::move(value))); }
auto close_failure(e::PlanningOwnerAccess &access) {
    return c::PlanningFailure::capture(access, std::make_exception_ptr(Error("materialization producer closed")));
}
class CountingPayload final {
public:
    static CountingPayload create() { return CountingPayload(std::make_shared<int>(0)); }
    CountingPayload(const CountingPayload &other) : copies_(other.copies_) { ++*copies_; }
    CountingPayload(CountingPayload &&) noexcept = default;
    int copies() const { return *copies_; }
private:
    explicit CountingPayload(std::shared_ptr<int> count) : copies_(std::move(count)) {}
    std::shared_ptr<int> copies_;
};
std::atomic<int> input_destructions{0}, stage_destructions{0};
// Test-only finalizer barrier. The finalizer touches native atomics only; it
// never dereferences another managed object or settles a producer itself.
class CollectionPause final : public e::PlanningHeapObject {
    struct GCArgs {};
    struct Prepared { GCArgs args; };
    friend struct c::NodeFactory<CollectionPause>;
    static Prepared prepare(e::PlanningOwnerAccess &) { return {{}}; }
public:
    CollectionPause(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    ~CollectionPause() override {
        entered=true;
        while(!resume.load())std::this_thread::yield();
    }
    inline static std::atomic<bool> entered{false},resume{false};
};
class Input final : public e::SparkPlan {
    using StoredAttributes = std::vector<cppgc::Member<const c::Attribute>>;
    using StoredChildren = std::vector<cppgc::Member<const e::SparkPlan>>;
    struct GCArgs { PreparedOrigin origin; std::tuple<StoredAttributes, StoredChildren, bool, bool, bool> fields; };
    struct Prepared { GCArgs args; };
    friend struct c::NodeFactory<Input>;
    static Prepared prepare(e::PlanningOwnerAccess &access, Attributes output, Children children = {}, bool columnar = true, bool row = false, bool qualified_broadcast = false) {
        return {{capture_origin(), {c::FieldCodec<Attributes>::store(access, output), c::FieldCodec<Children>::store(access, children), columnar, row, qualified_broadcast}}};
    }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkPlan(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    ~Input() override { ++input_destructions; }
    c::PlanningChildrenView<const e::SparkPlan> children() const override { return member_view(fields_.get<1>()); }
    Attributes output() const override { auto access=e::CurrentAccess::get(); return c::FieldRead<StoredAttributes>::read(access,fields_.get<0>()); }
    bool supports_columnar() const override { return fields_.get<2>(); }
    bool supports_row_based() const override { return fields_.get<3>(); }
    c::PartitioningPtr output_partitioning() const override { return c::SinglePartition::instance(); }
    c::SortOrder::Ordering output_ordering() const override {
        const auto attributes=output();
        return attributes.empty()?c::SortOrder::Ordering{}:c::SortOrder::Ordering{make<c::SortOrder>(attributes[0],c::SortDirection::ascending())};
    }
    mutable int rows=0,columns=0,broadcasts=0,cleanups=0,resets=0;
    void reset_metrics() const override { ++resets; e::SparkPlan::reset_metrics(); }
    void cleanup_resources() const override { ++cleanups; }
    std::string node_name() const override { return "StageInputFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { SparkPlan::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { return make<Input>(output(),std::move(children),supports_columnar(),supports_row_based(),fields_.get<4>()); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(),"fixture expressions"); auto view=children(); return copy_with_children({view.begin(),view.end()}); }
    bool same_parameters(const e::SparkPlan &other) const override {
        const auto &input=static_cast<const Input &>(other); return output()==input.output() && supports_columnar()==input.supports_columnar() && supports_row_based()==input.supports_row_based() && fields_.get<4>()==input.fields_.get<4>();
    }
    size_t parameter_hash() const override { return output().size(); }
    e::PlanningRDD::Ptr do_execute() const override { ++rows; return {}; }
    e::PlanningRDD::Ptr do_execute_columnar() const override { ++columns; return {}; }
    std::any do_execute_broadcast() const override {
        ++broadcasts;
        if(fields_.get<4>())return e::NativeBroadcastPayload::make(c::qualify_native(TestValue{23}));
        return std::string("opaque broadcast fixture");
    }
private:
    c::PlanningFields<StoredAttributes,StoredChildren,bool,bool,bool> fields_;
};
// Metadata-only LP permits source Statistics' unconstrained BigInt fallback.
class StageFallbackStats final : public c::LeafNode {
    struct GCArgs {
        PreparedOrigin origin;
        c::LeafLike<c::LogicalPlan>::PreparedChildren children;
        std::tuple<c::StatisticsStored> fields;
    };
    friend struct c::NodeFactory<StageFallbackStats>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, c::Statistics stats) {
        return {capture_origin(), c::LeafLike<c::LogicalPlan>::prepare_children(access, {}),
            {c::FieldCodec<c::Statistics>::store(access, std::move(stats))}};
    }
public:
    StageFallbackStats(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { LeafNode::Trace(v); fields_.Trace(v); }
    Attributes output() const override { return {}; }
    c::Statistics compute_stats(const c::StatisticsOptions &) const override {
        auto access = e::CurrentAccess::get(); return c::FieldRead<c::StatisticsStored>::read(access, fields_.get<0>());
    }
    std::string node_name() const override { return "StageFallbackStatsFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    c::LogicalPlan::Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(c::LogicalPlan::Children children) const override {
        if (!children.empty()) throw std::invalid_argument("statistics fixture is a leaf");
        return make<StageFallbackStats>(compute_stats({}));
    }
    Ptr copy_with_expressions(c::LogicalPlan::Expressions values) const override {
        if (!values.empty()) throw std::invalid_argument("statistics fixture has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const c::LogicalPlan &other) const override {
        return compute_stats({}) == static_cast<const StageFallbackStats &>(other).compute_stats({});
    }
    size_t parameter_hash() const override { return 0; } // Constant test hash still respects equality.
private:
    c::PlanningFields<c::StatisticsStored> fields_;
};
class ResultHandlerState final : public e::PlanningHeapObject {
    using GCArgs = std::tuple<cppgc::Member<const e::SparkPlan>,
        std::vector<cppgc::Member<const aq::MaterializationOutcome>>>;
    friend struct c::NodeFactory<ResultHandlerState>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, PP plan,
            std::vector<aq::MaterializationOutcome::Ptr> outcomes) {
        std::vector<cppgc::Member<const aq::MaterializationOutcome>> stored;
        for (const auto &outcome : outcomes) stored.push_back(access.member(outcome));
        return {access.member(plan), std::move(stored)};
    }
public:
    ResultHandlerState(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args)) {}
    ~ResultHandlerState() override { ++destroyed; }
    aq::MaterializationFuture invoke(PP plan) const {
        auto access = e::CurrentAccess::get();
        check(plan == access.local(fields_.get<0>()), "resultHandler receives the actual retained plan");
        const auto index = calls++ % fields_.get<1>().size();
        return aq::MaterializationFuture(access.local(fields_.get<1>().at(index)));
    }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    mutable size_t calls = 0;
    inline static std::atomic<size_t> destroyed{0};
private:
    c::PlanningFields<cppgc::Member<const e::SparkPlan>,
        std::vector<cppgc::Member<const aq::MaterializationOutcome>>> fields_;
};
void query_stage_id_scope() {
    e::PlanningHeapHost host;
    e::PlanningRoot<const aq::QueryStageIdGenerator> ids;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto source = make<aq::QueryStageIdGenerator>();
        check(source->next_id() == 0 && source->next_id() == 1, "controller Stage identity starts at zero and advances");
        ids = access.export_root(source);
    });
    host.collect();
    std::array<std::vector<int32_t>, 4> observed;
    std::array<std::thread, 4> callers;
    std::array<std::exception_ptr, 4> errors;
    for (size_t i = 0; i < callers.size(); ++i) callers[i] = std::thread([&, i] {
        try {
            for (size_t j = 0; j < 16; ++j) host.invoke([&](e::PlanningOwnerAccess &access) {
                observed[i].push_back(access.borrow(ids)->next_id());
            });
        } catch (...) { errors[i] = std::current_exception(); }
    });
    for (auto &caller : callers) caller.join();
    for (const auto &error : errors) if (error) std::rethrow_exception(error);
    std::vector<int32_t> all;
    for (const auto &group : observed) all.insert(all.end(), group.begin(), group.end());
    std::sort(all.begin(), all.end());
    check(all.size() == 64, "all controller owner requests returned an identity");
    for (size_t i = 0; i < all.size(); ++i)
        check(all[i] == int32_t(i + 2), "same controller never repeats IDs across caller threads or GC");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        check(access.borrow(ids)->next_id() == 66, "original controller keeps its position");
        check(make<aq::QueryStageIdGenerator>()->next_id() == 0, "another controller owns an independent ID sequence");
    });
    ids = {}; host.collect(); host.close();
}
void result_handler_stage() {
    e::PlanningHeapHost host;
    const auto destroyed = ResultHandlerState::destroyed.load();
    e::PlanningRoot<const aq::ResultQueryStageExec> root;
    aq::ResultQueryStageSubmission first, second, failure_submission;
    aq::MaterializationProducerGuard first_producer, second_producer;
    const auto expected_error = std::make_exception_ptr(Error("actual resultHandler failure"));
    uint64_t failure_identity = 0;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        const auto plan = make<Input>(e::SparkPlan::Attributes{});
        auto a = aq::MaterializationOutcome::from_signal(access, aq::NativeMaterializationSignal::create(), close_failure(access));
        auto b = aq::MaterializationOutcome::from_signal(access, aq::NativeMaterializationSignal::create(), close_failure(access));
        first_producer = aq::MaterializationProducerGuard::create(access, a);
        second_producer = aq::MaterializationProducerGuard::create(access, b);
        auto state = make<ResultHandlerState>(plan, std::vector<aq::MaterializationOutcome::Ptr>{a, b});
        auto handler = aq::ResultQueryStageExec::Handler::make(access, std::tuple{state},
            [](e::PlanningOwnerAccess &, const std::tuple<e::PlanningBorrow<const ResultHandlerState>> &captured, PP actual) {
                return std::get<0>(captured)->invoke(actual);
            });
        rejects([&] { (void)make<aq::ResultQueryStageExec>(81, plan, aq::ResultQueryStageExec::Handler{}); });
        auto stage = make<aq::ResultQueryStageExec>(81, plan, handler);
        auto other_handler = aq::ResultQueryStageExec::Handler::make(access, std::tuple{state},
            [](e::PlanningOwnerAccess &, const std::tuple<e::PlanningBorrow<const ResultHandlerState>> &captured, PP actual) {
                return std::get<0>(captured)->invoke(actual);
            });
        auto other_stage = make<aq::ResultQueryStageExec>(81, plan, other_handler);
        check(!stage->fast_equals(*other_stage), "Result stage identity retains its actual handler object");
        check(!stage->outcome() && !stage->is_materialized() && !stage->compute_stats(), "Result stage has no invented fixed outcome or initial publication");
        first = aq::ResultQueryStageSubmission::start(access, stage);
        second = aq::ResultQueryStageSubmission::start(access, stage);
        check(state->calls == 2 && !first.future().ready() && !second.future().ready(), "each materialization delegates to handler without a Stage once flag");
        rejects([&] { first.publish(); });
        auto clone = cast<aq::ResultQueryStageExec>(stage->clone());
        check(clone && clone->id() == 81 && clone->plan() == plan && !clone->is_materialized(), "Result clone retains handler/actual plan and resets publication");
        (void)clone->materialize();
        failure_submission = aq::ResultQueryStageSubmission::start(access, clone);
        check(state->calls == 4, "copy and explicit submissions never cache away handler calls");
        root = access.export_root(stage);
        auto failure = c::PlanningFailure::capture(access, expected_error);
        failure_identity = failure->identity();
        second_producer.failure(c::PlanningFailure::export_handle(access, failure));
    });
    host.collect();
    check(!first.future().ready() && second.future().ready(), "distinct handler Futures keep independent readiness across frames and GC");
    first_producer.success(native(TestValue{101}));
    host.invoke([&](e::PlanningOwnerAccess &access) {
        check(!access.borrow(root)->is_materialized(), "handler readiness does not publish Result stage");
    });
    first.publish(); first.publish();
    rejects([&] { second.publish(); });
    failure_submission.publish(); failure_submission.publish();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        const auto stage = access.borrow(root);
        check(stage->is_materialized() && !stage->has_failed() && stage->compute_stats()->is_runtime,
            "actual submission event publishes Result stage with source DUMMY runtime stats");
    });
    std::exception_ptr actual_error;
    try { (void)failure_submission.future().get(); } catch (...) { actual_error = std::current_exception(); }
    check(actual_error == expected_error && failure_identity != 0, "Result submission retains the exact handler error across publication and GC");
    check(first.future().get().get<TestValue>().value == 101, "Result submission carries actual handler value");
    root = {}; first = {}; second = {}; failure_submission = {};
    first_producer.close(); second_producer.close();
    host.collect();
    check(ResultHandlerState::destroyed.load() == destroyed + 1, "last explicit submission roots release the traced handler capture graph");
    host.close();
}
class Stage final : public aq::ExchangeQueryStageExec {
    struct GCArgs { GCBase base; std::tuple<c::StatisticsStored> fields; };
    struct Prepared { GCArgs args; };
    friend struct c::NodeFactory<Stage>;
    static Prepared prepare(e::PlanningOwnerAccess &access,int32_t id,PP plan,c::Statistics stats,
            aq::MaterializationOutcome::Ptr outcome,aq::MaterializationPublication::Ptr publication={}) {
        auto stored=c::FieldCodec<c::Statistics>::store(access,std::move(stats));
        return {{prepare_exchange(access,id,plan,plan->canonicalized(),"Stage",outcome,publication),{std::move(stored)}}};
    }
    c::Statistics statistics() const { auto access=e::CurrentAccess::get();return c::FieldRead<c::StatisticsStored>::read(access,fields_.get<0>()); }
public:
    Stage(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept : ExchangeQueryStageExec(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    ~Stage() override { ++stage_destructions; }
    mutable int submissions=0,cancellations=0,statistics_reads=0;
    mutable std::string reason;
    mutable bool fail_submit=false,fail_cancel=false,cancel_submit=false;
    c::Statistics get_runtime_statistics() const override { ++statistics_reads;return statistics(); }
    void publish(aq::NativeMaterializationResult value) const { publish_result(std::move(value)); }
    void publish_failure(c::PlanningFailure::Ptr failure) const { publish_error(failure); }
    int published_value() const { return publication()->result().get<TestValue>().value; }
    e::PlanningBorrow<const aq::ExchangeQueryStageExec> new_reuse_instance(int32_t id,Attributes output) const override {
        check(output==this->output(),"fixture reuses same output layout only");
        return make<Stage>(id,plan(),statistics(),outcome(),publication());
    }
    std::string node_name() const override { return "StageFixture"; }
    void Trace(cppgc::Visitor *visitor) const override { ExchangeQueryStageExec::Trace(visitor);fields_.Trace(visitor); }
protected:
    MaterializationFuture do_materialize() const override { ++submissions;if(cancel_submit)throw lemo::Cancelled();if(fail_submit)throw Error("synchronous materialize failure");return MaterializationFuture(outcome()); }
    void do_cancel(const std::string &value) const override { ++cancellations;reason=value;if(fail_cancel)throw Error("fixture cancellation error"); }
    Ptr copy_with_children(Children children) const override { check(children.empty(),"query stage remains leaf");return make<Stage>(id(),plan(),statistics(),outcome()); }
private:
    c::PlanningFields<c::StatisticsStored> fields_;
};
auto make_stage(int32_t id,PP plan,c::Statistics stats) {
    auto access=e::CurrentAccess::get();auto signal=aq::NativeMaterializationSignal::create();
    auto outcome=aq::MaterializationOutcome::from_signal(access,signal,close_failure(access));
    auto producer=aq::MaterializationProducerGuard::create(access,outcome);producer.success(native(TestValue{17}));
    return make<Stage>(id,plan,std::move(stats),outcome);
}
auto attribute() { return make<c::AttributeReference>("k",duckdb::LogicalType::INTEGER); }
class QualifiedBroadcastBackend final : public e::SparkPlanRDDBackend {
    struct GCArgs {};
    struct Prepared { GCArgs args; };
    friend struct c::NodeFactory<QualifiedBroadcastBackend>;
    static Prepared prepare(e::PlanningOwnerAccess &) { return {{}}; }
public:
    QualifiedBroadcastBackend(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : SparkPlanRDDBackend(access) {}
    BatchRDDPtr data_source(e::PlanningBorrow<const e::datasources::v2::BatchScanExec>) const override { throw std::logic_error("unused fixture scan"); }
    BatchRDDPtr project(e::PlanningBorrow<const e::ProjectExec>, BatchRDDPtr) const override { throw std::logic_error("unused fixture project"); }
    BatchRDDPtr filter(e::PlanningBorrow<const e::FilterExec>, BatchRDDPtr) const override { throw std::logic_error("unused fixture filter"); }
    std::any broadcast_exchange(e::PlanningBorrow<const e::exchange::BroadcastExchangeExec>, BatchRDDPtr) const override {
        ++calls;
        return e::NativeBroadcastPayload::make(c::qualify_native(TestValue{23}));
    }
    mutable int calls = 0;
};
void stage_contract() {
    static_assert(std::is_abstract_v<aq::QueryStageExec> && std::is_abstract_v<aq::ExchangeQueryStageExec>);
    auto access=e::CurrentAccess::get();auto k=attribute();auto input=make<Input>(e::SparkPlan::Attributes{k});
    c::ColumnStat column;column.distinct_count=7;
    c::Statistics raw(-12,c::BigInt(-4),c::AttributeMap<c::ColumnStat>({{k,column}}));
    auto stage=make_stage(41,input,raw);PP physical=stage;
    check(physical->id()==41 && stage->name()=="Stage-41","stage id overrides base physical id");
    check(stage->children().empty() && stage->plan()==input && stage->output()==input->output(),"stage hides retained plan from ordinary children");
    check(!stage->compute_stats() && stage->statistics_reads==0 && !stage->has_failed(),"unmaterialized stage has no runtime stats read");
    check(stage->materialize().get_ready().get<TestValue>().value==17,"materialization delegates source outcome");stage->materialize();
    check(stage->submissions==2 && !stage->is_materialized(),"base adds neither once flag nor automatic future completion publication");
    auto payload=CountingPayload::create();stage->publish(native(payload));const auto count=payload.copies();
    check(stage->is_materialized() && stage->compute_stats() && payload.copies()==count,"reading completion/statistics never copies native payload");
    auto reused=stage->new_reuse_instance(42,stage->output());stage->publish(native(aq::NativeMaterializationMapStats::null()));
    check(stage->is_materialized() && reused->is_materialized(),"Some(null) differs from pending and reuse sees shared publication");
    const auto stats=stage->compute_stats();
    check(stats && stats->size_in_bytes==0 && stats->row_count==c::BigInt(0) && stats->is_runtime && stats->attribute_stats.contains(*k),"runtime size/rows clipped without losing attribute stats");
    stage->publish_failure(c::PlanningFailure::capture(access,std::make_exception_ptr(Error("selected output failure"))));
    check(stage->has_failed() && reused->has_failed() && stage->is_materialized(),"abstract publication cells remain independent");
    stage->cancel("query cancelled");check(stage->cancellations==1 && stage->reason=="query cancelled","cancel delegates reason");
    check(stage->supports_columnar() && !stage->supports_row_based() && stage->output_ordering()[0]->fast_equals(*input->output_ordering()[0]),"capabilities and ordering delegate");
    stage->execute();stage->execute_columnar();stage->execute_broadcast_value();
    check(input->rows==1 && input->columns==1 && input->broadcasts==1,"three execution paths delegate retained plan");
    stage->cleanup_resources();check(input->cleanups==1,"cleanup delegates retained plan exactly once");
    auto clone=cast<Stage>(stage->clone());
    check(clone && clone->id()==41 && clone->plan()==input && clone->outcome()==stage->outcome() && !clone->is_materialized() && !clone->has_failed(),"clone retains source outcome and resets publication");
    check(stage->canonicalized()->fast_equals(*input->canonicalized()),"canonical identity uses frozen plan");
    auto pending=make_stage(44,input,c::Statistics(3));pending->fail_submit=true;
    rejects([&]{pending->materialize();});check(!pending->has_failed() && !pending->is_materialized(),"synchronous failure remains with AQE event owner");
    const auto native_input=make<Input>(e::SparkPlan::Attributes{k},e::SparkPlan::Children{},true,false,true);
    const auto native_stage=make_stage(45,native_input,c::Statistics(3));
    const auto forwarded=make_stage(46,native_stage,c::Statistics(3));
    check(std::any_cast<TestValue>(forwarded->execute_broadcast_value()).value==23 &&
        std::any_cast<TestValue>(forwarded->execute_broadcast_value()).value==23 && native_input->broadcasts==1,
        "nested QueryStages must preserve native payload qualification and the original broadcast cache");
    const auto backend=make<QualifiedBroadcastBackend>();
    const auto exchange=make<e::exchange::BroadcastExchangeExec>(c::IdentityBroadcastMode::instance(),make<Input>(Attributes{k}));
    exchange->bind_rdd_backend(backend);
    const auto reused_exchange=make<e::exchange::ReusedExchangeExec>(exchange->output(),exchange);
    check(std::any_cast<TestValue>(reused_exchange->execute_broadcast_value()).value==23 &&
        std::any_cast<TestValue>(reused_exchange->execute_broadcast_value()).value==23 && backend->calls==1,
        "ReusedExchange preserves qualified native payload and initializes the actual Exchange provider once");
}

class ShuffleRuntime final : public aq::ShuffleExchangeRuntime {
public:
    static std::shared_ptr<ShuffleRuntime> create(int32_t expected) {
        auto value=std::shared_ptr<ShuffleRuntime>(new ShuffleRuntime(expected));value->self_=value;return value;
    }
    bool owns_control_block(const std::shared_ptr<ShuffleRuntime> &value) const {
        const auto own=self_.lock();return own && own==value && !own.owner_before(value) && !value.owner_before(own);
    }
    aq::NativeMaterializationSignal signal() const override { return signal_; }
    aq::NativeMaterializationSignal submit_shuffle_job(const ShufflePtr &actual) override {
        check(actual->id()==expected_,"runtime submission lost actual Exchange identity");++submissions;
        if(fail_submit)throw Error("actual synchronous shuffle submit failure");
        if(!started_ && !cancelled_){started_=true;++jobs;}return signal_;
    }
    void cancel_shuffle_job(const ShufflePtr &actual,const std::string &reason) override {
        check(actual->id()==expected_,"runtime cancellation lost actual Exchange identity");++cancellations;cancel_reason=reason;cancelled_=true;
    }
    c::Statistics runtime_statistics(const ShufflePtr &actual) const override {
        check(actual->id()==expected_,"runtime statistics lost actual Exchange identity");++statistics_reads;return c::Statistics(8,row_count);
    }
    int32_t shuffle_id(const ShufflePtr &actual) const override { check(actual->id()==expected_,"Shuffle ID getter requires original Exchange");return expected_; }
    int32_t num_mappers(const ShufflePtr &actual) const override {
        check(actual->id() == expected_, "mapper count lost actual Exchange identity"); ++mapper_reads;
        if (!mapper_count) throw Error("fixture actual mapper count unavailable");
        return *mapper_count;
    }
    int32_t num_partitions(const ShufflePtr &actual) const override {
        check(actual->id() == expected_, "reducer count lost actual Exchange identity"); ++reducer_reads;
        if (!reducer_count) throw Error("fixture actual partitioner count unavailable");
        return *reducer_count;
    }
    std::vector<int64_t> map_sizes_for_reduce_id(const ShufflePtr &actual, int32_t shuffle, int32_t reducer) const override {
        check(actual->id() == expected_ && shuffle == expected_, "block sizes lost actual Shuffle identity");
        if (!sizes_by_reducer) throw Error("fixture map sizes provider unavailable");
        ++block_reads; requested_reducers.push_back(reducer); return sizes_by_reducer->at(reducer);
    }
    std::optional<std::vector<std::vector<int64_t>>> sizes_by_reducer;
    mutable int block_reads = 0;
    mutable std::vector<int32_t> requested_reducers;
    std::optional<int32_t> mapper_count, reducer_count;
    mutable int mapper_reads = 0, reducer_reads = 0;
    int submissions=0,jobs=0,cancellations=0;
    c::BigInt row_count = 7;
    mutable int statistics_reads=0;
    bool fail_submit=false;
    std::string cancel_reason;
private:
    explicit ShuffleRuntime(int32_t expected) : expected_(expected),signal_(aq::NativeMaterializationSignal::create()) {}
    int32_t expected_;
    aq::NativeMaterializationSignal signal_;
    std::weak_ptr<ShuffleRuntime> self_;
    bool started_=false,cancelled_=false;
};
struct ShuffleSource {
    ShuffleSource(int32_t id,e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> shuffle,PP canonical) {
        auto access=e::CurrentAccess::get();runtime=ShuffleRuntime::create(shuffle->id());
        outcome=aq::MaterializationOutcome::from_signal(access,runtime->signal(),close_failure(access));
        producer=aq::MaterializationProducerGuard::create(access,outcome);
        stage=make<aq::ShuffleQueryStageExec>(id,shuffle,canonical,aq::NativeShuffleRuntime::make(c::qualify_native(runtime)),outcome);
    }
    void finish(aq::NativeMaterializationMapStats value) { producer.success(native(std::move(value))); }
    void fail(std::exception_ptr value) {
        auto access=e::CurrentAccess::get();auto failure=c::PlanningFailure::capture(access,value);
        producer.failure(c::PlanningFailure::export_handle(access,failure));
    }
    std::shared_ptr<ShuffleRuntime> runtime;
    aq::MaterializationOutcome::Ptr outcome;
    aq::MaterializationProducerGuard producer;
    e::PlanningBorrow<const aq::ShuffleQueryStageExec> stage;
};
// Identity-only planning attachment: this fixture never exports Task data.
class StageReadView final : public e::PlanningRDD {
    using Inputs = std::vector<cppgc::Member<const e::PlanningRDD>>;
    using GCArgs = std::tuple<cppgc::Member<const e::SparkPlan>, Inputs>;
    friend struct c::NodeFactory<StageReadView>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, PP plan) { return {access.member(plan), {}}; }
public:
    StageReadView(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningRDD(access), fields_(std::move(args)) {}
    PP region() const override { return e::CurrentAccess::get().local(fields_.get<0>()); }
    BatchRDDPtr core() const override { throw Error("metadata Stage fixture must not export data"); }
    c::PlanningChildrenView<const e::PlanningRDD> inputs() const override { return member_view(fields_.get<1>()); }
    void Trace(cppgc::Visitor *v) const override { PlanningRDD::Trace(v); fields_.Trace(v); }
protected:
    void seal_for_execution() const override { throw Error("metadata Stage fixture must not seal data"); }
private:
    c::PlanningFields<cppgc::Member<const e::SparkPlan>, Inputs> fields_;
};
void ordinary_shuffle_reader() {
    auto access=e::CurrentAccess::get();auto k=attribute();auto input=make<Input>(e::SparkPlan::Attributes{k});
    auto shuffle=make<e::exchange::ShuffleExchangeExec>(make<c::HashPartitioning>(c::Expression::Children{k},2),input,e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS);
    ShuffleSource issued(70,shuffle,shuffle->canonicalized());
    const auto source=make<StageReadView>(shuffle),foreign=make<StageReadView>(shuffle);
    const auto stage=make<aq::ShuffleQueryStageExec>(70,shuffle,shuffle->canonicalized(),
        aq::NativeShuffleRuntime::make(c::qualify_native(issued.runtime)),issued.outcome,aq::MaterializationPublication::Ptr{},source);
    const auto reused=cast<aq::ShuffleQueryStageExec>(stage->new_reuse_instance(71,{attribute()}));
    check(stage->execute_columnar()==source && reused->execute()==source &&
        stage->execute()==source && reused->execute_columnar()==source,
        "ordinary and columnar Stage/reuse must share the registered reader regardless of entry order");
    const auto historical_backend=make<QualifiedBroadcastBackend>();
    shuffle->bind_rdd_backend(historical_backend);
    const auto suffix_backend=make<QualifiedBroadcastBackend>();
    stage->bind_rdd_backend(suffix_backend);
    auto suffix=make<e::ProjectExec>(e::ProjectExec::NamedList{stage->output().front()},stage);
    suffix->bind_rdd_backend(suffix_backend);
    check(stage->execute()==source,"suffix backend binding must retain the exact issued native Stage reader");
    shuffle->bind_rdd_backend(historical_backend);
    rejects([&] { shuffle->bind_rdd_backend(suffix_backend); });
    auto &runtime=static_cast<aq::ShuffleExchangeRuntime &>(*issued.runtime);
    rejects([&]{runtime.get_shuffle_rdd(shuffle,{},foreign,stage);});
    rejects([&]{runtime.get_shuffle_rdd(shuffle,{},source,input);});
    const auto other=make<e::exchange::ShuffleExchangeExec>(make<c::HashPartitioning>(c::Expression::Children{k},3),input,e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS);
    rejects([&]{runtime.get_shuffle_rdd(other,{},source,stage);});
    rejects([&]{runtime.get_shuffle_rdd(shuffle,e::PartitionSpecs{std::make_shared<const e::CoalescedPartitionSpec>(0,2,1)},source,stage);});
    check(issued.runtime->jobs==0 && input->rows==0,"ordinary reader view submitted or recomputed its source");
}
void concrete_shuffle_stage() {
    static_assert(!std::is_constructible_v<aq::NativeMaterializationMapStats, aq::ShuffleQueryStageExec::MapStatsPtr>);
    auto access=e::CurrentAccess::get();auto k=attribute();auto input=make<Input>(e::SparkPlan::Attributes{k});
    auto shuffle=make<e::exchange::ShuffleExchangeExec>(make<c::HashPartitioning>(c::Expression::Children{k},2),input,e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS,64);
    const auto canonical=shuffle->canonicalized();ShuffleSource source(61,shuffle,canonical);auto runtime=source.runtime;auto stage=source.stage;
    rejects([&] { (void)stage->new_reuse_instance(62, {}); });
    rejects([&] { (void)stage->new_reuse_instance(62, {k->with_nullability(false)}); });
    rejects([&] { (void)stage->new_reuse_instance(62, {k->with_data_type(duckdb::LogicalType::BIGINT)}); });
    check(runtime->submissions==0 && runtime->jobs==0,"constructing stage/outcome must not submit work");
    check(stage->shuffle()==shuffle && stage->plan()==shuffle && stage->children().empty() && stage->advisory_partition_size()==std::optional<int64_t>(64),"concrete Shuffle metadata differs");
    rejects([&]{stage->map_stats();});auto stats=aq::NativeMaterializationMapStats::create(7,{3,5});
    rejects([&]{aq::ShuffleQueryStageCompletion::success(*stage,stats);});
    check(!stage->is_materialized() && runtime->jobs==1,"pending submission was fabricated as publication");
    auto pending=stage->materialize();rejects([&]{pending.get_ready();});rejects([&]{pending.wait_for(std::chrono::seconds(1));});
    check(pending.wait_for(std::chrono::seconds(0))==std::future_status::timeout,"pending local future did not report timeout");
    stage->materialize();check(runtime->jobs==1 && runtime->submissions>=3 && !stage->is_materialized(),"stage added once flag or runtime submitted duplicate jobs");
    auto replacement=make<c::AttributeReference>("other",duckdb::LogicalType::INTEGER);
    auto reused=cast<aq::ShuffleQueryStageExec>(stage->new_reuse_instance(62,{replacement}));
    check(reused && reused->shuffle()==shuffle && reused->runtime()==runtime && reused->output()[0]==replacement && cast<e::exchange::ReusedExchangeExec>(reused->plan()),"reuse lost actual Shuffle/output remapping");
    check(reused->outcome()==stage->outcome(),"reuse changed submission outcome");source.finish(stats);
    check(pending.ready() && !stage->is_materialized() && !reused->is_materialized(),"ready outcome alone published AQE stage");
    auto foreign=aq::NativeMaterializationMapStats::create(7,{3,5});rejects([&]{aq::ShuffleQueryStageCompletion::success(*stage,foreign);});
    check(!stage->is_materialized(),"foreign equal-valued completion was accepted");
    aq::ShuffleQueryStageCompletion::success(*stage,stats);aq::ShuffleQueryStageCompletion::success(*stage,stats);aq::ShuffleQueryStageCompletion::success(*reused,stats);
    check(stage->map_stats()==stats.value() && reused->map_stats()==stats.value() && stats.value()->shuffle_id()==7 && stats.value()->bytes_by_partition_id()==std::vector<uint64_t>({3,5}),"typed MapStats or shared publication changed");
    const auto observed=stage->compute_stats();check(observed && observed->is_runtime && observed->size_in_bytes==8 && observed->row_count==c::BigInt(7) && runtime->statistics_reads==1,"runtime statistics did not delegate");
    auto clone=cast<aq::ShuffleQueryStageExec>(stage->clone());
    check(clone && clone->runtime()==runtime && clone->plan()==stage->plan() && clone->outcome()==stage->outcome() && !clone->is_materialized() && !clone->has_failed(),"clone must reset publication and retain actual source outcome");
    aq::ShuffleQueryStageCompletion::success(*clone,stats);check(clone->map_stats()==stats.value(),"clone cannot consume shared actual job");
    rejects([&]{aq::ShuffleQueryStageCompletion::failure(*stage,std::make_exception_ptr(Error("late")));});
    ShuffleSource null_source(63,shuffle,canonical);null_source.stage->materialize();const auto null_stats=aq::NativeMaterializationMapStats::null();null_source.finish(null_stats);
    aq::ShuffleQueryStageCompletion::success(*null_source.stage,null_stats);check(null_source.stage->is_materialized() && !null_source.stage->map_stats(),"typed null must differ from pending");
    ShuffleSource bad(64,shuffle,canonical);bad.stage->materialize();bad.producer.success(native(TestValue{17}));
    rejects([&]{aq::ShuffleQueryStageCompletion::success(*bad.stage,null_stats);});check(!bad.stage->is_materialized(),"wrong qualified native payload became MapStats");
    ShuffleSource failed(65,shuffle,canonical);failed.runtime->fail_submit=true;std::exception_ptr failure;
    try{failed.stage->materialize();}catch(...){failure=std::current_exception();}
    check(failure && !failed.stage->has_failed(),"synchronous submission failure bypassed AQE owner");failed.fail(failure);
    aq::ShuffleQueryStageCompletion::failure(*failed.stage,failure);aq::ShuffleQueryStageCompletion::failure(*failed.stage,failure);
    check(failed.stage->outcome()->failure()==failed.stage->error(),"submission and AQE failure should retain the same record");
    failed.runtime->fail_submit=false;rejects([&]{failed.finish(stats);});rejects([&]{aq::ShuffleQueryStageCompletion::success(*failed.stage,stats);});
    check(failed.stage->has_failed() && !failed.stage->is_materialized(),"late success revived failed publication");
    ShuffleSource cancelled(66,shuffle,canonical);cancelled.stage->cancel("cancel before submission");
    check(cancelled.runtime->cancellations==1 && cancelled.runtime->cancel_reason=="cancel before submission","cancel did not delegate reason");
    const auto cancel_error=std::make_exception_ptr(Error("cancel before submission"));cancelled.fail(cancel_error);auto cancelled_future=cancelled.stage->materialize();
    check(cancelled.runtime->jobs==0,"cancelled runtime started a job");std::exception_ptr observed_error;
    try{cancelled_future.get_ready();}catch(...){observed_error=std::current_exception();}
    check(observed_error==cancel_error && !cancelled.stage->has_failed(),"cancelled outcome changed original error or published AQE early");
    aq::ShuffleQueryStageCompletion::failure(*cancelled.stage,cancel_error);rejects([&]{aq::ShuffleQueryStageCompletion::success(*cancelled.stage,null_stats);});
    check(cancelled.stage->has_failed() && !cancelled.stage->is_materialized(),"cancelled stage accepted late success");
    rejects([&]{make<aq::ShuffleQueryStageExec>(67,input,canonical,aq::NativeShuffleRuntime::make(c::qualify_native(runtime)),source.outcome);});
    auto foreign_runtime=ShuffleRuntime::create(shuffle->id());rejects([&]{make<aq::ShuffleQueryStageExec>(67,shuffle,canonical,aq::NativeShuffleRuntime::make(c::qualify_native(foreign_runtime)),source.outcome);});
    rejects([&]{aq::NativeShuffleRuntime::make(c::qualify_native(std::shared_ptr<ShuffleRuntime>{}));});
    auto foreign_owner=std::shared_ptr<ShuffleRuntime>(runtime.get(),[](ShuffleRuntime *){});
    rejects([&]{aq::NativeShuffleRuntime::make(c::qualify_native(foreign_owner));});
    check(stage->canonicalized()->fast_equals(*canonical) && input->rows==0 && input->columns==0,"metadata stage executed data or changed canonical identity");
    std::weak_ptr<ShuffleRuntime> isolated;
    {ShuffleSource second(61,shuffle,canonical);isolated=second.runtime;check(!second.stage->is_materialized() && second.stage->runtime()!=runtime,"new execution inherited previous runtime/facts");}
    // This owner frame deliberately pins the stage; collection/release checks
    // are performed after frame exit by future_lifetime_contract below.
    check(!isolated.expired(),"managed stage provider vanished before its frame exited");
}

class BroadcastRuntime final : public aq::BroadcastExchangeRuntime {
public:
    static std::shared_ptr<BroadcastRuntime> create(int32_t expected) {
        auto value = std::shared_ptr<BroadcastRuntime>(new BroadcastRuntime(expected)); value->self_ = value; return value;
    }
    bool owns_control_block(const std::shared_ptr<BroadcastRuntime> &value) const {
        const auto own = self_.lock(); return own && own == value && !own.owner_before(value) && !value.owner_before(own);
    }
    aq::NativeMaterializationSignal signal() const override { return signal_; }
    aq::NativeMaterializationSignal submit_broadcast_job(const BroadcastPtr &actual) override {
        check(actual->id() == expected_, "Broadcast runtime lost actual Exchange identity"); ++submissions;
        if (fail_submit) throw Error("actual synchronous broadcast submit failure");
        if (!started_ && !cancelled_) { started_ = true; ++jobs; } return signal_;
    }
    void cancel_broadcast_job(const BroadcastPtr &actual, const std::string &reason) override {
        check(actual->id() == expected_, "Broadcast cancellation lost actual Exchange identity");
        ++cancellations; cancel_reason = reason; cancelled_ = true;
    }
    c::Statistics runtime_statistics(const BroadcastPtr &actual) const override {
        check(actual->id() == expected_, "Broadcast statistics lost actual Exchange identity"); return c::Statistics(8, c::BigInt(7));
    }
    int submissions = 0, jobs = 0, cancellations = 0;
    bool fail_submit = false;
    std::string cancel_reason;
private:
    explicit BroadcastRuntime(int32_t expected) : expected_(expected), signal_(aq::NativeMaterializationSignal::create()) {}
    const int32_t expected_;
    aq::NativeMaterializationSignal signal_;
    std::weak_ptr<BroadcastRuntime> self_;
    bool started_ = false, cancelled_ = false;
};
struct BroadcastSource {
    explicit BroadcastSource(e::PlanningBorrow<const e::exchange::BroadcastExchangeLike> broadcast) {
        auto access = e::CurrentAccess::get(); runtime = BroadcastRuntime::create(broadcast->id());
        outcome = aq::MaterializationOutcome::from_signal(access, runtime->signal(), close_failure(access));
        producer = aq::MaterializationProducerGuard::create(access, outcome);
        stage = make<aq::BroadcastQueryStageExec>(71, broadcast, broadcast->canonicalized(),
            aq::NativeBroadcastRuntime::make(c::qualify_native(runtime)), outcome);
    }
    std::shared_ptr<BroadcastRuntime> runtime;
    aq::MaterializationOutcome::Ptr outcome;
    aq::MaterializationProducerGuard producer;
    e::PlanningBorrow<const aq::BroadcastQueryStageExec> stage;
};
void concrete_broadcast_stage() {
    auto access = e::CurrentAccess::get(); auto k = attribute(); auto input = make<Input>(e::SparkPlan::Attributes{k});
    auto broadcast = make<e::exchange::BroadcastExchangeExec>(c::IdentityBroadcastMode::instance(), input);
    BroadcastSource source(broadcast); auto stage = source.stage;
    rejects([&] { (void)stage->new_reuse_instance(72, {k, k}); });
    rejects([&] { (void)stage->new_reuse_instance(72, {k->with_nullability(false)}); });
    rejects([&] { (void)stage->new_reuse_instance(72, {k->with_data_type(duckdb::LogicalType::BIGINT)}); });
    check(stage->broadcast() == broadcast && stage->plan() == broadcast && stage->children().empty() && source.runtime->jobs == 0,
        "Broadcast stage construction must retain metadata without submitting work");
    auto result = native(e::NativeBroadcastPayload::make(c::qualify_native(TestValue{23})));
    rejects([&] { aq::BroadcastQueryStageCompletion::success(*stage, result); });
    auto future = stage->materialize(); stage->materialize();
    check(!future.ready() && source.runtime->jobs == 1 && !stage->is_materialized(), "Broadcast repeated materialize must not duplicate jobs or publish readiness");
    auto replacement = make<c::AttributeReference>("other", duckdb::LogicalType::INTEGER);
    auto reused = cast<aq::BroadcastQueryStageExec>(stage->new_reuse_instance(72, {replacement}));
    check(reused && reused->broadcast() == broadcast && reused->runtime() == source.runtime && reused->outcome() == stage->outcome() &&
        reused->output()[0] == replacement && cast<e::exchange::ReusedExchangeExec>(reused->plan()), "Broadcast reuse lost source or output remapping");
    source.producer.success(result);
    check(future.ready() && !stage->is_materialized() && !reused->is_materialized(), "Broadcast submission completion must not publish AQE state");
    auto foreign = native(e::NativeBroadcastPayload::make(c::qualify_native(TestValue{23})));
    rejects([&] { aq::BroadcastQueryStageCompletion::success(*stage, foreign); });
    aq::BroadcastQueryStageCompletion::success(*stage, result); aq::BroadcastQueryStageCompletion::success(*reused, result);
    check(stage->is_materialized() && reused->is_materialized() && future.get_ready().same_instance(result), "Broadcast publication must share the actual submitted payload");
    check(stage->compute_stats()->is_runtime && stage->compute_stats()->row_count == c::BigInt(7), "Broadcast runtime statistics must delegate to actual Exchange");
    auto clone = cast<aq::BroadcastQueryStageExec>(stage->clone());
    check(clone && clone->outcome() == stage->outcome() && !clone->is_materialized() && !clone->has_failed(), "Broadcast clone must reset publication without replacing source outcome");
    aq::BroadcastQueryStageCompletion::success(*clone, result);
    rejects([&] { aq::BroadcastQueryStageCompletion::failure(*stage, std::make_exception_ptr(Error("late failure"))); });
    BroadcastSource failed(broadcast); auto failed_reuse = cast<aq::BroadcastQueryStageExec>(failed.stage->new_reuse_instance(73, {replacement}));
    failed.stage->cancel("cancel actual broadcast");
    check(failed.runtime->cancellations == 1 && failed.runtime->cancel_reason == "cancel actual broadcast", "Broadcast cancellation must preserve reason and actual source");
    auto error = std::make_exception_ptr(Error("actual broadcast failure")); auto failure = c::PlanningFailure::capture(access, error);
    failed.producer.failure(c::PlanningFailure::export_handle(access, failure));
    aq::BroadcastQueryStageCompletion::failure(*failed.stage, error);
    check(failed.stage->error() == failure && failed_reuse->error() == failure && !failed.stage->is_materialized(), "Broadcast failure/reuse must retain actual source error identity");
    rejects([&] { aq::BroadcastQueryStageCompletion::success(*failed.stage, result); });
    BroadcastSource wrong_payload(broadcast); auto wrong = native(TestValue{9}); wrong_payload.producer.success(wrong);
    rejects([&] { aq::BroadcastQueryStageCompletion::success(*wrong_payload.stage, wrong); });
    check(!wrong_payload.stage->is_materialized(), "Broadcast must reject other qualified native payload domains");
    BroadcastSource synchronous(broadcast); synchronous.runtime->fail_submit = true;
    rejects([&] { synchronous.stage->materialize(); });
    check(!synchronous.stage->has_failed() && !synchronous.stage->is_materialized(), "Broadcast synchronous submit failure belongs to the event owner");
    auto runtime = aq::NativeBroadcastRuntime::make(c::qualify_native(source.runtime));
    rejects([&] { make<aq::BroadcastQueryStageExec>(74, input, broadcast->canonicalized(), runtime, source.outcome); });
    rejects([&] { make<aq::BroadcastQueryStageExec>(74, broadcast, broadcast->canonicalized(), runtime, failed.outcome); });
    rejects([&] { aq::NativeBroadcastRuntime::make(c::qualify_native(std::shared_ptr<BroadcastRuntime>{})); });
    auto foreign_owner = std::shared_ptr<BroadcastRuntime>(source.runtime.get(), [](BroadcastRuntime *) {});
    rejects([&] { aq::NativeBroadcastRuntime::make(c::qualify_native(foreign_owner)); });
    check(stage->canonicalized()->fast_equals(*broadcast->canonicalized()) && input->rows == 0 && input->columns == 0,
        "Broadcast metadata contract must not execute its child or change canonical identity");
}

// The fixture only supplies the untranslated stage optimization/runtime
// dependencies. It never stands in for a production AQE controller.
class CreationSession final : public e::QueryExecutionSession {
    using GCArgs = std::tuple<c::QualifiedNative<c::NativeSQLConfLease>, cppgc::Member<const c::LocalRelationEvaluator>,
        cppgc::Member<const aq::AdaptiveRulesHolder>, cppgc::Member<const aq::CostEvaluator>, cppgc::Member<const e::SparkPlanner>>;
    friend struct c::NodeFactory<CreationSession>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::PlanningBorrow<const c::LocalRelationEvaluator> evaluator = {},
            aq::AdaptiveRulesHolder::Ptr rules = {}, aq::CostEvaluator::Ptr cost = {}) {
        return {c::qualify_native(c::NativeSQLConfLease::create()), access.member(evaluator), access.member(rules), access.member(cost), {}};
    }
public:
    CreationSession(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : QueryExecutionSession(access), fields_(std::move(args)) {}
    void Trace(cppgc::Visitor *visitor) const override { QueryExecutionSession::Trace(visitor); fields_.Trace(visitor); }
    auto configuration() const { return fields_.get<0>().get().get(); }
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override { return configuration(); }
    aq::AdaptiveRulesHolder::Ptr adaptive_rules_holder() const override {
        auto rules = c::CurrentAccess::get().local(fields_.get<2>());
        return rules ? rules : QueryExecutionSession::adaptive_rules_holder();
    }
    aq::AQEOptimizerInputs adaptive_optimizer_inputs() const override {
        auto evaluator = c::CurrentAccess::get().local(fields_.get<1>());
        if (!evaluator) return QueryExecutionSession::adaptive_optimizer_inputs();
        ++input_calls;
        aq::AQEOptimizerInputs inputs;
        inputs.local_relations = evaluator;
        return inputs;
    }
    aq::CostEvaluator::Ptr adaptive_cost_evaluator(const std::string &name) const override {
        ++custom_calls;
        custom_name = name;
        auto cost = c::CurrentAccess::get().local(fields_.get<3>());
        return cost ? cost : QueryExecutionSession::adaptive_cost_evaluator(name);
    }
    mutable size_t input_calls = 0, custom_calls = 0;
    mutable std::string custom_name;
    class Scope final : public ActiveScope {
        lemo::sql::internal::SQLConf::ExistingScope scope_;
    public:
        explicit Scope(lemo::sql::internal::SQLConf::Ptr conf) : scope_(std::move(conf)) {}
    };
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<Scope>(configuration()); }
    e::PlanningBorrow<const c::Analyzer> analyzer() const override { throw Error("unused creation fixture analyzer"); }
    e::PlanningBorrow<const c::Optimizer> optimizer() const override { throw Error("unused creation fixture optimizer"); }
    e::PlanningBorrow<const e::SparkPlanner> planner() const override {
        auto result = c::CurrentAccess::get().local(fields_.get<4>());
        if (!result) throw Error("unused creation fixture planner");
        return result;
    }
    void set_planner(e::PlanningBorrow<const e::SparkPlanner> planner) const { fields_.get<4>() = c::CurrentAccess::get().member(planner); }
    std::vector<e::PlanningBorrow<const c::Rule<e::SparkPlan>>> adaptive_subquery_preparations(e::PlanningBorrow<const aq::AdaptiveExecutionContext>) const override;
    int32_t adaptive_default_parallelism() const override { return 4; }
    LogicalRules plan_normalization_rules() const override { return {}; }
    LogicalPtr use_cached_data(LogicalPtr plan) const override { return plan; }
    bool unsupported_operation_check_enabled() const override { return false; }
    void check_for_batch(LogicalPtr) const override { throw Error("unused creation fixture batch checker"); }
    void analysis_error(e::PlanningBorrow<const e::QueryExecution>, c::PlanningFailure::Ptr) const override { throw Error("unused creation fixture analysis error"); }
private:
    mutable c::PlanningFields<c::QualifiedNative<c::NativeSQLConfLease>, cppgc::Member<const c::LocalRelationEvaluator>,
        cppgc::Member<const aq::AdaptiveRulesHolder>, cppgc::Member<const aq::CostEvaluator>, cppgc::Member<const e::SparkPlanner>> fields_;
};
class CreationPlan final : public aq::AdaptiveSparkPlanExec {
    struct GCArgs { BaseGCArgs base; std::tuple<std::vector<int>, cppgc::Member<const aq::ExchangeQueryStageExec>, bool> fields; };
    friend struct c::NodeFactory<CreationPlan>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, PP plan, aq::AdaptiveExecutionContext::Ptr context, aq::QueryStageIdGenerator::Ptr ids) {
        return {prepare_base(access, plan, context, ids, true), {{}, {}, false}};
    }
public:
    CreationPlan(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AdaptiveSparkPlanExec(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { AdaptiveSparkPlanExec::Trace(visitor); fields_.Trace(visitor); }
    using AdaptiveSparkPlanExec::create_query_stages;
    using AdaptiveSparkPlanExec::create_non_result_query_stages;
    using AdaptiveSparkPlanExec::new_query_stage;
    using AdaptiveSparkPlanExec::set_logical_link_for_new_query_stage;
    const auto &events() const { return fields_.get<0>(); }
    void bad_post(bool value) const { fields_.get<2>() = value; }
    void competitor(e::PlanningBorrow<const aq::ExchangeQueryStageExec> value) const { fields_.get<1>() = e::CurrentAccess::get().member(value); }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    PhysicalRules query_stage_optimizer_rules() const override { throw Error("creation-only fixture does not supply stage optimizer defaults"); }
    std::optional<e::PlanningBorrow<const c::Distribution>> required_distribution() const override { throw Error("creation-only fixture does not optimize"); }
    PP optimize_query_stage(PP plan, bool final) const override { fields_.get<0>().push_back(final ? 11 : 10); return plan; }
    PP apply_post_stage_creation_rules(PP plan, bool columnar) const override {
        fields_.get<0>().push_back(columnar ? 21 : 20);
        return fields_.get<2>() ? PP(make<Input>(plan->output())) : plan;
    }
    ShuffleStageRuntime shuffle_stage_runtime(e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> shuffle) const override {
        auto access = e::CurrentAccess::get(); fields_.get<0>().push_back(30);
        if (fields_.get<1>()) context()->cache_stage(shuffle->canonicalized(), access.local(fields_.get<1>()));
        auto runtime = ShuffleRuntime::create(shuffle->id());
        auto outcome = aq::MaterializationOutcome::from_signal(access, runtime->signal(), close_failure(access));
        auto producer = aq::MaterializationProducerGuard::create(access, outcome);
        producer.success(native(aq::NativeMaterializationMapStats::create(shuffle->id(), {1,2})));
        return {aq::NativeShuffleRuntime::make(c::qualify_native(runtime)), outcome};
    }
    BroadcastStageRuntime broadcast_stage_runtime(e::PlanningBorrow<const e::exchange::BroadcastExchangeLike> broadcast) const override {
        auto access = e::CurrentAccess::get(); fields_.get<0>().push_back(31);
        auto runtime = BroadcastRuntime::create(broadcast->id());
        auto outcome = aq::MaterializationOutcome::from_signal(access, runtime->signal(), close_failure(access));
        auto producer = aq::MaterializationProducerGuard::create(access, outcome);
        producer.success(native(e::NativeBroadcastPayload::make(c::qualify_native(TestValue{17}))));
        return {aq::NativeBroadcastRuntime::make(c::qualify_native(runtime)), outcome};
    }
    PP copy_with_children(Children) const override { throw Error("creation fixture wrapper is not copied"); }
    PP copy_with_expressions(Expressions) const override { throw Error("creation fixture wrapper is not copied"); }
    e::PlanningRDD::Ptr do_execute() const override { throw Error("creation fixture must not execute"); }
private:
    mutable c::PlanningFields<std::vector<int>, cppgc::Member<const aq::ExchangeQueryStageExec>, bool> fields_;
};
// Executes the real source optimizeQueryStage method with an explicit fixture
// rule sequence. This is not a replacement production default rule assembly.
class OptimizeStagePlan final : public aq::AdaptiveSparkPlanExec {
    using Rules = std::vector<cppgc::Member<const c::Rule<e::SparkPlan>>>;
    struct GCArgs { BaseGCArgs base; std::tuple<Rules, cppgc::Member<const c::Distribution>> fields; };
    friend struct c::NodeFactory<OptimizeStagePlan>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, PP input, aq::AdaptiveExecutionContext::Ptr context,
            PhysicalRules rules, e::PlanningBorrow<const c::Distribution> required = {}) {
        Rules stored;
        for (const auto &rule : rules) stored.push_back(access.member(rule));
        return {prepare_base(access, input, context, make<aq::QueryStageIdGenerator>()), {std::move(stored), access.member(required)}};
    }
public:
    OptimizeStagePlan(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AdaptiveSparkPlanExec(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    PP run(PP plan, bool final) const { return optimize_query_stage(plan, final); }
    void Trace(cppgc::Visitor *visitor) const override { AdaptiveSparkPlanExec::Trace(visitor); fields_.Trace(visitor); }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    PhysicalRules query_stage_optimizer_rules() const override {
        auto access = e::CurrentAccess::get(); PhysicalRules rules;
        for (const auto &rule : fields_.get<0>()) rules.push_back(access.local(rule));
        return rules;
    }
    std::optional<e::PlanningBorrow<const c::Distribution>> required_distribution() const override {
        if (!fields_.get<1>()) return {};
        return e::CurrentAccess::get().local(fields_.get<1>());
    }
    PP apply_post_stage_creation_rules(PP, bool) const override { throw Error("optimization-only fixture does not create stages"); }
    ShuffleStageRuntime shuffle_stage_runtime(e::PlanningBorrow<const e::exchange::ShuffleExchangeLike>) const override { throw Error("unused optimization runtime"); }
    BroadcastStageRuntime broadcast_stage_runtime(e::PlanningBorrow<const e::exchange::BroadcastExchangeLike>) const override { throw Error("unused optimization runtime"); }
    PP copy_with_children(Children) const override { throw Error("optimization fixture is not copied"); }
    PP copy_with_expressions(Expressions) const override { throw Error("optimization fixture is not copied"); }
    e::PlanningRDD::Ptr do_execute() const override { throw Error("optimization fixture must not execute"); }
private:
    c::PlanningFields<Rules, cppgc::Member<const c::Distribution>> fields_;
};
// Explicit fixture dependencies for the source replanning methods. No fixture
// rule sequence is installed as a production AQE default.
class ReplanTrace final : public e::PlanningHeapObject {
    struct GCArgs {}; friend struct c::NodeFactory<ReplanTrace>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    ReplanTrace(e::PlanningOwnerAccess &access,GCArgs &&) noexcept : PlanningHeapObject(access) {}
    std::vector<int> &events() const { return fields_.get<0>(); }
private:
    mutable c::PlanningFields<std::vector<int>> fields_{std::make_tuple(std::vector<int>{})};
};
class ReplanRule final : public c::Rule<e::SparkPlan> {
    struct GCArgs { int step; cppgc::Member<const ReplanTrace> trace; };
    friend struct c::NodeFactory<ReplanRule>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,int step,e::PlanningBorrow<const ReplanTrace> trace) { return {step,access.member(trace)}; }
public:
    ReplanRule(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept : Rule(access,std::string("aqe.fixture.replanPreparation"),true),fields_(std::make_tuple(args.step,args.trace)) {}
    void Trace(cppgc::Visitor *v) const override { Rule<e::SparkPlan>::Trace(v);fields_.Trace(v); }
    Ptr apply(const Ptr &plan) const override { c::CurrentAccess::get().local(fields_.get<1>())->events().push_back(fields_.get<0>());return plan; }
private:
    c::PlanningFields<int,cppgc::Member<const ReplanTrace>> fields_;
};
class ReplanStrategy final : public e::SparkStrategy {
    struct GCArgs { std::tuple<cppgc::Member<const e::SparkPlan>,int,cppgc::Member<const aq::LogicalQueryStageStrategy>> fields; };
    friend struct c::NodeFactory<ReplanStrategy>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,
            e::PlanningBorrow<const aq::LogicalQueryStageStrategy> stage_strategy = {}) {
        if (!stage_strategy) stage_strategy = make<aq::LogicalQueryStageStrategy>();
        return {{cppgc::Member<const e::SparkPlan>{}, 0, access.member(stage_strategy)}};
    }
public:
    ReplanStrategy(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept : SparkStrategy(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { SparkStrategy::Trace(v);fields_.Trace(v); }
    void candidate(PP plan={},int failure=0) const { auto access=c::CurrentAccess::get();fields_.get<0>()=access.member(plan);fields_.get<1>()=failure; }
    Candidates apply(const LP &plan) const override {
        auto access=c::CurrentAccess::get();
        if(fields_.get<1>()==1)throw aq::InvalidAQEPlanException("fixture invalid AQE candidate",plan);
        if(fields_.get<1>()==2)throw Error("fixture real planner error");
        if(auto answer=cast<c::ReturnAnswer>(plan))return {plan_later(answer->child())};
        if(fields_.get<0>())return {access.local(fields_.get<0>())};
        return access.local(fields_.get<2>())->apply(plan);
    }
private:
    mutable c::PlanningFields<cppgc::Member<const e::SparkPlan>,int,cppgc::Member<const aq::LogicalQueryStageStrategy>> fields_;
};
class ReplanPlanner final : public e::SparkPlanner {
    struct GCArgs { cppgc::Member<const ReplanStrategy> strategy; }; friend struct c::NodeFactory<ReplanPlanner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,e::PlanningBorrow<const ReplanStrategy> strategy) { return {access.member(strategy)}; }
public:
    ReplanPlanner(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept : SparkPlanner(access),fields_(std::make_tuple(args.strategy)) {}
    void Trace(cppgc::Visitor *v) const override { SparkPlanner::Trace(v);fields_.Trace(v); }
    std::vector<StrategyPtr> strategies() const override { return {c::CurrentAccess::get().local(fields_.get<0>())}; }
private:
    c::PlanningFields<cppgc::Member<const ReplanStrategy>> fields_;
};
class ReplanController final : public aq::AdaptiveSparkPlanExec {
    using StoredRules=std::vector<cppgc::Member<const c::Rule<e::SparkPlan>>>;
    struct GCArgs { BaseGCArgs base; std::tuple<cppgc::Member<const aq::AQEOptimizer>,cppgc::Member<const ReplanPlanner>,cppgc::Member<const aq::CostEvaluator>,StoredRules> fields; };
    friend struct c::NodeFactory<ReplanController>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,PP input,aq::AdaptiveExecutionContext::Ptr context,
            e::PlanningBorrow<const aq::AQEOptimizer> optimizer,e::PlanningBorrow<const ReplanPlanner> planner,
            aq::CostEvaluator::Ptr cost,e::PlanningBorrow<const ReplanTrace> trace) {
        StoredRules rules;for(int step:{1,2,3})rules.push_back(access.member(make<ReplanRule>(step,trace)));
        return {prepare_base(access,input,context,make<aq::QueryStageIdGenerator>()),{access.member(optimizer),access.member(planner),access.member(cost),std::move(rules)}};
    }
public:
    ReplanController(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept : AdaptiveSparkPlanExec(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override {
        AdaptiveSparkPlanExec::Trace(v); fields_.Trace(v); v->Trace(shuffle_source_);
    }
    void start(PP physical) const { initialize_replanning_state(physical); }
    void created(PP physical,StageList stages) const { record_created_stages({physical,false,std::move(stages)}); }
    LP logical() const { return current_logical_plan(); }
    StageList pending() const { return stages_to_replace(); }
    LP replace(LP logical,StageList stages) const { return replace_with_query_stages_in_logical_plan(logical,stages); }
    auto optimize(LP logical) const { return re_optimize(logical); }
    bool adopt() const { return replan_and_adopt(); }
    auto submit(PP physical,StageList stages) const { return materialize_new_stages({physical,false,std::move(stages)}); }
    auto advance(aq::ResultQueryStageExec::Handler handler) const { return process_materialization_events(handler); }
    auto continue_stages(aq::ResultQueryStageExec::Handler handler) const { return create_query_stages(handler,executed_plan(),false); }
    void retire(const std::vector<e::PlanningBorrow<const aq::ShuffleQueryStageExec>> &stages) const {
        retire_shuffle_stages(stages);
    }
    void bind_shuffle(e::PlanningBorrow<const aq::ShuffleQueryStageExec> source) const {
        shuffle_source_ = c::CurrentAccess::get().member(source);
    }
    mutable size_t final_updates = 0;
    mutable bool fail_final_update = false;
protected:
    void on_final_plan_update() const override {
        ++final_updates;
        if (fail_final_update) throw Error("fixture final plan notification failed");
    }
    e::PlanningBorrow<const aq::AQEOptimizer> replanning_optimizer() const override { return c::CurrentAccess::get().local(fields_.get<0>()); }
    e::PlanningBorrow<const e::SparkPlanner> replanning_planner() const override { return c::CurrentAccess::get().local(fields_.get<1>()); }
    aq::CostEvaluator::Ptr replanning_cost_evaluator() const override { return c::CurrentAccess::get().local(fields_.get<2>()); }
    PhysicalRules query_post_planner_strategy_rules() const override { return {c::CurrentAccess::get().local(fields_.get<3>()[0])}; }
    PhysicalRules preprocessing_rules() const override { return {c::CurrentAccess::get().local(fields_.get<3>()[1])}; }
    PhysicalRules query_stage_preparation_rules() const override { return {c::CurrentAccess::get().local(fields_.get<3>()[2])}; }
    PhysicalRules query_stage_optimizer_rules() const override { throw Error("not a production default stage optimizer fixture"); }
    std::optional<e::PlanningBorrow<const c::Distribution>> required_distribution() const override { return {}; }
    PP optimize_query_stage(PP plan,bool) const override { return plan; } // explicit stage-creation fixture dependency
    PP apply_post_stage_creation_rules(PP plan,bool) const override { return plan; }
    ShuffleStageRuntime shuffle_stage_runtime(e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> shuffle) const override {
        auto source = c::CurrentAccess::get().local(shuffle_source_);
        if (!source || source->shuffle() != shuffle) throw Error("unused or foreign fixture Shuffle runtime");
        auto runtime = std::dynamic_pointer_cast<ShuffleRuntime>(source->runtime());
        check(bool(runtime), "fixture requires its actual Shuffle runtime");
        return {aq::NativeShuffleRuntime::make(c::qualify_native(runtime)), source->outcome()};
    }
    BroadcastStageRuntime broadcast_stage_runtime(e::PlanningBorrow<const e::exchange::BroadcastExchangeLike>) const override { throw Error("unused fixture Broadcast runtime"); }
    PP copy_with_children(Children) const override { throw Error("replanning fixture not copied"); }
    PP copy_with_expressions(Expressions) const override { throw Error("replanning fixture not copied"); }
    e::PlanningRDD::Ptr do_execute() const override { throw Error("replanning fixture never executes rows"); }
private:
    mutable cppgc::Member<const aq::ShuffleQueryStageExec> shuffle_source_;
    c::PlanningFields<cppgc::Member<const aq::AQEOptimizer>,cppgc::Member<const ReplanPlanner>,cppgc::Member<const aq::CostEvaluator>,StoredRules> fields_;
};
// Supplies only execution-dependent roles, leaving the source default
// optimizer/cost/distribution/extension accessors under test.
class AssemblyPlan final : public aq::AdaptiveSparkPlanExec {
    using Rules = aq::InsertAdaptiveSparkPlan::Rules;
    using StoredRules = c::FieldCodec<Rules>::Stored;
    struct GCArgs { BaseGCArgs base; StoredRules preprocessing; };
    friend struct c::NodeFactory<AssemblyPlan>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, PP input, aq::AdaptiveExecutionContext::Ptr context, bool subquery = false, Rules preprocessing = {}) {
        return {prepare_base(access, input, context, make<aq::QueryStageIdGenerator>(), false, subquery), c::FieldCodec<Rules>::store(access, preprocessing)};
    }
public:
    AssemblyPlan(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : AdaptiveSparkPlanExec(access, std::move(args.base)), preprocessing_(std::make_tuple(std::move(args.preprocessing))) {}
    Rules preprocessing() const { auto access=c::CurrentAccess::get(); return c::FieldRead<StoredRules>::read(access, preprocessing_.get<0>()); }
    void Trace(cppgc::Visitor *v) const override { AdaptiveSparkPlanExec::Trace(v); preprocessing_.Trace(v); }
    auto optimizer() const { return replanning_optimizer(); }
    auto cost() const { return replanning_cost_evaluator(); }
    auto distribution() const { return required_distribution(); }
    auto post_rules() const { return query_post_planner_strategy_rules(); }
    auto preparation_rules() const { return query_stage_preparation_rules(); }
    auto stage_rules() const { return query_stage_optimizer_rules(); }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    e::PlanningBorrow<const aq::AdaptiveSparkPlanExec> copy_with_input_plan(PP input) const override {
        return make<AssemblyPlan>(input, context(), is_subquery(), preprocessing());
    }
    PhysicalRules preprocessing_rules() const override { return preprocessing(); }
    PP apply_post_stage_creation_rules(PP, bool) const override { throw Error("fixture has no native post-stage runtime"); }
    ShuffleStageRuntime shuffle_stage_runtime(e::PlanningBorrow<const e::exchange::ShuffleExchangeLike>) const override { throw Error("fixture has no actual Shuffle binding"); }
    BroadcastStageRuntime broadcast_stage_runtime(e::PlanningBorrow<const e::exchange::BroadcastExchangeLike>) const override { throw Error("fixture has no actual Broadcast binding"); }
    PP copy_with_children(Children) const override { throw Error("assembly fixture is not copied"); }
    PP copy_with_expressions(Expressions) const override { throw Error("assembly fixture is not copied"); }
    e::PlanningRDD::Ptr do_execute() const override { throw Error("assembly fixture does not execute rows"); }
private:
    c::PlanningFields<StoredRules> preprocessing_;
};
// This host supplies only the concrete runtime-dependent constructor. The
// actual InsertAdaptiveSparkPlan rule owns all eligibility and subquery logic.
auto insertion_factory(e::PlanningOwnerAccess &access, e::PlanningBorrow<const ReplanTrace> trace) {
    using Capture = std::tuple<e::PlanningBorrow<const ReplanTrace>>;
    return aq::InsertAdaptiveSparkPlan::Factory::make(access, Capture{trace},
        +[](e::PlanningOwnerAccess &, const Capture &capture, PP input, aq::AdaptiveExecutionContext::Ptr context,
                aq::InsertAdaptiveSparkPlan::Rules rules, bool subquery) -> e::PlanningBorrow<const aq::AdaptiveSparkPlanExec> {
            std::get<0>(capture)->events().push_back(subquery ? 1 : 0);
            return make<AssemblyPlan>(input, context, subquery, std::move(rules));
        });
}
std::vector<e::PlanningBorrow<const c::Rule<e::SparkPlan>>> CreationSession::adaptive_subquery_preparations(
        e::PlanningBorrow<const aq::AdaptiveExecutionContext> context) const {
    auto access = c::CurrentAccess::get();
    return {make<aq::InsertAdaptiveSparkPlan>(context, insertion_factory(access, make<ReplanTrace>()))};
}
class DppStrategy final : public e::SparkStrategy {
    struct GCArgs {}; friend struct c::NodeFactory<DppStrategy>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    DppStrategy(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : SparkStrategy(access) {}
    Candidates apply(const LP &plan) const override {
        if (auto answer = cast<c::ReturnAnswer>(plan)) return {plan_later(answer->child())};
        if (auto aggregate = cast<c::Aggregate>(plan)) {
            using SortAggregate = e::aggregate::SortAggregateExec;
            SortAggregate::NamedList groups;
            Expressions distribution;
            for (auto group : aggregate->grouping_expressions()) {
                auto alias = cast<c::Alias>(group);
                check(bool(alias), "DPP fallback groups by named pruning keys");
                groups.push_back(alias);
                distribution.push_back(alias->child());
            }
            auto child = make<Input>(aggregate->child()->output());
            child->set_logical_link(aggregate->child());
            return {make<SortAggregate>(distribution, false, std::nullopt, std::move(groups),
                SortAggregate::AggregateList{}, Attributes{}, 0, aggregate->aggregate_expressions(), child)};
        }
        return {};
    }
};
class DppPlanner final : public e::SparkPlanner {
    struct GCArgs { cppgc::Member<const DppStrategy> strategy; }; friend struct c::NodeFactory<DppPlanner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) { return {access.member(make<DppStrategy>())}; }
public:
    DppPlanner(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkPlanner(access), strategy_(args.strategy) {}
    std::vector<StrategyPtr> strategies() const override { return {c::CurrentAccess::get().local(strategy_)}; }
    void Trace(cppgc::Visitor *v) const override { SparkPlanner::Trace(v); v->Trace(strategy_); }
private:
    cppgc::Member<const DppStrategy> strategy_;
};
class StageMetricContext final : public lemo::SparkContext {
public:
    StageMetricContext() : bus_(std::make_shared<lemo::scheduler::LiveListenerBus>(std::make_shared<lemo::SparkConf>(false))) {}
    int32_t new_rdd_id() override { throw Error("metric fixture does not create RDDs"); }
    std::shared_ptr<lemo::ContextCleaner> cleaner() const override { return {}; }
    std::shared_ptr<lemo::scheduler::LiveListenerBus> listener_bus() const override { return bus_; }
    std::shared_ptr<lemo::LocalProperties> get_local_properties() const override { return properties_; }
    void set_local_properties(std::shared_ptr<lemo::LocalProperties> value) override { properties_ = std::move(value); }
private:
    const std::shared_ptr<lemo::scheduler::LiveListenerBus> bus_;
    std::shared_ptr<lemo::LocalProperties> properties_ = std::make_shared<lemo::LocalProperties>();
};
void adaptive_insertion_and_helpers() {
    lemo::test::initialize_planner_conf();
    auto access = c::CurrentAccess::get();
    auto k = attribute();
    auto logical = make<c::LocalRelation>(Attributes{k});
    auto input = make<Input>(Attributes{k}); input->set_logical_link(logical);
    auto session = make<CreationSession>();
    auto strategy = make<ReplanStrategy>(); strategy->candidate(input);
    session->set_planner(make<ReplanPlanner>(strategy));
    auto context = make<aq::AdaptiveExecutionContext>(session, make<e::QueryExecution>(session, logical));
    auto trace = make<ReplanTrace>();
    auto rule = make<aq::InsertAdaptiveSparkPlan>(context, insertion_factory(access, trace));
    check(!session->configuration()->adaptive_force_apply(), "source forceApply defaults to false");
    check(rule->apply(input) == input && trace->events().empty(), "AQE skips a plain plan without exchange, distribution requirement, cache or subquery");
    session->configuration()->set_conf_string("spark.sql.adaptive.forceApply", "true");
    auto wrapped = cast<AssemblyPlan>(rule->apply(input));
    check(wrapped && wrapped->input_plan() == input && wrapped->context() == context && !wrapped->is_subquery() &&
        wrapped->preprocessing().size() == 1 && cast<aq::PlanAdaptiveSubqueries>(wrapped->preprocessing()[0]),
        "forceApply constructs the real controller with its retained preprocessing rule");
    auto same_subquery_input = make<AssemblyPlan>(input,context,true);
    check(wrapped->fast_equals(*same_subquery_input) && wrapped->hash_code() == same_subquery_input->hash_code(),
        "source adaptive equality and hash depend only on inputPlan, including across isSubquery values");
    using NoCapture = std::tuple<>;
    auto dropping_factory = aq::InsertAdaptiveSparkPlan::Factory::make(access, NoCapture{},
        +[](e::PlanningOwnerAccess &, const NoCapture &, PP plan, aq::AdaptiveExecutionContext::Ptr ctx,
                aq::InsertAdaptiveSparkPlan::Rules, bool subquery) -> e::PlanningBorrow<const aq::AdaptiveSparkPlanExec> {
            return make<AssemblyPlan>(plan, ctx, subquery);
        });
    auto dropping_rule = make<aq::InsertAdaptiveSparkPlan>(context, dropping_factory);
    bool dropped_rules_rejected = false;
    try { (void)dropping_rule->apply(input); } catch (const std::logic_error &) { dropped_rules_rejected = true; }
    check(dropped_rules_rejected, "controller construction must retain the source preprocessing rules for later reoptimization");
    session->configuration()->set_conf_string("spark.sql.adaptive.enabled", "false");
    const auto count = trace->events().size();
    check(rule->apply(input) == input && trace->events().size() == count, "disabled AQE precedes forceApply and avoids controller creation");
    session->configuration()->set_conf_string("spark.sql.adaptive.enabled", "true");
    auto unsigned_input = make<Input>(Attributes{k});
    check(rule->apply(unsigned_input) == unsigned_input, "forceApply cannot bypass the required actual logical link");
    // Set only the parent's own source link, leaving its child unsigned.
    auto missing_parent = make<Input>(Attributes{k}, e::SparkPlan::Children{make<Input>(Attributes{k})});
    missing_parent->set_tag_value(e::SparkPlan::LOGICAL_PLAN_TAG, LP(logical));
    check(rule->apply(missing_parent) == missing_parent, "source recursively checks each child's logical link");
    session->configuration()->set_conf_string("spark.sql.adaptive.forceApply", "false");
    auto sub = cast<aq::AdaptiveSparkPlanExec>(rule->compile_subquery(logical));
    check(sub && sub->context() == context && sub->is_subquery(), "subquery compilation shares the original context and forces AQE eligibility");
    auto pruning = make<c::DynamicPruningSubquery>(k, logical, Expressions{k}, std::vector<int32_t>{0}, true, c::ExprId(7101));
    auto filter = make<e::FilterExec>(make<c::And>(pruning, pruning), input); filter->set_logical_link(logical);
    trace->events().clear();
    auto parent = cast<AssemblyPlan>(rule->apply(filter));
    auto preprocessing = parent ? cast<aq::PlanAdaptiveSubqueries>(parent->preprocessing()[0]) : nullptr;
    check(preprocessing && preprocessing->subquery_map().size() == 1 && trace->events() == std::vector<int>({1,0}),
        "one ExprId compiles once and the actual preprocessing map is retained by its parent controller");
    using Helper = aq::AdaptiveSparkPlanHelper;
    auto nested = Helper::subqueries_all(parent);
    check(nested.size() == 2 && !Helper::collect_leaves(parent).empty(), "adaptive traversal includes both subquery occurrences without deduplicating shared expressions");
    const auto found = Helper::collect_first<PP>(parent, [&](PP node) -> std::optional<PP> { return node == input ? std::optional<PP>(node) : std::nullopt; });
    check(found && *found == input && Helper::find(parent, [&](PP node) { return node == input; }) == input,
        "adaptive find and collectFirst enter the retained plan of an AQE leaf");
    auto shuffle = make<e::exchange::ShuffleExchangeExec>(make<c::HashPartitioning>(Expressions{k},4),input);
    ShuffleSource source(7102,shuffle,shuffle->canonicalized());
    auto outer = make<AssemblyPlan>(source.stage,context);
    auto order = Helper::map_plans<PP>(outer, [](PP node) { return node; });
    check(order == std::vector<PP>({outer,source.stage,shuffle,input}) && outer->collect_leaves().size() == 1,
        "adaptive preorder traverses Stage plan while the ordinary tree still treats AQE as a leaf");
    std::vector<PP> reverse; Helper::foreach_up(outer,[&](PP node) { reverse.push_back(node); });
    check(reverse == std::vector<PP>({input,shuffle,source.stage,outer}) && Helper::strip_aqe_plan(outer) == source.stage,
        "adaptive postorder and stripAQEPlan retain the source Stage boundary");
    auto streaming_logical = make<c::LocalRelation>(Attributes{k}, e::PlanningBorrow<const c::LocalRelationData>{}, true);
    auto unsupported = make<c::DynamicPruningSubquery>(k, streaming_logical, Expressions{k}, std::vector<int32_t>{0}, true, c::ExprId(7103));
    auto unsupported_filter = make<e::FilterExec>(unsupported,input); unsupported_filter->set_logical_link(logical);
    strategy->candidate(make<Input>(Attributes{k}));
    trace->events().clear();
    check(rule->apply(unsupported_filter) == unsupported_filter && trace->events().empty(),
        "an unsupported streaming subquery falls back to the exact original parent before preprocessing");
    using Empty = std::tuple<>;
    auto result_handler = aq::ResultQueryStageExec::Handler::make(access, Empty{},
        +[](e::PlanningOwnerAccess &,const Empty &,PP) -> aq::MaterializationFuture { throw Error("reset must not invoke the Result handler"); });
    auto result = make<aq::ResultQueryStageExec>(7104,input,result_handler);
    auto result_root = make<AssemblyPlan>(result,context);
    const auto resets = input->resets; result_root->reset_metrics();
    check(input->resets == resets+1 && aq::AdaptiveSparkPlanHelper::strip_aqe_plan(result_root) == input,
        "virtual resetMetrics and stripAQEPlan cross the actual AQE/Result non-child plan edges");
    auto map_stats = aq::NativeMaterializationMapStats::create(source.runtime->shuffle_id(shuffle),{10,20,30,40});
    source.finish(map_stats); aq::ShuffleQueryStageCompletion::success(*source.stage,map_stats);
    StageMetricContext metrics_context;
    auto read = make<aq::AQEShuffleReadExec>(source.stage,e::PartitionSpecs{
        std::make_shared<const e::CoalescedPartitionSpec>(0,2,30),
        std::make_shared<const e::PartialReducerPartitionSpec>(2,0,1,15),
        std::make_shared<const e::PartialReducerPartitionSpec>(2,1,2,15),
        std::make_shared<const e::CoalescedPartitionSpec>(3,4,40)});
    read->send_driver_metrics(metrics_context); const auto metrics = read->metrics(metrics_context);
    check(metrics.at("numPartitions")->value()==4 && metrics.at("numSkewedPartitions")->value()==1 &&
        metrics.at("numSkewedSplits")->value()==2 && metrics.at("numCoalescedPartitions")->value()==1 &&
        metrics.at("partitionDataSize")->value()==100, "source read metrics count distinct skew reducers, splits, coalesced intervals and per-spec bytes");
    check(read->metrics().at("numPartitions")==metrics.at("numPartitions"), "source SQL metrics retain their original registered handles");
    strategy->candidate({},2); bool actual_error = false;
    try { (void)rule->apply(filter); } catch(const Error &) { actual_error = true; }
    check(actual_error, "real subquery planner failures are not mistaken for the dedicated unsupported fallback");
}

void adaptive_dpp_planning() {
    lemo::test::initialize_planner_conf();
    auto k = make<c::AttributeReference>("key", duckdb::LogicalType::BIGINT);
    auto probe_key = make<c::AttributeReference>("probe_key", duckdb::LogicalType::BIGINT);
    auto logical = make<c::LocalRelation>(Attributes{k});
    auto build = make<Input>(Attributes{k}); build->set_logical_link(logical);
    auto probe = make<Input>(Attributes{probe_key});
    auto session = make<CreationSession>(); session->set_planner(make<DppPlanner>());
    auto context = make<aq::AdaptiveExecutionContext>(session, make<e::QueryExecution>(session, logical));
    auto adaptive = make<AssemblyPlan>(build, context, true);
    auto bound = c::BindReferences::bind_references(Expressions{k}, c::AttributeSeq(build->output()));
    auto exchange = make<e::exchange::BroadcastExchangeExec>(make<e::joins::HashedRelationBroadcastMode>(bound), build);
    auto join = make<e::joins::BroadcastHashJoinExec>(Expressions{probe_key}, Expressions{k}, make<c::Inner>(), c::BuildRight,
        std::optional<c::Expression::Ptr>{}, probe, exchange);
    auto root = make<AssemblyPlan>(join, context);
    auto rule = make<aq::PlanAdaptiveDynamicPruningFilters>(root);
    auto predicate = [&](bool only) {
        auto subquery = make<e::SubqueryAdaptiveBroadcastExec>("dpp", std::vector<int32_t>{0}, only, logical, Expressions{k}, adaptive);
        auto in = make<e::InSubqueryExec>(probe_key, subquery, c::ExprId(401), e::InSubqueryRuntime::Ptr{}, false);
        return make<e::FilterExec>(make<c::DynamicPruningExpression>(in), probe);
    };
    auto input = predicate(true);
    session->configuration()->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.enabled", "false");
    check(rule->apply(input) == input, "DPP off preserves exact plan and avoids binding or planning");
    session->configuration()->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true");
    auto changed = cast<e::FilterExec>(rule->apply(input));
    auto dynamic = cast<c::DynamicPruningExpression>(changed->condition());
    auto in = cast<e::InSubqueryExec>(dynamic->child());
    auto broadcast = in ? cast<e::SubqueryBroadcastExec>(in->plan()) : nullptr;
    auto copied = broadcast ? cast<AssemblyPlan>(broadcast->child()) : nullptr;
    check(copied && copied != adaptive && copied->context() == context && copied->is_subquery() &&
        cast<e::exchange::BroadcastExchangeExec>(copied->input_plan()) && in->expr_id() == c::ExprId(401) &&
        in->is_dynamic_pruning() && !in->values(), "reuse branch creates fresh copied controller and resets predicate state");
    session->configuration()->set_conf_string("spark.sql.exchange.reuse", "false");
    auto dropped = cast<e::FilterExec>(rule->apply(input));
    check(cast<c::DynamicPruningExpression>(dropped->condition())->child()->fast_equals(*c::Literal::true_literal()),
        "only-in-broadcast falls back to true when reuse is disabled");
    auto fallback = cast<e::FilterExec>(rule->apply(predicate(false)));
    auto fallback_in = cast<e::InSubqueryExec>(cast<c::DynamicPruningExpression>(fallback->condition())->child());
    auto ordinary = cast<e::SubqueryExec>(fallback_in->plan());
    auto standalone = ordinary ? cast<AssemblyPlan>(ordinary->child()) : nullptr;
    auto aggregate = standalone ? cast<c::Aggregate>(standalone->input_plan()->logical_link()) : nullptr;
    check(standalone && standalone->context() == context && !standalone->is_subquery() && aggregate &&
        aggregate->grouping_expressions().size() == 1 && aggregate->aggregate_expressions().size() == 1 &&
        cast<e::aggregate::SortAggregateExec>(standalone->input_plan()),
        "independent DPP uses normal AQE insertion for a real grouped aggregate with the shared context");
    const auto logical_pruning = make<c::DynamicPruningSubquery>(
        probe_key, logical, Expressions{k}, std::vector<int32_t>{0}, false, c::ExprId(402));
    const auto native_input = make<e::FilterExec>(logical_pruning, probe);
    const auto native_rule = make<e::dynamicpruning::PlanDynamicPruningFilters>(session, true, context);
    const auto native_filter = cast<e::FilterExec>(native_rule->apply(native_input));
    const auto native_in = cast<e::InSubqueryExec>(
        cast<c::DynamicPruningExpression>(native_filter->condition())->child());
    const auto native_subquery = native_in ? cast<e::SubqueryExec>(native_in->plan()) : nullptr;
    const auto native_controller = native_subquery ? cast<AssemblyPlan>(native_subquery->child()) : nullptr;
    check(native_controller && native_controller->context() == context && !native_subquery->max_num_rows() &&
        native_in->is_dynamic_pruning() && native_in->expr_id() == c::ExprId(402) && !native_in->values(),
        "native DPP preparation preserves the query Context and defers complete key collection");
    session->configuration()->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.enabled", "false");
    check(native_rule->apply(native_input) == native_input, "native DPP preparation honors the SQL switch");
    rejects([&] { broadcast->execute_collect(); });
    rejects([&] { ordinary->execute_collect(); });
    check(build->rows == 0 && build->columns == 0 && probe->rows == 0, "DPP planning does not execute or collect data");
}
class RuntimeExtension final : public c::Rule<c::LogicalPlan> {
    struct GCArgs {};
    friend struct c::NodeFactory<RuntimeExtension>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    RuntimeExtension(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : Rule(access, "aqe.fixture.RuntimeExtension") {}
    Ptr apply(const Ptr &plan) const override { ++calls; return plan; }
    mutable size_t calls = 0;
};
void adaptive_assembly_dependencies() {
    lemo::test::initialize_planner_conf();
    auto access = c::CurrentAccess::get();
    duckdb::DuckDB database(nullptr);
    auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    auto k = attribute();
    auto other = make<c::AttributeReference>("other", duckdb::LogicalType::INTEGER);
    auto lp = make<c::LocalRelation>(c::LogicalPlan::Attributes{k, other});
    auto input = make<Input>(Attributes{k, other}); input->set_logical_link(lp);
    auto trace = make<ReplanTrace>();
    auto prep = make<ReplanRule>(1, trace), stage = make<ReplanRule>(2, trace), post = make<ReplanRule>(3, trace);
    auto runtime = make<RuntimeExtension>();
    auto holder = make<aq::AdaptiveRulesHolder>(aq::AdaptiveRulesHolder::PhysicalRules{prep},
        aq::AdaptiveRulesHolder::LogicalRules{runtime}, aq::AdaptiveRulesHolder::PhysicalRules{stage},
        aq::AdaptiveRulesHolder::PhysicalRules{post});
    check(holder->query_stage_prep_rules()[0] == prep && holder->runtime_optimizer_rules()[0] == runtime &&
        holder->query_stage_optimizer_rules()[0] == stage && holder->query_post_planner_strategy_rules()[0] == post,
        "source holder preserves the four distinct ordered extension groups");
    rejects([&] { make<aq::AdaptiveRulesHolder>(aq::AdaptiveRulesHolder::PhysicalRules{{}}); });
    auto evaluator = make<lemo::NativeLocalRelationEvaluator>(connection);
    auto session = make<CreationSession>(evaluator, holder);
    auto context = make<aq::AdaptiveExecutionContext>(session, make<e::QueryExecution>(session, lp));
    auto controller = make<AssemblyPlan>(input, context);
    const auto preparations = controller->preparation_rules();
    const std::vector<std::string> preparation_names{
        "RemoveRedundantProjects", "EnsureRequirements", "InsertSortForLimitAndOffset",
        "ValidateSparkPlan", "ReplaceHashWithSortAgg", "RemoveRedundantSorts",
        "RemoveRedundantWindowGroupLimits", "OptimizeSkewedJoin"};
    check(preparations.size() == preparation_names.size() + 1 && preparations.back() == prep,
        "built-in preparations precede ordered Session extensions");
    for (size_t i = 0; i < preparation_names.size(); ++i) {
        const auto name = preparations[i]->rule_name();
        check(name.substr(name.find_last_of('.') + 1) == preparation_names[i], "source stage preparation order");
    }
    check(controller->preparation_rules() == preparations, "one retained preparation list per controller");
    const auto stage_rules = controller->stage_rules();
    const std::vector<std::string> stage_names{"PlanAdaptiveDynamicPruningFilters", "ReuseAdaptiveSubquery",
        "OptimizeSkewInRebalancePartitions", "CoalesceShufflePartitions", "OptimizeShuffleWithLocalRead"};
    check(stage_rules.size() == 6 && stage_rules.back() == stage, "complete stage optimizer precedes Session extensions");
    for (size_t i = 0; i < stage_names.size(); ++i) {
        auto name = stage_rules[i]->rule_name();
        check(name.substr(name.find_last_of('.') + 1) == stage_names[i], "source stage optimizer order");
    }
    check(controller->stage_rules() == stage_rules, "stage optimizer rules retain controller-local identity");
    auto optimizer = controller->optimizer();
    check(controller->optimizer() == optimizer && session->input_calls == 1 &&
        controller->post_rules() == aq::AdaptiveRulesHolder::PhysicalRules{post},
        "default controller retains one actual optimizer and obtains post-planner extensions from its Session");
    auto row = make<c::OneRowRelation>();
    optimizer->execute(row);
    check(runtime->calls > 0, "Session runtime extension is appended to the actual default AQEOptimizer batches");
    auto cost = controller->cost();
    check(cast<aq::SimpleCostEvaluator>(cost) && controller->cost() == cost && session->custom_calls == 0,
        "unconfigured source default chooses and retains SimpleCostEvaluator");
    auto skew_join = make<e::joins::SortMergeJoinExec>(Expressions{k}, Expressions{other},
        make<c::Inner>(), std::nullopt, input, input, true);
    auto forced_session = make<CreationSession>(evaluator, holder);
    forced_session->configuration()->set_conf_string("spark.sql.adaptive.forceOptimizeSkewedJoin", "true");
    auto forced_context = make<aq::AdaptiveExecutionContext>(forced_session, make<e::QueryExecution>(forced_session, lp));
    auto forced_controller = make<AssemblyPlan>(input, forced_context);
    auto forced = forced_controller->cost();
    check(cast<aq::SimpleCost>(forced->evaluate_cost(skew_join))->value() == -(int64_t(1) << 32) &&
        cast<aq::SimpleCost>(cost->evaluate_cost(skew_join))->value() == 0,
        "default evaluator construction consumes the actual force-skew SQLConf flag");
    forced_session->configuration()->set_conf_string("spark.sql.adaptive.forceOptimizeSkewedJoin", "false");
    check(forced_controller->cost() == forced && cast<aq::SimpleCost>(forced->evaluate_cost(skew_join))->value() < 0,
        "source evaluator captures its force-skew setting once per controller");
    auto empty_session = make<CreationSession>();
    check(empty_session->adaptive_rules_holder() == empty_session->adaptive_rules_holder() &&
        empty_session->adaptive_rules_holder()->query_stage_prep_rules().empty(),
        "empty Session extensions retain their stable holder without claiming empty default rules");
    auto missing_context = make<aq::AdaptiveExecutionContext>(empty_session, make<e::QueryExecution>(empty_session, lp));
    rejects([&] { make<AssemblyPlan>(input, missing_context)->optimizer(); });
    empty_session->configuration()->set_conf_string("spark.sql.adaptive.customCostEvaluatorClass", "missing.CustomCost");
    rejects([&] { make<AssemblyPlan>(input, missing_context)->cost(); });
    check(empty_session->custom_calls == 1 && empty_session->custom_name == "missing.CustomCost",
        "missing configured evaluator is requested exactly and never silently replaced by SimpleCostEvaluator");
    auto custom = make<aq::SimpleCostEvaluator>(true);
    auto custom_session = make<CreationSession>(evaluator, holder, custom);
    custom_session->configuration()->set_conf_string("spark.sql.adaptive.customCostEvaluatorClass", "example.CustomCost");
    auto custom_context = make<aq::AdaptiveExecutionContext>(custom_session, make<e::QueryExecution>(custom_session, lp));
    auto custom_controller = make<AssemblyPlan>(input, custom_context);
    check(custom_controller->cost() == custom && custom_controller->cost() == custom && custom_session->custom_calls == 1 &&
        custom_session->custom_name == "example.CustomCost", "custom evaluator provider preserves its returned object and construction-once semantics");

    auto hash = make<c::HashPartitioning>(c::Expression::Children{k}, 5);
    const auto shuffle = [&](e::exchange::ShuffleOrigin origin) {
        auto plan = make<e::exchange::ShuffleExchangeExec>(hash, input, origin); plan->set_logical_link(lp); return plan;
    };
    auto by_num = shuffle(e::exchange::ShuffleOrigin::REPARTITION_BY_NUM);
    auto by_col = shuffle(e::exchange::ShuffleOrigin::REPARTITION_BY_COL);
    auto required = aq::AQEUtils::get_required_distribution(by_num);
    auto clustered = cast<c::ClusteredDistribution>(*required);
    check(clustered && clustered->required_num_partitions() == std::optional<int32_t>(5) && clustered->clustering()[0] == k,
        "explicit root Hash repartition count is retained in the required clustered distribution");
    auto col_distribution = aq::AQEUtils::get_required_distribution(by_col);
    check(cast<c::ClusteredDistribution>(*col_distribution) && !(*col_distribution)->required_num_partitions(),
        "repartition by columns preserves keys without freezing a reducer count");
    auto project = make<e::ProjectExec>(e::ProjectExec::NamedList{k}, by_num);
    auto projected = aq::AQEUtils::get_required_distribution(project);
    check(projected && cast<c::ClusteredDistribution>(*projected), "visible repartition keys survive a Project");
    auto dropped = make<e::ProjectExec>(e::ProjectExec::NamedList{other}, by_num);
    check(!aq::AQEUtils::get_required_distribution(dropped), "Project hiding any repartition key returns None, preserving user repartition in EnsureRequirements");
    auto filter = make<e::FilterExec>(make<c::Literal>(duckdb::Value::BOOLEAN(true)), by_num);
    auto sort = make<e::SortExec>(c::SortOrder::Ordering{make<c::SortOrder>(k,c::SortDirection::ascending())}, false, filter);
    check(bool(cast<c::ClusteredDistribution>(*aq::AQEUtils::get_required_distribution(sort))),
        "Filter and local Sort retain the effective user repartition");
    auto global_sort = make<e::SortExec>(c::SortOrder::Ordering{make<c::SortOrder>(k,c::SortDirection::ascending())}, true, by_num);
    check(cast<c::UnspecifiedDistribution>(*aq::AQEUtils::get_required_distribution(global_sort)) &&
        cast<c::UnspecifiedDistribution>(*aq::AQEUtils::get_required_distribution(shuffle(e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS))),
        "global Sort and non-user Exchange stop root repartition discovery");
    auto dropped_controller = make<AssemblyPlan>(dropped, context);
    check(!dropped_controller->distribution(), "default controller retains None separately from Unspecified");
    auto subquery = make<AssemblyPlan>(dropped, context, true);
    check(bool(cast<c::UnspecifiedDistribution>(*subquery->distribution())), "subquery always requests Unspecified distribution");
    auto same_main = make<AssemblyPlan>(dropped, context);
    check(dropped_controller->fast_equals(*same_main) && dropped_controller->hash_code() == same_main->hash_code() &&
        dropped_controller->fast_equals(*subquery) && dropped_controller->hash_code() == subquery->hash_code() &&
        dropped_controller->canonicalized()->fast_equals(*subquery->canonicalized()),
        "source adaptive equality/hash ignore the subquery flag and canonicalization delegates to inputPlan");
    session->configuration()->set_conf_string("spark.sql.requireAllClusterKeysForDistribution", "true");
    auto strict = make<AssemblyPlan>(by_num, context);
    check(cast<c::ClusteredDistribution>(*strict->distribution())->require_all_cluster_keys(),
        "required distribution captures the actual Session requireAllClusterKeys setting");
    session->configuration()->set_conf_string("spark.sql.requireAllClusterKeysForDistribution", "false");
    check(cast<c::ClusteredDistribution>(*strict->distribution())->require_all_cluster_keys(),
        "controller retains its construction-time required distribution");

    auto broadcast = make<e::exchange::BroadcastExchangeExec>(c::IdentityBroadcastMode::instance(), input);
    BroadcastSource source(broadcast);
    auto validate = make<aq::ValidateSparkPlan>();
    bool actual_invalid = false;
    try { validate->apply(source.stage); }
    catch (const aq::InvalidAQEPlanException &error) {
        actual_invalid = error.plan() == source.stage && std::string(error.what()) == "Invalid broadcast query stage";
    }
    check(actual_invalid, "invalid broadcast stage throws the source typed error retaining the actual offending plan");
    auto legal = make<e::joins::BroadcastNestedLoopJoinExec>(input, source.stage, c::BuildRight, make<c::Inner>());
    check(validate->apply(legal) == legal, "direct broadcast build stage is accepted without descending into its internal plan");
    auto illegal = make<e::joins::BroadcastNestedLoopJoinExec>(source.stage, input, c::BuildRight, make<c::Inner>());
    rejects([&] { validate->apply(illegal); });
    auto hidden = make<Input>(Attributes{k, other}, Children{source.stage});
    rejects([&] { validate->apply(make<e::joins::BroadcastNestedLoopJoinExec>(input, hidden, c::BuildRight, make<c::Inner>())); });
    auto direct_hash = make<e::joins::BroadcastHashJoinExec>(c::Expression::Children{k}, c::Expression::Children{k},
        make<c::Inner>(), c::BuildRight, std::optional<c::Expression::Ptr>{}, input, source.stage);
    check(validate->apply(direct_hash) == direct_hash, "direct BHJ build stage is also legal");
    auto illegal_hash = direct_hash->with_new_children({source.stage, input});
    rejects([&] { validate->apply(illegal_hash); });
    check(input->rows == 0 && input->columns == 0 && source.runtime->jobs == 0,
        "assembly dependencies and validation do not execute rows or submit broadcast jobs");
}
void adaptive_assembly_lifetime() {
    lemo::test::initialize_planner_conf();
    duckdb::DuckDB database(nullptr);
    std::weak_ptr<duckdb::Connection> connection;
    e::PlanningHeapHost host;
    e::PlanningRoot<const AssemblyPlan> root;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto lease = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
        connection = lease.get();
        auto extension = make<RuntimeExtension>();
        auto holder = make<aq::AdaptiveRulesHolder>(aq::AdaptiveRulesHolder::PhysicalRules{},
            aq::AdaptiveRulesHolder::LogicalRules{extension});
        auto session = make<CreationSession>(make<lemo::NativeLocalRelationEvaluator>(lease), holder);
        auto k = attribute();
        auto lp = make<c::LocalRelation>(c::LogicalPlan::Attributes{k});
        auto input = make<Input>(Attributes{k}); input->set_logical_link(lp);
        auto context = make<aq::AdaptiveExecutionContext>(session, make<e::QueryExecution>(session, lp));
        auto controller = make<AssemblyPlan>(input, context);
        (void)controller->optimizer(); (void)controller->cost(); (void)controller->distribution();
        (void)controller->preparation_rules(); (void)controller->stage_rules();
        root = access.export_root(controller);
    });
    host.collect();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto controller = access.borrow(root);
        auto session = cast<CreationSession>(controller->context()->session());
        auto extension = cast<RuntimeExtension>(session->adaptive_rules_holder()->runtime_optimizer_rules()[0]);
        check(controller->stage_rules().size() == 5 && controller->stage_rules()[0]->rule_name() ==
            "org.apache.spark.sql.execution.adaptive.PlanAdaptiveDynamicPruningFilters",
            "controller-to-DPP cycle and all stage rules survive collection");
        const auto preparations = controller->preparation_rules();
        check(preparations.size() == 8 && preparations.back()->rule_name() ==
            "org.apache.spark.sql.execution.adaptive.OptimizeSkewedJoin",
            "complete retained preparation rules survive collection across frames");
        auto row = make<c::OneRowRelation>();
        check(controller->optimizer()->execute(row)->fast_equals(*row) && session->input_calls == 1 && extension->calls > 0,
            "controller retains the same native optimizer and traced Session runtime extensions across collection");
        check(bool(cast<aq::SimpleCost>(controller->cost()->evaluate_cost(controller->input_plan()))) &&
            bool(cast<c::UnspecifiedDistribution>(*controller->distribution())),
            "cached evaluator and required distribution remain usable across owner frames");
    });
    check(!connection.expired(), "live AQE assembly root retains its native collaborators");
    root.reset(); host.collect();
    check(connection.expired(), "last controller root releases Session, extensions, cached optimizer and native Connection");
    host.close();
}
void adaptive_replanning_core() {
    lemo::test::initialize_planner_conf();auto access=c::CurrentAccess::get();
    duckdb::DuckDB database(nullptr);auto native_connection=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    auto session=make<CreationSession>();auto conf=session->configuration();
    aq::AQEOptimizerInputs inputs;inputs.local_relations=make<lemo::NativeLocalRelationEvaluator>(native_connection);
    auto optimizer=make<aq::AQEOptimizer>(c::NativeSQLConfLease::acquire(conf),inputs);
    auto k=attribute();auto lp=make<c::LocalRelation>(c::LogicalPlan::Attributes{k});
    auto input=make<Input>(Attributes{k});input->set_logical_link(lp);
    auto context=make<aq::AdaptiveExecutionContext>(session,make<e::QueryExecution>(session,lp));
    auto strategy=make<ReplanStrategy>();auto planner=make<ReplanPlanner>(strategy);auto trace=make<ReplanTrace>();
    auto cost=make<aq::SimpleCostEvaluator>(false);
    auto controller=make<ReplanController>(input,context,optimizer,planner,cost,trace);
    auto stage=make_stage(990,input,c::Statistics(80,c::BigInt(10)));stage->set_logical_link(lp);
    controller->start(stage);controller->created(stage,{stage});
    auto replaced=cast<aq::LogicalQueryStage>(controller->replace(lp,{stage}));
    check(replaced && replaced->physical_spark_plan()==stage,"replacement wraps exact current Stage");
    (void)replaced->stats({});stage->publish(native(TestValue{1}));
    using Timing = aq::AdaptivePlanningTrace;
    struct Observations {
        int plans = 0, failed_plans = 0, rules = 0, comparisons = 0;
        bool named = true;
    } observed;
    const auto collect = [](const Timing::Record &record, void *context) noexcept {
        auto &counts = *static_cast<Observations *>(context);
        const std::string_view phase(record.phase);
        if (phase == "physical_plan") {
            if (record.completed) ++counts.plans;
            else ++counts.failed_plans;
        } else if (phase == "physical_rule") {
            ++counts.rules;
            counts.named &= record.completed && record.rule &&
                std::string_view(record.rule) == "aqe.fixture.replanPreparation";
        } else if (phase == "compare_and_adopt") {
            ++counts.comparisons;
        }
    };
    Timing::Scope observer(collect, &observed);
    auto candidate=controller->optimize(replaced);
    check(observed.plans == 1 && observed.rules == 3 && observed.named && observed.comparisons == 0,
        "reoptimization observes each physical rule once before any cost decision");
    check(candidate && candidate->physical==stage && replaced->stats({}).is_runtime && replaced->stats({}).row_count==c::BigInt(10),
        "stats invalidation sees real publication and actual LogicalQueryStageStrategy returns same Stage");
    check(trace->events()==std::vector<int>({1,2,3}),"source post-planner then preprocessing then stage-preparation order");
    rejects([&]{input->set_logical_link(replaced);}); // scope must not remain open
    auto wrapped=make<Input>(Attributes{k},Children{stage});strategy->candidate(wrapped);
    trace->events().clear();
    check(controller->adopt() && controller->executed_plan()==wrapped && controller->logical()!=lp && controller->pending().empty(),
        "equal cost structurally changed plan installs paired logical and physical plans and clears gap");
    check(!stage->get_tag_value(aq::AdaptiveSparkPlanExec::TEMP_LOGICAL_PLAN_TAG),"accepted plan cleans Stage temp tags");
    auto logical_before=controller->logical();auto physical_before=controller->executed_plan();
    check(observed.plans == 2 && observed.comparisons == 1, "accepted candidate has one cost decision");
    {
        Timing::Scope disabled(nullptr);
        check(!controller->adopt() && controller->logical()==logical_before && controller->executed_plan()==physical_before,
            "equal cost same structure does not install again");
        check(observed.plans == 2 && observed.rules == 6 && observed.comparisons == 1,
            "disabled nested scope must not report to the outer observer");
    }
    auto expensive=make<e::exchange::ShuffleExchangeExec>(c::SinglePartition::instance(),wrapped);
    strategy->candidate(expensive);
    check(!controller->adopt() && controller->logical()==logical_before && controller->executed_plan()==physical_before,
        "source higher Shuffle count rejects without changing paired plans");
    strategy->candidate(stage);check(controller->adopt() && controller->executed_plan()==stage,"equal cost different candidate remains eligible");
    controller->created(stage,{stage});strategy->candidate({},1);
    check(!controller->adopt() && controller->pending().size()==1,"InvalidAQEPlanException alone returns None and preserves semantic gap");
    // The fallback can leave the source plan unchanged. Use the actual
    // LogicalQueryStage to test that the failed attempt closed its link scope.
    rejects([&]{input->set_logical_link(replaced);});
    check(input->logical_link() == lp, "failed reoptimization leaves the original physical back-link");
    strategy->candidate({},2);bool real=false;try{controller->adopt();}catch(const Error &error){real=std::string(error.what())=="fixture real planner error";}
    check(real && controller->pending().size()==1,"real planner errors propagate instead of safe fallback");
    check(observed.plans == 4 && observed.failed_plans == 2 && observed.comparisons == 3,
        "restored observer distinguishes both planner errors from valid candidates without changing fallback");
    // A containing physical node is chosen first for a partial logical subtree.
    auto partial_stage=make_stage(992,input,c::Statistics(80,c::BigInt(10)));partial_stage->set_logical_link(lp);
    strategy->candidate();auto top=make<Input>(Attributes{k},Children{partial_stage});top->set_logical_link(lp);
    controller->start(top);controller->created(top,{partial_stage});
    auto partial=cast<aq::LogicalQueryStage>(controller->replace(lp,{partial_stage}));
    check(partial && partial->physical_spark_plan()==top,"partial logical-subtree mapping wraps top matching physical node");
    auto absent=make_stage(991,input,c::Statistics(1));absent->set_logical_link(lp);
    check(controller->replace(lp,{absent})==lp,"stages no longer present in current tree are skipped by identity");
    {
        auto exchange = make<e::exchange::ShuffleExchangeExec>(
            make<c::HashPartitioning>(c::Expression::Children{k}, 2), input);
        ShuffleSource source(995, exchange, exchange->canonicalized());
        auto reader = cast<aq::ShuffleQueryStageExec>(source.stage->new_reuse_instance(996, {k}));
        reader->set_logical_link(lp);
        e::aggregate::HashAggregateSupport metadata{{}, {}, "stage replacement fixture", 0, true};
        metadata.grouping_types.emplace_back(k->data_type(), k->type_annotations());
        using Hash = e::aggregate::HashAggregateExec;
        auto grouped = make<Hash>(std::nullopt, false, std::nullopt, Hash::NamedList{k},
            Hash::AggregateList{}, Attributes{}, 0, Hash::NamedList{k}, reader, metadata);
        auto alias = make<c::Alias>(k, "other_group");
        auto view = make<e::ProjectExec>(e::ProjectExec::NamedList{alias}, grouped);
        auto other = make<c::LocalRelation>(view->output());
        view->set_logical_link(other);
        view->set_tag_value(e::reuse::ReuseExchangeAndSubquery::NATIVE_GROUPED_JOIN_OCCURRENCE, true);
        auto retry = make<ReplanController>(view, context, optimizer, planner, cost, make<ReplanTrace>());
        retry->start(view);
        retry->created(view, {reader});
        auto first = cast<aq::LogicalQueryStage>(retry->replace(other, {reader}));
        check(first && first->physical_spark_plan() == view, "reuse wraps the reader's grouped output");
        auto discarded = retry->optimize(first);
        check(discarded && discarded->physical == view && view->logical_link() == first,
            "the planner relinks the occurrence even before its candidate is adopted");
        auto second = cast<aq::LogicalQueryStage>(retry->replace(other, {reader}));
        check(second && second->physical_spark_plan() == view && reader->logical_link() == lp,
            "a discarded candidate cannot redirect the next occurrence replacement or its producer");
    }
    // Source cost counts ordinary physical children; a QueryStage is a leaf.
    // A strictly lower-cost candidate is adopted as well as the equal case.
    auto lower_stage=make_stage(993,input,c::Statistics(80,c::BigInt(10)));lower_stage->set_logical_link(lp);lower_stage->publish(native(TestValue{2}));
    auto old_shuffle=make<e::exchange::ShuffleExchangeExec>(c::SinglePartition::instance(),lower_stage);old_shuffle->set_logical_link(lp);
    controller->start(old_shuffle);controller->created(old_shuffle,{lower_stage});strategy->candidate(lower_stage);
    check(controller->adopt() && controller->executed_plan()==lower_stage,"strictly lower source cost adopts candidate");
    // Continue through the actual existing creation method to a Result stage.
    auto handler=aq::ResultQueryStageExec::Handler::make(access,std::tuple<>{},
        +[](e::PlanningOwnerAccess &,const std::tuple<> &,PP) -> aq::MaterializationFuture { throw Error("continuation fixture never executes result action"); });
    auto next=controller->continue_stages(handler);
    check(next.new_stages.size()==1 && bool(cast<aq::ResultQueryStageExec>(next.new_plan)),
        "after adopting the materialized stage, existing createQueryStages builds the next Result stage");
    // Broadcast input root must be preserved, without double wrapping.
    auto broadcast_input=make<e::exchange::BroadcastExchangeExec>(make<c::IdentityBroadcastMode>(),input);broadcast_input->set_logical_link(lp);
    auto broadcast_controller=make<ReplanController>(broadcast_input,context,optimizer,planner,cost,trace);
    strategy->candidate(input);auto restored=broadcast_controller->optimize(lp);
    check(restored && bool(cast<e::exchange::BroadcastExchangeLike>(restored->physical)),"source reOptimize preserves Broadcast input root");
    strategy->candidate(broadcast_input);auto unchanged_broadcast=broadcast_controller->optimize(lp);
    check(unchanged_broadcast && unchanged_broadcast->physical==broadcast_input,"already Broadcast candidate is not wrapped twice");
    auto c0=cast<aq::SimpleCost>(cost->evaluate_cost(stage));auto c1=cast<aq::SimpleCost>(cost->evaluate_cost(expensive));
    check(c0->value()==0 && c1->value()==1 && c0->compare(c1)<0,"source default cost counts visible ShuffleExchangeLike nodes only");
    auto right_key=attribute();auto right=make<Input>(Attributes{right_key});
    auto skew_join=make<e::joins::SortMergeJoinExec>(Expressions{k},Expressions{right_key},make<c::Inner>(),std::nullopt,input,right,true);
    auto force=make<aq::SimpleCostEvaluator>(true);
    auto forced=cast<aq::SimpleCost>(force->evaluate_cost(skew_join));
    check(forced->value()==-(int64_t(1)<<32) && forced->compare(c0)<0,"source force-skew preference occupies signed high 32 bits");
    auto equal_clone=make<Input>(Attributes{k});equal_clone->set_logical_link(lp);
    auto high=make<e::exchange::ShuffleExchangeExec>(c::SinglePartition::instance(),input);high->set_logical_link(lp);
    controller->start(high);strategy->candidate(equal_clone);
    check(controller->adopt(),"lower-cost no-new-stage replanning installs");
    auto same_shape=make<Input>(Attributes{k});strategy->candidate(same_shape);
    check(!controller->adopt() && controller->executed_plan()==equal_clone,"equal-cost structural equality is not mistaken for pointer inequality");
}
class LoadedCacheScan final : public e::columnar::InMemoryTableScanLike {
    struct GCArgs { GCBase base; cppgc::Member<const c::Attribute> key; bool fail_cleanup; };
    friend struct c::NodeFactory<LoadedCacheScan>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, c::AttributePtr key, bool fail_cleanup = false) {
        return {prepare_base(access),access.member(key),fail_cleanup};
    }
public:
    LoadedCacheScan(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : InMemoryTableScanLike(access,std::move(args.base)),key_(args.key),fail_cleanup_(args.fail_cleanup) {}
    Attributes output() const override { return {e::CurrentAccess::get().local(key_)}; }
    std::string node_name() const override { return "LoadedCacheScan"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    bool is_materialized() const override { return true; }
    e::PlanningRDD::Ptr base_cache_rdd() const override { throw Error("warm cache evaluated its fill RDD"); }
    c::Statistics runtime_statistics() const override { return c::Statistics(8,c::BigInt(2)); }
    void cleanup_resources() const override {
        if (fail_cleanup_) throw Error("warm cache fixture cleanup fails after enqueue");
    }
    void Trace(cppgc::Visitor *visitor) const override {
        InMemoryTableScanLike::Trace(visitor);
        visitor->Trace(key_);
    }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(),"loaded cache fixture is a leaf");
        return make<LoadedCacheScan>(output().front(),fail_cleanup_);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(),"loaded cache fixture has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const e::SparkPlan &other) const override { return output() == other.output(); }
    size_t parameter_hash() const override { return output().size(); }
    e::PlanningRDD::Ptr do_execute() const override { throw Error("warm cache fixture must only materialize its stage"); }
private:
    cppgc::Member<const c::Attribute> key_;
    const bool fail_cleanup_;
};
void adaptive_materialization_events() {
    lemo::test::initialize_planner_conf();auto access=c::CurrentAccess::get();
    duckdb::DuckDB database(nullptr);auto lease=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    auto session=make<CreationSession>();aq::AQEOptimizerInputs inputs;inputs.local_relations=make<lemo::NativeLocalRelationEvaluator>(lease);
    auto optimizer=make<aq::AQEOptimizer>(c::NativeSQLConfLease::acquire(session->configuration()),inputs);
    auto k=attribute();auto lp=make<c::LocalRelation>(c::LogicalPlan::Attributes{k});auto input=make<Input>(Attributes{k});input->set_logical_link(lp);
    auto context=make<aq::AdaptiveExecutionContext>(session,make<e::QueryExecution>(session,lp));
    auto strategy=make<ReplanStrategy>();auto trace=make<ReplanTrace>();
    auto controller=make<ReplanController>(input,context,optimizer,make<ReplanPlanner>(strategy),make<aq::SimpleCostEvaluator>(false),trace);
    auto noop=aq::ResultQueryStageExec::Handler::make(access,std::tuple<>{},
        +[](e::PlanningOwnerAccess &,const std::tuple<> &,PP)->aq::MaterializationFuture{throw Error("unused event fixture result handler");});
    auto shuffle=make<e::exchange::ShuffleExchangeExec>(c::SinglePartition::instance(),input);shuffle->set_logical_link(lp);
    ShuffleSource shuffled(1010,shuffle,shuffle->canonicalized());
    auto broadcast=make<e::exchange::BroadcastExchangeExec>(c::IdentityBroadcastMode::instance(),make<Input>(Attributes{k}));broadcast->set_logical_link(lp);
    BroadcastSource broadcasted(broadcast);broadcasted.stage->set_logical_link(lp);shuffled.stage->set_logical_link(lp);
    auto parent=make<Input>(Attributes{k},Children{shuffled.stage,broadcasted.stage});parent->set_logical_link(lp);
    controller->start(parent);auto submissions=controller->submit(parent,{shuffled.stage,broadcasted.stage});
    check(submissions.size()==2 && submissions[0]->stage()==broadcasted.stage && submissions[1]->stage()==shuffled.stage,
        "SPARK-33933 materializes Broadcast before Shuffle while preserving original Stage objects");
    check(!controller->advance(noop) && trace->events().empty(),"empty event queue neither blocks owner nor replans");
    rejects([&]{submissions[1]->deliver_ready();});
    check(!shuffled.stage->is_materialized(),"pending Outcome cannot be delivered or published");
    broadcasted.producer.success(native(e::NativeBroadcastPayload::make(c::qualify_native(TestValue{19}))));
    shuffled.finish(aq::NativeMaterializationMapStats::create(shuffle->id(),{8}));
    submissions[1]->deliver_ready();submissions[0]->deliver_ready();submissions[1]->deliver_ready();
    check(!shuffled.stage->is_materialized() && !broadcasted.stage->is_materialized() && context->contains_shuffle_id(shuffle->id()),
        "ready completion enqueues cleanup facts without early Stage publication; duplicate delivery is harmless");
    strategy->candidate(parent);
    auto result=controller->advance(noop);
    check(result && result->new_stages.size()==1 && bool(cast<aq::ResultQueryStageExec>(result->new_plan)) &&
        shuffled.stage->is_materialized() && broadcasted.stage->is_materialized() && trace->events()==std::vector<int>({1,2,3}),
        "one ready batch publishes both stages, replans once, then creates next actual Result stage");
    check(!controller->advance(noop),"already drained completion batch cannot replan again");
    auto cache_scan = make<LoadedCacheScan>(k,true);
    auto cache_stage = make<aq::TableCacheQueryStageExec>(1015,cache_scan);
    cache_stage->set_logical_link(lp);
    strategy->candidate(cache_stage);
    controller->start(cache_stage);
    const auto cache_submissions = controller->submit(cache_stage,{cache_stage});
    check(cache_submissions.size()==1 && cache_submissions.front()->future().ready() && !cache_stage->is_materialized(),
        "warm cache stage must enqueue completion without early publication");
    const auto after_cache = controller->advance(noop);
    check(after_cache && cache_stage->is_materialized() && cache_stage->compute_stats()->row_count==c::BigInt(2),
        "AQE must consume the warm cache event and publish its runtime statistics");
    // A new action gets a fresh source queue, not a generation/Attempt ledger.
    auto old=make_stage(1011,input,c::Statistics(8,c::BigInt(2)));old->set_logical_link(lp);
    controller->start(old);auto old_submissions=controller->submit(old,{old});
    controller->start(old);old_submissions[0]->deliver_ready();
    check(!controller->advance(noop) && !old->is_materialized(),"late completion remains in original action queue");
    // Result handler Future is bound per materialize invocation, not outcome().
    auto final_input=make<Input>(Attributes{k});final_input->set_logical_link(lp);
    auto final_outcome=aq::MaterializationOutcome::from_signal(access,aq::NativeMaterializationSignal::create(),close_failure(access));
    auto final_producer=aq::MaterializationProducerGuard::create(access,final_outcome);
    auto handler_state=make<ResultHandlerState>(final_input,std::vector<aq::MaterializationOutcome::Ptr>{final_outcome});
    auto handler=aq::ResultQueryStageExec::Handler::make(access,std::tuple{handler_state},
        +[](e::PlanningOwnerAccess &,const std::tuple<e::PlanningBorrow<const ResultHandlerState>> &captures,PP actual){return std::get<0>(captures)->invoke(actual);});
    auto final_stage=make<aq::ResultQueryStageExec>(1012,final_input,handler);final_stage->set_logical_link(lp);
    controller->start(final_stage);auto final_sub=controller->submit(final_stage,{final_stage});
    final_producer.success(native(TestValue{23}));final_sub[0]->deliver_ready();trace->events().clear();
    auto finished=controller->advance(handler);
    check(finished && finished->all_child_stages_materialized && finished->new_plan==final_stage && trace->events().empty(),
        "Result event skips replanning and returns source loop completion condition");
    // Synchronous materialize failure publishes immediately and skips cancel
    // for the early failed Stage while cancelling other current exchanges.
    auto first=make_stage(1013,input,c::Statistics(8));auto failed=make_stage(1014,input,c::Statistics(8));failed->fail_submit=true;
    auto failed_parent=make<Input>(Attributes{k},Children{first,failed});failed_parent->set_logical_link(lp);controller->start(failed_parent);
    bool synchronous=false;try{controller->submit(failed_parent,{first,failed});}catch(const Error &error){synchronous=std::string(error.what())=="synchronous materialize failure";}
    check(synchronous && failed->has_failed() && first->cancellations==1 && failed->cancellations==0,
        "SPARK-30291 eager failure publishes original error and avoids recancelling early failed Stage");
    auto before_cancel=make_stage(1018,input,c::Statistics(8));
    auto cancelled=make_stage(1019,input,c::Statistics(8));cancelled->cancel_submit=true;
    auto cancelled_parent=make<Input>(Attributes{k},Children{before_cancel,cancelled});
    cancelled_parent->set_logical_link(lp);controller->start(cancelled_parent);
    bool original_cancel=false;
    try { controller->submit(cancelled_parent,{before_cancel,cancelled}); }
    catch (const lemo::Cancelled &) { original_cancel=cancelled->error() && cancelled->error()->matches_native_exception(std::current_exception()); }
    check(original_cancel && cancelled->has_failed() && before_cancel->submissions==1 &&
        before_cancel->cancellations==1 && cancelled->cancellations==0,
        "eager Cancelled publishes original cancellation and cancels prior submission before rethrow");
    // Completion arrival order determines first cause and suppressed ordering.
    auto a_out=aq::MaterializationOutcome::from_signal(access,aq::NativeMaterializationSignal::create(),close_failure(access));
    auto b_out=aq::MaterializationOutcome::from_signal(access,aq::NativeMaterializationSignal::create(),close_failure(access));
    auto a_producer=aq::MaterializationProducerGuard::create(access,a_out);auto b_producer=aq::MaterializationProducerGuard::create(access,b_out);
    auto a=make<Stage>(1015,input,c::Statistics(8),a_out);auto b=make<Stage>(1016,input,c::Statistics(8),b_out);a->fail_cancel=true;
    auto both=make<Input>(Attributes{k},Children{a,b});both->set_logical_link(lp);controller->start(both);
    auto batch=controller->submit(both,{a,b});
    auto error_a=c::PlanningFailure::capture(access,std::make_exception_ptr(Error("event A")));
    auto error_b=c::PlanningFailure::capture(access,std::make_exception_ptr(Error("event B")));
    a_producer.failure(c::PlanningFailure::export_handle(access,error_a));b_producer.failure(c::PlanningFailure::export_handle(access,error_b));
    batch[1]->deliver_ready();batch[0]->deliver_ready();trace->events().clear();
    bool aggregated=false;try{controller->advance(noop);}catch(const aq::StageMaterializationException &error){
        auto record=c::PlanningFailure::import_handle(access,error.failure());
        aggregated=record->cause()==error_b && record->suppressed().size()==1 && record->suppressed()[0]==error_a;
    }
    check(aggregated && a->has_failed() && b->has_failed() && a->cancellations==1 && b->cancellations==1 && trace->events().empty(),
        "failed batch publishes all original errors, cancels current exchanges and aggregates in arrival order without replanning");
}
// Source withFinalPlanUpdate: initial preparation, completion-driven stage
// creation, final resultOption consumption, and a fresh result action on reuse.
// Explicit fixture collaborators isolate the still-uninstalled default rules.
void reused_shuffle_recovery() {
    lemo::test::initialize_planner_conf(); auto access=c::CurrentAccess::get();
    duckdb::DuckDB database(nullptr);
    auto lease=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    auto key=attribute(), occurrence=make<c::AttributeReference>("occurrence",duckdb::LogicalType::INTEGER);
    auto logical=make<c::LocalRelation>(c::LogicalPlan::Attributes{occurrence});
    auto input=make<Input>(Attributes{key});
    auto shuffle=make<e::exchange::ShuffleExchangeExec>(c::SinglePartition::instance(),input);
    shuffle->set_logical_link(make<c::LocalRelation>(c::LogicalPlan::Attributes{key}));
    ShuffleSource original(1300,shuffle,shuffle->canonicalized());
    auto stats=aq::NativeMaterializationMapStats::create(shuffle->id(),{10});
    original.finish(stats); aq::ShuffleQueryStageCompletion::success(*original.stage,stats);
    auto reused=access.cast<const aq::ShuffleQueryStageExec>(original.stage->new_reuse_instance(1301,{occurrence}));
    check(bool(reused),"fixture needs actual reused Shuffle Stage"); reused->set_logical_link(logical);
    auto root=make<Input>(Attributes{occurrence},Children{reused}); root->set_logical_link(logical);
    auto session=make<CreationSession>();
    auto context=make<aq::AdaptiveExecutionContext>(session,make<e::QueryExecution>(session,logical));
    context->cache_stage(shuffle->canonicalized(),original.stage);
    aq::AQEOptimizerInputs optimizer_inputs; optimizer_inputs.local_relations=make<lemo::NativeLocalRelationEvaluator>(lease);
    auto controller=make<ReplanController>(root,context,
        make<aq::AQEOptimizer>(c::NativeSQLConfLease::acquire(session->configuration()),optimizer_inputs),
        make<ReplanPlanner>(make<ReplanStrategy>()),make<aq::SimpleCostEvaluator>(false),make<ReplanTrace>());
    controller->start(root); controller->retire({reused});
    check(!context->find_stage(shuffle->canonicalized()),"retired shared outcome remains in Stage cache");
    auto restored=access.cast<const e::exchange::ReusedExchangeExec>(controller->executed_plan()->children()[0]);
    check(restored && restored->output()==Attributes{occurrence} && restored->logical_link()==logical,
        "retired reuse must reconstruct caller output and its exact logical link");
    ShuffleSource replacement(1302,shuffle,shuffle->canonicalized());
    controller->bind_shuffle(replacement.stage);
    auto progress=controller->continue_stages({});
    check(progress.new_stages.size()==1 && !progress.all_child_stages_materialized,
        "restored reuse must create one pending source Stage before Result");
    auto renewed=access.cast<const aq::ShuffleQueryStageExec>(progress.new_stages.front());
    check(renewed && renewed->outcome()==replacement.outcome && renewed->outcome()!=reused->outcome() &&
        renewed->runtime()==replacement.stage->runtime() && renewed->output()==Attributes{occurrence} &&
        renewed->logical_link()==logical,"renewed reuse lost native outcome, caller identity or logical occurrence");
    check(reused->is_materialized() && !renewed->is_materialized(),
        "old selected publication must not settle renewed Stage");
}

void adaptive_final_plan_action() {
    lemo::test::initialize_planner_conf();
    auto access = c::CurrentAccess::get();
    duckdb::DuckDB database(nullptr);
    auto lease = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    auto session = make<CreationSession>();
    aq::AQEOptimizerInputs inputs;
    inputs.local_relations = make<lemo::NativeLocalRelationEvaluator>(lease);
    auto optimizer = make<aq::AQEOptimizer>(c::NativeSQLConfLease::acquire(session->configuration()), inputs);
    auto k = attribute();
    auto lp = make<c::LocalRelation>(c::LogicalPlan::Attributes{k});
    auto input = make<Input>(Attributes{k});
    input->set_logical_link(lp);
    auto shuffle = make<e::exchange::ShuffleExchangeExec>(c::SinglePartition::instance(), input);
    shuffle->set_logical_link(lp);
    ShuffleSource source(1100, shuffle, shuffle->canonicalized());
    auto strategy = make<ReplanStrategy>();
    auto trace = make<ReplanTrace>();
    auto context = make<aq::AdaptiveExecutionContext>(session, make<e::QueryExecution>(session, lp));
    auto controller = make<ReplanController>(shuffle, context, optimizer,
        make<ReplanPlanner>(strategy), make<aq::SimpleCostEvaluator>(false), trace);
    controller->bind_shuffle(source.stage);
    using Captures = std::tuple<aq::MaterializationOutcome::Ptr>;
    const auto handler_for = [&](aq::MaterializationOutcome::Ptr outcome) {
        return aq::ResultQueryStageExec::Handler::make(access, Captures{outcome},
            +[](e::PlanningOwnerAccess &, const Captures &captures, PP plan) {
                check(bool(plan), "final action handler receives an actual physical plan");
                return aq::MaterializationFuture(std::get<0>(captures));
            });
    };
    auto cache_scan = make<LoadedCacheScan>(k, false);
    cache_scan->set_logical_link(lp);
    auto cache_controller = make<ReplanController>(cache_scan,context,optimizer,
        make<ReplanPlanner>(make<ReplanStrategy>()),make<aq::SimpleCostEvaluator>(false),make<ReplanTrace>());
    auto cache_result = aq::MaterializationOutcome::from_signal(access,
        aq::NativeMaterializationSignal::create(),close_failure(access));
    auto cache_result_producer = aq::MaterializationProducerGuard::create(access,cache_result);
    const auto cache_first = cache_controller->begin_final_plan_update(handler_for(cache_result));
    check(!cache_first.completed() && cache_first.submissions.size()==2 &&
        cast<aq::TableCacheQueryStageExec>(cache_first.submissions.front()->stage()) &&
        cache_first.submissions.front()->stage()->is_materialized() &&
        cast<aq::ResultQueryStageExec>(cache_first.submissions.back()->stage()) &&
        !cache_first.submissions.back()->future().ready(),
        "a ready cache-only first batch must progress to the pending Result in the same action turn");
    const auto cache_value = native(TestValue{29});
    cache_result_producer.success(cache_value);
    cache_first.submissions.back()->deliver_ready();
    const auto cache_finished = cache_controller->advance_final_plan_update();
    check(cache_finished.completed() && cache_finished.result->same_instance(cache_value),
        "Result completion resumes the same action after draining the ready cache event");
    auto outcome = aq::MaterializationOutcome::from_signal(access,
        aq::NativeMaterializationSignal::create(), close_failure(access));
    auto producer = aq::MaterializationProducerGuard::create(access, outcome);
    auto handler = handler_for(outcome);
    rejects([&] { controller->advance_final_plan_update(); });
    rejects([&] { controller->begin_final_plan_update({}); });
    auto first = controller->begin_final_plan_update(handler);
    check(!first.completed() && first.submissions.size() == 1 && !controller->is_final_plan() &&
        trace->events() == std::vector<int>({1,3}),
        "initial preparation applies post-planner then stage preparation, without replanning preprocessing");
    auto actual_shuffle = cast<aq::ShuffleQueryStageExec>(first.submissions[0]->stage());
    check(actual_shuffle && actual_shuffle != source.stage && actual_shuffle->runtime() == source.runtime &&
        source.runtime->jobs == 1, "source action creates and submits its own Stage using the bound actual Shuffle runtime");
    rejects([&] { controller->begin_final_plan_update(handler); });
    auto pending = controller->advance_final_plan_update();
    check(!pending.completed() && pending.submissions.empty() && source.runtime->submissions == 1,
        "an empty event turn neither resubmits work nor declares completion");
    source.finish(aq::NativeMaterializationMapStats::create(shuffle->id(), {8}));
    first.submissions[0]->deliver_ready();
    strategy->candidate(actual_shuffle);
    auto next = controller->advance_final_plan_update();
    auto result_stage = cast<aq::ResultQueryStageExec>(controller->executed_plan());
    check(!next.completed() && next.submissions.size() == 1 && result_stage &&
        next.submissions[0]->stage() == result_stage && actual_shuffle->is_materialized() &&
        result_stage->plan() == actual_shuffle && trace->events() == std::vector<int>({1,3,1,2,3}),
        "Shuffle completion runs actual replanning and submits the resulting final action");
    auto value = native(TestValue{31});
    producer.success(value);
    check(!controller->advance_final_plan_update().completed() && !result_stage->is_materialized(),
        "ready Future alone does not publish the Result stage or finish the action");
    next.submissions[0]->deliver_ready();
    auto finished = controller->advance_final_plan_update();
    check(finished.completed() && finished.submissions.empty() && finished.result->same_instance(value) &&
        controller->is_final_plan() && controller->final_updates == 1 && !result_stage->is_materialized() &&
        actual_shuffle->is_materialized() && !controller->logical() && controller->pending().empty(),
        "final action transfers the exact value, clears only Result publication and drops suspended action state");
    rejects([&] { controller->advance_final_plan_update(); });

    auto second_outcome = aq::MaterializationOutcome::from_signal(access,
        aq::NativeMaterializationSignal::create(), close_failure(access));
    auto second_producer = aq::MaterializationProducerGuard::create(access, second_outcome);
    trace->events().clear();
    auto second = controller->begin_final_plan_update(handler_for(second_outcome));
    auto second_stage = cast<aq::ResultQueryStageExec>(controller->executed_plan());
    check(!second.completed() && second.submissions.size() == 1 && second_stage != result_stage &&
        second_stage->id() != result_stage->id() && second_stage->plan() == result_stage->plan() &&
        !controller->is_final_plan() && trace->events().empty() && source.runtime->jobs == 1,
        "repeat action allocates a fresh Result stage and handler while reusing prepared plan and materialized Shuffle");
    // A late duplicate belongs to the old action queue and cannot complete the new action.
    next.submissions[0]->deliver_ready();
    check(!controller->advance_final_plan_update().completed(), "old completion cannot finish a fresh action");
    auto null_value = native(aq::NativeMaterializationMapStats::null());
    second_producer.success(null_value);
    second.submissions[0]->deliver_ready();
    auto second_result = controller->advance_final_plan_update();
    check(second_result.completed() && second_result.result->same_instance(null_value) &&
        controller->is_final_plan() && controller->final_updates == 1 && !second_stage->is_materialized(),
        "typed null is a completed result and final plan notification retains source lazy-once semantics");

    auto failed = make<ReplanController>(input, context, optimizer,
        make<ReplanPlanner>(strategy), make<aq::SimpleCostEvaluator>(false), make<ReplanTrace>());
    auto failed_outcome = aq::MaterializationOutcome::from_signal(access,
        aq::NativeMaterializationSignal::create(), close_failure(access));
    auto failed_producer = aq::MaterializationProducerGuard::create(access, failed_outcome);
    auto failed_action = failed->begin_final_plan_update(handler_for(failed_outcome));
    auto failure = c::PlanningFailure::capture(access, std::make_exception_ptr(Error("actual final action failure")));
    failed_producer.failure(c::PlanningFailure::export_handle(access, failure));
    failed_action.submissions[0]->deliver_ready();
    bool original_failure = false;
    try { failed->advance_final_plan_update(); }
    catch (const Error &error) { original_failure = std::string(error.what()) == "actual final action failure"; }
    check(original_failure && !failed->is_final_plan() && failed->final_updates == 0 &&
        cast<aq::ResultQueryStageExec>(failed->executed_plan())->error() == failure && !failed->logical(),
        "failed final action rethrows the actual failure, clears action locals and never marks a final plan");
    rejects([&] { failed->advance_final_plan_update(); });

    auto eager = make<ReplanController>(input, context, optimizer,
        make<ReplanPlanner>(strategy), make<aq::SimpleCostEvaluator>(false), make<ReplanTrace>());
    auto throwing_handler = aq::ResultQueryStageExec::Handler::make(access, std::tuple<>{},
        +[](e::PlanningOwnerAccess &, const std::tuple<> &, PP) -> aq::MaterializationFuture {
            throw Error("actual eager final action failure");
        });
    bool eager_failure = false;
    try { eager->begin_final_plan_update(throwing_handler); }
    catch (const Error &error) { eager_failure = std::string(error.what()) == "actual eager final action failure"; }
    check(eager_failure && !eager->is_final_plan() && !eager->logical() &&
        cast<aq::ResultQueryStageExec>(eager->executed_plan())->has_failed(),
        "eager handler failure follows the source failure path and releases suspended action state");
    rejects([&] { eager->advance_final_plan_update(); });

    auto notified = make<ReplanController>(input, context, optimizer,
        make<ReplanPlanner>(strategy), make<aq::SimpleCostEvaluator>(false), make<ReplanTrace>());
    auto notified_outcome = aq::MaterializationOutcome::from_signal(access,
        aq::NativeMaterializationSignal::create(), close_failure(access));
    auto notified_producer = aq::MaterializationProducerGuard::create(access, notified_outcome);
    using ReentrantCaptures = std::tuple<e::PlanningBorrow<const ReplanController>, aq::MaterializationOutcome::Ptr>;
    auto reentrant_handler = aq::ResultQueryStageExec::Handler::make(access, ReentrantCaptures{notified, notified_outcome},
        +[](e::PlanningOwnerAccess &, const ReentrantCaptures &captures, PP) {
            rejects([&] { std::get<0>(captures)->advance_final_plan_update(); });
            rejects([&] { std::get<0>(captures)->begin_final_plan_update({}); });
            return aq::MaterializationFuture(std::get<1>(captures));
        });
    auto notification_action = notified->begin_final_plan_update(reentrant_handler);
    notified_producer.success(native(TestValue{41}));
    notification_action.submissions[0]->deliver_ready();
    notified->fail_final_update = true;
    bool notification_failure = false;
    try { notified->advance_final_plan_update(); }
    catch (const Error &error) { notification_failure = std::string(error.what()) == "fixture final plan notification failed"; }
    check(notification_failure && notified->is_final_plan() && notified->final_updates == 1 &&
        cast<aq::ResultQueryStageExec>(notified->executed_plan())->is_materialized() && !notified->logical(),
        "source final notification failure preserves final-plan/result facts but releases the suspended action");
    notified->fail_final_update = false;
    auto retried = notified->begin_final_plan_update(handler_for(notified_outcome));
    retried.submissions[0]->deliver_ready();
    check(notified->advance_final_plan_update().completed() && notified->final_updates == 2,
        "failed lazy final notification can run again on the next actual result action");
}
void adaptive_final_action_lifetime() {
    lemo::test::initialize_planner_conf();
    duckdb::DuckDB database(nullptr);
    std::weak_ptr<duckdb::Connection> connection;
    e::PlanningHeapHost host;
    e::PlanningRoot<const ReplanController> controller_root;
    e::PlanningRoot<const aq::StageMaterializationSubmission> submission_root;
    aq::MaterializationProducerGuard producer;
    const auto destroyed = ResultHandlerState::destroyed.load();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto lease = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
        connection = lease.get();
        auto session = make<CreationSession>();
        aq::AQEOptimizerInputs inputs;
        inputs.local_relations = make<lemo::NativeLocalRelationEvaluator>(lease);
        auto optimizer = make<aq::AQEOptimizer>(c::NativeSQLConfLease::acquire(session->configuration()), inputs);
        auto k = attribute();
        auto lp = make<c::LocalRelation>(c::LogicalPlan::Attributes{k});
        auto input = make<Input>(Attributes{k});
        input->set_logical_link(lp);
        auto context = make<aq::AdaptiveExecutionContext>(session, make<e::QueryExecution>(session, lp));
        auto controller = make<ReplanController>(input, context, optimizer,
            make<ReplanPlanner>(make<ReplanStrategy>()), make<aq::SimpleCostEvaluator>(false), make<ReplanTrace>());
        auto outcome = aq::MaterializationOutcome::from_signal(access,
            aq::NativeMaterializationSignal::create(), close_failure(access));
        producer = aq::MaterializationProducerGuard::create(access, outcome);
        auto state = make<ResultHandlerState>(input, std::vector<aq::MaterializationOutcome::Ptr>{outcome});
        auto handler = aq::ResultQueryStageExec::Handler::make(access, std::tuple{state},
            +[](e::PlanningOwnerAccess &, const std::tuple<e::PlanningBorrow<const ResultHandlerState>> &captures, PP plan) {
                return std::get<0>(captures)->invoke(plan);
            });
        auto progress = controller->begin_final_plan_update(handler);
        check(!progress.completed() && progress.submissions.size() == 1, "GC fixture suspends a real final action");
        controller_root = access.export_root(controller);
        submission_root = access.export_root(progress.submissions[0]);
    });
    host.collect();
    check(!connection.expired() && ResultHandlerState::destroyed.load() == destroyed,
        "suspended action traces its prepared plan, Session, optimizer and actual handler across frames");
    auto value = native(TestValue{37});
    producer.success(value);
    host.invoke([&](e::PlanningOwnerAccess &access) { access.borrow(submission_root)->deliver_ready(); });
    submission_root.reset();
    host.collect();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto controller = access.borrow(controller_root);
        auto completed = controller->advance_final_plan_update();
        check(completed.completed() && completed.result->same_instance(value) && controller->is_final_plan(),
            "action queue preserves the actual completed result after external submission root is released");
    });
    producer = {};
    controller_root.reset();
    host.collect();
    check(connection.expired() && ResultHandlerState::destroyed.load() > destroyed,
        "last action root releases the retained planning graph and handler without a native ownership cycle");
    host.close();
}
void adaptive_event_queue_lifetime() {
    lemo::test::initialize_planner_conf();duckdb::DuckDB database(nullptr);e::PlanningHeapHost host;
    e::PlanningRoot<const ReplanController> controller_root;e::PlanningRoot<const aq::StageMaterializationSubmission> submission_root;
    aq::MaterializationProducerGuard producer;std::weak_ptr<duckdb::Connection> native_connection;
    host.invoke([&](e::PlanningOwnerAccess &access){
        auto lease=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));native_connection=lease.get();
        auto session=make<CreationSession>();aq::AQEOptimizerInputs inputs;inputs.local_relations=make<lemo::NativeLocalRelationEvaluator>(lease);
        auto optimizer=make<aq::AQEOptimizer>(c::NativeSQLConfLease::acquire(session->configuration()),inputs);
        auto k=attribute();auto lp=make<c::LocalRelation>(c::LogicalPlan::Attributes{k});auto input=make<Input>(Attributes{k});input->set_logical_link(lp);
        auto outcome=aq::MaterializationOutcome::from_signal(access,aq::NativeMaterializationSignal::create(),close_failure(access));
        producer=aq::MaterializationProducerGuard::create(access,outcome);
        auto stage=make<Stage>(1017,input,c::Statistics(8,c::BigInt(2)),outcome);stage->set_logical_link(lp);
        auto context=make<aq::AdaptiveExecutionContext>(session,make<e::QueryExecution>(session,lp));
        auto controller=make<ReplanController>(input,context,optimizer,make<ReplanPlanner>(make<ReplanStrategy>()),make<aq::SimpleCostEvaluator>(false),make<ReplanTrace>());
        controller->start(stage);auto submissions=controller->submit(stage,{stage});
        controller_root=access.export_root(controller);submission_root=access.export_root(submissions[0]);
    });
    host.collect();producer.success(native(TestValue{29}));host.collect();
    host.invoke([&](e::PlanningOwnerAccess &access){
        auto submission=access.borrow(submission_root);check(submission->future().ready(),"submission retains exact completed Future across frame and GC");
        submission->deliver_ready();submission->deliver_ready();
    });
    host.collect();
    host.invoke([&](e::PlanningOwnerAccess &access){
        auto controller=access.borrow(controller_root);
        auto handler=aq::ResultQueryStageExec::Handler::make(access,std::tuple<>{},
            +[](e::PlanningOwnerAccess &,const std::tuple<> &,PP)->aq::MaterializationFuture{throw Error("unused GC fixture handler");});
        auto next=controller->advance(handler);
        check(next && bool(cast<aq::ResultQueryStageExec>(next->new_plan)),"queued actual event remains traced through GC and advances same wrapper");
    });
    producer.close();producer={};submission_root.reset();controller_root.reset();host.collect();
    check(native_connection.expired(),"last event/submission/controller roots release original optimizer and mixed graph");host.close();
}
void materialization_failure_group_lifetime() {
    e::PlanningHeapHost host;c::PlanningFailureHandle group;const auto destroyed=input_destructions.load();
    host.invoke([&](e::PlanningOwnerAccess &access){
        auto input=make<Input>(Attributes{});
        auto first=c::PlanningFailure::capture(access,std::make_exception_ptr(Error("first original error")));
        c::PlanningFailure::Ptr second;
        try{throw aq::InvalidAQEPlanException("second actual plan",input);}catch(...){second=c::PlanningFailure::capture_current(access);}
        try{throw aq::StageMaterializationException({first,second});}catch(...){group=c::PlanningFailure::export_handle(access,c::PlanningFailure::capture_current(access));}
    });
    host.collect();check(input_destructions.load()==destroyed,"suppressed actual plan remains traced across external failure handle and GC");
    host.invoke([&](e::PlanningOwnerAccess &access){
        auto record=c::PlanningFailure::import_handle(access,group);
        check(record->cause() && record->suppressed().size()==1 && bool(record->suppressed()[0]->actual()),"aggregate preserves original cause and suppressed graph records");
        bool typed=false;try{c::PlanningFailure::rethrow(access,record);}catch(const aq::StageMaterializationException &error){typed=error.failure().identity()==group.identity();}
        check(typed,"aggregate typed rethrow keeps original failure record identity");
    });
    group={};host.collect();check(input_destructions.load()>destroyed,"last aggregate handle releases suppressed actual-plan graph");host.close();
}
void adaptive_replanning_lifetime() {
    lemo::test::initialize_planner_conf();duckdb::DuckDB database(nullptr);
    e::PlanningHeapHost host;e::PlanningRoot<const ReplanController> root;
    std::weak_ptr<duckdb::Connection> connection;
    c::PlanningFailureHandle typed_failure;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto lease=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));connection=lease.get();
        auto session=make<CreationSession>();aq::AQEOptimizerInputs inputs;
        inputs.local_relations=make<lemo::NativeLocalRelationEvaluator>(lease);
        auto optimizer=make<aq::AQEOptimizer>(c::NativeSQLConfLease::acquire(session->configuration()),inputs);
        auto k=attribute();auto lp=make<c::LocalRelation>(c::LogicalPlan::Attributes{k});auto input=make<Input>(Attributes{k});input->set_logical_link(lp);
        auto stage=make_stage(994,input,c::Statistics(10,c::BigInt(5)));stage->set_logical_link(lp);stage->publish(native(TestValue{3}));
        auto top=make<Input>(Attributes{k},Children{stage});top->set_logical_link(lp);
        auto context=make<aq::AdaptiveExecutionContext>(session,make<e::QueryExecution>(session,lp));
        auto strategy=make<ReplanStrategy>();auto planner=make<ReplanPlanner>(strategy);
        auto controller=make<ReplanController>(top,context,optimizer,planner,make<aq::SimpleCostEvaluator>(false),make<ReplanTrace>());
        controller->start(top);controller->created(top,{stage});
        check(!controller->adopt(),"same physical tree is not adopted just for a new logical wrapper");
        check(bool(cast<aq::LogicalQueryStage>(top->logical_link())),"actual planner created legal physical-logical cycle inside exact AQE scope");
        try { throw aq::InvalidAQEPlanException("same actual invalid candidate",top); }
        catch(...) { typed_failure=c::PlanningFailure::export_handle(access,c::PlanningFailure::capture_current(access)); }
        root=access.export_root(controller);
    });
    host.collect();check(!connection.expired(),"controller roots keep actual optimizer and mixed plan graph alive across GC");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto controller=access.borrow(root);auto physical=controller->executed_plan();
        auto logical=cast<aq::LogicalQueryStage>(physical->logical_link());
        check(logical && logical->physical_spark_plan()==physical,"same-object LP/PP cycle survives frame and GC");
        bool exact=false;try{c::PlanningFailure::rethrow(access,c::PlanningFailure::import_handle(access,typed_failure));}
        catch(const aq::InvalidAQEPlanException &error){exact=error.plan()==physical;}
        check(exact,"typed invalid-plan failure retains actual physical plan without native opaque graph payload");
        rejects([&]{make<Input>(physical->output())->set_logical_link(logical);});
    });
    typed_failure={};root.reset();host.collect();check(connection.expired(),"last external roots release real cyclic graph and optimizer native backing");host.close();
}

// Fixed AdaptiveQueryExecSuite: "Reuse the parallelism of coalesced shuffle
// in local shuffle read", "Reuse the default parallelism in local shuffle read".
// The explicit count provider models source RDD/partitioner facts; no Task runs.
// Fixed upstream SPARK-35725, SPARK-37063, SPARK-37357. No Worker/RDD IO.
void optimize_skewed_join() {
    lemo::test::initialize_planner_conf();
    auto session = make<CreationSession>(); auto conf = session->configuration();
    lemo::sql::internal::SQLConf::ExistingScope scope(conf);
    conf->set_conf_string("spark.sql.adaptive.advisoryPartitionSizeInBytes", "100");
    conf->set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "100");
    conf->set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "1");
    auto access = e::CurrentAccess::get();
    auto lkey = attribute(), rkey = make<c::AttributeReference>("right_key", duckdb::LogicalType::INTEGER);
    auto linput = make<Input>(Attributes{lkey}), rinput = make<Input>(Attributes{rkey});
    auto condition = make<c::Literal>(duckdb::Value::BOOLEAN(true));
    using O = e::exchange::ShuffleOrigin;
    using Source = std::pair<e::PlanningBorrow<const aq::ShuffleQueryStageExec>, std::shared_ptr<ShuffleRuntime>>;
    int32_t id = 1200;
    const auto source = [&](bool left, std::vector<uint64_t> bytes, std::vector<std::vector<int64_t>> sizes = {},
            O origin = O::ENSURE_REQUIREMENTS, bool published = true, bool defined = true) -> Source {
        auto input = left ? linput : rinput;
        auto key = left ? lkey : rkey;
        auto partitioning = make<c::HashPartitioning>(Expressions{key}, static_cast<int32_t>(bytes.size()));
        // Source skew join uses query advisory, not this per-Exchange advisory.
        auto shuffle = make<e::exchange::ShuffleExchangeExec>(partitioning, input, origin, 10000);
        ShuffleSource value(id++, shuffle, shuffle->canonicalized());
        if (sizes.empty()) for (auto size : bytes)
            sizes.push_back({aq::spark_long(size / 2), aq::spark_long(size - size / 2)});
        value.runtime->sizes_by_reducer = std::move(sizes);
        if (published) {
            auto stats = defined ? aq::NativeMaterializationMapStats::create(shuffle->id(), std::move(bytes)) :
                aq::NativeMaterializationMapStats::null();
            value.finish(stats); aq::ShuffleQueryStageCompletion::success(*value.stage, stats);
        }
        return {value.stage, value.runtime};
    };
    const auto join = [&](PP left, PP right, c::JoinType::Ptr type, bool merge, bool skew = false) -> PP {
        if (!merge) return make<e::joins::ShuffledHashJoinExec>(Expressions{lkey}, Expressions{rkey}, type,
            c::BuildLeft, std::optional<c::Expression::Ptr>{condition}, left, right, skew, true);
        return make<e::joins::SortMergeJoinExec>(Expressions{lkey}, Expressions{rkey}, type,
            std::optional<c::Expression::Ptr>{condition},
            make<e::SortExec>(c::SortOrder::Ordering{make<c::SortOrder>(lkey,c::SortDirection::ascending())}, false, left, 17),
            make<e::SortExec>(c::SortOrder::Ordering{make<c::SortOrder>(rkey,c::SortDirection::ascending())}, false, right, 19), skew, true);
    };
    auto requirements = make<e::exchange::EnsureRequirements>();
    auto rule = make<aq::OptimizeSkewedJoin>(requirements);
    check(rule->get_skew_threshold(50) == 100 && rule->get_skew_threshold(150) == 150,
        "source skew threshold is max(byte threshold, Double factor times median)");
    const auto read = [&](PP plan, bool merge, bool left) {
        auto shuffled = cast<e::joins::ShuffledJoin>(plan);
        auto child = left ? shuffled->left() : shuffled->right();
        return cast<aq::AQEShuffleReadExec>(merge ? cast<e::SortExec>(child)->child() : child);
    };
    const auto no_wrappers = [&](PP plan) {
        return !plan->exists([](const PP &node) { return bool(cast<aq::SkewJoinChildWrapper>(node)); });
    };
    for (bool merge : {true, false}) {
        auto left = source(true, {10,200,10,200}), right = source(false, {10,10,200,200});
        auto original = join(left.first, right.first, make<c::Inner>(), merge);
        c::TreeNodeTag<std::string> tag{"skew-copy-contract"}; original->set_tag_value(tag, std::string("retained"));
        auto optimized = rule->apply(original);
        auto typed = cast<e::joins::ShuffledJoin>(optimized);
        auto lr = read(optimized, merge, true), rr = read(optimized, merge, false);
        check(typed && typed->is_skew_join() && typed->condition() == std::optional<c::Expression::Ptr>{condition} &&
            typed->require_all_cluster_keys_for_distribution() && typed->left_keys() == Expressions{lkey} &&
            typed->right_keys() == Expressions{rkey} && optimized->get_tag_value(tag) == std::optional<std::string>("retained"),
            "SMJ/SHJ copies preserve keys, type, residual, require-all and plan tags while marking skew");
        check(lr && rr && lr->child() == left.first && rr->child() == right.first &&
            lr->partition_specs().size() == 9 && rr->partition_specs().size() == 9 && no_wrappers(optimized),
            "source 4 reducers expand to 9 aligned tasks with all temporary wrappers removed");
        check(left.second->requested_reducers == std::vector<int32_t>({1,3}) &&
            right.second->requested_reducers == std::vector<int32_t>({2,3}), "only eligible skewed reducers query the actual per-map provider");
        // Last reducer has 2x2 cross-product, with left-major/right-minor order.
        for (int32_t i = 0; i < 4; ++i) {
            auto l = dynamic_cast<const e::PartialReducerPartitionSpec *>(lr->partition_specs()[5+i].get());
            auto r = dynamic_cast<const e::PartialReducerPartitionSpec *>(rr->partition_specs()[5+i].get());
            check(l && r && l->reducer_index == 3 && r->reducer_index == 3 &&
                l->start_map_index == i/2 && r->start_map_index == i%2 &&
                l->end_map_index == i/2+1 && r->end_map_index == i%2+1 && l->data_size == 100 && r->data_size == 100,
                "both skewed sides retain exact Cartesian split pairing and map-range data sizes");
        }
        check(e::exchange::ValidateRequirements::validate(*optimized), "result retains source child distribution and ordering contracts");
        if (merge) check(cast<e::SortExec>(typed->left())->test_spill_frequency() == 17 &&
            cast<e::SortExec>(typed->right())->test_spill_frequency() == 19, "SMJ retains original Sort metadata");
        else check(cast<e::joins::ShuffledHashJoinExec>(optimized)->build_side() == c::BuildLeft, "SHJ retains its original build side");
        auto before = left.second->block_reads + right.second->block_reads;
        check(rule->apply(optimized) == optimized && left.second->block_reads + right.second->block_reads == before,
            "already skew-marked joins are not split again");
    }
    for (auto type : std::vector<c::JoinType::Ptr>{make<c::Cross>(), make<c::LeftSemi>(), make<c::LeftAnti>(),
            make<c::LeftOuter>(), make<c::RightOuter>(), make<c::FullOuter>(), make<c::LeftSingle>()}) {
        for (bool merge : {true, false}) {
            auto left = source(true, {10,200,10,200}), right = source(false, {10,10,200,200});
            auto original = join(left.first, right.first, type, merge);
            auto optimized = rule->apply(original);
            const bool cross = bool(cast<c::Cross>(type)), right_only = bool(cast<c::RightOuter>(type));
            const bool none = cast<c::FullOuter>(type) || cast<c::LeftSingle>(type);
            if (none) check(optimized == original && left.second->block_reads == 0 && right.second->block_reads == 0,
                "source unsupported split sides retain FullOuter/LeftSingle without map lookups");
            else {
                auto lr = read(optimized, merge, true), rr = read(optimized, merge, false);
                check(lr && rr && lr->partition_specs().size() == size_t(cross ? 9 : 6) &&
                    rr->partition_specs().size() == lr->partition_specs().size() &&
                    lr->has_skewed_partition() == !right_only && rr->has_skewed_partition() == (cross || right_only),
                    "join type controls which side splits and which original reducer is replicated");
            }
        }
    }
    auto left = source(true, {10,200,10,200}), right = source(false, {10,10,200,200});
    const auto left_submissions = left.second->submissions, right_submissions = right.second->submissions;
    const auto left_jobs = left.second->jobs, right_jobs = right.second->jobs;
    auto original = join(left.first, right.first, make<c::Inner>(), true);
    for (bool fixed : {false, true}) {
        auto distribution = make<c::ClusteredDistribution>(Expressions{lkey}, false,
            fixed ? std::optional<int32_t>(4) : std::nullopt);
        e::exchange::EnsureRequirementsOptions options; options.num_shuffle_partitions = options.default_num_shuffle_partitions = 4;
        auto preserving = make<e::exchange::EnsureRequirements>(true, distribution, options);
        auto preserving_rule = make<aq::OptimizeSkewedJoin>(preserving);
        conf->set_conf_string("spark.sql.adaptive.forceOptimizeSkewedJoin", "false");
        check(preserving_rule->apply(original) == original, "extra required Shuffle rejects the entire skew candidate by default");
        conf->set_conf_string("spark.sql.adaptive.forceOptimizeSkewedJoin", "true");
        auto forced = preserving_rule->apply(original);
        auto exchange = cast<e::exchange::ShuffleExchangeExec>(forced);
        check(exchange && exchange->shuffle_origin() == (fixed ? O::REPARTITION_BY_NUM : O::REPARTITION_BY_COL) &&
            cast<e::joins::SortMergeJoinExec>(exchange->child())->is_skew_join() && no_wrappers(forced) &&
            read(exchange->child(), true, true)->partition_specs().size() == 9 &&
            e::exchange::ValidateRequirements::validate(*forced, *distribution),
            "force uses the same EnsureRequirements, restores the root contract and protects split inputs");
        size_t shuffles = 0; forced->foreach([&](const PP &node) { if (cast<e::exchange::ShuffleExchangeLike>(node)) ++shuffles; });
        check(shuffles == 1, "temporary leaf barriers prevent extra Shuffle insertion inside split input subplans");
    }
    conf->set_conf_string("spark.sql.adaptive.forceOptimizeSkewedJoin", "false");
    for (auto origin : {O::REPARTITION_BY_NUM, O::REPARTITION_BY_COL, O::REBALANCE_PARTITIONS_BY_COL, O::REBALANCE_PARTITIONS_BY_NONE}) {
        auto ineligible = source(true, {10,200,10,200}, {}, origin);
        auto plan = join(ineligible.first, right.first, make<c::Inner>(), false);
        check(rule->apply(plan) == plan && ineligible.second->block_reads == 0, "only actual ENSURE_REQUIREMENTS origin is eligible");
    }
    auto pending = source(true, {10,200,10,200}, {}, O::ENSURE_REQUIREMENTS, false);
    auto undefined = source(true, {10,200,10,200}, {}, O::ENSURE_REQUIREMENTS, true, false);
    for (auto input : {pending, undefined}) {
        auto plan = join(input.first, right.first, make<c::Inner>(), false);
        check(rule->apply(plan) == plan && input.second->block_reads == 0, "pending Stage and materialized None mapStats are ineligible");
    }
    conf->set_conf_string("spark.sql.adaptive.skewJoin.enabled", "false");
    auto disabled_reads = left.second->block_reads + right.second->block_reads;
    check(rule->apply(original) == original && left.second->block_reads + right.second->block_reads == disabled_reads,
        "independent skew optimization switch preserves the original plan without mapper lookups");
    conf->set_conf_string("spark.sql.adaptive.skewJoin.enabled", "true");
    auto shorter = source(false, {10,200,10});
    rejects([&] { rule->apply(join(left.first, shorter.first, make<c::Inner>(), false)); });
    auto missing = source(true, {10,200,10,200}); missing.second->sizes_by_reducer.reset();
    rejects([&] { rule->apply(join(missing.first, right.first, make<c::Inner>(), false)); });
    auto negative = source(true, {10,200,10,200}, {{5,5},{100,-1},{5,5},{-1,100}});
    auto small_right = source(false, {10,10,10,10});
    auto unavailable = join(negative.first, small_right.first, make<c::Inner>(), false);
    check(rule->apply(unavailable) == unavailable, "missing selected mapper size retains conservative original reducers");
    auto one_map = source(true, {10,200,10,200}, {{10},{200},{10},{200}});
    auto indivisible = join(one_map.first, small_right.first, make<c::Inner>(), false);
    check(rule->apply(indivisible) == indivisible, "one large map remains indivisible");
    auto project = make<e::ProjectExec>(e::ProjectExec::NamedList{lkey}, left.first);
    auto indirect = join(project, right.first, make<c::Inner>(), false);
    auto indirect_reads = left.second->block_reads + right.second->block_reads;
    const auto projected_join = cast<e::joins::ShuffledHashJoinExec>(rule->apply(indirect));
    const auto projected_input = cast<e::ProjectExec>(projected_join->left());
    check(projected_join->is_skew_join() && projected_input && projected_input->project_list()==project->project_list() &&
        cast<aq::AQEShuffleReadExec>(projected_input->child()) &&
        left.second->block_reads + right.second->block_reads > indirect_reads,
        "terminal Inner SHJ retains its column Project above the paired reader");
    auto nested = make<Input>(indirect->output(), e::SparkPlan::Children{indirect});
    auto nested_reads = left.second->block_reads + right.second->block_reads;
    check(rule->apply(nested)==nested && left.second->block_reads + right.second->block_reads==nested_reads,
        "projected SHJ under a nonterminal operator stays unchanged");
    {
        constexpr int64_t mib = 1LL << 20;
        conf->set_conf_string("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64MB");
        conf->set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB");
        conf->set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5");
        auto hot = source(true, {10*mib, 10*mib, 150*mib});
        auto cold = source(false, {10*mib, 10*mib, 10*mib});
        auto uniform = source(true, {300*mib, 300*mib, 300*mib});
        auto balanced = join(uniform.first, cold.first, make<c::Inner>(), false);
        check(rule->apply(balanced) == balanced && uniform.second->block_reads == 0 &&
            cold.second->block_reads == 0, "uniform large reducers exceed the byte floor but not the median multiple");
        auto candidate = join(hot.first, cold.first, make<c::Inner>(), false);
        check(rule->get_skew_threshold(10*mib) == 256*mib && rule->apply(candidate) == candidate &&
            hot.second->block_reads == 0, "150 MiB exceeds the advisory target but not the skew floor");
        conf->set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "64MB");
        conf->set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "15");
        check(rule->apply(candidate) == candidate && hot.second->block_reads == 0,
            "a bucket exactly at the median multiple must not split");
        conf->set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5");
        auto split = rule->apply(candidate);
        check(split != candidate && read(split, false, true) &&
            read(split, false, true)->partition_specs().size() == 4 &&
            hot.second->requested_reducers == std::vector<int32_t>{2},
            "only the 150 MiB reducer splits into two 75 MiB map ranges");
        conf->set_conf_string("spark.sql.adaptive.advisoryPartitionSizeInBytes", "100");
    }
    conf->set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "0");
    conf->set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "200");
    auto equal = join(left.first, right.first, make<c::Inner>(), false);
    auto reads_before = left.second->block_reads + right.second->block_reads;
    check(rule->apply(equal) == equal && left.second->block_reads + right.second->block_reads == reads_before,
        "partition exactly equal to the skew threshold is not split");
    conf->set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "0");
    conf->set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5");
    auto clamped_left = source(true, {0,0,4}), clamped_right = source(false, {0,0,0});
    auto clamped = join(clamped_left.first, clamped_right.first, make<c::Inner>(), false);
    check(rule->apply(clamped) == clamped && clamped_left.second->block_reads == 0, "source median clamps zero to one before threshold calculation");
    auto overflow = source(true, {uint64_t(INT64_MAX),uint64_t(INT64_MAX)}, {{INT64_MAX},{INT64_MAX}});
    auto no_skew = source(false, {0,0});
    auto overflow_plan = join(overflow.first, no_skew.first, make<c::Inner>(), false);
    check(rule->apply(overflow_plan) == overflow_plan && overflow.second->block_reads == 2,
        "even median preserves JVM wrapping addition before clamping to one; single maps remain unsplit");
    conf->set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "2");
    auto average = source(true, {100,200,600}, {{100,0,0,0,0,0},{200,0,0,0,0,0},{80,70,80,70,150,150}});
    auto uniform = source(false, {10,10,10});
    auto average_plan = rule->apply(join(average.first, uniform.first, make<c::Inner>(), false));
    check(read(average_plan, false, true)->partition_specs().size() == 6 &&
        dynamic_cast<const e::PartialReducerPartitionSpec &>(*read(average_plan, false, true)->partition_specs()[2]).end_map_index == 2,
        "target uses non-skew average 150 instead of advisory 100, preserving source map ranges");
    conf->set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "1e308");
    check(rule->get_skew_threshold(INT64_MAX) == INT64_MAX, "Double-to-Long saturation preserves JVM skew threshold semantics");
    auto protected_plan = rule->optimize_skew_join(original); // Current huge factor deliberately cannot split.
    check(protected_plan == original, "no skew candidate preserves original plan identity");
    auto wrapper = make<aq::SkewJoinChildWrapper>(original);
    check(wrapper->children().empty() && wrapper->plan() == original && wrapper->output() == original->output() &&
        c::SortOrder::ordering_satisfies(wrapper->output_ordering(), original->output_ordering()) &&
        c::SortOrder::ordering_satisfies(original->output_ordering(), wrapper->output_ordering()),
        "temporary source wrapper is a leaf with delegated plan metadata");
    rejects([&] { wrapper->execute(); });
    check(cast<aq::SkewJoinChildWrapper>(wrapper->clone())->plan() == original,
        "wrapper clone preserves its non-child protected plan");
    check(linput->rows == 0 && rinput->rows == 0 && linput->columns == 0 && rinput->columns == 0 &&
        left.second->submissions == left_submissions && right.second->submissions == right_submissions &&
        left.second->jobs == left_jobs && right.second->jobs == right_jobs,
        "skew planning does not execute rows or submit work beyond the fixture publications");
}
void skew_join_wrapper_lifetime() {
    lemo::test::initialize_planner_conf();
    e::PlanningHeapHost host;
    e::PlanningRoot<const aq::SkewJoinChildWrapper> root;
    e::PlanningRoot<const aq::OptimizeSkewedJoin> rule_root;
    const auto destroyed = input_destructions.load();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto key = attribute(); auto input = make<Input>(Attributes{key});
        auto wrapper = make<aq::SkewJoinChildWrapper>(input);
        auto distribution = make<c::ClusteredDistribution>(Expressions{key}, true, 4);
        auto requirements = make<e::exchange::EnsureRequirements>(true, distribution);
        root = access.export_root(wrapper);
        rule_root = access.export_root(make<aq::OptimizeSkewedJoin>(requirements));
    });
    host.collect();
    check(input_destructions.load() == destroyed, "wrapper's non-child Member protects its actual plan across frame and GC");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto wrapper = access.borrow(root);
        check(wrapper->children().empty() && wrapper->output().size() == 1 &&
            cast<aq::SkewJoinChildWrapper>(wrapper->clone())->plan() == wrapper->plan(),
            "retained planning-only leaf remains usable without exposing its protected subtree");
        check(access.borrow(rule_root)->get_skew_threshold(1) >= 0,
            "rule retains its actual EnsureRequirements and required distribution graph");
    });
    root.reset(); rule_root.reset(); host.collect();
    check(input_destructions.load() > destroyed, "last wrapper and rule roots release the original protected plan");
    host.close();
}
void optimize_skew_in_rebalance_partitions() {
    lemo::test::initialize_planner_conf();
    auto access = e::CurrentAccess::get();
    auto session = make<CreationSession>(); auto conf = session->configuration();
    lemo::sql::internal::SQLConf::ExistingScope scope(conf);
    conf->set_conf_string("spark.sql.adaptive.advisoryPartitionSizeInBytes", "100");
    auto k = attribute(); auto input = make<Input>(e::SparkPlan::Attributes{k});
    auto logical = make<c::LocalRelation>(c::LogicalPlan::Attributes{k});
    auto context = make<aq::AdaptiveExecutionContext>(session, make<e::QueryExecution>(session, logical));
    auto rule = make<aq::OptimizeSkewInRebalancePartitions>();
    using O = e::exchange::ShuffleOrigin;
    using Source = std::pair<e::PlanningBorrow<const aq::ShuffleQueryStageExec>,std::shared_ptr<ShuffleRuntime>>;
    int32_t next = 900;
    auto stage = [&](std::vector<uint64_t> totals, std::vector<std::vector<int64_t>> sizes,
            O origin = O::REBALANCE_PARTITIONS_BY_COL, std::optional<int64_t> advisory = {},
            bool defined = true, bool published = true, c::PartitioningPtr partitioning = {}) -> Source {
        if (!partitioning) partitioning = make<c::HashPartitioning>(c::Expression::Children{k},static_cast<int32_t>(totals.size()));
        auto shuffle = make<e::exchange::ShuffleExchangeExec>(partitioning,input,origin,advisory);
        ShuffleSource source(next++,shuffle,shuffle->canonicalized());
        source.runtime->mapper_count = sizes.empty() ? 0 : static_cast<int32_t>(sizes[0].size());
        source.runtime->reducer_count = static_cast<int32_t>(totals.size()); source.runtime->sizes_by_reducer = std::move(sizes);
        if (published) {
            auto stats = defined ? aq::NativeMaterializationMapStats::create(shuffle->id(),std::move(totals)) : aq::NativeMaterializationMapStats::null();
            source.finish(stats); aq::ShuffleQueryStageCompletion::success(*source.stage,stats);
        }
        return {source.stage,source.runtime};
    };
    check(conf->adaptive_optimize_skews_in_rebalance_partitions_enabled() &&
        conf->adaptive_rebalance_partitions_small_partition_factor() == 0.2,"source flag/factor defaults");
    auto source = stage({10,300,10,10},{{3,3,4},{100,100,100},{3,3,4},{3,3,4}});
    auto read = cast<aq::AQEShuffleReadExec>(rule->apply(source.first));
    check(read && read->child() == source.first && read->has_skewed_partition() && read->partition_specs().size() == 6 &&
        source.second->requested_reducers == std::vector<int32_t>{1},"only strict oversized reducer requests per-map facts");
    for (int32_t i = 0; i < 3; ++i) {
        const auto *p = dynamic_cast<const e::PartialReducerPartitionSpec *>(read->partition_specs()[i+1].get());
        check(p && p->reducer_index == 1 && p->start_map_index == i && p->end_map_index == i+1 && p->data_size == 100,
            "source partial reducer map ranges and exact dataSize");
    }
    // An existing read owns this occurrence's arrangement. Never descend to
    // its retained Stage and replace the selected partition specs again.
    const auto reads_after_split = source.second->block_reads;
    const auto selected_specs = read->partition_specs();
    check(rule->apply(read) == read && read->partition_specs() == selected_specs &&
        source.second->block_reads == reads_after_split,
        "existing adaptive read is an identity boundary without new block lookups");
    auto retained_read = make<Input>(e::SparkPlan::Attributes{k}, e::SparkPlan::Children{read});
    check(rule->apply(retained_read) == retained_read && retained_read->children()[0] == read &&
        source.second->block_reads == reads_after_split,
        "nested adaptive read also stops Rebalance skew traversal");
    auto equal = stage({100},{{100}});
    check(rule->apply(equal.first) == equal.first && equal.second->block_reads == 0,"threshold equality is not skew");
    auto none = stage({0},{{}},O::REBALANCE_PARTITIONS_BY_COL,{},false);
    check(rule->apply(none.first) == none.first && none.second->block_reads == 0,"None mapStats returns before block lookup");
    auto missing = stage({300},{{100,-1,100}});
    check(rule->apply(missing.first) == missing.first,"missing selected output cannot split; same spec count retains original Stage");
    auto unavailable = stage({300},{{100,100,100}}); unavailable.second->sizes_by_reducer.reset();
    rejects([&] { rule->apply(unavailable.first); });
    auto cannot_split = stage({300},{{300}});
    check(rule->apply(cannot_split.first) == cannot_split.first,"one large map cannot be split below a map boundary");
    auto factor = stage({282},{{88,97,97}},O::REBALANCE_PARTITIONS_BY_NONE,200);
    conf->set_conf_string("spark.sql.adaptive.rebalancePartitionsSmallPartitionFactor","0.5");
    check(rule->apply(factor.first) == factor.first,"source SPARK-37357 larger factor merges back to one");
    conf->set_conf_string("spark.sql.adaptive.rebalancePartitionsSmallPartitionFactor","0.2");
    auto factor_read = cast<aq::AQEShuffleReadExec>(rule->apply(factor.first));
    check(factor_read && factor_read->partition_specs().size() == 2,"stage advisory overrides lower global advisory");
    // With a 100 byte target neither limit is inclusive. Isolate each merge
    // condition by keeping the other exactly at its boundary.
    auto small_tail = stage({120}, {{101,19}});
    auto small_pair = stage({119}, {{99,20}});
    auto boundary = stage({120}, {{100,20}});
    check(rule->apply(small_tail.first) == small_tail.first &&
        rule->apply(small_pair.first) == small_pair.first &&
        small_tail.second->block_reads == 1 && small_pair.second->block_reads == 1,
        "merge back below the small fragment or combined size limit");
    auto boundary_read = cast<aq::AQEShuffleReadExec>(rule->apply(boundary.first));
    check(boundary_read && boundary_read->partition_specs().size() == 2,
        "exactly 20% tail and 120% combined size retain both reads");
    for (int32_t map = 0; map < 2; ++map) {
        const auto *part = dynamic_cast<const e::PartialReducerPartitionSpec *>(
            boundary_read->partition_specs()[map].get());
        check(part && part->reducer_index == 0 && part->start_map_index == map &&
            part->end_map_index == map + 1 && part->data_size == (map == 0 ? 100 : 20),
            "fragment boundary changed the original Map range or byte count");
    }
    for (const auto &value : {"0","1","-0.1"}) rejects([&] { conf->set_conf_string("spark.sql.adaptive.rebalancePartitionsSmallPartitionFactor",value); });
    for (const auto origin : {O::ENSURE_REQUIREMENTS,O::REPARTITION_BY_COL,O::REPARTITION_BY_NUM,O::REQUIRED_BY_STATEFUL_OPERATOR}) {
        auto other = stage({300},{{100,100,100}},origin);
        check(rule->apply(other.first) == other.first && other.second->block_reads == 0,"non-Rebalance Origins are excluded");
    }
    auto single = stage({300},{{100,100,100}},O::REBALANCE_PARTITIONS_BY_COL,{},true,true,c::SinglePartition::instance());
    check(bool(cast<aq::AQEShuffleReadExec>(rule->apply(single.first))),"this source rule does not inherit the other rules' SinglePartition exclusion");
    auto pending = stage({300},{{100,100,100}},O::REBALANCE_PARTITIONS_BY_COL,{},true,false);
    conf->set_conf_string("spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled","false");
    check(rule->apply(pending.first) == pending.first,"disabled flag short-circuits pending stats");
    conf->set_conf_string("spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled","true");
    rejects([&] { rule->apply(pending.first); });
    auto nested = make<Input>(e::SparkPlan::Attributes{k},e::SparkPlan::Children{source.first});
    check(bool(cast<aq::AQEShuffleReadExec>(rule->apply(nested)->children()[0])),"source transformUp handles non-root Stage");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.parallelismFirst","false");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.minPartitionSize","1");
    auto coalesce = make<aq::CoalesceShufflePartitions>(session); auto local = make<aq::OptimizeShuffleWithLocalRead>();
    auto optimizer = make<OptimizeStagePlan>(source.first,context,
        std::vector<e::PlanningBorrow<const c::Rule<e::SparkPlan>>>{rule,coalesce,local});
    auto combined = cast<aq::AQEShuffleReadExec>(optimizer->run(source.first,false));
    check(combined && combined->partition_specs().size() == 5 && combined->has_skewed_partition() && !combined->is_local_read(),
        "Skew then Coalesce preserves split sections and LocalRead respects wrapped Rebalance exclusion");
    const auto *last = dynamic_cast<const e::CoalescedPartitionSpec *>(combined->partition_specs().back().get());
    check(last && last->start_reducer_index == 2 && last->end_reducer_index == 4 && last->data_size == 20,
        "coalescing only merges ordinary region after skew section");
    auto required = make<c::ClusteredDistribution>(c::Expression::Children{k},false,std::optional<int32_t>(4));
    auto final = make<OptimizeStagePlan>(source.first,context,
        std::vector<e::PlanningBorrow<const c::Rule<e::SparkPlan>>>{rule},required);
    check(final->run(source.first,true) == source.first,"framework rejects split distribution that breaks final requirement");
}

void optimize_shuffle_with_local_read() {
    lemo::test::initialize_planner_conf();
    auto access = e::CurrentAccess::get();
    auto session = make<CreationSession>(); auto conf = session->configuration();
    lemo::sql::internal::SQLConf::ExistingScope scope(conf);
    auto k = attribute(); auto input = make<Input>(e::SparkPlan::Attributes{k});
    auto logical = make<c::LocalRelation>(c::LogicalPlan::Attributes{k});
    auto context = make<aq::AdaptiveExecutionContext>(session, make<e::QueryExecution>(session, logical));
    auto rule = make<aq::OptimizeShuffleWithLocalRead>();
    check(conf->local_shuffle_reader_enabled(), "source local shuffle reader config defaults true");
    int32_t id = 800;
    using StageAndRuntime = std::pair<e::PlanningBorrow<const aq::ShuffleQueryStageExec>, std::shared_ptr<ShuffleRuntime>>;
    auto stage = [&](int32_t maps, int32_t reducers,
            e::exchange::ShuffleOrigin origin = e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS,
            bool with_stats = true, bool publish = true, c::PartitioningPtr partitioning = {}) -> StageAndRuntime {
        if (!partitioning) partitioning = make<c::HashPartitioning>(c::Expression::Children{k}, reducers);
        auto shuffle = make<e::exchange::ShuffleExchangeExec>(partitioning, input, origin);
        ShuffleSource source(id++, shuffle, shuffle->canonicalized());
        source.runtime->mapper_count = maps; source.runtime->reducer_count = reducers;
        if (publish) {
            auto stats = with_stats ? aq::NativeMaterializationMapStats::create(shuffle->id(),
                std::vector<uint64_t>(static_cast<size_t>(reducers), 1)) : aq::NativeMaterializationMapStats::null();
            source.finish(stats); aq::ShuffleQueryStageCompletion::success(*source.stage, stats);
        }
        return {source.stage, source.runtime};
    };
    auto source = stage(2,5);
    check(rule->can_use_local_shuffle_read(source.first) && source.second->mapper_reads == 0,
        "eligibility only reads published stats and supported Origin");
    auto read = cast<aq::AQEShuffleReadExec>(rule->apply(source.first));
    check(read && read->is_local_read() && read->partition_specs().size() == 4 && read->child() == source.first,
        "two maps/five reducers use floor(5/2) splits per mapper, not five tasks");
    const std::vector<std::tuple<int32_t,int32_t,int32_t>> expected{{0,0,3},{0,3,5},{1,0,3},{1,3,5}};
    for (size_t i = 0; i < expected.size(); ++i) {
        const auto *spec = dynamic_cast<const e::PartialMapperPartitionSpec *>(read->partition_specs()[i].get());
        check(spec && spec->map_index == std::get<0>(expected[i]) && spec->start_reducer_index == std::get<1>(expected[i]) &&
            spec->end_reducer_index == std::get<2>(expected[i]), "source equallyDivide order and early remainder distribution");
    }
    check(source.second->mapper_reads == 1 && source.second->reducer_reads == 1,
        "both actual runtime counts are read once after eligibility");
    auto arranged = [&](int32_t count) {
        e::PartitionSpecs specs;
        for (int32_t i = 0; i < count; ++i) specs.push_back(std::make_shared<const e::CoalescedPartitionSpec>(i,i+1,1));
        return make<aq::AQEShuffleReadExec>(source.first, specs);
    };
    auto single = cast<aq::AQEShuffleReadExec>(rule->apply(arranged(1)));
    const auto *one = dynamic_cast<const e::CoalescedMapperPartitionSpec *>(single->partition_specs()[0].get());
    check(single->partition_specs().size() == 1 && one && one->start_map_index == 0 && one->end_map_index == 2 && one->num_reducers == 5,
        "coalesced advisory smaller than mapper count groups mappers");
    auto three = cast<aq::AQEShuffleReadExec>(rule->apply(arranged(3)));
    check(three->partition_specs().size() == 2, "coalesced advisory 3 with 2 mappers yields 2 local tasks");
    auto equal = cast<aq::AQEShuffleReadExec>(rule->apply(arranged(2)));
    check(equal->partition_specs().size() == 2 && *equal->output_partitioning() == *input->output_partitioning(),
        "one task per mapper preserves the pre-shuffle partitioning");
    auto many_maps = stage(7,3);
    auto grouped = cast<aq::AQEShuffleReadExec>(rule->apply(many_maps.first));
    const std::vector<std::pair<int32_t,int32_t>> map_ranges{{0,3},{3,5},{5,7}};
    check(grouped->partition_specs().size() == map_ranges.size(), "fewer tasks than maps creates coalesced mapper specs");
    for (size_t i = 0; i < map_ranges.size(); ++i) {
        const auto *spec = dynamic_cast<const e::CoalescedMapperPartitionSpec *>(grouped->partition_specs()[i].get());
        check(spec && spec->start_map_index == map_ranges[i].first && spec->end_map_index == map_ranges[i].second && spec->num_reducers == 3,
            "mapper remainder is assigned to earliest buckets");
    }
    // A prior skew arrangement can request more local splits than reducers.
    auto one_mapper = stage(1,2);
    e::PartitionSpecs five_specs;
    for (int i = 0; i < 5; ++i) five_specs.push_back(std::make_shared<const e::PartialReducerPartitionSpec>(0,i,i+1,1));
    auto five = cast<aq::AQEShuffleReadExec>(rule->apply(make<aq::AQEShuffleReadExec>(one_mapper.first, five_specs)));
    check(five->partition_specs().size() == 5, "source retains empty local reducer slices rather than deduplicating them");
    const auto *last = dynamic_cast<const e::PartialMapperPartitionSpec *>(five->partition_specs().back().get());
    check(last && last->start_reducer_index == 2 && last->end_reducer_index == 2, "zero-width local slice is preserved");
    auto huge_maps = stage(INT32_MAX,1);
    auto huge_read = cast<aq::AQEShuffleReadExec>(rule->apply(huge_maps.first));
    const auto *huge = dynamic_cast<const e::CoalescedMapperPartitionSpec *>(huge_read->partition_specs()[0].get());
    check(huge && huge->start_map_index == 0 && huge->end_map_index == INT32_MAX,
        "equallyDivide preserves source Int wrap at MaxValue/one bucket without a huge task vector");
    auto fewer_actual_reducers = stage(1,3, e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS, true, true,
        make<c::RangePartitioning>(input->output_ordering(), 5));
    auto actual = cast<aq::AQEShuffleReadExec>(rule->apply(fewer_actual_reducers.first));
    const auto *actual_last = dynamic_cast<const e::PartialMapperPartitionSpec *>(actual->partition_specs().back().get());
    check(actual->partition_specs().size() == 3 && actual_last && actual_last->end_reducer_index == 3,
        "actual partitioner count may be smaller than planned RangePartitioning count");
    auto null_stats = stage(0,5,e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS,false);
    check(!rule->can_use_local_shuffle_read(null_stats.first) && rule->apply(null_stats.first) == null_stats.first &&
        null_stats.second->mapper_reads == 0, "published None stats keep static plan without reading counts");
    auto zero_maps = stage(0,5);
    rejects([&] { rule->apply(zero_maps.first); });
    check(zero_maps.second->reducer_reads == 0, "source mapper positivity assertion precedes reducer count access");
    source.second->mapper_count.reset();
    rejects([&] { rule->apply(source.first); });
    source.second->mapper_count = 2;
    source.second->reducer_count.reset();
    rejects([&] { rule->apply(source.first); });
    source.second->reducer_count = 5;
    for (const auto origin : {e::exchange::ShuffleOrigin::REPARTITION_BY_COL, e::exchange::ShuffleOrigin::REPARTITION_BY_NUM,
            e::exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_COL, e::exchange::ShuffleOrigin::REQUIRED_BY_STATEFUL_OPERATOR}) {
        auto unsupported = stage(2,5,origin);
        check(rule->apply(unsupported.first) == unsupported.first && unsupported.second->mapper_reads == 0,
            "unsupported Shuffle Origins preserve the original plan");
    }
    auto rebalanced = stage(2,5,e::exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE);
    check(bool(cast<aq::AQEShuffleReadExec>(rule->apply(rebalanced.first))), "direct REBALANCE_BY_NONE Stage permits local read");
    auto rebalanced_read = make<aq::AQEShuffleReadExec>(rebalanced.first, e::PartitionSpecs{std::make_shared<const e::CoalescedPartitionSpec>(0,5,5)});
    check(rule->apply(rebalanced_read) == rebalanced_read, "wrapped Stage additionally requires ENSURE_REQUIREMENTS");
    auto single_partition = stage(2,1,e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS,true,true,c::SinglePartition::instance());
    check(rule->apply(single_partition.first) == single_partition.first, "SinglePartition excludes local optimization");
    auto pending = stage(2,5,e::exchange::ShuffleOrigin::REPARTITION_BY_NUM,true,false);
    rejects([&] { rule->can_use_local_shuffle_read(pending.first); });
    conf->set_conf_string("spark.sql.adaptive.localShuffleReader.enabled", "false");
    check(rule->apply(pending.first) == pending.first, "disabled rule returns before pending-stage or Origin inspection");
    conf->set_conf_string("spark.sql.adaptive.localShuffleReader.enabled", "true");
    auto b = make<c::AttributeReference>("build_key", duckdb::LogicalType::INTEGER);
    auto build_input = make<Input>(e::SparkPlan::Attributes{b});
    auto broadcast = make<e::exchange::BroadcastExchangeExec>(
        make<e::joins::HashedRelationBroadcastMode>(c::Expression::Children{b}), build_input);
    BroadcastSource broadcast_source(broadcast);
    auto residual = make<c::Literal>(duckdb::Value::BOOLEAN(true));
    auto join = [&](PP left, PP right, c::BuildSide side) {
        return make<e::joins::BroadcastHashJoinExec>(e::SparkPlan::Expressions{left->output()[0]}, e::SparkPlan::Expressions{right->output()[0]},
            make<c::Inner>(), side, std::optional<c::Expression::Ptr>(residual), left, right, false, e::joins::BroadcastHashJoinOptions{3});
    };
    auto build_right = join(source.first, broadcast_source.stage, c::BuildRight);
    auto right_result = cast<e::joins::BroadcastHashJoinExec>(rule->apply(build_right));
    check(cast<aq::AQEShuffleReadExec>(right_result->left()) && right_result->right() == broadcast_source.stage &&
        right_result->build_side() == c::BuildRight && right_result->options().output_partitioning_expand_limit == 3 &&
        right_result->left_keys() == build_right->left_keys() && right_result->right_keys() == build_right->right_keys() &&
        right_result->condition() == build_right->condition(),
        "BuildRight changes only left probe child and preserves real Join parameters");
    auto build_left = join(broadcast_source.stage, source.first, c::BuildLeft);
    auto left_result = cast<e::joins::BroadcastHashJoinExec>(rule->apply(build_left));
    check(left_result->left() == broadcast_source.stage && bool(cast<aq::AQEShuffleReadExec>(left_result->right())),
        "BuildLeft changes only right probe child");
    auto alias = make<c::Alias>(k, "probe_key");
    auto projection = make<e::ProjectExec>(e::ProjectExec::NamedList{alias}, source.first);
    auto projected_join = join(projection, broadcast_source.stage, c::BuildRight);
    auto projected_result = cast<e::joins::BroadcastHashJoinExec>(rule->apply(projected_join));
    auto projected_probe = cast<e::ProjectExec>(projected_result->left());
    check(projected_probe && projected_probe->project_list() == projection->project_list() &&
        projected_result->left_keys() == projected_join->left_keys() && projected_result->right() == broadcast_source.stage,
        "local probe rewrite preserves its projection, Join keys and broadcast child");
    auto projected_read = cast<aq::AQEShuffleReadExec>(projected_probe->child());
    check(projected_read && projected_read->is_local_read() && projected_read->child() == source.first,
        "local probe rewrite reads the original Shuffle beneath one column projection");
    auto computed = make<e::ProjectExec>(
        e::ProjectExec::NamedList{make<c::Alias>(make<c::Literal>(duckdb::Value::INTEGER(1)), "computed_key")},
        source.first);
    auto computed_join = join(computed, broadcast_source.stage, c::BuildRight);
    check(rule->apply(computed_join) == computed_join, "computed probe projection keeps the original read");
    auto wrong_side = join(source.first, input, c::BuildLeft);
    check(rule->apply(wrong_side) == wrong_side, "an eligible build child is not rewritten as a probe");
    rejects([&] { rule->apply(join(pending.first, source.first, c::BuildLeft)); });
    auto nested_plan = make<Input>(e::SparkPlan::Attributes{k}, e::SparkPlan::Children{source.first});
    check(rule->apply(nested_plan) == nested_plan, "non-BHJ nested shuffle is not independently rewritten");
    auto nested_join = make<Input>(e::SparkPlan::Attributes{k}, e::SparkPlan::Children{build_right});
    check(bool(cast<aq::AQEShuffleReadExec>(rule->apply(nested_join)->children()[0]->children()[0])),
        "source transformDown reaches a nested broadcast join");
    // AQE framework, not the rule, owns ValidateRequirements fallback.
    auto require_hash = make<c::ClusteredDistribution>(c::Expression::Children{k}, false, std::optional<int32_t>(5));
    auto optimizer = make<OptimizeStagePlan>(source.first, context,
        std::vector<e::PlanningBorrow<const c::Rule<e::SparkPlan>>>{rule}, require_hash);
    check(optimizer->run(source.first, true) == source.first, "changed local read is rejected when final hash distribution is required");
    check(bool(cast<aq::AQEShuffleReadExec>(optimizer->run(source.first, false))), "non-final stage may adopt valid local read");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.parallelismFirst", "false");
    conf->set_conf_string("spark.sql.adaptive.advisoryPartitionSizeInBytes", "100");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.minPartitionSize", "1");
    auto coalesce = make<aq::CoalesceShufflePartitions>(session);
    auto ordered = make<OptimizeStagePlan>(source.first, context,
        std::vector<e::PlanningBorrow<const c::Rule<e::SparkPlan>>>{coalesce, rule});
    auto combined = cast<aq::AQEShuffleReadExec>(ordered->run(source.first, false));
    check(combined && combined->partition_specs().size() == 1 &&
        dynamic_cast<const e::CoalescedMapperPartitionSpec *>(combined->partition_specs()[0].get()),
        "real Coalesce then LocalRead sequence reuses the one-task coalesced advisory");
    conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations", "false");
    check(optimizer->run(source.first, true) == source.first, "original final-stage switch filters the new shuffle-read rule");
}

void aqe_shuffle_coalescing() {
    lemo::test::initialize_planner_conf();
    auto access = e::CurrentAccess::get();
    auto k = attribute(); auto input = make<Input>(e::SparkPlan::Attributes{k});
    auto session = make<CreationSession>(); auto conf = session->configuration();
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.parallelismFirst", "false");
    conf->set_conf_string("spark.sql.adaptive.advisoryPartitionSizeInBytes", "100");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.minPartitionSize", "1");
    int32_t id = 600;
    auto stage = [&](std::vector<uint64_t> bytes, e::exchange::ShuffleOrigin origin = e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS,
            c::PartitioningPtr partitioning = {}, std::optional<int64_t> advisory = {}) {
        if (!partitioning) partitioning = make<c::HashPartitioning>(c::Expression::Children{k}, static_cast<int32_t>(bytes.size()));
        auto shuffle = make<e::exchange::ShuffleExchangeExec>(partitioning, input, origin, advisory);
        ShuffleSource source(id++, shuffle, shuffle->canonicalized());
        auto stats = aq::NativeMaterializationMapStats::create(shuffle->id(), std::move(bytes));
        source.finish(stats); aq::ShuffleQueryStageCompletion::success(*source.stage, stats);
        return source.stage;
    };
    auto rule = make<aq::CoalesceShufflePartitions>(session);
    auto source = stage({10,0,20,0,0});
    auto read = cast<aq::AQEShuffleReadExec>(rule->apply(source));
    check(read && read->child() == source && read->is_coalesced_read() && read->has_coalesced_partition() &&
        !read->is_local_read() && !read->has_skewed_partition(), "coalesce rule wraps the actual published Shuffle Stage");
    auto hash = cast<c::CoalescedHashPartitioning>(read->output_partitioning());
    check(hash && hash->num_partitions() == 1 && hash->partitions() == std::vector<c::CoalescedBoundary>{{0,5}} &&
        read->output() == source->output(), "coalesced hash retains keys and source boundaries");
    check(read->partition_data_sizes() == std::optional<std::vector<int64_t>>(std::vector<int64_t>{30}), "original attached dataSize is consumed");
    const auto occurrence = [&](e::SparkPlan::Ptr child) {
        auto alias = make<c::Alias>(child->output().front(), "reader_key");
        auto view = make<e::ProjectExec>(e::ProjectExec::NamedList{alias}, child);
        view->set_tag_value(e::reuse::ReuseExchangeAndSubquery::NATIVE_SHUFFLE_OCCURRENCE, true);
        return view;
    };
    const auto view = occurrence(read);
    check(view->canonicalized()->fast_equals(*read->canonicalized()) &&
        view->canonicalized()->hash_code() == read->canonicalized()->hash_code() &&
        view->output().front()->expr_id() != read->output().front()->expr_id(),
        "a positional alias preserves the coalesced read key and its own output identity");
    const auto split = make<aq::AQEShuffleReadExec>(source, e::PartitionSpecs{
        std::make_shared<const e::CoalescedPartitionSpec>(0,2,10),
        std::make_shared<const e::CoalescedPartitionSpec>(2,5,20)});
    check(!view->canonicalized()->fast_equals(*occurrence(split)->canonicalized()) &&
        !view->canonicalized()->fast_equals(*source->canonicalized()),
        "different partition specs and a bare stage retain distinct keys");
    rejects([&] { make<aq::AQEShuffleReadExec>(source, e::PartitionSpecs{}); });
    rejects([&] { make<aq::AQEShuffleReadExec>(source, e::PartitionSpecs{
        std::make_shared<const e::PartialMapperPartitionSpec>(0,0,1), std::make_shared<const e::CoalescedPartitionSpec>(0,1,10)}); });
    auto local = make<aq::AQEShuffleReadExec>(source, e::PartitionSpecs{
        std::make_shared<const e::PartialMapperPartitionSpec>(0,0,5), std::make_shared<const e::PartialMapperPartitionSpec>(1,0,5)});
    check(local->is_local_read() && !local->is_coalesced_read() &&
        (*local->output_partitioning() == *input->output_partitioning()) && !local->partition_data_sizes(),
        "one task per mapper preserves pre-shuffle partitioning and has no size metrics");
    check(!occurrence(local)->canonicalized()->fast_equals(*local->canonicalized()),
        "a local mapper read stays outside coalesced occurrence normalization");
    auto nested_shuffle = make<e::exchange::ShuffleExchangeExec>(make<c::HashPartitioning>(c::Expression::Children{k}, 5),
        source->shuffle(), e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS);
    ShuffleSource nested(id++, nested_shuffle, nested_shuffle->canonicalized());
    auto replacement = make<c::AttributeReference>("renamed", duckdb::LogicalType::INTEGER);
    auto reused = nested.stage->new_reuse_instance(id++, {replacement});
    auto reused_local = make<aq::AQEShuffleReadExec>(reused, e::PartitionSpecs{std::make_shared<const e::PartialMapperPartitionSpec>(0,0,5)});
    auto reused_hash = cast<c::HashPartitioning>(reused_local->output_partitioning());
    check(reused_hash && reused_hash->expressions()[0] == replacement, "local reused read rewrites pre-shuffle partitioning attributes");
    auto range_stage = stage({10,10,10,10,10}, e::exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_COL,
        make<c::RangePartitioning>(input->output_ordering(), 5));
    auto range_read = cast<aq::AQEShuffleReadExec>(rule->apply(range_stage));
    check(range_read && cast<c::RangePartitioning>(range_read->output_partitioning())->num_partitions() == 1,
        "coalesced range partitioning retains ordering with the new count");
    auto round_robin = stage({10,10,10,10,10}, e::exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE,
        make<c::RoundRobinPartitioning>(5));
    auto round_read = cast<aq::AQEShuffleReadExec>(rule->apply(round_robin));
    check(round_read && cast<c::RoundRobinPartitioning>(round_read->output_partitioning())->num_partitions() == 1,
        "coalesced round robin updates its count");
    auto overlapping = make<aq::AQEShuffleReadExec>(source, e::PartitionSpecs{
        std::make_shared<const e::CoalescedPartitionSpec>(0,2,10), std::make_shared<const e::CoalescedPartitionSpec>(1,3,20)});
    check(!overlapping->is_coalesced_read() && bool(cast<c::UnknownPartitioning>(overlapping->output_partitioning())),
        "overlapping reducer ranges do not advertise coalesced distribution");
    auto two_ranges = [&](int32_t split) {
        return make<aq::AQEShuffleReadExec>(source, e::PartitionSpecs{
            std::make_shared<const e::CoalescedPartitionSpec>(0,split,10),
            std::make_shared<const e::CoalescedPartitionSpec>(split,5,20)});
    };
    auto left_read = two_ranges(2);
    auto validate_join = [&](PP right_read) {
        auto join = make<e::joins::ShuffledHashJoinExec>(Expressions{k}, Expressions{k},
            make<c::Inner>(), c::BuildRight, std::nullopt, left_read, right_read);
        return e::exchange::ValidateRequirements::validate_node(*join);
    };
    check(validate_join(two_ranges(2)), "co-partitioned Join accepts identical reducer intervals");
    check(!validate_join(two_ranges(3)), "co-partitioned Join rejects different reducer intervals with equal counts");
    auto canonical = cast<aq::AQEShuffleReadExec>(read->canonicalized());
    check(canonical && !cast<aq::ShuffleQueryStageExec>(canonical->child()), "canonicalization removes the Stage wrapper");
    rejects([&] { canonical->execute(); });
    rejects([&] { read->execute(); }); // Existing runtime has no partition-spec RDD provider, never silently delegates static execute.
    auto copied = cast<aq::AQEShuffleReadExec>(read->clone());
    check(copied && copied->fast_equals(*read), "copy/canonical metadata retains all specs");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled", "false");
    check(rule->apply(source) == source, "disabled coalescing leaves the original legal plan");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled", "true");
    auto fixed = stage({10,10,10}, e::exchange::ShuffleOrigin::REPARTITION_BY_NUM);
    auto single = stage({30}, e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS, c::SinglePartition::instance());
    check(rule->apply(fixed) == fixed && rule->apply(single) == single, "explicit repartition count and SinglePartition are excluded");
    auto mixed = make<Input>(e::SparkPlan::Attributes{k}, e::SparkPlan::Children{source, fixed});
    auto non_stage_leaf = make<Input>(e::SparkPlan::Attributes{k}, e::SparkPlan::Children{source, input});
    check(rule->apply(mixed) == mixed && rule->apply(non_stage_leaf) == non_stage_leaf,
        "whole compatible group is skipped for unsupported Shuffle or a non-Exchange leaf");
    auto other = stage({10,20,30});
    auto union_plan = make<e::UnionExec>(e::SparkPlan::Children{source, other});
    auto union_result = rule->apply(union_plan);
    check(bool(cast<aq::AQEShuffleReadExec>(union_result->children()[0])) &&
        bool(cast<aq::AQEShuffleReadExec>(union_result->children()[1])), "Union groups coalesce independently despite unequal reducer counts");
    auto dense = stage({30,30,30,30});
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.minPartitionSize", "40");
    auto test_read = cast<aq::AQEShuffleReadExec>(rule->apply(dense));
    check(test_read && test_read->partition_specs().size() == 2, "testing-only minimum size clamp is advisory/5");
    auto exploding = make<e::joins::CartesianProductExec>(dense, dense);
    check(rule->apply(exploding) == exploding, "exploding join uses minimum partition size as advisory target");
    class ProductionHost final : public lemo::sql::internal::SQLConfRuntime {
    public:
        bool is_testing() const override { return false; }
        bool is_scheduler_event_loop_thread() const override { return false; }
    };
    lemo::sql::internal::SQLConf::set_runtime(std::make_shared<ProductionHost>());
    auto production_read = cast<aq::AQEShuffleReadExec>(rule->apply(dense));
    check(production_read && production_read->partition_specs().size() == 1, "production minimum may force merge beyond advisory target");
    lemo::test::initialize_planner_conf();
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.minPartitionSize", "1");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.parallelismFirst", "true");
    rejects([&] { rule->apply(dense); });
    auto parallelism = aq::CoalesceShufflePartitions::DefaultParallelism::make(access, std::tuple<int32_t>{2},
        [](c::PlanningOwnerAccess &, const std::tuple<int32_t> &captured) -> int32_t { return std::get<0>(captured); });
    rule = make<aq::CoalesceShufflePartitions>(session, parallelism);
    auto two = cast<aq::AQEShuffleReadExec>(rule->apply(dense));
    check(two && two->partition_specs().size() == 2, "parallelismFirst uses the supplied actual defaultParallelism adapter");
    auto context = make<aq::AdaptiveExecutionContext>(session, make<e::QueryExecution>(session, make<c::LocalRelation>(c::LogicalPlan::Attributes{k})));
    auto required = make<c::ClusteredDistribution>(c::Expression::Children{k}, false, std::optional<int32_t>(4));
    auto optimizer = make<OptimizeStagePlan>(dense, context, std::vector<e::PlanningBorrow<const c::Rule<e::SparkPlan>>>{rule}, required);
    check(optimizer->run(dense, true) == dense, "final required distribution rejection retains the old plan");
    check(bool(cast<aq::AQEShuffleReadExec>(optimizer->run(dense, false))), "non-final stage uses UnspecifiedDistribution");
    conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations", "false");
    check(optimizer->run(dense, true) == dense, "final-stage switch filters AQEShuffleReadRules");
    check(bool(cast<aq::AQEShuffleReadExec>(optimizer->run(dense, false))), "final-stage switch does not filter non-final stages");
}

void adaptive_stage_creation() {
    static_assert(std::is_abstract_v<aq::AdaptiveSparkPlanExec>);
    lemo::test::initialize_planner_conf();
    auto access = e::CurrentAccess::get();
    auto k = attribute(); auto logical = make<c::LocalRelation>(c::LogicalPlan::Attributes{k});
    auto input = make<Input>(e::SparkPlan::Attributes{k}); input->set_logical_link(logical);
    auto session = make<CreationSession>();
    auto query = make<e::QueryExecution>(session, logical);
    auto context = make<aq::AdaptiveExecutionContext>(session, query);
    auto ids = make<aq::QueryStageIdGenerator>();
    auto shuffle = [&](PP child) {
        auto result = make<e::exchange::ShuffleExchangeExec>(make<c::HashPartitioning>(c::Expression::Children{k}, 2),
            child, e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS, 64);
        result->set_logical_link(logical); return result;
    };
    auto inner = shuffle(input); auto outer = shuffle(inner);
    auto controller = make<CreationPlan>(outer, context, ids);
    auto outcome = aq::MaterializationOutcome::from_signal(access, aq::NativeMaterializationSignal::create(), close_failure(access));
    auto producer = aq::MaterializationProducerGuard::create(access, outcome); producer.success(native(TestValue{17}));
    using Captures = std::tuple<e::PlanningBorrow<const aq::MaterializationOutcome>>;
    auto handler = aq::ResultQueryStageExec::Handler::make(access, Captures{outcome},
        +[](e::PlanningOwnerAccess &access, const Captures &captures, PP) {
            return aq::MaterializationFuture(std::get<0>(captures));
        });
    auto result = controller->create_query_stages(handler, outer, true);
    check(!result.all_child_stages_materialized && result.new_stages.size() == 1 && ids->current_id() == 1,
        "only the innermost ready Exchange is created; no Result Stage yet");
    auto first = cast<aq::ShuffleQueryStageExec>(result.new_stages[0]);
    check(first && first->id() == 0 && first->plan()->children()[0] == input && !first->is_materialized(),
        "ready source outcome does not imply published Stage materialization");
    check(controller->events() == std::vector<int>({10,20,30}), "source optimize/post/runtime order");
    auto next = controller->create_query_stages(handler, result.new_plan, false);
    check(next.new_stages.empty() && !next.all_child_stages_materialized && ids->current_id() == 1,
        "pending existing Stage prevents parent creation and is not returned as new");
    auto publish = [&](e::PlanningBorrow<const aq::ShuffleQueryStageExec> stage) {
        aq::ShuffleQueryStageCompletion::success(*stage, stage->outcome()->get_ready().get<aq::NativeMaterializationMapStats>());
    };
    publish(first);
    result = controller->create_query_stages(handler, result.new_plan, false);
    auto second = cast<aq::ShuffleQueryStageExec>(result.new_plan);
    check(second && second->id() == 1 && result.new_stages.size() == 1 && !result.all_child_stages_materialized,
        "parent Exchange is created after its child publication");
    publish(second);
    result = controller->create_query_stages(handler, result.new_plan, false);
    auto final = cast<aq::ResultQueryStageExec>(result.new_plan);
    check(final && final->id() == 2 && result.new_stages.size() == 1 && !result.all_child_stages_materialized,
        "Result Stage is created only after no new Exchange stages and all children ready");
    check(controller->events() == std::vector<int>({10,20,30,10,20,30,11,21}),
        "final stage optimization uses the wrapper output mode");
    auto submission = aq::ResultQueryStageSubmission::start(access, final); submission.publish();
    next = controller->create_query_stages(handler, final, false);
    check(next.all_child_stages_materialized && next.new_stages.empty() && next.new_plan == final,
        "settled Result Stage is returned unchanged during the same action");
    auto fresh = controller->create_query_stages(handler, final, true);
    check(fresh.new_plan != final && fresh.new_stages[0]->id() == 3 && bool(fresh.new_plan->logical_link()),
        "firstRun allocates a fresh Result Stage for a repeated action");
    check(controller->events().size() == 8, "repeat Result creation bypasses re-optimizing its already optimized plan");
    auto missing = shuffle(make<Input>(e::SparkPlan::Attributes{k}));
    missing->unset_tag_value(e::SparkPlan::LOGICAL_PLAN_TAG);
    // Remove the inherited tag from the child as well, so no source mapping exists.
    missing->children()[0]->unset_tag_value(e::SparkPlan::LOGICAL_PLAN_INHERITED_TAG);
    const auto before_missing = ids->current_id();
    rejects([&] { controller->new_query_stage(missing); });
    check(ids->current_id() == before_missing + 1, "source increments ID after construction and before logical-link assertion");
    controller->bad_post(true); const auto before_bad = ids->current_id();
    rejects([&] { controller->new_query_stage(inner); });
    check(ids->current_id() == before_bad, "invalid post-stage root is rejected before allocating an ID");
    controller->bad_post(false);
    auto alternate = make<c::LocalRelation>(c::LogicalPlan::Attributes{});
    inner->set_tag_value(aq::AdaptiveSparkPlanExec::TEMP_LOGICAL_PLAN_TAG, LP(alternate));
    auto temp = controller->new_query_stage(inner);
    check(temp->logical_link() == alternate, "temporary logical link wins over ordinary link");
    inner->unset_tag_value(aq::AdaptiveSparkPlanExec::TEMP_LOGICAL_PLAN_TAG);
    auto failed = make_stage(500, input, c::Statistics(1));
    auto failure = c::PlanningFailure::capture(access, std::make_exception_ptr(Error("creation failure identity")));
    failed->publish_failure(failure);
    bool preserved = false;
    try { controller->create_non_result_query_stages(failed); }
    catch (const Error &error) { preserved = std::string(error.what()) == "creation failure identity"; }
    check(preserved, "failed existing Stage rethrows the original typed error before readiness");
    // Fast reuse must avoid traversing the failed child at all.
    auto reusable = cast<aq::ExchangeQueryStageExec>(controller->new_query_stage(inner));
    auto reuse_context = make<aq::AdaptiveExecutionContext>(session, query);
    auto reuse_controller = make<CreationPlan>(inner, reuse_context, make<aq::QueryStageIdGenerator>());
    reuse_context->cache_stage(inner->canonicalized(), reusable);
    auto cached_exchange = shuffle(failed);
    check(cached_exchange->canonicalized()->fast_equals(*inner->canonicalized()), "failed child has the cached original canonical plan");
    auto reused = reuse_controller->create_non_result_query_stages(cached_exchange);
    check(reused.new_plan != reusable && reused.new_stages.size() == 1 &&
        cast<aq::ShuffleQueryStageExec>(reused.new_plan)->runtime() == cast<aq::ShuffleQueryStageExec>(reusable)->runtime(),
        "cache reuse allocates a new metadata Stage sharing the actual runtime and publication");
    session->configuration()->set_conf_string("spark.sql.exchange.reuse", "false");
    auto standalone = reuse_controller->create_non_result_query_stages(inner);
    check(cast<aq::ShuffleQueryStageExec>(standalone.new_plan)->runtime() != cast<aq::ShuffleQueryStageExec>(reusable)->runtime(),
        "disabled exchange reuse creates a distinct real Stage binding");
    session->configuration()->set_conf_string("spark.sql.exchange.reuse", "true");
    // Both cache probes must ignore a nullable producer when the requested
    // occurrence proves NOT NULL. Keep the first cache owner intact.
    const auto required = k->with_nullability(false);
    const auto strict_input = make<Input>(Attributes{required});
    const auto strict_logical = make<c::LocalRelation>(c::LogicalPlan::Attributes{required});
    strict_input->set_logical_link(strict_logical);
    const auto strict_project = make<e::ProjectExec>(e::ProjectExec::NamedList{required}, strict_input);
    const auto relaxed_project = make<e::ProjectExec>(e::ProjectExec::NamedList{k}, strict_input);
    const auto strict_shuffle = shuffle(strict_project);
    const auto relaxed_shuffle = shuffle(relaxed_project);
    check(strict_shuffle->canonicalized()->fast_equals(*relaxed_shuffle->canonicalized()),
        "canonicalization erases the projected attribute's nullable flag");
    const auto relaxed_stage = cast<aq::ShuffleQueryStageExec>(controller->new_query_stage(relaxed_shuffle));
    for (const bool late : {false, true}) {
        auto isolated = make<aq::AdaptiveExecutionContext>(session, query);
        auto fresh_ids = make<aq::QueryStageIdGenerator>();
        auto strict_plan = make<CreationPlan>(strict_shuffle, isolated, fresh_ids);
        if (late) strict_plan->competitor(relaxed_stage);
        else isolated->cache_stage(relaxed_shuffle->canonicalized(), relaxed_stage);
        auto created = strict_plan->create_non_result_query_stages(strict_shuffle);
        auto own = cast<aq::ShuffleQueryStageExec>(created.new_plan);
        check(own && fresh_ids->current_id() == 1 && created.new_stages.size() == 1 &&
            own->runtime() != relaxed_stage->runtime() &&
            !own->output().front()->nullable() && isolated->find_stage(strict_shuffle->canonicalized()) == relaxed_stage,
            "incompatible cache hit keeps the fresh Stage and does not allocate a reuse instance");
    }
    // A provider can insert a competing cache value after the initial miss.
    auto context2 = make<aq::AdaptiveExecutionContext>(session, query);
    auto ids2 = make<aq::QueryStageIdGenerator>();
    auto racing = make<CreationPlan>(inner, context2, ids2); racing->competitor(reusable);
    auto raced = racing->create_non_result_query_stages(inner);
    check(ids2->current_id() == 2 && raced.new_stages[0]->id() == 1 &&
        cast<aq::ShuffleQueryStageExec>(raced.new_plan)->runtime() == cast<aq::ShuffleQueryStageExec>(reusable)->runtime(),
        "second cache check discards the fresh Stage then allocates the reuse ID in source order");
    publish(cast<aq::ShuffleQueryStageExec>(reusable));
    auto ready_reuse = reuse_controller->create_non_result_query_stages(inner);
    check(ready_reuse.all_child_stages_materialized && ready_reuse.new_stages.empty(),
        "already published cached Stage returns no new materialization work");
    auto immediate_result = reuse_controller->create_query_stages(handler, inner, true);
    check(bool(cast<aq::ResultQueryStageExec>(immediate_result.new_plan)) && immediate_result.new_stages.size() == 1,
        "immediately materialized reuse creates Result Stage in the same source pass");
    auto broadcast = make<e::exchange::BroadcastExchangeExec>(c::IdentityBroadcastMode::instance(), input);
    broadcast->set_logical_link(logical);
    auto b = controller->create_non_result_query_stages(broadcast);
    check(bool(cast<aq::BroadcastQueryStageExec>(b.new_plan)) && b.new_stages.size() == 1,
        "Broadcast follows the same source readiness path with its typed runtime");
    auto sibling_context = make<aq::AdaptiveExecutionContext>(session, query);
    auto sibling_ids = make<aq::QueryStageIdGenerator>();
    auto siblings = make<Input>(e::SparkPlan::Attributes{k}, e::SparkPlan::Children{inner, broadcast});
    auto sibling_controller = make<CreationPlan>(siblings, sibling_context, sibling_ids);
    auto accumulated = sibling_controller->create_non_result_query_stages(siblings);
    check(accumulated.new_stages.size() == 2 && accumulated.new_stages[0]->id() == 0 &&
        accumulated.new_stages[1]->id() == 1 && !accumulated.all_child_stages_materialized &&
        bool(cast<aq::ShuffleQueryStageExec>(accumulated.new_stages[0])) &&
        bool(cast<aq::BroadcastQueryStageExec>(accumulated.new_stages[1])),
        "generic parent visits all siblings and preserves child/new Stage order");
}

void late_probe_inputs() {
    lemo::test::initialize_planner_conf();
    auto conf = lemo::sql::internal::SQLConf::create_native_safe();
    lemo::sql::internal::SQLConf::ExistingScope scope(conf);
    auto a = attribute(), b = attribute();
    auto shuffle = [](c::AttributePtr key, int buckets = 4) {
        return make<e::exchange::ShuffleExchangeExec>(make<c::HashPartitioning>(Expressions{key}, buckets),
            make<Input>(e::SparkPlan::Attributes{key}), e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS, 64);
    };
    auto left = shuffle(a), right = shuffle(b);
    ShuffleSource probe(1, left, left->canonicalized()), build(2, right, right->canonicalized());
    auto outer = make<c::LeftOuter>();
    auto original = [&](PP l, PP r, bool skew = false) {
        return make<e::joins::ShuffledHashJoinExec>(Expressions{a}, Expressions{b}, outer,
            c::BuildRight, std::nullopt, l, r, skew);
    };
    auto bound = c::BindReferences::bind_references(Expressions{b}, c::AttributeSeq(build.stage->output()));
    auto mode = make<e::joins::HashedRelationBroadcastMode>(bound);
    auto proposed = [&](PP l, PP r) {
        return make<e::joins::BroadcastHashJoinExec>(Expressions{a}, Expressions{b}, outer,
            c::BuildRight, std::nullopt, l, make<e::exchange::BroadcastExchangeExec>(mode, r));
    };
    auto matches = [&](PP before, PP after) {
        return aq::late_probe_inputs_match(before, after, probe.stage, build.stage);
    };
    auto base = original(probe.stage, build.stage);
    auto candidate = proposed(probe.stage, build.stage);
    ASSERT_TRUE(matches(base, candidate));
    ShuffleSource replacement(2, right, right->canonicalized());
    EXPECT_FALSE(matches(base, proposed(probe.stage, replacement.stage)));
    auto smaller = shuffle(b, 2);
    ShuffleSource mismatch(5, smaller, smaller->canonicalized());
    EXPECT_FALSE(aq::late_probe_inputs_match(original(probe.stage, mismatch.stage),
        proposed(probe.stage, mismatch.stage), probe.stage, mismatch.stage));
    EXPECT_FALSE(matches(original(build.stage, probe.stage), candidate));
    EXPECT_FALSE(matches(base, proposed(build.stage, probe.stage)));
    EXPECT_FALSE(matches(original(probe.stage, build.stage, true), candidate));
    EXPECT_FALSE(aq::late_probe_inputs_match(original(probe.stage, probe.stage),
        proposed(probe.stage, probe.stage), probe.stage, probe.stage));
    auto reused = cast<aq::ShuffleQueryStageExec>(build.stage->new_reuse_instance(3, build.stage->output()));
    EXPECT_FALSE(aq::late_probe_inputs_match(original(probe.stage, reused),
        proposed(probe.stage, reused), probe.stage, reused));
    auto read = [](PP stage) {
        return make<aq::AQEShuffleReadExec>(stage, e::PartitionSpecs{
            std::make_shared<const e::CoalescedPartitionSpec>(0, 4, 10)});
    };
    EXPECT_FALSE(matches(original(read(probe.stage), build.stage), candidate));
    EXPECT_FALSE(matches(base, proposed(read(probe.stage), build.stage)));
    EXPECT_FALSE(matches(base, proposed(probe.stage, read(build.stage))));
    auto project = [&](PP plan, c::AttributePtr key) {
        return make<e::ProjectExec>(e::ProjectExec::NamedList{key}, plan);
    };
    EXPECT_TRUE(matches(project(base, a), project(candidate, a)));
    EXPECT_FALSE(matches(project(base, a), project(candidate, b)));
    EXPECT_FALSE(matches(base, project(candidate, a)));
    EXPECT_TRUE(matches(base, proposed(probe.stage, project(build.stage, b))));
    EXPECT_FALSE(matches(base, proposed(probe.stage, project(build.stage, a))));
    ASSERT_TRUE(b->nullable());
    auto required = b->with_nullability(false);
    EXPECT_FALSE(matches(base, proposed(probe.stage, project(build.stage, required))));
    auto filtered = shuffle(required);
    ShuffleSource non_null(4, filtered, filtered->canonicalized());
    EXPECT_TRUE(aq::late_probe_inputs_match(original(probe.stage, non_null.stage),
        proposed(probe.stage, project(non_null.stage, b)), probe.stage, non_null.stage));
    auto merge = [&](bool global, c::SortDirection direction) {
        auto order = c::SortOrder::Ordering{make<c::SortOrder>(a, direction)};
        return make<e::joins::SortMergeJoinExec>(Expressions{a}, Expressions{b}, outer, std::nullopt,
            make<e::SortExec>(order, global, probe.stage), build.stage);
    };
    EXPECT_TRUE(matches(merge(false, c::SortDirection::ascending()), candidate));
    EXPECT_FALSE(matches(merge(true, c::SortDirection::ascending()), candidate));
    EXPECT_FALSE(matches(merge(false, c::SortDirection::descending()), candidate));
}

void late_probe_policy() {
    lemo::test::initialize_planner_conf();
    auto conf = lemo::sql::internal::SQLConf::create_native_safe();
    lemo::sql::internal::SQLConf::ExistingScope scope(conf);
    conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold", "-1");
    conf->set_conf_string("spark.sql.adaptive.autoBroadcastJoinThreshold", "4096");
    auto a = attribute(), b = attribute();
    auto left = make<Input>(e::SparkPlan::Attributes{a});
    auto right = make<Input>(e::SparkPlan::Attributes{b});
    auto outer = make<c::LeftOuter>();
    auto original = make<e::joins::ShuffledHashJoinExec>(Expressions{a}, Expressions{b}, outer,
        c::BuildRight, std::nullopt, left, right);
    auto candidate = make<e::joins::BroadcastHashJoinExec>(Expressions{a}, Expressions{b}, outer,
        c::BuildRight, std::nullopt, left, right);
    auto policy = [&] { return aq::late_probe_policy(*original, *candidate, *conf); };
    EXPECT_FALSE(policy().optional_left_outer_build_right);
    auto link = [&](c::JoinHint hint) {
        original->set_logical_link(make<c::Join>(make<c::LocalRelation>(c::LogicalPlan::Attributes{a}),
            make<c::LocalRelation>(c::LogicalPlan::Attributes{b}), outer, std::nullopt, hint));
    };
    link(c::JoinHint::NONE);
    EXPECT_TRUE(policy().optional_left_outer_build_right);
    EXPECT_TRUE(policy().adaptive_broadcast);
    EXPECT_TRUE(policy().dynamic_selection);
    EXPECT_FALSE(policy().explicit_strategy);
    EXPECT_FALSE(aq::late_probe_policy(*candidate, *candidate, *conf).optional_left_outer_build_right);
    EXPECT_FALSE(aq::late_probe_policy(*original, *original, *conf).optional_left_outer_build_right);
    auto other_key = make<e::joins::BroadcastHashJoinExec>(Expressions{a}, Expressions{attribute()}, outer,
        c::BuildRight, std::nullopt, left, right);
    EXPECT_FALSE(aq::late_probe_policy(*original, *other_key, *conf).optional_left_outer_build_right);
    auto filtered = make<e::joins::BroadcastHashJoinExec>(Expressions{a}, Expressions{b}, outer,
        c::BuildRight, std::optional<c::Expression::Ptr>{make<c::IsNotNull>(a)}, left, right);
    EXPECT_FALSE(aq::late_probe_policy(*original, *filtered, *conf).optional_left_outer_build_right);
    auto nested = make<e::joins::BroadcastHashJoinExec>(Expressions{a}, Expressions{b}, outer,
        c::BuildRight, std::nullopt, original, right);
    EXPECT_FALSE(aq::late_probe_policy(*original, *nested, *conf).optional_left_outer_build_right);
    c::JoinHint hint;
    hint.left_hint = c::HintInfo{};
    hint.left_hint->strategy = c::SHUFFLE_MERGE;
    link(hint);
    EXPECT_TRUE(policy().explicit_strategy);
    std::swap(hint.left_hint, hint.right_hint);
    link(hint);
    EXPECT_TRUE(policy().explicit_strategy);
    link(c::JoinHint::NONE);
    conf->set_conf_string("spark.sql.adaptive.optimizer.excludedRules", "DynamicJoinSelection");
    EXPECT_TRUE(policy().dynamic_selection);
    conf->set_conf_string("spark.sql.adaptive.optimizer.excludedRules",
        "other, org.apache.spark.sql.execution.adaptive.DynamicJoinSelection ");
    EXPECT_FALSE(policy().dynamic_selection);
    conf->set_conf_string("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1");
    EXPECT_FALSE(policy().adaptive_broadcast);
    conf->set_conf_string("spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold", "4096");
    EXPECT_TRUE(policy().alternative_strategy);
}

// Upstream AdaptiveQueryExecSuite: empty-partition broadcast, SPARK-37753,
// SPARK-35264. These are rule-level fixtures, not an adaptive execution oracle.
void dynamic_join_selection() {
    lemo::test::initialize_planner_conf();
    auto conf = lemo::sql::internal::SQLConf::create_native_safe();
    lemo::sql::internal::SQLConf::ExistingScope scope(conf);
    conf->set_conf_string("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64");
    auto a = attribute(); auto b = make<c::AttributeReference>("b", duckdb::LogicalType::INTEGER);
    auto left = make<c::LocalRelation>(c::LogicalPlan::Attributes{a});
    auto right = make<c::LocalRelation>(c::LogicalPlan::Attributes{b});
    auto physical = [&](c::AttributePtr key) {
        return make<e::exchange::ShuffleExchangeExec>(make<c::HashPartitioning>(c::Expression::Children{key}, 10),
            make<Input>(e::SparkPlan::Attributes{key}), e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS, 64);
    };
    auto sl = physical(a), sr = physical(b);
    int id = 100;
    auto published = [&](LP logical, decltype(sl) shuffle, std::vector<uint64_t> bytes) -> LP {
        ShuffleSource source(id++, shuffle, shuffle->canonicalized());
        source.stage->materialize();
        const auto stats = aq::NativeMaterializationMapStats::create(shuffle->id(), std::move(bytes));
        source.finish(stats); aq::ShuffleQueryStageCompletion::success(*source.stage, stats);
        return make<aq::LogicalQueryStage>(logical, source.stage);
    };
    auto sparse_l = published(left, sl, {1,0,0,0,0,0,0,0,0,0});
    auto sparse_r = published(right, sr, {1,0,0,0,0,0,0,0,0,0});
    auto dense_l = published(left, sl, {1,1}); auto dense_r = published(right, sr, {1,1});
    c::NativeComparisonBinding binding; binding.input_type = duckdb::LogicalType::INTEGER;
    binding.consistent = true; binding.volatile_expression = false; binding.can_throw = false;
    binding.null_intolerant = true; binding.substitution_safe = true;
    auto equal = make<c::EqualTo>(a, b, binding);
    auto rule = make<aq::DynamicJoinSelection>();
    auto hint_for = [&](LP l, LP r, c::JoinType::Ptr type, c::JoinHint hint = c::JoinHint::NONE) {
        return cast<c::Join>(rule->apply(make<c::Join>(l, r, type, equal, hint)))->hint();
    };
    auto strategy = [](const std::optional<c::HintInfo> &hint) { return hint ? hint->strategy : std::optional<c::JoinStrategyHint>{}; };
    check(strategy(hint_for(sparse_l, dense_r, make<c::Inner>()).left_hint) == c::NO_BROADCAST_HASH,
        "sparse published inner build side demotes broadcast");
    check(!strategy(hint_for(dense_l, sparse_r, make<c::LeftOuter>()).right_hint),
        "outer null-filled sparse build side does not demote");
    check(strategy(hint_for(sparse_l, dense_r, make<c::LeftOuter>()).right_hint) == c::NO_BROADCAST_HASH,
        "outer sparse preserved side demotes the other build side");
    check(!strategy(hint_for(sparse_l, sparse_r, make<c::LeftOuter>()).right_hint),
        "own-side sparse branch precedes other-side sparse branch");
    check(strategy(hint_for(dense_l, sparse_r, make<c::RightOuter>()).left_hint) == c::NO_BROADCAST_HASH,
        "right outer preserves asymmetric source branch");
    check(strategy(hint_for(sparse_l, dense_r, make<c::LeftAnti>()).right_hint) == c::NO_BROADCAST_HASH,
        "left anti sparse probe side demotes broadcast build");
    check(!strategy(hint_for(sparse_l, dense_r, make<c::FullOuter>()).left_hint),
        "broadcast eligibility must precede demotion");
    auto zero_l = published(left, sl, {0,0}); auto empty_l = published(left, sl, {});
    auto boundary_l = published(left, sl, {1,0,0,0,0});
    for (auto l : {zero_l, empty_l, boundary_l})
        check(!strategy(hint_for(l, dense_r, make<c::Inner>()).left_hint), "zero/empty/exact ratio are not sparse");
    ShuffleSource pending(id++, sl, sl->canonicalized());
    auto pending_l = make<aq::LogicalQueryStage>(left, pending.stage);
    check(!strategy(hint_for(pending_l, dense_r, make<c::Inner>()).left_hint), "pending stage has no published mapStats");
    ShuffleSource null_source(id++, sl, sl->canonicalized()); null_source.stage->materialize();
    auto absent = aq::NativeMaterializationMapStats::null(); null_source.finish(absent);
    aq::ShuffleQueryStageCompletion::success(*null_source.stage, absent);
    check(!strategy(hint_for(make<aq::LogicalQueryStage>(left, null_source.stage), dense_r, make<c::Inner>()).left_hint),
        "published None mapStats remains distinct from sparse statistics");
    conf->set_conf_string("spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold", "64");
    check(strategy(hint_for(sparse_l, dense_r, make<c::Inner>()).left_hint) == c::SHUFFLE_HASH,
        "demote plus prefer produces SHUFFLE_HASH first");
    check(strategy(hint_for(dense_l, dense_r, make<c::Inner>()).left_hint) == c::PREFER_SHUFFLE_HASH,
        "all partitions fit and advisory equals threshold");
    auto oversized = published(left, sl, {65});
    check(!strategy(hint_for(oversized, dense_r, make<c::Inner>()).left_hint), "every partition must fit threshold");
    conf->set_conf_string("spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold", "63");
    check(!strategy(hint_for(dense_l, dense_r, make<c::Inner>()).left_hint), "advisory must not exceed threshold");
    c::JoinHint user; user.left_hint = c::HintInfo{}; user.left_hint->strategy = c::SHUFFLE_MERGE;
    check(strategy(hint_for(sparse_l, dense_r, make<c::Inner>(), user).left_hint) == c::SHUFFLE_MERGE,
        "existing user strategy is retained per side");
    auto non_equi = make<c::Join>(sparse_l, dense_r, make<c::Inner>(), std::nullopt, c::JoinHint::NONE);
    check(rule->apply(non_equi) == non_equi, "non-equi join is untouched");
    conf->set_conf_string("spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin", "2");
    check(conf->non_empty_partition_ratio_for_broadcast_join() == 2, "source ratio has no upper bound");
    rejects([&] { conf->set_conf_string("spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin", "-1"); });
}

void logical_stage_strategy() {
    auto access = e::CurrentAccess::get();
    const auto defaults = c::ExtractEquiJoinKeys::DefaultLiteralFactory::make(access, std::tuple<>{},
        +[](e::PlanningOwnerAccess &, const std::tuple<> &, const c::Expression::Ptr &key) -> e::PlanningBorrow<const c::Literal> {
            check(key->data_type() == duckdb::LogicalType::INTEGER, "strategy fixture provides actual INTEGER default only");
            return make<c::Literal>(duckdb::Value::INTEGER(0));
        });
    e::JoinSelectionConfig config; config.broadcast_hash_join.output_partitioning_expand_limit = 3;
    auto key_support = c::JoinSelectionHelper::HashKeySupport::make(access, std::tuple<>{},
        +[](e::PlanningOwnerAccess &, const std::tuple<> &, const c::Expression::Ptr &key) {
            return key->data_type().id() != duckdb::LogicalTypeId::UUID;
        });
    auto strategy = make<aq::LogicalQueryStageStrategy>(defaults, config, key_support);
    auto a = attribute(); auto b = make<c::AttributeReference>("b", duckdb::LogicalType::INTEGER);
    auto left = make<c::LocalRelation>(c::LogicalPlan::Attributes{a});
    auto right = make<c::LocalRelation>(c::LogicalPlan::Attributes{b});
    auto exchange_left = make<e::exchange::BroadcastExchangeExec>(c::IdentityBroadcastMode::instance(), make<Input>(e::SparkPlan::Attributes{a}));
    auto exchange_right = make<e::exchange::BroadcastExchangeExec>(c::IdentityBroadcastMode::instance(), make<Input>(e::SparkPlan::Attributes{b}));
    BroadcastSource source_left(exchange_left), source_right(exchange_right);
    auto planned_left = make<aq::LogicalQueryStage>(left, source_left.stage);
    auto planned_right = make<aq::LogicalQueryStage>(right, source_right.stage);
    // Match the existing JoinSelection metadata fixture's resolved INTEGER
    // domain. An unbound comparison is intentionally not deterministic.
    c::NativeComparisonBinding binding; binding.input_type = duckdb::LogicalType::INTEGER;
    binding.consistent = true; binding.volatile_expression = false; binding.can_throw = false;
    binding.null_intolerant = true; binding.substitution_safe = true;
    auto equal = make<c::EqualTo>(a, b, binding);
    check(equal->deterministic(), "strategy fixture requires a resolved deterministic equality");
    auto ordering_binding = binding; ordering_binding.ordering = true;
    auto residual = make<c::GreaterThan>(a, make<c::Literal>(duckdb::Value::INTEGER(0)), ordering_binding);
    auto joined = [&](LP l, LP r, c::Expression::Ptr condition, c::JoinType::Ptr type = {}) {
        if (!type) type = make<c::Inner>();
        return make<c::Join>(l, r, type, condition, c::JoinHint::NONE);
    };
    auto hash = cast<e::joins::BroadcastHashJoinExec>(strategy->apply(joined(left, planned_right, make<c::And>(equal, residual))).at(0));
    check(hash && hash->build_side() == c::BuildRight && hash->left_keys()[0] == a && hash->right_keys()[0] == b &&
        hash->condition() && *hash->condition() == residual && hash->options().output_partitioning_expand_limit == 3,
        "stage strategy must preserve equi keys, residual condition, actual broadcast side and shared query configuration");
    check(cast<e::PlanLater>(hash->left())->plan() == left && cast<e::PlanLater>(hash->right())->plan() == planned_right,
        "stage strategy must defer the actual logical children");
    auto left_hash = cast<e::joins::BroadcastHashJoinExec>(strategy->apply(joined(planned_left, right, equal)).at(0));
    auto both_hash = cast<e::joins::BroadcastHashJoinExec>(strategy->apply(joined(planned_left, planned_right, equal)).at(0));
    check(left_hash && both_hash && left_hash->build_side() == c::BuildLeft && both_hash->build_side() == c::BuildLeft,
        "stage strategy must prefer the existing left broadcast when both are available");
    auto legal_outer = cast<e::joins::BroadcastHashJoinExec>(
        strategy->apply(joined(left, planned_right, equal, make<c::LeftOuter>())).at(0));
    check(legal_outer && legal_outer->build_side() == c::BuildRight,
        "left outer BHJ may reuse the right broadcast stage");
    auto illegal_outer = joined(planned_left, right, equal, make<c::LeftOuter>());
    bool invalid_build = false;
    try { strategy->apply(illegal_outer); }
    catch (const aq::InvalidAQEPlanException &error) {
        invalid_build = error.plan() == illegal_outer;
    }
    check(invalid_build, "left outer BHJ on its preserved side must reject the AQE candidate before preparation");
    auto left_uuid = make<c::AttributeReference>("left_uuid", duckdb::LogicalType::UUID);
    auto right_uuid = make<c::AttributeReference>("right_uuid", duckdb::LogicalType::UUID);
    auto uuid_binding = binding;
    uuid_binding.input_type = duckdb::LogicalType::UUID;
    auto uuid_equal = make<c::EqualTo>(left_uuid, right_uuid, uuid_binding);
    auto mixed_left = make<c::LocalRelation>(c::LogicalPlan::Attributes{a, left_uuid});
    auto mixed_right = make<c::LocalRelation>(c::LogicalPlan::Attributes{b, right_uuid});
    auto mixed_exchange = make<e::exchange::BroadcastExchangeExec>(c::IdentityBroadcastMode::instance(),
        make<Input>(e::SparkPlan::Attributes{b, right_uuid}));
    BroadcastSource mixed_source(mixed_exchange);
    auto mixed_stage = make<aq::LogicalQueryStage>(mixed_right, mixed_source.stage);
    auto mixed_join = joined(mixed_left, mixed_stage, make<c::And>(equal, uuid_equal));
    bool invalid_keys = false;
    try { strategy->apply(mixed_join); }
    catch (const aq::InvalidAQEPlanException &error) {
        invalid_keys = error.plan() == mixed_join &&
            std::string(error.what()) == "Unsupported native broadcast hash join keys";
    }
    check(invalid_keys, "one unsupported broadcast hash key must reject the entire AQE candidate");
    auto mixed_input = make<Input>(Attributes{a, left_uuid});
    auto mixed_shuffle = make_stage(994, mixed_input, c::Statistics(80, c::BigInt(10)));
    auto installed_logical = joined(mixed_left, mixed_right, make<c::And>(equal, uuid_equal));
    auto installed_physical = make<Input>(installed_logical->output(), Children{mixed_shuffle, mixed_source.stage});
    installed_physical->set_logical_link(installed_logical);
    mixed_shuffle->set_logical_link(mixed_left);
    mixed_source.stage->set_logical_link(mixed_right);
    duckdb::DuckDB database(nullptr);
    auto native_connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    auto session = make<CreationSession>();
    aq::AQEOptimizerInputs optimizer_inputs;
    optimizer_inputs.local_relations = make<lemo::NativeLocalRelationEvaluator>(native_connection);
    auto optimizer = make<aq::AQEOptimizer>(
        c::NativeSQLConfLease::acquire(session->configuration()), optimizer_inputs);
    auto context = make<aq::AdaptiveExecutionContext>(session, make<e::QueryExecution>(session, installed_logical));
    auto planner = make<ReplanPlanner>(make<ReplanStrategy>(strategy));
    auto trace = make<ReplanTrace>();
    auto controller = make<ReplanController>(installed_physical, context, optimizer, planner,
        make<aq::SimpleCostEvaluator>(false), trace);
    controller->start(installed_physical);
    controller->created(installed_physical, {mixed_shuffle, mixed_source.stage});
    check(!controller->adopt() && trace->events().empty() && controller->pending().size() == 2 &&
        controller->executed_plan() == installed_physical && controller->logical() == installed_logical,
        "unsupported broadcast key must preserve the installed plan before physical preparation");

    auto null_safe = cast<e::joins::BroadcastHashJoinExec>(strategy->apply(joined(left, planned_right, make<c::EqualNullSafe>(a, b, binding))).at(0));
    check(null_safe && null_safe->left_keys().size() == 2 && null_safe->right_keys().size() == 2,
        "stage strategy must preserve the complete null-safe key expansion");
    auto anti = joined(left, planned_right, make<c::Or>(equal, make<c::IsNull>(equal)), make<c::LeftAnti>());
    auto null_aware = cast<e::joins::BroadcastHashJoinExec>(strategy->apply(anti).at(0));
    check(null_aware && null_aware->is_null_aware_anti_join() && null_aware->build_side() == c::BuildRight && !null_aware->condition(),
        "stage strategy must preserve the source null-aware anti branch");
    config.join_selection.optimize_null_aware_anti_join = false;
    auto disabled = make<aq::LogicalQueryStageStrategy>(defaults, config, key_support);
    check(bool(cast<e::joins::BroadcastNestedLoopJoinExec>(disabled->apply(anti).at(0))),
        "disabling null-aware optimization must retain the general broadcast Join path");
    auto loop = cast<e::joins::BroadcastNestedLoopJoinExec>(strategy->apply(joined(left, planned_right, residual)).at(0));
    check(loop && loop->build_side() == c::BuildRight && loop->condition() && *loop->condition() == residual,
        "general stage Join branch must retain the complete non-equi condition");
    const auto marker = make<c::AttributeReference>("matches", duckdb::LogicalType::BOOLEAN, true);
    for(const auto &type : std::vector<c::JoinType::Ptr>{make<c::NullableMarkJoin>(marker), make<c::LeftSingle>()}) {
        const auto predicate = make<c::And>(equal, residual);
        const auto selected = cast<e::joins::BroadcastNestedLoopJoinExec>(
            strategy->apply(joined(left, planned_right, predicate, type)).at(0));
        check(selected && selected->build_side()==c::BuildRight && selected->join_type()==type &&
            selected->condition() && *selected->condition()==predicate,
            "adaptive mark and scalar joins retain the original predicate with the right build");
        rejects([&] { (void)strategy->apply(joined(planned_left, right, predicate, type)); });
        rejects([&] { (void)strategy->apply(joined(planned_left, planned_right, predicate, type)); });
    }
    check(strategy->apply(planned_right).at(0) == source_right.stage && strategy->apply(left).empty() &&
        strategy->apply(joined(left, right, equal)).empty(),
        "ordinary stage returns its actual physical plan while unrelated inputs fall through");
    auto wrapped = make<c::Project>(c::Project::ProjectList{b}, planned_right);
    check(strategy->apply(joined(left, wrapped, equal)).empty(), "only a direct typed BroadcastQueryStage qualifies as an existing broadcast side");
    check(!source_left.stage->is_materialized() && !source_right.stage->is_materialized() &&
        source_left.runtime->jobs == 0 && source_right.runtime->jobs == 0,
        "stage planning must not submit jobs or fabricate materialization");
}

void adaptive_empty_propagation() {
    auto access = e::CurrentAccess::get();
    auto k = attribute(); auto b = make<c::AttributeReference>("b", duckdb::LogicalType::INTEGER);
    auto logical = make<c::LocalRelation>(c::LogicalPlan::Attributes{k});
    auto input = make<Input>(e::SparkPlan::Attributes{k});
    auto stage = make_stage(91, input, c::Statistics(0, c::BigInt(0)));
    auto bridge = make<aq::LogicalQueryStage>(logical, stage);
    auto project = make<c::Project>(c::Project::ProjectList{k}, bridge);
    auto rule = make<aq::AQEPropagateEmptyRelation>();
    check(rule->apply(project) == project && stage->statistics_reads == 0,
        "AQE empty propagation must not treat ready but unpublished stage as empty");
    stage->publish(native(TestValue{0}));
    const auto eliminated = cast<c::EmptyRelation>(rule->apply(project));
    check(eliminated && eliminated->logical() == project && eliminated->output() == project->output(),
        "same previously ineffective plan must use newly published runtime rows without rule cache suppression");
    check(rule->apply(bridge) == bridge, "direct Stage leaf is retained when no ordinary operator can be reduced");
    check(make<c::PropagateEmptyRelation>()->apply(project) == project,
        "normal optimizer must not adopt AQE runtime emptiness accidentally");
    auto unknown = make_stage(92, input, c::Statistics(1)); unknown->publish(native(TestValue{1}));
    auto unknown_bridge = make<aq::LogicalQueryStage>(logical, unknown);
    auto unknown_project = make<c::Project>(c::Project::ProjectList{k}, unknown_bridge);
    check(rule->apply(unknown_project) == unknown_project, "unknown runtime count stays unknown");
    auto grouped = make<e::aggregate::SortAggregateExec>(std::nullopt, false, std::nullopt,
        e::aggregate::SortAggregateExec::NamedList{k}, e::aggregate::SortAggregateExec::AggregateList{}, e::SparkPlan::Attributes{}, 0,
        e::aggregate::SortAggregateExec::NamedList{k}, stage);
    auto grouped_bridge = make<aq::LogicalQueryStage>(logical, grouped);
    check(bool(cast<c::EmptyRelation>(rule->apply(grouped_bridge))), "grouped aggregate immediately above zero-row Stage can be eliminated");
    e::aggregate::HashAggregateSupport metadata{{}, {}, "metadata fixture; no backend execution", 0, true};
    metadata.grouping_types.emplace_back(k->data_type(), k->type_annotations());
    auto hash_grouped = make<e::aggregate::HashAggregateExec>(std::nullopt, false, std::nullopt,
        e::aggregate::HashAggregateExec::NamedList{k}, e::aggregate::HashAggregateExec::AggregateList{}, e::SparkPlan::Attributes{}, 0,
        e::aggregate::HashAggregateExec::NamedList{k}, stage, metadata);
    check(bool(cast<c::EmptyRelation>(rule->apply(make<aq::LogicalQueryStage>(logical, hash_grouped)))),
        "source BaseAggregateExec grouped branch covers the Hash family too");
    auto global = make<e::aggregate::SortAggregateExec>(std::nullopt, false, std::nullopt,
        e::aggregate::SortAggregateExec::NamedList{}, e::aggregate::SortAggregateExec::AggregateList{}, e::SparkPlan::Attributes{}, 0,
        e::aggregate::SortAggregateExec::NamedList{}, stage);
    auto global_bridge = make<aq::LogicalQueryStage>(make<c::LocalRelation>(c::LogicalPlan::Attributes{}), global);
    check(rule->apply(global_bridge) == global_bridge, "global aggregate over empty input must preserve its one-row semantics");
    auto shuffle = make<e::exchange::ShuffleExchangeExec>(c::SinglePartition::instance(), input,
        e::exchange::ShuffleOrigin::REPARTITION_BY_NUM, std::nullopt);
    ShuffleSource partitioned(93, shuffle, shuffle->canonicalized()); partitioned.runtime->row_count = 0;
    const auto map_stats = aq::NativeMaterializationMapStats::create(0, {0});
    partitioned.finish(map_stats); aq::ShuffleQueryStageCompletion::success(*partitioned.stage, map_stats);
    auto root_repartition = make<aq::LogicalQueryStage>(make<c::Repartition>(3, true, logical), partitioned.stage);
    auto root_project = make<c::Project>(c::Project::ProjectList{k}, root_repartition);
    check(rule->apply(root_project) == root_project && root_repartition->get_tag_value(c::PropagateEmptyRelationBase::root_repartition),
        "user-specified root Shuffle repartition remains despite zero runtime rows");

    auto object_stage = make<aq::LogicalQueryStage>(make<c::Repartition>(3, true, logical), partitioned.stage);
    auto decoded = make<c::DeserializeToObject>(k, k, object_stage);
    check(rule->apply(decoded) == decoded &&
        object_stage->get_tag_value(c::PropagateEmptyRelationBase::root_repartition),
        "AQE root Shuffle repartition tagging walks through DeserializeToObject");

    auto live = make_stage(94, input, c::Statistics(10, c::BigInt(3))); live->publish(native(TestValue{3}));
    auto left = make<aq::LogicalQueryStage>(logical, live);
    auto right_logical = make<c::LocalRelation>(c::LogicalPlan::Attributes{b});
    auto broadcast = make<e::exchange::BroadcastExchangeExec>(c::IdentityBroadcastMode::instance(), make<Input>(e::SparkPlan::Attributes{b}));
    BroadcastSource source(broadcast);
    const auto payload = native(e::NativeBroadcastPayload::make(c::qualify_native(TestValue{-1})));
    source.producer.success(payload); aq::BroadcastQueryStageCompletion::success(*source.stage, payload);
    auto right = make<aq::LogicalQueryStage>(right_logical, source.stage);
    c::NativeComparisonBinding binding; binding.input_type = duckdb::LogicalType::INTEGER;
    binding.consistent = true; binding.volatile_expression = false; binding.can_throw = false;
    binding.null_intolerant = true; binding.substitution_safe = true;
    auto equal = make<c::EqualTo>(k, b, binding);
    auto condition = make<c::Or>(equal, make<c::IsNull>(equal));
    auto anti = make<c::Join>(left, right, make<c::LeftAnti>(), condition, c::JoinHint::NONE);
    auto fact = aq::AQEPropagateEmptyRelation::AllNullKeys::make(access, std::tuple<>{},
        [](e::PlanningOwnerAccess &, const std::tuple<> &, e::PlanningBorrow<const aq::BroadcastQueryStageExec> stage) {
            const auto value = stage->outcome()->get_ready();
            return std::any_cast<TestValue>(value.get<e::NativeBroadcastPayload>().value()).value == -1;
        });
    check(rule->apply(anti) == anti, "missing native all-NULL fact provider leaves a legal unchanged anti join");
    check(bool(cast<c::EmptyRelation>(make<aq::AQEPropagateEmptyRelation>(fact)->apply(anti))),
        "published typed all-NULL broadcast fact eliminates single-column null-aware anti join");
    check(make<aq::AQEPropagateEmptyRelation>(fact, false)->apply(anti) == anti,
        "disabled null-aware optimization must not consume the optional native fact");
    auto throwing_fact = aq::AQEPropagateEmptyRelation::AllNullKeys::make(access, std::tuple<>{},
        [](e::PlanningOwnerAccess &, const std::tuple<> &, e::PlanningBorrow<const aq::BroadcastQueryStageExec>) -> bool {
            throw Error("native all-NULL fact failure");
        });
    rejects([&] { (void)make<aq::AQEPropagateEmptyRelation>(throwing_fact)->apply(anti); });
    auto semi = make<c::Join>(right, left, make<c::LeftSemi>(), std::nullopt, c::JoinHint::NONE);
    check(rule->apply(semi) == semi, "broadcast Stage cannot be returned as an executable standalone surviving join side");
    auto right_outer = make<c::Join>(bridge, right, make<c::RightOuter>(), std::nullopt, c::JoinHint::NONE);
    auto full_outer = make<c::Join>(bridge, right, make<c::FullOuter>(), std::nullopt, c::JoinHint::NONE);
    check(rule->apply(right_outer) == right_outer && rule->apply(full_outer) == full_outer,
        "SPARK-48155 must not expose a surviving Broadcast Stage in outer joins");
    BroadcastSource pending(broadcast);
    auto pending_right = make<aq::LogicalQueryStage>(right_logical, pending.stage);
    auto pending_anti = make<c::Join>(left, pending_right, make<c::LeftAnti>(), condition, c::JoinHint::NONE);
    check(make<aq::AQEPropagateEmptyRelation>(throwing_fact)->apply(pending_anti) == pending_anti,
        "unpublished Broadcast Stage must not read the all-NULL fact provider");
    check(source.runtime->jobs == 1 && input->rows == 0 && input->columns == 0,
        "AQE logical rewrite must not resubmit materialization or execute payload computation");
}
void logical_stats() {
    static_assert(std::is_abstract_v<c::LogicalQueryStage>, "Catalyst stage stays an abstract QueryPlan view");
    auto retained_logical = make<c::OneRowRelation>();
    auto retained_physical = make<Input>(Attributes{});
    auto description = make<aq::LogicalQueryStage>(retained_logical, retained_physical);
    check(description->arg_string(0) == "OneRowRelation, StageInputFixture" &&
        description->arg_string(100) == "OneRowRelation, StageInputFixture",
        "source argString includes both non-child Product plans even at zero field limit");
    const auto fields = description->json_fields();
    check(fields.size() == 2 && fields[0].first == "logicalPlan" && fields[1].first == "physicalPlan" &&
        fields[0].second == retained_logical->to_json() && fields[1].second == retained_physical->to_json(),
        "complete JSON retains both original tree descriptors");
    check(description->code_arguments() == retained_logical->as_code() + ", " + retained_physical->as_code() &&
        description->children().empty() && description->expressions().empty() && description->references().empty(),
        "full code retains hidden plans without making them ordinary children or expressions");
    int visited = 0, expressions = 0;
    description->foreach([&](const LP &) { ++visited; });
    const auto unchanged = description->map_expressions([&](const c::Expression::Ptr &value) { ++expressions; return value; });
    check(visited == 1 && expressions == 0 && unchanged == description &&
        description->with_new_children({}) == description,
        "leaf rewrites do not descend into retained LP/PP");
    const c::TreeNodeTag<std::string> description_tag{"logical-stage-source-contract"};
    description->set_tag_value(description_tag, std::string("retained"));
    auto description_clone = cast<aq::LogicalQueryStage>(description->clone());
    check(description_clone && description_clone != description && !description_clone->analyzed() &&
        description_clone->logical_plan() == retained_logical && description_clone->physical_spark_plan() == retained_physical &&
        description_clone->fast_equals(*description) && description_clone->hash_code() == description->hash_code() &&
        description_clone->get_tag_value(description_tag) == std::optional<std::string>("retained"),
        "leaf clone shares both hidden Product fields and copies tags without changing equality/hash");
    description->set_analyzed();
    const auto description_copy = cast<aq::LogicalQueryStage>(description->make_copy({}));
    check(description_copy && description_copy != description && !description_copy->analyzed() &&
        description_copy->logical_plan() == retained_logical && description_copy->physical_spark_plan() == retained_physical &&
        description_copy->get_tag_value(description_tag) == std::optional<std::string>("retained"),
        "source public makeCopy copies tags/hidden fields but does not invoke AnalysisHelper.clone analyzed restoration");
    description_clone = cast<aq::LogicalQueryStage>(description->clone());
    check(description_clone->analyzed() && !retained_logical->analyzed() &&
        !description->is_materialized() && !description->is_direct_stage() && !description->is_streaming(),
        "analyzed only marks the LP child domain and physical plans without stages stay unmaterialized");
    rejects([&] { (void)description->make_copy(c::LogicalPlan::Children{retained_logical}); });
    rejects([&] { (void)make<aq::LogicalQueryStage>(LP{}, retained_physical); });
    rejects([&] { (void)make<aq::LogicalQueryStage>(retained_logical, PP{}); });
    check(retained_physical->rows == 0 && retained_physical->columns == 0 && retained_physical->broadcasts == 0,
        "metadata diagnostics and helpers never execute retained physical plans");
    const c::BigInt minimum = std::numeric_limits<int64_t>::min();
    const c::BigInt modulus = c::BigInt(1) << 64;
    const std::vector<std::pair<c::BigInt, int64_t>> signed_fallbacks{
        {-1, -1}, {minimum, std::numeric_limits<int64_t>::min()},
        {minimum - 1, std::numeric_limits<int64_t>::max()}, {-modulus, 0},
        {-modulus - 1, -1}, {-2 * modulus + 7, 7}};
    for (const auto &entry : signed_fallbacks) {
        auto fallback = make<StageFallbackStats>(c::Statistics(1, entry.first));
        check(make<aq::LogicalQueryStage>(fallback, retained_physical)->max_rows() == entry.second,
            "source maxRows uses signed low 64 bits for unconstrained negative logical fallback stats");
    }
    auto k = attribute(); auto logical = make<c::LocalRelation>(c::LogicalPlan::Attributes{k});
    c::StatisticsOptions options; options.local_relation_row_count_in_tests = true;
    auto input = make<Input>(e::SparkPlan::Attributes{k});
    auto stage = make_stage(1, input, c::Statistics(8, c::BigInt(0)));
    auto bridge = make<aq::LogicalQueryStage>(logical, stage, options);
    check(bridge->children().empty() && bridge->logical_plan() == logical &&
        bridge->physical_plan()->as_tree_node() == stage, "existential QueryPlan role retains same PP object without reverse dependency");
    const auto frozen_ordering = bridge->output_ordering();
    check(bridge->output() == logical->output() && !frozen_ordering.empty() &&
        bridge->output_ordering() == frozen_ordering,
        "output delegates to logicalPlan while construction captures physical outputOrdering once");
    const auto old_link = stage->logical_link();
    bool rejected = false;
    try { stage->set_logical_link(bridge); } catch (const std::logic_error &) { rejected = true; }
    check(rejected && stage->logical_link() == old_link, "unqualified AQE back-link refuses before mutating tags or forming shared ownership cycle");
    auto parent = make<c::Project>(c::Project::ProjectList{k}, bridge);
    rejected = false;
    try { input->set_logical_link(parent); } catch (const std::logic_error &) { rejected = true; }
    check(rejected && !input->logical_link(), "ancestor logical plan containing stage also requires lifecycle adapter");
    auto scalar = make<c::ScalarSubquery>(bridge);
    auto expression_parent = make<c::Project>(c::Project::ProjectList{make<c::Alias>(scalar, "subquery")}, make<c::OneRowRelation>());
    rejected = false;
    try { input->set_logical_link(expression_parent); } catch (const std::logic_error &) { rejected = true; }
    check(rejected && !input->logical_link(), "stage inside expression subquery cannot form an unqualified back-link");
    const auto pending_stats = bridge->stats(options);
    check(bridge->is_direct_stage() && !bridge->is_materialized() && pending_stats == logical->stats(options),
        "pending stage falls back to original LP stats");
    stage->publish(native(TestValue{17}));
    check(bridge->is_materialized(), "materialization query reads live stage fact");
    check(bridge->stats(options) == pending_stats,
        "materialization does not replace a cached logical estimate before invalidation");
    bridge->invalidate_stats_cache(); auto stats = bridge->stats(options);
    check(stats.is_runtime && stats.size_in_bytes == 8 && stats.row_count == c::BigInt(0) && bridge->max_rows() == 0,
        "existing LP statistics cache consumes published runtime stats after owner invalidation");
    auto result = make<c::Alias>(make<c::Literal>(duckdb::Value::INTEGER(1)), "one");
    auto global = make<e::aggregate::SortAggregateExec>(std::nullopt, false, std::nullopt,
        e::aggregate::SortAggregateExec::NamedList{}, e::aggregate::SortAggregateExec::AggregateList{}, e::SparkPlan::Attributes{}, 0,
        e::aggregate::SortAggregateExec::NamedList{result}, stage);
    auto global_bridge = make<aq::LogicalQueryStage>(logical, global, options);
    check(global_bridge->stats(options).row_count == c::BigInt(1) && !global_bridge->is_direct_stage() && global_bridge->is_materialized(),
        "zero-row stage under global ordered aggregate has one output row");
    e::aggregate::HashAggregateSupport metadata{{}, {}, "metadata fixture; no backend execution", 0, true};
    auto global_hash = make<e::aggregate::HashAggregateExec>(std::nullopt, false, std::nullopt,
        e::aggregate::HashAggregateExec::NamedList{}, e::aggregate::HashAggregateExec::AggregateList{}, e::SparkPlan::Attributes{}, 0,
        e::aggregate::HashAggregateExec::NamedList{result}, stage, metadata);
    check(make<aq::LogicalQueryStage>(logical, global_hash, options)->stats(options).row_count == c::BigInt(1), "global hash base family gets the same empty-input adjustment");
    auto grouped = make<e::aggregate::SortAggregateExec>(std::nullopt, false, std::nullopt,
        e::aggregate::SortAggregateExec::NamedList{k}, e::aggregate::SortAggregateExec::AggregateList{}, e::SparkPlan::Attributes{}, 0,
        e::aggregate::SortAggregateExec::NamedList{k}, stage);
    check(make<aq::LogicalQueryStage>(logical, grouped, options)->stats(options).row_count == c::BigInt(0), "grouped aggregate does not get global one-row adjustment");
    auto pending = make_stage(2, input, c::Statistics(99, c::BigInt(99)));
    auto siblings = make<Input>(e::SparkPlan::Attributes{k}, e::SparkPlan::Children{pending, stage});
    auto sibling_bridge = make<aq::LogicalQueryStage>(logical, siblings, options);
    check(sibling_bridge->is_materialized() && sibling_bridge->stats(options) == logical->stats(options),
        "isMaterialized is any stage, while collectFirst stops on first unmaterialized stage");
    c::BigInt huge = std::numeric_limits<int64_t>::max(); huge += 1;
    auto large = make_stage(3, input, c::Statistics(1, huge)); large->publish(native(TestValue{1}));
    check(make<aq::LogicalQueryStage>(logical, large, options)->max_rows() == std::numeric_limits<int64_t>::max(), "maxRows upper bound saturates at Long.MaxValue");
    auto unknown = make_stage(4, input, c::Statistics(5)); unknown->publish(native(TestValue{1}));
    check(!make<aq::LogicalQueryStage>(logical, unknown, options)->max_rows(), "unknown runtime row count remains unknown");
    auto repartition = make<c::Repartition>(3, true, logical);
    auto partitioned = make<aq::LogicalQueryStage>(repartition, stage, options);
    check(partitioned->tree_pattern_bits().contains_all_patterns({c::TreePattern::LOGICAL_QUERY_STAGE, c::TreePattern::REPARTITION_OPERATION}),
        "repartition stage keeps both original tree patterns");
    auto clone = cast<aq::LogicalQueryStage>(bridge->clone());
    check(clone && clone->logical_plan() == logical && clone->physical_spark_plan() == stage, "logical leaf clone keeps both non-child plans");
}
void publication_concurrency() {
    e::PlanningHeapHost host;
    auto retained=host.export_root([&](e::PlanningOwnerAccess &){return make_stage(44,make<Input>(e::SparkPlan::Attributes{attribute()}),c::Statistics(1));});
    auto publisher=std::async(std::launch::async,[&]{for(int i=0;i<1000;++i)host.invoke([&](e::PlanningOwnerAccess &access){access.borrow(retained)->publish(native(TestValue{i}));});});
    for(int i=0;i<1000;++i)host.invoke([&](e::PlanningOwnerAccess &access){auto stage=access.borrow(retained);if(stage->is_materialized())check(stage->published_value()>=0,"publication exposes a partial value");});
    publisher.get();
    check(host.invoke([&](e::PlanningOwnerAccess &access){return access.borrow(retained)->published_value();})==999,"final publication visible through original owner");
    retained.reset();host.collect();host.close();
}
void pinned_back_link_lifetime() {
    e::PlanningHeapHost host;const int before=stage_destructions.load();
    host.invoke([&](e::PlanningOwnerAccess &){
        auto k=attribute();auto stage=make_stage(51,make<Input>(e::SparkPlan::Attributes{k}),c::Statistics(1));
        auto wrapper=make<aq::LogicalQueryStage>(make<c::LocalRelation>(c::LogicalPlan::Attributes{k}),stage);
        stage->set_tag_value(e::SparkPlan::LOGICAL_PLAN_TAG,LP(wrapper));
        check(stage->logical_link()==wrapper && wrapper->physical_spark_plan()==stage,"source-shaped back-link lost same LP/PP identities");
    });
    host.collect();check(stage_destructions.load()>before,"unrooted real LP/PP Member cycle was not collected");
    e::PlanningRoot<const e::SparkPlan> physical; e::PlanningRoot<const c::LogicalPlan> logical;
    host.invoke([&](e::PlanningOwnerAccess &access){
        auto k=attribute();auto stage=make_stage(52,make<Input>(e::SparkPlan::Attributes{k}),c::Statistics(1));
        auto wrapper=make<aq::LogicalQueryStage>(make<c::LocalRelation>(c::LogicalPlan::Attributes{k}),stage);
        stage->set_tag_value(e::SparkPlan::LOGICAL_PLAN_TAG,LP(wrapper));physical=access.export_root(PP(stage));
    });
    host.collect();const int rooted=stage_destructions.load();
    host.invoke([&](e::PlanningOwnerAccess &access){auto stage=access.borrow(physical);logical=access.export_root(stage->logical_link());});
    physical.reset();host.collect();check(stage_destructions.load()==rooted,"legal external root handoff lost live cycle");
    host.invoke([&](e::PlanningOwnerAccess &access){auto wrapper=cast<aq::LogicalQueryStage>(access.borrow(logical));check(wrapper && wrapper->physical_spark_plan()->logical_link()==wrapper,"root handoff changed real graph identity");});
    logical.reset();host.collect();check(stage_destructions.load()>rooted,"last root did not release real cyclic graph");host.close();
}
void future_lifetime_contract() {
    static_assert(!c::PlanningFieldTraits<aq::MaterializationFuture>::allowed &&
        !c::PlanningFieldTraits<aq::MaterializationHandle>::allowed &&
        !c::PlanningFieldTraits<aq::MaterializationProducerGuard>::allowed,
        "local/external facades must not become persistent managed fields");
    e::PlanningHeapHost host;
    aq::MaterializationHandle handle;
    aq::MaterializationProducerGuard producer;
    aq::MaterializationFuture expired_local;
    host.invoke([&](e::PlanningOwnerAccess &access){
        auto outcome=aq::MaterializationOutcome::from_signal(access,aq::NativeMaterializationSignal::create(),close_failure(access));
        expired_local=aq::MaterializationFuture(outcome);producer=aq::MaterializationProducerGuard::create(access,outcome);handle=aq::MaterializationHandle::export_handle(access,outcome);
        rejects([&]{handle.wait();});rejects([&]{handle.get();});rejects([&]{handle.wait_for(std::chrono::seconds(1));});
        check(handle.wait_for(std::chrono::seconds(0))==std::future_status::timeout,"owner zero-time poll must remain legal");
    });
    rejects([&]{expired_local.ready();});rejects([&]{host.close();});host.collect();rejects([&]{handle.get_ready();});
    std::promise<void> waiting;auto started=waiting.get_future();
    auto waiter=std::async(std::launch::async,[&]{
        waiting.set_value();
        check(handle.wait_for(std::chrono::seconds(5))==std::future_status::ready,
            "external waiter did not observe materialization settlement within five seconds");
        return handle.get().get<TestValue>().value;
    });
    started.wait();const auto success=native(TestValue{17});producer.success(success);producer.success(success);
    check(waiter.get()==17 && handle.ready(),"external waiter did not receive same settled outcome");
    rejects([&]{producer.success(native(TestValue{18}));});producer.close();producer.close();host.collect();
    check(handle.get_ready().get<TestValue>().value==17,"producer release or collect discarded settled result");handle={};host.close();

    e::PlanningHeapHost cancelled_host;aq::MaterializationHandle closed;
    cancelled_host.invoke([&](e::PlanningOwnerAccess &access){
        auto outcome=aq::MaterializationOutcome::from_signal(access,aq::NativeMaterializationSignal::create(),close_failure(access));
        closed=aq::MaterializationHandle::export_handle(access,outcome);
        auto abandoned=aq::MaterializationProducerGuard::create(access,outcome);
    });
    check(closed.ready(),"producer destruction left an external waiter pending");std::exception_ptr first,second;
    try{closed.get();}catch(...){first=std::current_exception();}try{closed.get();}catch(...){second=std::current_exception();}
    check(first && first==second,"close failure changed original native exception identity");closed={};first={};second={};cancelled_host.close();

    e::PlanningHeapHost closing_host;aq::MaterializationHandle closing;aq::MaterializationProducerGuard concurrent_close;
    closing_host.invoke([&](e::PlanningOwnerAccess &access){auto outcome=aq::MaterializationOutcome::from_signal(access,aq::NativeMaterializationSignal::create(),close_failure(access));closing=aq::MaterializationHandle::export_handle(access,outcome);concurrent_close=aq::MaterializationProducerGuard::create(access,outcome);});
    auto closer1=std::async(std::launch::async,[&]{concurrent_close.close();});
    auto closer2=std::async(std::launch::async,[&]{concurrent_close.close();});
    closer1.get();closer2.get();closing_host.collect();
    check(closing.ready(),"concurrent close left source pending");rejects([&]{closing.get();});closing={};closing_host.close();

    aq::MaterializationHandle survivor;aq::MaterializationProducerGuard last_producer;
    {auto facade=std::make_unique<e::PlanningHeapHost>();facade->invoke([&](e::PlanningOwnerAccess &access){auto outcome=aq::MaterializationOutcome::from_signal(access,aq::NativeMaterializationSignal::create(),close_failure(access));survivor=aq::MaterializationHandle::export_handle(access,outcome);last_producer=aq::MaterializationProducerGuard::create(access,outcome);});facade.reset();}
    last_producer.success(native(TestValue{29}));last_producer.close();check(survivor.get().get<TestValue>().value==29,"App facade destruction stopped live outcome lease");survivor={};
}
void managed_failure_future() {
    e::PlanningHeapHost host;aq::MaterializationHandle handle;uint64_t identity=0;std::weak_ptr<ShuffleRuntime> runtime;
    host.invoke([&](e::PlanningOwnerAccess &access){
        auto k=attribute();auto input=make<Input>(e::SparkPlan::Attributes{k});
        auto shuffle=make<e::exchange::ShuffleExchangeExec>(make<c::HashPartitioning>(c::Expression::Children{k},2),input,e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS);
        ShuffleSource source(71,shuffle,shuffle->canonicalized());runtime=source.runtime;
        auto actual=make<aq::LogicalQueryStage>(make<c::LocalRelation>(c::LogicalPlan::Attributes{k}),source.stage);
        c::AnalysisException base("FIXTURE","XX000",{},c::Origin{},"managed failure");
        auto failure=c::PlanningFailure::capture(access,std::make_exception_ptr(c::ExtendedAnalysisException(base,actual)));identity=failure->identity();
        source.producer.failure(c::PlanningFailure::export_handle(access,failure));
        aq::ShuffleQueryStageCompletion::failure(*source.stage,failure);aq::ShuffleQueryStageCompletion::failure(*source.stage,failure);
        check(source.stage->error()==failure && source.outcome->failure()==failure,"submission/publication changed managed failure record");
        handle=aq::MaterializationHandle::export_handle(access,source.outcome);
    });
    host.collect();check(!runtime.expired(),"future failure dropped its real managed plan graph");
    for(int i=0;i<2;++i){bool caught=false;try{handle.get();}catch(const c::ExtendedAnalysisException &error){caught=true;check(error.failure().identity()==identity && bool(error.plan()),"external failure lost same record/actual plan");}check(caught,"external handle did not rethrow actual planning failure");}
    handle={};host.collect();check(runtime.expired(),"released future failure retained managed graph cycle");host.close();
}
void producer_close_during_collection() {
    e::PlanningHeapHost host;aq::MaterializationHandle handle;aq::MaterializationProducerGuard producer;
    std::exception_ptr collection_error;
    std::future<void> closing;
    std::thread collector;
    struct ResumeCollection final {
        std::thread &collector;
        void finish() {
            CollectionPause::resume=true;
            if(collector.joinable())collector.join();
        }
        ~ResumeCollection() { finish(); }
    } resume_collection{collector};
    CollectionPause::entered=false;CollectionPause::resume=false;
    host.invoke([&](e::PlanningOwnerAccess &access){
        auto outcome=aq::MaterializationOutcome::from_signal(access,aq::NativeMaterializationSignal::create(),close_failure(access));
        handle=aq::MaterializationHandle::export_handle(access,outcome);producer=aq::MaterializationProducerGuard::create(access,outcome);
        make<CollectionPause>();
    });
    collector=std::thread([&]{try{host.collect();}catch(...){collection_error=std::current_exception();CollectionPause::entered=true;}});
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(!CollectionPause::entered.load() && std::chrono::steady_clock::now()<deadline)std::this_thread::yield();
    check(CollectionPause::entered.load(),"collection finalizer did not enter its test barrier within five seconds");
    std::promise<void> attempted;auto started=attempted.get_future();
    closing=std::async(std::launch::async,[&]{attempted.set_value();producer.close();});started.wait();
    const auto while_collecting=closing.wait_for(std::chrono::milliseconds(20));
    resume_collection.finish();
    // Always release/join the test finalizer before reporting either failure.
    closing.get();if(collection_error)std::rethrow_exception(collection_error);
    check(while_collecting==std::future_status::timeout && handle.ready(),"external producer close must queue after atomic collection and settle before root release");
    rejects([&]{handle.get();});handle={};host.close();
}

}

namespace lemo::catalyst {
stage_fixture::Error NativeQualification<stage_fixture::Error>::prepare(stage_fixture::Error value) { return value; }
stage_fixture::TestValue NativeQualification<stage_fixture::TestValue>::prepare(stage_fixture::TestValue value) { return value; }
stage_fixture::CountingPayload NativeQualification<stage_fixture::CountingPayload>::prepare(stage_fixture::CountingPayload value) { return value; }
void NativeQualification<std::shared_ptr<stage_fixture::ShuffleRuntime>>::validate(const std::shared_ptr<stage_fixture::ShuffleRuntime> &value) {
    if(!value || !value->owns_control_block(value))throw std::invalid_argument("fixture runtime requires its source-issued native control block");
}
void NativeQualification<std::shared_ptr<stage_fixture::BroadcastRuntime>>::validate(const std::shared_ptr<stage_fixture::BroadcastRuntime> &value) {
    if (!value || !value->owns_control_block(value)) throw std::invalid_argument("Broadcast fixture requires its source-issued native control block");
}

}

TEST(QueryStage, StageContract) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::stage_contract();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, ConcreteShuffleStage) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::concrete_shuffle_stage();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, OrdinaryShuffleReader) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::ordinary_shuffle_reader();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, ConcreteBroadcastStage) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::concrete_broadcast_stage();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, LogicalStageStrategy) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::logical_stage_strategy();
    });
    host.collect();
    host.close();
}

namespace {
using Review = lemo::execution::adaptive::BroadcastReview;
using Evidence = lemo::execution::adaptive::LateProbeEvidence;
struct LateProbeCase {
    const char *name;
    std::vector<uint64_t> probe, build;
    Review expected;
    void (*change)(Evidence &) = nullptr;
};
class LateProbeReview : public ::testing::TestWithParam<LateProbeCase> {};
TEST_P(LateProbeReview, Decision) {
    const auto &test = GetParam();
    Evidence evidence;
    evidence.optional_left_outer_build_right = evidence.adaptive_broadcast = true;
    evidence.dynamic_selection = evidence.build_published = evidence.inputs_bound = true;
    if (test.change) test.change(evidence);
    lemo::MapOutputStatistics probe(1, test.probe), build(2, test.build);
    EXPECT_EQ(review_late_probe(evidence, &probe, &build, 0.5), test.expected);
}
INSTANTIATE_TEST_SUITE_P(Adaptive, LateProbeReview, ::testing::Values(
    LateProbeCase{"Sparse", {0,0,1}, {1,0}, Review::WouldReject},
    LateProbeCase{"EqualThreshold", {0,1}, {1,1}, Review::Keep},
    LateProbeCase{"Dense", {1,1}, {1,1}, Review::Keep},
    LateProbeCase{"BothSparse", {0,0,1}, {0,1,0}, Review::Keep},
    LateProbeCase{"Empty", {}, {1}, Review::Keep},
    LateProbeCase{"ZeroProbe", {0,0,0}, {1}, Review::Keep},
    LateProbeCase{"ZeroBuild", {0,0,1}, {0}, Review::Keep},
    LateProbeCase{"Disabled", {0,0,1}, {1}, Review::Skip, [](Evidence &e){ e.adaptive_broadcast=false; }},
    LateProbeCase{"RuleExcluded", {0,0,1}, {1}, Review::Skip, [](Evidence &e){ e.dynamic_selection=false; }},
    LateProbeCase{"Hint", {0,0,1}, {1}, Review::Skip, [](Evidence &e){ e.explicit_strategy=true; }},
    LateProbeCase{"OtherStrategy", {0,0,1}, {1}, Review::Skip, [](Evidence &e){ e.alternative_strategy=true; }},
    LateProbeCase{"UnboundInputs", {0,0,1}, {1}, Review::Skip, [](Evidence &e){ e.inputs_bound=false; }},
    LateProbeCase{"OtherPlan", {0,0,1}, {1}, Review::Skip, [](Evidence &e){ e.optional_left_outer_build_right=false; }},
    LateProbeCase{"Published", {0,0,1}, {1}, Review::Skip, [](Evidence &e){ e.probe_published=true; }},
    LateProbeCase{"BuildPending", {0,0,1}, {1}, Review::Skip, [](Evidence &e){ e.build_published=false; }}
), [](const ::testing::TestParamInfo<LateProbeCase> &info){ return info.param.name; });
TEST(QueryStage, MissingOrSharedBroadcastInput) {
    Evidence eligible;
    eligible.optional_left_outer_build_right = eligible.adaptive_broadcast = true;
    eligible.dynamic_selection = eligible.build_published = eligible.inputs_bound = true;
    lemo::MapOutputStatistics probe(1,{0,0,1}), alias(1,{1});
    EXPECT_EQ(review_late_probe(eligible,nullptr,&alias,0.5),Review::Skip);
    EXPECT_EQ(review_late_probe(eligible,&probe,nullptr,0.5),Review::Skip);
    EXPECT_EQ(review_late_probe(eligible,&probe,&alias,0.5),Review::Skip);
}
}

TEST(QueryStage, LateProbeInputBinding) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::late_probe_inputs();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, LateProbePlannerPolicy) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::late_probe_policy();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, DynamicJoinSelection) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::dynamic_join_selection();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, AdaptiveStageCreation) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::adaptive_stage_creation();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, AdaptiveInsertionAndHelpers) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::adaptive_insertion_and_helpers();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, AdaptiveDppPlanning) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::adaptive_dpp_planning();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, AdaptiveAssemblyDependencies) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::adaptive_assembly_dependencies();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, AdaptiveReplanningCore) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::adaptive_replanning_core();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, AdaptiveMaterializationEvents) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::adaptive_materialization_events();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, ReusedShuffleRecovery) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) { stage_fixture::reused_shuffle_recovery(); });
    host.collect(); host.close();
}

TEST(QueryStage, AdaptiveFinalPlanAction) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::adaptive_final_plan_action();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, AqeShuffleCoalescing) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::aqe_shuffle_coalescing();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, OptimizeShuffleWithLocalRead) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::optimize_shuffle_with_local_read();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, OptimizeSkewInRebalancePartitions) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::optimize_skew_in_rebalance_partitions();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, OptimizeSkewedJoin) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::optimize_skewed_join();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, LogicalStats) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::logical_stats();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, AdaptiveEmptyPropagation) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        stage_fixture::adaptive_empty_propagation();
    });
    host.collect();
    host.close();
}

TEST(QueryStage, QueryStageIdScope) {
    stage_fixture::query_stage_id_scope();
}

TEST(QueryStage, SkewJoinWrapperLifetime) {
    stage_fixture::skew_join_wrapper_lifetime();
}

TEST(QueryStage, AdaptiveAssemblyLifetime) {
    stage_fixture::adaptive_assembly_lifetime();
}

TEST(QueryStage, AdaptiveReplanningLifetime) {
    stage_fixture::adaptive_replanning_lifetime();
}

TEST(QueryStage, MaterializationFailureGroupLifetime) {
    stage_fixture::materialization_failure_group_lifetime();
}

TEST(QueryStage, AdaptiveEventQueueLifetime) {
    stage_fixture::adaptive_event_queue_lifetime();
}

TEST(QueryStage, AdaptiveFinalActionLifetime) {
    stage_fixture::adaptive_final_action_lifetime();
}

TEST(QueryStage, ResultHandlerStage) {
    stage_fixture::result_handler_stage();
}

TEST(QueryStage, PublicationConcurrency) {
    stage_fixture::publication_concurrency();
}

TEST(QueryStage, PinnedBackLinkLifetime) {
    stage_fixture::pinned_back_link_lifetime();
}

TEST(QueryStage, FutureLifetimeContract) {
    stage_fixture::future_lifetime_contract();
}

TEST(QueryStage, ManagedFailureFuture) {
    stage_fixture::managed_failure_future();
}

TEST(QueryStage, ProducerCloseDuringCollection) {
    stage_fixture::producer_close_during_collection();
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    if (argc == 2) {
        const std::string mode = argv[1];
        if (mode == "--broadcast-forwarding") {
            testing::GTEST_FLAG(filter) = "QueryStage.StageContract";
        } else if (mode == "--broadcast-hash-key-admission") {
            testing::GTEST_FLAG(filter) = "QueryStage.LogicalStageStrategy";
        } else if (mode == "--adaptive-dpp-planning") {
            testing::GTEST_FLAG(filter) = "QueryStage.AdaptiveDppPlanning";
        } else if (mode == "--shuffle-stage") {
            testing::GTEST_FLAG(filter) = "QueryStage.ConcreteShuffleStage:QueryStage.OrdinaryShuffleReader";
        } else if (mode == "--skew-join") {
            testing::GTEST_FLAG(filter) = "QueryStage.OptimizeSkewedJoin";
        } else if (mode == "--local-shuffle-read") {
            testing::GTEST_FLAG(filter) = "QueryStage.OptimizeShuffleWithLocalRead";
        } else {
            return 1;
        }
    } else if (argc != 1) {
        return 1;
    }
    return RUN_ALL_TESTS();
}
