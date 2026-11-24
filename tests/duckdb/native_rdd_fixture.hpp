#pragma once
#include "../execution/native_query_services_fixture.hpp"
#include "cspark/spark_task/native_rdd.hpp"
namespace cspark::test::native_rdd {
template<class T, class... Args> execution::PlanningBorrow<const T> make(Args &&...args) {
    return native_query::make<T>(std::forward<Args>(args)...);
}
template<class T, class U> execution::PlanningBorrow<const T> cast(execution::PlanningBorrow<U> value) {
    return native_query::cast<T>(value);
}
template<class Services> execution::PlanningBorrow<const NativeSparkPlanRDDBackend> backend(const std::shared_ptr<Services> &services) {
    return make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(catalyst::qualify_native(services)));
}
template<class Core> std::shared_ptr<Core> export_core(execution::PlanningRDD::Ptr view) {
    execution::seal_native_rdd_compute(view);
    auto core = std::dynamic_pointer_cast<Core>(view->core());
    if (!core) throw std::logic_error("native fixture lost its actual RDD core type");
    return core;
}
} // namespace cspark::test::native_rdd

#include "cspark/execution/spark_planner_backend.hpp"
#include "cspark/execution/aggregate/hash_aggregate_exec.hpp"
#include "cspark/spark_task/aggregate.hpp"
#include "cspark/native_planning/planning_connection.hpp"
namespace cspark::test::native_rdd {
// The UNIT providers formerly supplied only a hint service, or the exact native
// hash-aggregate constructor. Keep those actual roles explicit and traced.
class PlannerBackend final : public execution::SparkPlannerBackend {
    friend struct catalyst::NodeFactory<PlannerBackend>;
    using Stored = std::tuple<std::optional<catalyst::QualifiedNative<NativePlanningConnection>>,
        cppgc::Member<const catalyst::HintErrorHandler>>;
    using GCArgs = Stored;
    static GCArgs prepare(execution::PlanningOwnerAccess &access, NativePlanningConnection connection = {},
            execution::PlanningBorrow<const catalyst::HintErrorHandler> hints = {}) {
        std::optional<catalyst::QualifiedNative<NativePlanningConnection>> stored;
        if (connection) stored.emplace(catalyst::qualify_native(std::move(connection)));
        return {std::move(stored), access.member(hints)};
    }
public:
    PlannerBackend(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SparkPlannerBackend(access), fields_(std::move(args)) {}
    execution::SparkPlan::Ptr make_aggregate(execution::aggregate::AggregateExecRequest request) const override {
        if (!fields_.get<0>()) throw std::logic_error("fixture has no aggregate provider");
        auto &connection = *fields_.get<0>()->get().get();
        return make<execution::aggregate::HashAggregateExec>(request.required_child_distribution_expressions,
            request.is_streaming, request.num_shuffle_partitions, request.grouping_expressions,
            request.aggregate_expressions, request.aggregate_attributes, request.initial_input_buffer_offset,
            request.result_expressions, request.child, qualify_native_hash_aggregate(connection, request));
    }
    catalyst::Expression::Ptr normalize_key(const catalyst::Expression::Ptr &) const override {
        throw std::logic_error("fixture has no key normalizer");
    }
    execution::PlanningBorrow<const catalyst::Literal> default_literal(const catalyst::Expression::Ptr &) const override {
        throw std::logic_error("fixture has no default literal provider");
    }
    bool hash_key_supported(const catalyst::Expression::Ptr &) const override { throw std::logic_error("fixture has no join provider"); }
    bool orderable_keys(const catalyst::Expression::Children &) const override { throw std::logic_error("fixture has no join ordering provider"); }
    execution::PlanningBorrow<const catalyst::HintErrorHandler> hint_error_handler() const override {
        auto access = execution::CurrentAccess::get(); return access.local(fields_.get<1>());
    }
    void Trace(cppgc::Visitor *visitor) const override { SparkPlannerBackend::Trace(visitor); fields_.Trace(visitor); }
private:
    catalyst::PlanningFields<std::optional<catalyst::QualifiedNative<NativePlanningConnection>>,
        cppgc::Member<const catalyst::HintErrorHandler>> fields_;
};
} // namespace cspark::test::native_rdd

namespace cspark::test::native_rdd {
// Only native atomic state. No caller-supplied shared block or callback enters
// this closed value, so copies preserve its one factory-owned counter.
class Counter final {
public:
    static Counter create() { return Counter(std::make_shared<std::atomic<int>>(0)); }
    int value() const { return value_->load(); }
    void increment() const { ++*value_; }
private:
    explicit Counter(std::shared_ptr<std::atomic<int>> value) : value_(std::move(value)) {}
    const std::shared_ptr<std::atomic<int>> value_;
};
}
namespace cspark::catalyst {
template<> struct NativeQualification<test::native_rdd::Counter> {
    static test::native_rdd::Counter prepare(test::native_rdd::Counter value) { return value; }
    static void validate(const test::native_rdd::Counter &) {}
};
}
