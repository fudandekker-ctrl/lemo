#pragma once
#include "lemo/execution/planning_heap.hpp"
#include "lemo/compilation/adaptive_plan.hpp"
#include "lemo/compilation/adaptive_observer.hpp"
#include "lemo/query/compiled_query.hpp"
#include "lemo/execution/adaptive/query_stage_id_generator.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"

namespace lemo {
class NativeShuffledPlanningRDD;
class PlanningRequestContext;
// External controller owner, never a managed field or sealed RDD-core value.
class NativeAQEControllerContext final : public AdaptiveControllerContext {
    struct Impl;
public:
    static std::shared_ptr<const NativeAQEControllerContext> create(execution::PlanningOwnerAccess &,
        std::shared_ptr<const ExecutionPlanValidation>);
    int32_t next_id(execution::PlanningOwnerAccess &) const;
    execution::adaptive::QueryStageIdGenerator::Ptr ids(execution::PlanningOwnerAccess &,
        const ExecutionPlanSnapshot &) const;
private:
    explicit NativeAQEControllerContext(std::shared_ptr<Impl> value) : impl_(std::move(value)) {}
    std::shared_ptr<Impl> impl_;
};
// Owner-local input only. The factory stores the actual Exchange as a Member;
// no copy of this Borrow-bearing value enters a native execution artifact.
struct NativeShuffleQueryStageBinding {
    execution::PlanningBorrow<const execution::exchange::ShuffleExchangeLike> exchange;
    int32_t shuffle_id = 0;
    uint32_t exchange_id = 0, producer_stage = 0, output_port = 0, buckets = 0;
    // Source-only exact lineage; legacy factories deliberately do not retain
    // this compilation view. Null keeps the missing-reader guard explicit.
    execution::PlanningBorrow<const NativeShuffledPlanningRDD> reader;
};
using NativeMaterializationObserverFactory = std::function<
    std::unique_ptr<AdaptiveMaterializationObserver>(std::shared_ptr<const ExecutionPlanSnapshot>,
        std::shared_ptr<const AdaptiveControllerContext>)>;
NativeMaterializationObserverFactory make_native_shuffle_query_stage_observer(
    std::vector<NativeShuffleQueryStageBinding> bindings);
// Export actual PP metadata as explicit external roots on the lowering owner.
// Managed factory/state fields hold Members only; native submissions hold an
// opaque non-retaining identity and wake signal. Each legacy observer creates its own
// Outcome and independent event-publication cells on that same owner. External
// roots and native leases reject heap close until all consumers release them.
// Controller-owned Stage registration uses native_source_aqe_observer.hpp.
NativeMaterializationObserverFactory make_native_shuffle_query_stage_observer(
    std::vector<NativeShuffleQueryStageBinding> bindings,
    execution::PlanningDispatcher owner);
NativeMaterializationObserverFactory make_native_shuffle_query_stage_observer(
    std::vector<NativeShuffleQueryStageBinding> bindings,
    execution::PlanningDispatcher owner, const PlanningRequestContext *request);
} // namespace lemo
