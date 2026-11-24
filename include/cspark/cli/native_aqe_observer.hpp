#pragma once
#include "cspark/execution/planning_heap.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/execution/exchange/shuffle_exchange_exec.hpp"

namespace cspark {
// Owner-local input only. The factory stores the actual Exchange as a Member;
// no copy of this Borrow-bearing value enters a native execution artifact.
struct NativeShuffleQueryStageBinding {
    execution::PlanningBorrow<const execution::exchange::ShuffleExchangeLike> exchange;
    int32_t shuffle_id = 0;
    uint32_t exchange_id = 0, producer_stage = 0, output_port = 0, buckets = 0;
};
using NativeMaterializationObserverFactory = std::function<
    std::unique_ptr<AdaptiveMaterializationObserver>(std::shared_ptr<const ExecutionPlanSnapshot>)>;
NativeMaterializationObserverFactory make_native_shuffle_query_stage_observer(
    std::vector<NativeShuffleQueryStageBinding> bindings);
// Register actual PP metadata on its owner. Returned factories and observers
// carry opaque tokens only; every graph operation and final release stays there.
// Must be called on the same heap owner as lowering. Each factory invocation
// creates independent cells. Native leases keep that host alive and reject
// explicit close until owner-side registry release; proxies cannot stop it.
NativeMaterializationObserverFactory make_native_shuffle_query_stage_observer(
    std::vector<NativeShuffleQueryStageBinding> bindings,
    execution::PlanningDispatcher owner);
} // namespace cspark
