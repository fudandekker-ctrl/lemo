#pragma once
#include "cspark/master/planning.hpp"
#include "cspark/execution/exchange/shuffle_exchange_exec.hpp"

namespace cspark {
namespace execution { class PlanningOwnerExecutor; }
// Immutable authentication of an actual native Shuffle boundary after EP
// lowering. The PP is the original Exchange, never a reconstructed stand-in.
struct NativeShuffleQueryStageBinding {
    std::shared_ptr<const execution::exchange::ShuffleExchangeLike> exchange;
    int32_t shuffle_id = 0;
    uint32_t exchange_id = 0, producer_stage = 0, output_port = 0, buckets = 0;
};
using NativeMaterializationObserverFactory = std::function<
    std::unique_ptr<AdaptiveMaterializationObserver>(std::shared_ptr<const ExecutionPlanSnapshot>)>;
NativeMaterializationObserverFactory make_native_shuffle_query_stage_observer(
    std::vector<NativeShuffleQueryStageBinding> bindings);
// Register actual PP metadata on its owner. Returned factories and observers
// carry opaque tokens only; every graph operation and final release stays there.
// Must be called on owner. Each factory invocation creates independent cells.
NativeMaterializationObserverFactory make_native_shuffle_query_stage_observer(
    std::vector<NativeShuffleQueryStageBinding> bindings,
    std::shared_ptr<execution::PlanningOwnerExecutor> owner);
} // namespace cspark
