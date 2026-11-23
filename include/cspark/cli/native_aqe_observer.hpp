#pragma once
#include "cspark/master/planning.hpp"
#include "cspark/execution/exchange/shuffle_exchange_exec.hpp"

namespace cspark {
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
} // namespace cspark
