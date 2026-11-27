#pragma once

#include "lemo/cli/native_aqe_observer.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"

namespace lemo {
struct NativeRDDGraphCompiler {
    using ObserverBuilder = NativeMaterializationObserverFactory(
        std::vector<NativeShuffleQueryStageBinding>, execution::PlanningDispatcher);
    static NativeRDDExecution lower(execution::PlanningRDD::Ptr, physical::PlanIdentity,
        physical::SessionId, const std::optional<Schema> &, execution::PlanningDispatcher,
        NativeJobCaptures *, const std::vector<NativeRDDPath> &, ObserverBuilder &);
};
} // namespace lemo
