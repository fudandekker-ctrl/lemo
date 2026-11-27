#pragma once

#include <functional>
#include <memory>

namespace lemo::execution {
class PlanningOwnerAccess;
template<class T> class PlanningBorrow;
}

namespace lemo {
class NativeAdaptiveRevisionDriver;
class NativeAdaptiveSparkPlanExec;
class ExecutionPlanSnapshot;

using NativeAdaptiveRevisionDriverFactory = std::function<std::unique_ptr<NativeAdaptiveRevisionDriver>(
    execution::PlanningOwnerAccess &, execution::PlanningBorrow<const NativeAdaptiveSparkPlanExec>,
    std::shared_ptr<const ExecutionPlanSnapshot>)>;
using NativeAdaptiveRevisionDriverDecorator =
    std::function<NativeAdaptiveRevisionDriverFactory(NativeAdaptiveRevisionDriverFactory)>;
} // namespace lemo
