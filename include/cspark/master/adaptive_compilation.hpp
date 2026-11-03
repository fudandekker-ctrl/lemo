#pragma once

#include "cspark/master/planning.hpp"

namespace cspark {
struct AdaptiveCompilationCallbacks {
    physical::AdaptiveFragmentInspector inspect;
    physical::NativeFragmentFactory encode;
    decltype(AdaptivePhysicalPlan::select_broadcast) select_broadcast;
};
// Match lowering provenance to native capabilities and verify unchanged
// re-encoding before admitting a template. No runtime materialization or live
// plan installation occurs here; those remain in the existing AQE lifecycle.
std::shared_ptr<const AdaptivePhysicalPlan> prepare_adaptive_physical_plan(
    std::shared_ptr<const physical::PreparedPhysicalPlan>, const physical::LoweringResult &,
    const std::map<physical::NodeId, physical::FragmentRequest> &, AdaptiveCompilationCallbacks);
} // namespace cspark
