#pragma once

#include "lemo/compilation/adaptive_plan.hpp"

namespace lemo {
struct AdaptiveCompilationCallbacks {
    physical::AdaptiveFragmentInspector inspect;
    physical::NativeFragmentFactory encode;
    decltype(AdaptivePhysicalPlan::select_equi_join) select_equi_join;
};
// Match lowering provenance to native capabilities and verify unchanged
// re-encoding before admitting a template. No runtime materialization or live
// plan installation occurs here; those remain in the existing AQE lifecycle.
std::shared_ptr<const AdaptivePhysicalPlan> prepare_adaptive_physical_plan(
    const physical::LoweringResult &, const std::map<physical::NodeId, physical::FragmentRequest> &,
    AdaptiveCompilationCallbacks);
} // namespace lemo
