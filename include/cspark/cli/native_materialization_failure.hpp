#pragma once
#include "cspark/catalyst/analysis/planning_failure.hpp"

namespace cspark {
// Terminal observer settlement preserves a reviewed runtime exception as the
// original object. Generic planning capture still treats cancellation as
// control flow; unknown callback/plugin payloads are propagated unchanged.
catalyst::PlanningFailure::Ptr capture_native_materialization_failure(
    execution::PlanningOwnerAccess &, std::exception_ptr);
} // namespace cspark
