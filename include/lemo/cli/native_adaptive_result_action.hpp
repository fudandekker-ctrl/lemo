#pragma once
#include "lemo/cli/native_adaptive_spark_plan.hpp"
#include "lemo/cli/planning_request_context.hpp"

namespace lemo {
// External, query-owned native lowering/admission adapter. Methods run on the
// planning owner with captured request/Session active. Retained graph views
// require explicit Roots; never retain a Borrow or put this object in GC state.
// Preparation remains provisional until finish; rejection must preserve the
// last admitted source plan. This interface never installs EPs itself.
class NativeAdaptiveRevisionDriver {
public:
    virtual ~NativeAdaptiveRevisionDriver() = default;
    virtual std::unique_ptr<SourceAdaptiveRevision> prepare(
        execution::PlanningOwnerAccess &, NativeAdaptiveSparkPlanExec::NativePtr,
        std::shared_ptr<const ExecutionPlanSnapshot>, uint32_t stage, uint32_t parallelism) = 0;
    virtual void finish(execution::PlanningOwnerAccess &, NativeAdaptiveSparkPlanExec::NativePtr,
        std::shared_ptr<const ExecutionPlanSnapshot> base,
        std::shared_ptr<const ExecutionPlanSnapshot> proposed, bool installed) = 0;
    // Authenticate the actual source Result plan against the currently
    // admitted native computation, including source decisions already adopted.
    virtual void validate_result_plan(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr) = 0;
    // Terminal cleanup notification, not a new result-publication authority.
    // Failure here cannot overwrite the actual success/failure of execution.
    virtual void close(std::exception_ptr) = 0;
};
using NativeAdaptiveRevisionDriverFactory = std::function<std::unique_ptr<NativeAdaptiveRevisionDriver>(
    execution::PlanningOwnerAccess &, NativeAdaptiveSparkPlanExec::NativePtr,
    std::shared_ptr<const ExecutionPlanSnapshot>)>;

// Explicit source action composition, not the default native read entry.
// Each action gets a fresh registry/context/controller. Exactly one existing
// Coordinator execution supplies its Result handler value; no nested Job,
// worker pool, polling or blocking planning-owner wait is introduced.
// Real services and revision lowering are mandatory, with no empty fallback.
std::shared_ptr<const ResultActionFactory> make_native_adaptive_result_action_factory(
    execution::PlanningOwnerAccess &, const NativeRDDExecution &, execution::PlanningRDD::Ptr,
    execution::QueryExecution::Ptr, NativeAdaptivePlanServices::Ptr,
    std::vector<NativeShuffleQueryStageBinding>, NativeAdaptiveRevisionDriverFactory, PlanningRequestContext);
} // namespace lemo
