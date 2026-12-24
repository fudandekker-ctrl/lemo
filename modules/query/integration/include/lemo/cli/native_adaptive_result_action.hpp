#pragma once
#include "lemo/cli/native_adaptive_spark_plan.hpp"
#include "lemo/cli/native_adaptive_revision_factory.hpp"
#include "lemo/cli/planning_request_context.hpp"

namespace lemo {
namespace native_rdd_execution_detail { class RangeCompilationReuse; }
// External, query-owned native lowering/admission adapter. Methods run on the
// planning owner with captured request/Session active. Retained graph views
// require explicit Roots; never retain a Borrow or put this object in GC state.
// Preparation remains provisional until finish; rejection must preserve the
// last admitted source plan. This interface never installs EPs itself.
class NativeAdaptiveRevisionDriver {
public:
    virtual ~NativeAdaptiveRevisionDriver() = default;
    virtual bool needs_result_admission() const { return false; }
    virtual void set_replanning_enabled(bool) {}
    virtual void completed(uint32_t, std::shared_ptr<const Materialization>) {}
    virtual void invalidated(const TaskIdentity &) {}
    // Called only for the authenticated, unique source Result submission.
    // Opt in only when the admitted read domain survives native map retries.
    virtual bool result_submitted(execution::PlanningOwnerAccess &,
        NativeAdaptiveSparkPlanExec::NativePtr, execution::adaptive::StageMaterializationSubmission::Ptr) { return false; }
    // One-shot receipt for the pending Result or intermediate Shuffle gate.
    virtual std::optional<bool> take_result_admission() { return {}; }
    virtual execution::SparkPlan::Ptr result_fallback(execution::PlanningOwnerAccess &) const { return {}; }
    virtual std::unique_ptr<SourceAdaptiveRevision> prepare(
        execution::PlanningOwnerAccess &, NativeAdaptiveSparkPlanExec::NativePtr,
        std::shared_ptr<const ExecutionPlanSnapshot>, uint32_t stage, uint32_t parallelism) = 0;
    // Called again after Worker admission, before the original native commit.
    // This observes provisional inputs; it does not publish a source/native plan.
    virtual bool validate_prepared(execution::PlanningOwnerAccess &, NativeAdaptiveSparkPlanExec::NativePtr,
        std::shared_ptr<const ExecutionPlanSnapshot>, std::shared_ptr<const ExecutionPlanSnapshot>,
        SourceProposalReview * = nullptr) { return true; }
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

// Ordinary row-local/Partial/grouped Hash or Sort Final consumers in an authenticated
// DAG and the terminal decision are admitted independently. Source creation
// order is retained; unsupported joint read rewrites use conservative domains.
// Source rules choose specs;
// lowering preserves computations/Exchanges, repairs mapper references and delegates installation
// to existing TaskBase admission. Unsupported families keep the original plan.
NativeAdaptiveRevisionDriverFactory make_native_coalesced_revision_driver_factory();
NativeAdaptiveRevisionDriverFactory make_native_replanning_revision_driver_factory(std::shared_ptr<const NativeJobCompilation>,
    NativeResultPlanBinding = {}, std::shared_ptr<native_rdd_execution_detail::RangeCompilationReuse> reuse = {});
// Authenticate and submit the original EP computation through the same source
// Result gate. Produces rejection/no-change receipts, never an EP revision.
NativeAdaptiveRevisionDriverFactory make_native_conservative_revision_driver_factory();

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
