#pragma once
#include "lemo/cli/native_aqe_observer.hpp"
#include "lemo/execution/adaptive/stage_materialization_event.hpp"
namespace lemo::execution::adaptive { class AQEShuffleReadExec; class AdaptiveExecutionContext; }
namespace lemo::native_aqe_detail { struct SourceObserverEnvelope; class SourceOwnerObserver; }
namespace lemo {
class NativeSourceReplanPrefix;
struct NativeJobCompilation;
// One execution's owner-local registry. It issues real native runtimes but never
// constructs/publishes QueryStages; the source controller supplies its records.
class NativeSourceShuffleStageRegistry final : public execution::PlanningHeapObject {
    struct State;
    struct GCArgs { cppgc::Member<const State> state; };
    friend struct catalyst::NodeFactory<NativeSourceShuffleStageRegistry>;
    friend struct native_aqe_detail::SourceObserverEnvelope;
    friend class native_aqe_detail::SourceOwnerObserver;
    static GCArgs prepare(execution::PlanningOwnerAccess &, std::shared_ptr<const ExecutionPlanSnapshot>,
        std::vector<NativeShuffleQueryStageBinding>, bool preparing_revision = false);
public:
    using Ptr = execution::PlanningBorrow<const NativeSourceShuffleStageRegistry>;
    struct ShuffleRuntime {
        execution::adaptive::NativeShuffleRuntime runtime;
        execution::adaptive::MaterializationOutcome::Ptr outcome;
        execution::PlanningRDD::Ptr read_source;
    };
    static Ptr create(execution::PlanningOwnerAccess &, std::shared_ptr<const ExecutionPlanSnapshot>,
        std::vector<NativeShuffleQueryStageBinding>);
    NativeSourceShuffleStageRegistry(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), state_(args.state) {}
    ShuffleRuntime runtime_for(execution::PlanningBorrow<const execution::exchange::ShuffleExchangeLike>) const;
    NativeShuffleQueryStageBinding binding_for(execution::PlanningBorrow<const execution::exchange::ShuffleExchangeLike>) const;
    std::vector<NativeShuffleQueryStageBinding> bindings() const;
    // Prepared state shares retained runtime/outcome cells. It creates no
    // QueryStage, Submission or selected-output authority.
    // The compiler's sealed prefix carries the exact Job, cuts and aliases,
    // including source parents for zero-Task EP domains.
    Ptr prepare_revision(const NativeSourceReplanPrefix &) const;
    void install_revision(std::shared_ptr<const ExecutionPlanSnapshot> base, Ptr prepared) const;
    // Compilation may inspect only this installed version and actual current
    // source records. A pending Stage is a valid boundary, not a completed input.
    // An unsubmitted Stage additionally needs the actual source-cache witness;
    // runtime/outcome/reader identity checks remain mandatory.
    void validate_replan_base(std::shared_ptr<const ExecutionPlanSnapshot>) const;
    NativeShuffleQueryStageBinding replan_input(
        execution::PlanningBorrow<const execution::adaptive::ShuffleQueryStageExec>,
        execution::PlanningBorrow<const execution::adaptive::AdaptiveExecutionContext> source_cache = {}) const;
    struct ReplanBinding {
        NativeShuffleQueryStageBinding binding;
        std::vector<execution::PlanningBorrow<const execution::exchange::ShuffleExchangeLike>> aliases;
        // Running/frozen domains may remain owned after leaving result lineage.
        // Ownership does not make such a domain a required Result input.
        bool required = true;
    };
    std::vector<ReplanBinding> replan_bindings(std::shared_ptr<const ExecutionPlanSnapshot>) const;
    // Consume the original Coordinator's installed receipt for a sealed compiled
    // suffix. This changes binding/dependency metadata only; runtimes, records,
    // historical publications and the original output digest retain their owner.
    void install_source_revision(const NativeSourceReplanPrefix &,
        std::shared_ptr<const ExecutionPlanSnapshot> installed) const;
    // Construct a source-owned child substitution from an already issued
    // Exchange. This records exact derived identity; it never looks up a
    // caller-created clone by equality, canonical form or name.
    execution::SparkPlan::Ptr with_source_child(
        execution::PlanningBorrow<const execution::exchange::ShuffleExchangeLike>, execution::SparkPlan::Ptr) const;
    void attach(execution::adaptive::StageMaterializationSubmission::Ptr) const;
    // Consume an installed intermediate revision before creating its source cell.
    void install_shuffle_revision(std::shared_ptr<const ExecutionPlanSnapshot> base,
        std::shared_ptr<const ExecutionPlanSnapshot> proposed, execution::SparkPlan::Ptr exchange,
        const std::map<std::vector<uint32_t>,std::vector<uint32_t>> &read_groups = {}) const;
    // Installed read contracts belong to their consuming Stage.
    bool has_admitted_intermediate_input(uint32_t exchange_id) const;
    bool admits_intermediate_read(execution::PlanningBorrow<const execution::adaptive::AQEShuffleReadExec>,
        std::optional<uint32_t> consumer = {}) const;
    // Installed intervals or an already constructed conservative source domain
    // must survive recovery without reopening optional admission.
    bool has_admitted_shuffle(execution::PlanningBorrow<const execution::exchange::ShuffleExchangeLike>) const;
    execution::SparkPlan::Ptr restore_admitted_shuffle(
        execution::PlanningBorrow<const execution::exchange::ShuffleExchangeLike>, execution::SparkPlan::Ptr child) const;
    // Qualify a revoked, published upstream cell hidden by the authenticated Hash DAG
    // frontier. Native output selection/recomputation stays in the DAG.
    void preserve_historical_stage(execution::PlanningBorrow<const execution::adaptive::ShuffleQueryStageExec>,
        execution::SparkPlan::Ptr current) const;
    // Freeze one ordinary full-map domain or an authenticated Hash DAG after
    // unique Result admission; coalesced reads require their installed domain.
    // Replacement native generations never republish the old source Future.
    using BroadcastFrontier = std::function<std::optional<std::pair<uint32_t,uint32_t>>(execution::SparkPlan::Ptr)>;
    void handoff_result_reads(execution::adaptive::StageMaterializationSubmission::Ptr,
        const BroadcastFrontier & = {}) const;
    // Actual revision driver confirms the unique terminal Result record only
    // after consuming an installed receipt. This is a witness, not EP install.
    void confirm_terminal_coalescing(execution::adaptive::StageMaterializationSubmission::Ptr, bool local_probe = false) const;
    std::vector<execution::PlanningBorrow<const execution::adaptive::ShuffleQueryStageExec>> invalidated_stages() const;
    void abort_before_observer(std::exception_ptr) const;
    void Trace(cppgc::Visitor *) const override;
private:
    Ptr prepare_version(std::shared_ptr<const ExecutionPlanSnapshot> base,
        std::shared_ptr<const ExecutionPlanSnapshot> proposed, std::vector<NativeShuffleQueryStageBinding>,
        const NativeJobCompilation &) const;
    void bind_compiled_aliases(const std::shared_ptr<const ExecutionPlanSnapshot> &base,
        const std::shared_ptr<const ExecutionPlanSnapshot> &definition,
        const std::vector<ReplanBinding> &) const;
    void install_source_bindings(const std::shared_ptr<const ExecutionPlanSnapshot> &base,
        const std::shared_ptr<const ExecutionPlanSnapshot> &definition,
        const std::shared_ptr<const NativeJobCompilation> &, bool read_specs_replayed,
        const std::vector<uint32_t> &retained,
        const std::function<std::vector<ReplanBinding>(execution::PlanningOwnerAccess &)> &bindings,
        const std::shared_ptr<const ExecutionPlanSnapshot> &installed) const;

    mutable cppgc::Member<const State> state_;
};
// Bound to one registry/query. A replay must create a fresh controller/registry.
// decision_owner creates the actual source adapter; no empty decision provider
// or legacy observer may stand in for it. All callbacks stay nonblocking.
NativeMaterializationObserverFactory make_native_source_shuffle_query_stage_observer(
    execution::PlanningOwnerAccess &, NativeSourceShuffleStageRegistry::Ptr,
    NativeMaterializationObserverFactory decision_owner);
} // namespace lemo
