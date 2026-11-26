#pragma once
#include "lemo/master/adaptive_diagnostics.hpp"
#include "lemo/plan/logical.hpp"
#include "lemo/master/materialization.hpp"
#include <set>
#include <exception>
#include <stdexcept>
#include "lemo/plan/physical_lowering.hpp"
#include "lemo/master/adaptive_options.hpp"

namespace lemo {
class AdaptiveControllerContext;
struct NativeJobCompilation;
struct SourceAdaptiveRevision;
// Configure the existing result tasks to write table candidates. No new Stage,
// shuffle, or transaction commit is introduced. Target constraints are checked
// by the output writer, independently of the fragment's inferred nullability.
void plan_table_output(ExecutionPlan &plan, const Schema &target, bool count_matched_rows = false);

// Replay a source-selected ordinary reducer layout against the compiler's
// certified read groups. No statistics/policy selection or runtime installation.
// Empty boundaries mean zero Tasks; [0,0] means one empty read Task. Both need
// actual zero-map input domains. Other boundaries must cover every reducer.
// definition must certify the baseline and changes only after complete typed
// validation succeeds; a refused proposal leaves both input owners unchanged.
struct SourceShuffleReadBoundaries {
    uint32_t stage = 0, group = 0;
    std::vector<uint32_t> boundaries;
};
std::shared_ptr<const ExecutionPlanSnapshot> replay_source_shuffle_read_boundaries(
    std::shared_ptr<const ExecutionPlanSnapshot>, const std::vector<SourceShuffleReadBoundaries> &,
    std::shared_ptr<const ExecutionPlanValidation> &definition,
    std::string *reason = nullptr);

// Spark ShufflePartitionsUtil's contiguous, size-based read arrangement.
std::vector<uint32_t> coalesce_shuffle_boundaries(const std::vector<uint64_t> &sizes,
    uint64_t target_bytes, uint64_t minimum_bytes);

// Spark parallelism-first sizing, apportioned across independent read groups.
std::vector<uint32_t> coalesce_group_parallelism(const std::vector<uint64_t> &group_bytes, uint32_t parallelism);
std::vector<uint64_t> coalesce_shuffle_targets(const std::vector<uint64_t> &group_bytes,
    uint64_t advisory_bytes, uint64_t minimum_bytes, uint32_t parallelism);

// Borrowed numeric view produced by the concrete query-stage observer. The
// actual current selected snapshot remains the only validity authority.
struct AdaptiveShuffleStatistics {
    std::shared_ptr<const Materialization> source;
    uint32_t port = 0;
    std::shared_ptr<const std::vector<uint64_t>> bucket_bytes;
};
// Calls are serialized, synchronous, nonblocking and nonreentrant. Notifications
// are hints; consumers must request statistics from a fresh current snapshot.
class AdaptiveMaterializationObserver {
public:
    virtual ~AdaptiveMaterializationObserver() = default;
    virtual void completed(uint32_t stage, std::shared_ptr<const Materialization>) = 0;
    virtual void invalidated(const TaskIdentity &, const std::string &) = 0;
    virtual std::optional<AdaptiveShuffleStatistics> shuffle_statistics(
        std::shared_ptr<const Materialization> current, uint32_t port) = 0;
    // A source controller owns decisions for its query as a whole. None means
    // keep the current plan, never fall through to native rule selection.
    virtual bool source_controls_replanning() const noexcept { return false; }
    // A resolved receipt can release queued completions and expose another
    // source candidate at this same unstarted Stage fence. No readiness or
    // output selection is inferred by this owner-local observation.
    virtual bool source_revision_pending(uint32_t) { return false; }
    virtual bool validate_source_revision(std::shared_ptr<const ExecutionPlanSnapshot>,
        std::shared_ptr<const ExecutionPlanSnapshot>) { return true; }
    virtual std::unique_ptr<SourceAdaptiveRevision> prepare_source_revision(
        std::shared_ptr<const ExecutionPlanSnapshot>, uint32_t, uint32_t) {
        throw std::logic_error("source adaptive revision provider unavailable");
    }
    // Candidate preparation is provisional. Source adapters keep their last
    // admitted plan until this outcome; Worker rejection is not source adoption.
    // Called after native commit on success, so errors cannot undo installation.
    virtual void finish_source_revision(std::shared_ptr<const ExecutionPlanSnapshot>,
        std::shared_ptr<const ExecutionPlanSnapshot>, bool) {
        throw std::logic_error("source adaptive revision outcome provider unavailable");
    }
    virtual void close(std::exception_ptr error) = 0;
};
struct AdaptiveSourceBinding {
    uint32_t stage = 0;
    uint64_t generation = 0;
    std::vector<TaskIdentity> selected;
};
struct AdaptiveResultPlan {
    ExecutionPlan plan;
    uint32_t producer_stage = 0;
    uint64_t producer_generation = 0;
    std::string query_id, original_plan_sha256;
    std::vector<TaskIdentity> selected;
    // One entry per new consumer task, listing the original task IDs.
    std::vector<std::vector<uint32_t>> task_groups;
    uint64_t target_bytes = 64ULL * 1024 * 1024;
    uint32_t consumer_stage = 0;
    std::vector<uint32_t> revised_stages = {};
    std::optional<AdaptiveSourceBinding> secondary_source = {};
    AdaptiveRule rule = AdaptiveRule::Coalesce;
    // With a validated runtime input, generation moves plan into this snapshot.
    // Standalone planning keeps the public value plan for independent checking.
    std::shared_ptr<const ExecutionPlanSnapshot> snapshot;
};
// Candidate produced by the source controller, with the exact EP base and
// selected materialization snapshots used to make the decision. Runtime owners
// authenticate these pointers again; they are not new output-selection proofs.
struct SourceAdaptiveRevision {
    std::shared_ptr<const ExecutionPlanSnapshot> base;
    AdaptiveResultPlan decision;
    std::vector<uint32_t> changed_computations;
    std::vector<std::shared_ptr<const Materialization>> sources;
    // SourceReplan only: exact old Stage IDs absent from the next version.
    // Retirement never authorizes changing an attempted or materialized Stage.
    std::vector<uint32_t> retired_stages = {};
    // SourceReplan only. Graph-free native Stage witnesses for this exact
    // candidate; the running action keeps its original callbacks and listener.
    std::shared_ptr<const NativeJobCompilation> native_job;
};
// Live admission exposes no mutable computation graph. Copying a revision only
// shares the immutable version and copies its small declared-change metadata.
struct AdaptivePlanRevision {
    std::shared_ptr<const ExecutionPlanSnapshot> snapshot;
    std::vector<uint32_t> revised_stages;
    AdaptiveRule rule = AdaptiveRule::Coalesce;
    std::vector<uint32_t> retired_stages = {};
    std::shared_ptr<const NativeJobCompilation> native_job;
    const ExecutionPlan &plan() const { return snapshot->plan(); }
};
// Pure planning from a complete selected materialization. Does not publish a
// new runtime plan or authorize reuse; the caller must fence installation in the live query.
// General Shuffle read groups. Independent groups are revised from their own
// selected source; compatible two-input groups use both complete snapshots.
std::optional<AdaptiveResultPlan> coalesce_shuffle_reads(const ExecutionPlan &, uint32_t stage,
    const Materialization &, const Materialization *secondary = nullptr,
    uint64_t target_bytes = 64ULL * 1024 * 1024, std::string *reason = nullptr,
    const ValidatedAdaptivePlan *validated = nullptr, uint32_t parallelism = 1,
    uint64_t minimum_bytes = 1024 * 1024, const AdaptiveShuffleStatistics *statistics = nullptr);
// Native lowering of source-decided full reducer intervals. Returns no candidate
// for unsupported/non-reducing domains; invalid boundaries/evidence throw.
// Original query identity is explicit after an earlier installed revision;
// omitted original means base is the original definition.
// An ordinary row-local, Partial or grouped Hash/Sort Final consumer repairs its next full-map
// input domain on a serial Hash chain. Each revision
// preserves downstream computation/Task count. Never selects boundaries or installs.
std::optional<AdaptiveResultPlan> coalesce_shuffle_reads_to_boundaries(
    std::shared_ptr<const ExecutionPlanSnapshot>, uint32_t stage,
    const Materialization &, const std::vector<uint32_t> &boundaries,
    std::shared_ptr<const ExecutionPlanSnapshot> original = {});
// Select current Shuffle read coalescing; the caller fences unstarted tasks
// and installs the validated revision in memory.
std::optional<AdaptiveResultPlan> select_adaptive_plan(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization *right, AdaptiveOptimizationOptions options = {},
    AdaptiveDecisionDiagnostic *diagnostic = nullptr, const ValidatedAdaptivePlan *validated = nullptr,
    const AdaptiveShuffleStatistics *statistics = nullptr);
// Frozen physical contracts and native regions outlive lowering. There is no
// selected-output state here; every candidate consumes fresh live materializations.
struct AdaptivePhysicalRegion {
    std::optional<physical::FragmentRequest> request; // Cartesian splits reuse the frozen fragment.
    NativeTaskFragment original;
    std::vector<NativeHashKey> keys;
    bool ordinary_join = false;
    std::optional<std::array<uint32_t,2>> cartesian_ports = {};
};
// Query-local compile permissions for the existing contiguous read-coalesce
// rule. The compiler proves actual source-origin eligibility before declaring
// groups. No selected output, generation or mutable runtime plan lives here.
struct AdaptiveShuffleReadPolicy {
    bool enabled = false;
    bool coalesce = false;
    bool parallelism_first = false;
    uint64_t advisory_bytes = 0;
    uint64_t minimum_bytes = 0;
    std::map<uint32_t, std::vector<PhysicalShuffleReadGroup>> groups;
    // Share the mandatory original-definition evidence, rather than retaining
    // a second graph or serializing it to manufacture another identity.
    std::shared_ptr<const ExecutionPlanValidation> definition;
};
// Initial admission only. A later validated revision legitimately changes the
// read domain; its generation/revision fences remain owned by runtime state.
void validate_adaptive_shuffle_read_policy(const ExecutionPlan &, const AdaptiveShuffleReadPolicy &);
struct AdaptivePhysicalPlan {
    std::map<uint32_t, AdaptivePhysicalRegion> regions;
    physical::NativeFragmentFactory encode;
    std::function<std::optional<uint32_t>(const physical::NodeDescription &,
        const physical::JoinSpec &, const physical::JoinInputEstimates &, uint64_t)> select_equi_join;
    // Absent for existing compiler paths. A present policy is closed to its
    // registered read domains and cannot enable other adaptive rule families.
    std::optional<AdaptiveShuffleReadPolicy> shuffle_read_policy;
    // Immutable factory only: compiled-query replay creates a fresh host/cells.
    std::function<std::unique_ptr<AdaptiveMaterializationObserver>(
        std::shared_ptr<const ExecutionPlanSnapshot>, std::shared_ptr<const AdaptiveControllerContext>)> materialization_observer;
};
std::optional<AdaptiveResultPlan> replan_physical_stage(const AdaptivePhysicalPlan &,
    const ExecutionPlan &, uint32_t, const Materialization &, const Materialization &,
    const AdaptiveOptimizationOptions &, const ValidatedAdaptivePlan *validated = nullptr,
    AdaptiveDecisionDiagnostic *diagnostic = nullptr);
} // namespace lemo
