#pragma once
#include "lemo/common/statistics_summary.hpp"
#include "lemo/adaptive/validated_plan.hpp"
#include "lemo/master/materialization.hpp"
#include "lemo/cluster/resources.hpp"
#include <optional>
#include <tuple>
#include <atomic>

namespace lemo {
struct SelectedTaskOutput {
    SelectedTaskOutput() = default;
    SelectedTaskOutput(ResultManifest manifest, std::vector<RemoteFile> locations,
        SchedulingWorker producer, std::vector<std::string> hashes)
        : local(std::move(manifest)), sources(std::move(locations)),
          worker(std::move(producer)), sha256(std::move(hashes)) {}
    // Selected metadata; normal output paths name Worker objects, not Master files.
    ResultManifest local;
    std::vector<RemoteFile> sources;
    SchedulingWorker worker;
    std::vector<std::string> sha256;
    // Derived once when accepting the immutable selection; never wire authority.
    std::map<std::pair<uint32_t,uint32_t>,size_t> output_indices;
    size_t output_index(uint32_t port,uint32_t partition) const;
    std::optional<bool> revoked() const {
        if (!revoked_) return {};
        return revoked_->load();
    }
    bool has_compact_empty_buckets() const { return bool(empty_); }
    bool is_compact_empty(uint32_t port, uint32_t partition) const;
    const EmptyShuffleBuckets *empty_buckets() const { return empty_.get(); }
private:
    friend class OutputTracker;
    std::shared_ptr<const EmptyShuffleBuckets> empty_;
    // Written only by OutputTracker; retained leases observe revocation, not a new selection.
    std::shared_ptr<std::atomic<bool>> revoked_;
};
struct TrackedOutputBlock {
    TaskIdentity producer;
    OutputFile output;
    RemoteFile source;
    std::string sha256;
    uint64_t epoch = 0;
};
// An observation is valid for this selection only. Re-query after a control
// turn instead of using a retained observation to certify current availability.
struct OutputStatisticsScope {
    uint32_t stage, port;
    std::optional<uint32_t> partition = {};
    std::optional<TaskIdentity> producer = {};
};
struct OutputStatistics {
    OutputStatisticsScope scope;
    std::string query_id, plan_sha256;
    uint64_t generation;
    size_t selected_tasks, partitions;
    StatisticsSummary summary;
};
// Query-local, serialized by the Coordinator event pump. Accepted scheduler
// selections are the only inputs; this class never picks an
// Attempt, probes storage, or schedules repairs. Stage views are derived caches.
class OutputTracker {
public:
    OutputTracker(const ExecutionPlan &plan, std::string query, std::string plan_sha256);
    OutputTracker(std::shared_ptr<const ExecutionPlanSnapshot> plan, std::string query, std::string plan_sha256);
    void begin_job(std::shared_ptr<const ExecutionPlanSnapshot>);
    // Validate the full receipt before replacing fileless Shuffle records with a bitmap.
    // Consumes an admitted immutable Task/plan binding; checks result contents,
    // locations and empty-block proofs, without reauthorizing computation.
    static SelectedTaskOutput prepare_selected(const TaskSpec &spec, SelectedTaskOutput selected);
    // Network confirmation borrows the complete candidate until selection.
    // Build locations only for outputs retained by this tracker.
    static SelectedTaskOutput prepare_selected(const TaskSpec &spec, const ResultManifest &receipt,
        const SchedulingWorker &worker, const std::vector<std::string> &hashes);
    // Idempotent for identical metadata. A valid selection cannot be replaced.
    bool register_selected(SelectedTaskOutput selected);
    // Borrowed until the next adaptive replacement; never retain across a control turn.
    const PlanStage &stage_definition(uint32_t stage) const;
    const SelectedTaskOutput *selected(uint32_t stage, uint32_t task) const;
    size_t selected_count(uint32_t stage) const;
    // Call only after DAG dependency checks. Returns null for table handoffs,
    // which are deliberately excluded from Shuffle/materialization statistics.
    const Materialization *complete(uint32_t stage);
    // A missing selection can still be repaired by the DAG. A completed
    // table handoff has a result here, with a null materialization.
    struct Completion {
        const Materialization *materialization;
        bool newly_ready;
    };
    std::optional<Completion> try_complete(uint32_t stage);
    bool ready(uint32_t stage) const;
    std::optional<OutputStatistics> statistics(const OutputStatisticsScope &) const;
    const Materialization *materialization(uint32_t stage) const;
    // Extends read lifetime only. An old snapshot is not evidence of current validity.
    std::shared_ptr<const Materialization> materialization_snapshot(uint32_t stage) const;
    void replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages,
        const ValidatedAdaptivePlan *validated = nullptr);
    void replace_unstarted_graph(const ValidatedAdaptivePlan &, const std::vector<uint32_t> &revised);
    std::vector<SelectedTaskOutput> stage_outputs(uint32_t stage) const;
    // Requires a complete Stage; use selected() to inspect partial selections.
    std::optional<TrackedOutputBlock> block(const ProducerPartition &ref) const;
    // Invalidates a whole producing task atomically, preserving valid siblings.
    // Exact identity makes duplicate/stale invalidation a no-op.
    bool invalidate(const TaskIdentity &producer);
    std::vector<TaskIdentity> outputs_on_worker(const Endpoint &endpoint, const std::string &incarnation) const;
    using InputSnapshot = std::map<std::pair<uint32_t,uint32_t>, std::shared_ptr<const SelectedTaskOutput>>;
    // Called on the control turn. Consumers retain this exact selected generation
    // while preparing requests; later invalidation cannot mutate these records.
    InputSnapshot inputs(uint32_t consumer) const;
    void release();
    uint64_t epoch() const { return epoch_; }
private:
    static std::shared_ptr<const EmptyShuffleBuckets> compact_buckets(const TaskSpec &spec,
        const ResultManifest &receipt, const std::vector<std::string> &hashes,
        const std::vector<RemoteFile> *sources, std::vector<size_t> &payload);
    struct StageOutputs {
        // Only needed for a retained Exchange absent from the current Job.
        std::shared_ptr<const ExecutionPlanSnapshot> definition;
        std::map<uint32_t, std::shared_ptr<const SelectedTaskOutput>> tasks;
        bool ready = false;
    };
    const StageOutputs &selections(uint32_t stage) const;
    std::string query_;
    MaterializationState materializations_;
    std::map<uint32_t, StageOutputs> stages_;
    std::map<std::pair<uint32_t,uint32_t>,uint32_t> latest_;
    std::set<std::tuple<uint32_t,uint32_t,uint32_t>> invalidated_;
    uint64_t epoch_ = 0;
    std::set<uint32_t> retired_stage_ids_;
};
} // namespace lemo
