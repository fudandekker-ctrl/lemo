#pragma once
#include "lemo/common/log_context.hpp"
#include "lemo/adaptive/validated_plan.hpp"
#include "lemo/master/shuffle_manager.hpp"
#include "lemo/master/scheduling.hpp"
#include "lemo/common/async_log.hpp"

namespace lemo {
using SelectedStageOutput = SelectedTaskOutput;
// Query-local output facts from accepted scheduler selections.
// DAG owns all stage transitions and repair policy.
class StageOutputTracker {
public:
    StageOutputTracker(const ExecutionPlan &plan, std::string query, std::string digest,
                       const std::filesystem::path &directory, std::string request_id = {}, std::string master_session = {});
    StageOutputTracker(std::shared_ptr<const ExecutionPlanSnapshot> plan, std::string query, std::string digest,
                       const std::filesystem::path &directory, std::string request_id = {}, std::string master_session = {});
    ~StageOutputTracker();
    void begin_job(std::shared_ptr<const ExecutionPlanSnapshot>);
    void retire_diagnostics(const std::filesystem::path &) noexcept;
    const std::string &query() const { return query_; }
    void selected(SelectedStageOutput output);
    void register_selected(SelectedStageOutput output);
    void collect(uint32_t stage, const std::vector<ResultManifest> &results);
    std::vector<uint32_t> missing(uint32_t stage) const;
    size_t selected_count(const PlanStage &frozen) const;
    void commit(uint32_t stage, uint64_t stage_round = 0);
    bool invalidate(const TaskIdentity &identity);
    std::vector<TaskIdentity> stage_identities(uint32_t stage) const;
    const SelectedStageOutput *find(uint32_t stage, uint32_t task) const;
    std::vector<SelectedStageOutput> completed(uint32_t stage) const;
    const Materialization *materialization(uint32_t stage) const { return tracker_.materialization(stage); }
    std::shared_ptr<const Materialization> materialization_snapshot(uint32_t stage) const {
        return tracker_.materialization_snapshot(stage);
    }
    bool ready(uint32_t stage) const { return tracker_.ready(stage); }
    std::optional<OutputStatistics> statistics(const OutputStatisticsScope &scope) const {
        return tracker_.statistics(scope);
    }
    // Metadata views reuse the original Shuffle scope fence without reading
    // or copying any producer selection/availability snapshot.
    void require_active() const { shuffle_.require_active(); }
    void replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages,
        const ValidatedAdaptivePlan *validated = nullptr);
    void replace_unstarted_graph(const ValidatedAdaptivePlan &, const std::vector<uint32_t> &revised);
    std::vector<TaskIdentity> on_worker(const SchedulingWorker &worker) const;
    void retire() { shuffle_.retire(); }
    void release() { shuffle_.release(); pending_.clear(); tracker_.release(); }
    OutputTracker::InputSnapshot inputs(uint32_t stage) const {
        shuffle_.require_active(); return tracker_.inputs(stage);
    }
    RemoteFile input(const ProducerPartition &producer, std::string *sha256 = nullptr) const;
    // Null means a stale failure against an already replaced output. An absent
    // selected producer still returns its stage, deduplicating an ongoing repair.
    struct InputLoss { uint32_t stage; std::optional<TaskIdentity> identity; };
    std::optional<CachedPartitionRef> cached_input(const RemoteTask &, uint32_t index) const;
    std::optional<InputLoss> input_lost(const RemoteTask &task, uint32_t index,
        const std::optional<ShuffleBlockIdentity> &shared = {}) const;
private:
    friend class DAGScheduler;
    struct MissingTasks {
        std::vector<uint32_t> ids;
        bool same_order;
    };
    MissingTasks missing_tasks(uint32_t stage, const PlanStage *requested) const;
    // The DAG can wait for missing selections. Direct commits still reject them.
    bool try_commit(uint32_t stage, uint64_t stage_round);
    std::string query_, request_id_, master_session_;
    LogContext context() const { LogContext value;value.request_id=request_id_;value.query_id=query_;value.master_session=master_session_;return value; }
    OutputTracker tracker_;
    ShuffleManager shuffle_;
    std::map<std::string, SelectedStageOutput> pending_;
    AsyncLogFile events_;
    bool diagnostics_closed_ = false;
};
} // namespace lemo
