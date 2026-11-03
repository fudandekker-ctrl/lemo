#pragma once
#include "cspark/master/plan_comparison.hpp"
#include "cspark/master/aqe_telemetry.hpp"
#include "cspark/master/shuffle_manager.hpp"
#include "cspark/master/scheduling.hpp"
#include <fstream>

namespace cspark {
using SelectedStageOutput = SelectedTaskOutput;
// Query-local output facts from accepted scheduler selections.
// DAG owns all stage transitions and repair policy.
class StageOutputTracker {
public:
    StageOutputTracker(const ExecutionPlan &plan, std::string query, std::string digest,
                       const std::filesystem::path &directory);
    StageOutputTracker(std::shared_ptr<const ExecutionPlanSnapshot> plan, std::string query, std::string digest,
                       const std::filesystem::path &directory);
    ~StageOutputTracker();
    const std::string &query() const { return query_; }
    void selected(SelectedStageOutput output);
    void register_selected(SelectedStageOutput output);
    void collect(uint32_t stage, const std::vector<ResultManifest> &results);
    std::vector<uint32_t> missing(uint32_t stage) const;
    void commit(uint32_t stage);
    bool invalidate(const TaskIdentity &identity);
    const SelectedStageOutput *find(uint32_t stage, uint32_t task) const;
    std::vector<SelectedStageOutput> completed(uint32_t stage) const;
    const Materialization *materialization(uint32_t stage) const { return tracker_.materialization(stage); }
    void replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages, AqeTelemetry *telemetry = nullptr,
        const ValidatedAdaptivePlan *validated = nullptr);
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
    std::optional<InputLoss> input_lost(const RemoteTask &task, uint32_t index) const;
private:
    std::string query_;
    OutputTracker tracker_;
    ShuffleManager shuffle_;
    std::map<std::string, SelectedStageOutput> pending_;
    std::ofstream events_;
};
} // namespace cspark
