#pragma once
#include "cspark/master/materialization.hpp"
#include "cspark/master/scheduling.hpp"
#include <fstream>

namespace cspark {
struct PublishedTableOutput {
    TaskIdentity identity;
    RemoteTableWrite target;
    uint64_t rows = 0, bytes = 0;
    std::string sha256;
    Endpoint worker;
    std::string incarnation;
};
struct SelectedStageOutput {
    ResultManifest local;
    std::vector<RemoteFile> sources;
    std::optional<PublishedTableOutput> publication;
};
// Query-local output facts. Only round-fenced scheduler selections or verified
// recovery receipts enter here. DAG owns all stage transitions and repair policy.
class StageOutputTracker {
public:
    StageOutputTracker(const ExecutionPlan &plan, std::string query, std::string digest,
                       const std::filesystem::path &directory);
    ~StageOutputTracker();
    void selected(SelectedStageOutput output);
    void restore(SelectedStageOutput output);
    void collect(uint32_t stage, const std::vector<ResultManifest> &results);
    std::vector<uint32_t> missing(uint32_t stage) const;
    void commit(uint32_t stage);
    bool invalidate(const TaskIdentity &identity);
    const SelectedStageOutput *find(uint32_t stage, uint32_t task) const;
    const std::vector<SelectedStageOutput> &completed(uint32_t stage) const;
    RemoteFile input(const ProducerPartition &producer) const;
    // Null means a stale failure against an already replaced output. An absent
    // selected producer still returns its stage, deduplicating an ongoing repair.
    struct InputLoss { uint32_t stage; std::optional<TaskIdentity> identity; };
    std::optional<InputLoss> input_lost(const RemoteTask &task, uint32_t index) const;
private:
    const PlanStage &definition(uint32_t stage) const;
    const ExecutionPlan &plan_;
    std::string query_;
    MaterializationState materializations_;
    std::map<std::string, SelectedStageOutput> pending_;
    std::map<uint32_t, std::map<uint32_t, SelectedStageOutput>> available_;
    std::map<uint32_t, std::vector<SelectedStageOutput>> completed_;
    std::ofstream events_;
};
} // namespace cspark
