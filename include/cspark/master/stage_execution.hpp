#pragma once
#include "cspark/master/aqe_telemetry.hpp"
#include "cspark/plan/plan.hpp"
#include "cspark/master/scheduling.hpp"
#include <fstream>
#include <map>
#include <set>

namespace cspark {
// Durable lifecycle guard for DAGScheduler decisions. Definitions remain in ExecutionPlan. Round marker
// names consume identities even after a crash; existing Attempt checkpoints
// remain the only evidence authorizing output reuse.
class StageExecutionState {
public:
    StageExecutionState(const ExecutionPlan &plan, std::string query, std::filesystem::path directory);
    StageExecutionIdentity begin(uint32_t stage, const std::vector<uint32_t> &tasks);
    void complete(StageExecutionIdentity identity);
    void fail(StageExecutionIdentity identity, bool cancelled, const std::string &detail);
    void invalidate(uint32_t stage);
    void abort(bool cancelled);
    void replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages, AqeTelemetry *telemetry = nullptr);
private:
    struct Stage {
        uint64_t round = 0;
        std::string state = "waiting_dependencies";
        std::set<uint32_t> parents, tasks;
    };
    Stage &current(StageExecutionIdentity identity);
    void event(uint32_t stage, const std::string &detail = {});
    std::map<uint32_t, Stage> stages_;
    std::string query_;
    std::filesystem::path directory_;
    std::ofstream events_;
};
} // namespace cspark
