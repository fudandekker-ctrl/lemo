#include "cspark/master/stage_execution.hpp"
#include <charconv>
#include <fcntl.h>
#include <iomanip>
#include <limits>
#include <stdexcept>
#include <unistd.h>
#include <algorithm>

namespace cspark {
namespace {
void require(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error("stage execution: " + message);
}
}
StageExecutionState::StageExecutionState(const ExecutionPlan &plan, std::string query)
    : query_(std::move(query)) {
    validate_plan(plan);
    for (const auto &definition : plan.stages) {
        auto &stage = stages_[definition.id];
        for (const auto &task : definition.tasks) {
            stage.tasks.insert(task.id);
            for (const auto &input : task.inputs) if (input.producer) stage.parents.insert(input.producer->stage_id);
        }
    }
}
void StageExecutionState::event(uint32_t, const std::string &) {}
std::map<uint32_t, std::set<uint32_t>> StageExecutionState::replacement_tasks(
    const ExecutionPlan &plan, const std::vector<uint32_t> &stages) const {
    std::map<uint32_t, std::set<uint32_t>> replacements;
    for (auto id : stages) {
        const auto &stage = stages_.at(id);
        require(stage.round == 0 && stage.state == "waiting_dependencies", "adaptive stage already attempted");
        const auto definition = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == id; });
        require(definition != plan.stages.end(), "adaptive stage missing");
        std::set<uint32_t> tasks, parents;
        for (const auto &task : definition->tasks) {
            require(tasks.insert(task.id).second, "duplicate adaptive task");
            for (const auto &input : task.inputs) if (input.producer) parents.insert(input.producer->stage_id);
        }
        require(!tasks.empty() && parents == stage.parents && replacements.emplace(id, std::move(tasks)).second,
            "adaptive stage changes dependencies or duplicates stage");
    }
    return replacements;
}
void StageExecutionState::validate_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages) const {
    (void)replacement_tasks(plan, stages);
}
void StageExecutionState::replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages, AqeTelemetry *telemetry) {
    AqeTelemetry::Scope lifecycle(telemetry, AqeTelemetry::LifecycleUpdate);
    auto replacements=replacement_tasks(plan, stages);
    for (auto &entry : replacements) stages_.at(entry.first).tasks = std::move(entry.second);
    for (auto id : stages) event(id, "adaptive task definition activated before first attempt");
}
StageExecutionIdentity StageExecutionState::begin(uint32_t id, const std::vector<uint32_t> &tasks) {
    auto &stage = stages_.at(id);
    require(stage.state != "submitted", "stage already running");
    for (auto parent : stage.parents) require(stages_.at(parent).state == "completed", "parent output not ready");
    std::set<uint32_t> unique;
    for (auto task : tasks) require(stage.tasks.count(task) && unique.insert(task).second, "invalid task subset");
    require(stage.round < std::numeric_limits<uint64_t>::max(), "round exhausted");
    const auto next = stage.round + 1;
    stage.round = next; stage.state = "ready";
    std::string detail = "tasks";
    for (auto task : tasks) detail += " " + std::to_string(task);
    event(id, detail);
    stage.state = "submitted"; event(id);
    return {id, next};
}
StageExecutionState::Stage &StageExecutionState::current(StageExecutionIdentity identity) {
    auto &stage = stages_.at(identity.stage_id);
    require(stage.round == identity.round && stage.state == "submitted", "late or non-running stage event");
    return stage;
}
void StageExecutionState::complete(StageExecutionIdentity identity) {
    auto &stage = current(identity);
    // Dependencies were required at begin(). A selected downstream result stays
    // valid if its already-consumed upstream Worker disappears before completion.
    // DAGScheduler validates the complete selected output set before this call.
    stage.state = "completed"; event(identity.stage_id);
}
void StageExecutionState::fail(StageExecutionIdentity identity, bool cancelled, const std::string &detail) {
    current(identity).state = cancelled ? "cancelled" : "failed";
    event(identity.stage_id, detail);
}
void StageExecutionState::invalidate(uint32_t id) {
    auto &stage = stages_.at(id);
    require(stage.state == "completed", "only completed output may be invalidated");
    stage.state = "invalidated"; event(id, "selected output unavailable");
}
void StageExecutionState::abort(bool cancelled) {
    for (auto &item : stages_) {
        if (item.second.state == "submitted" || item.second.state == "ready" || item.second.state == "waiting_dependencies") {
            item.second.state = cancelled ? "cancelled" : "abandoned";
            event(item.first, "query stopped");
        }
    }
}
} // namespace cspark
