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
StageExecutionState::StageExecutionState(const ExecutionPlan &plan, std::string query, std::filesystem::path directory)
    : query_(std::move(query)), directory_(std::move(directory)) {
    validate_plan(plan);
    for (const auto &definition : plan.stages) {
        auto &stage = stages_[definition.id];
        for (const auto &task : definition.tasks) {
            stage.tasks.insert(task.id);
            for (const auto &input : task.inputs) if (input.producer) stage.parents.insert(input.producer->stage_id);
        }
    }
    std::filesystem::create_directories(directory_ / "stage-rounds");
    // The directory is protected by the QueryDirectoryLease. Markers hold no
    // result claims, so even an empty crash leftover safely consumes a round.
    for (const auto &entry : std::filesystem::directory_iterator(directory_ / "stage-rounds")) {
        const auto name = entry.path().filename().string();
        const auto separator = name.find('-');
        uint32_t stage = 0; uint64_t round = 0;
        require(separator != std::string::npos, "invalid round marker");
        const auto a = std::from_chars(name.data(), name.data() + separator, stage);
        const auto b = std::from_chars(name.data() + separator + 1, name.data() + name.size(), round);
        require(a.ec == std::errc{} && a.ptr == name.data() + separator && b.ec == std::errc{} &&
            b.ptr == name.data() + name.size() && round > 0 && stages_.count(stage) &&
            std::filesystem::is_regular_file(entry.symlink_status()), "invalid round marker");
        stages_.at(stage).round = std::max(stages_.at(stage).round, round);
    }
    events_.open(directory_ / "stages.log", std::ios::app);
    require(bool(events_), "cannot open lifecycle log");
    for (const auto &stage : stages_) event(stage.first, "execution admitted; saved output requires revalidation");
}
void StageExecutionState::event(uint32_t id, const std::string &detail) {
    const auto &stage = stages_.at(id);
    events_ << std::quoted(query_) << ' ' << id << ' ' << stage.round << ' ' << stage.state << ' ' << std::quoted(detail) << std::endl;
    require(bool(events_), "cannot write lifecycle log");
}
void StageExecutionState::replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages, AqeTelemetry *telemetry) {
    AqeTelemetry::Scope lifecycle(telemetry, AqeTelemetry::LifecycleUpdate);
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
    const auto marker = directory_ / "stage-rounds" / (std::to_string(id) + "-" + std::to_string(next));
    const int fd = ::open(marker.c_str(), O_CREAT | O_EXCL | O_WRONLY, 0600);
    require(fd >= 0, "cannot reserve round");
    ::close(fd);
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
