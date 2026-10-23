#include "cspark/master/dag_scheduler.hpp"
#include <algorithm>
#include <chrono>
#include <stdexcept>
#include <thread>

namespace cspark {
DAGScheduler::DAGScheduler(const ExecutionPlan &plan) : order_(validate_plan(plan)) {
    for (const auto &definition : plan.stages) {
        auto &stage = stages_[definition.id];
        for (const auto &task : definition.tasks) for (const auto &input : task.inputs)
            if (input.producer) stage.parents.insert(input.producer->stage_id);
    }
}
void DAGScheduler::run(TaskSchedulerImpl &scheduler, const Submit &submit, const Publish &publish) {
    std::map<uint64_t, uint32_t> active;
    size_t completed = 0;
    while (completed < stages_.size()) {
        // submitStage: submit every Stage whose parents are available. Waiting
        // children are reconsidered after each batch of task-completion events.
        for (auto id : order_) {
            auto &stage = stages_.at(id);
            if (stage.state != State::Waiting ||
                !std::all_of(stage.parents.begin(), stage.parents.end(), [&](auto parent) {
                    return stages_.at(parent).state == State::Completed;
                })) continue;
            const auto task_set = submit(id);
            if (!active.emplace(task_set, id).second) throw std::logic_error("duplicate task set submission");
            stage.state = State::Running;
        }
        if (active.empty()) throw std::logic_error("DAG has waiting stages but no runnable work");
        auto events = scheduler.poll();
        for (const auto &event : events) {
            const auto found = active.find(event.task_set);
            if (found == active.end()) throw std::logic_error("unexpected stage completion");
            const auto id = found->second;
            publish(id, event.results);
            stages_.at(id).state = State::Completed;
            active.erase(found); ++completed;
        }
        if (events.empty()) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}
} // namespace cspark
