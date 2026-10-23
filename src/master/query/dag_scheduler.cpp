#include "cspark/master/dag_scheduler.hpp"
#include "cspark/common/cancellation.hpp"
#include <algorithm>
#include <chrono>
#include <stdexcept>
#include <thread>

namespace cspark {
DAGScheduler::DAGScheduler(const ExecutionPlan &plan) : result_stage_(plan.result_stage), order_(validate_plan(plan)) {
    for (const auto &definition : plan.stages) {
        auto &stage = stages_[definition.id];
        for (const auto &task : definition.tasks) for (const auto &input : task.inputs)
            if (input.producer) stage.parents.insert(input.producer->stage_id);
    }
}
bool DAGScheduler::parents_ready(const Stage &stage) const {
    return std::all_of(stage.parents.begin(), stage.parents.end(), [&](auto parent) {
        return stages_.at(parent).state == State::Completed;
    });
}
void DAGScheduler::invalidate_stage(uint32_t id) {
    auto &stage = stages_.at(id);
    // A running repair finishes its current subset; publish checks whether any
    // further partitions were lost while it ran, then resubmits missing work.
    if (stage.state == State::Completed) { stage.state = State::Waiting; stage.current.reset(); }
}
std::set<uint32_t> DAGScheduler::required_stages() const {
    std::set<uint32_t> required;
    const auto visit = [&](const auto &self, uint32_t id) -> void {
        const auto &stage = stages_.at(id);
        if (stage.state == State::Completed || !required.insert(id).second) return;
        for (auto parent : stage.parents) self(self, parent);
    };
    visit(visit, result_stage_);
    return required;
}
void DAGScheduler::run(TaskSchedulerImpl &scheduler, const Callbacks &callbacks) {
    if (!callbacks.submit || !callbacks.publish || !callbacks.failed || !callbacks.input_lost)
        throw std::invalid_argument("incomplete DAG callbacks");
    while (stages_.at(result_stage_).state != State::Completed) {
        const auto required = required_stages();
        for (auto id : order_) {
            if (!required.count(id)) continue;
            auto &stage = stages_.at(id);
            if (stage.state != State::Waiting || !parents_ready(stage)) continue;
            auto submitted = callbacks.submit(id);
            if (submitted.execution.stage_id != id || !submitted.execution.round)
                throw std::logic_error("invalid Stage Attempt submission");
            stage.current = submitted; stage.state = State::Running;
        }
        if (std::none_of(stages_.begin(), stages_.end(), [](const auto &entry) { return entry.second.state == State::Running; }))
            throw std::logic_error("DAG has waiting stages but no runnable work");
        const auto events = scheduler.poll();
        for (const auto &worker : scheduler.take_worker_losses()) {
            if (!callbacks.worker_lost) throw std::logic_error("Worker loss requires output invalidation callback");
            for (auto id : callbacks.worker_lost(worker)) invalidate_stage(id);
        }
        for (const auto &event : events) {
            auto &stage = stages_.at(event.execution.stage_id);
            if (!stage.current || stage.state != State::Running || stage.current->task_set != event.task_set ||
                stage.current->execution.round != event.execution.round) continue; // old Stage Attempt
            stage.current.reset();
            if (event.kind == TaskSetEventKind::Completed) {
                stage.state = callbacks.publish(event.execution, event.results, parents_ready(stage)) ? State::Completed : State::Waiting;
            } else {
                callbacks.failed(event.execution, event.results, event.detail);
                stage.state = State::Waiting;
                if (event.kind == TaskSetEventKind::FetchFailed) {
                    if (!event.failed_task || !event.failed_input) throw std::logic_error("FetchFailed without input identity");
                    const auto producer = callbacks.input_lost(*event.failed_task, *event.failed_input);
                    if (producer) {
                        if (!stage.parents.count(*producer)) throw std::logic_error("FetchFailed producer is not a Stage parent");
                        invalidate_stage(*producer);
                    }
                } else {
                    if (event.reason.kind == TaskFailureKind::Cancelled) throw Cancelled();
                    throw std::runtime_error(event.detail);
                }
            }
        }
        if (events.empty()) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}
} // namespace cspark
