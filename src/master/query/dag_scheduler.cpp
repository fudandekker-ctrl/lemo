#include "cspark/common/startup_trace.hpp"
#include "cspark/master/dag_scheduler.hpp"
#include "cspark/common/cancellation.hpp"
#include <algorithm>
#include <limits>
#include <stdexcept>

namespace cspark {
DAGScheduler::DAGScheduler(const ExecutionPlan &plan, StageOutputTracker &outputs)
    : plan_(&plan), outputs_(outputs), order_(validate_plan(plan)) { initialize_stages(); }
DAGScheduler::DAGScheduler(std::shared_ptr<const ExecutionPlanSnapshot> plan, StageOutputTracker &outputs, AsyncLogFile history)
    : plan_snapshot_(std::move(plan)),
      plan_(plan_snapshot_ ? &plan_snapshot_->plan() : throw std::invalid_argument("missing DAG snapshot")),
      outputs_(outputs), history_(std::move(history)), order_(plan_snapshot_->topological_order()) { initialize_stages(); }
void DAGScheduler::initialize_stages() {
    for (const auto &definition : plan_->stages) {
        auto &stage = stages_[definition.id];
        for (const auto &task : definition.tasks) {
            stage.tasks.insert(task.id);
            for (const auto &input : task.inputs)
                if (input.producer) stage.parents.insert(input.producer->stage_id);
        }
    }
}
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(std::string("DAG stage: ") + message);
}
}
std::map<uint32_t, std::set<uint32_t>> DAGScheduler::replacement_tasks(
    const ExecutionPlan &plan, const std::vector<uint32_t> &stages) const {
    std::map<uint32_t, std::set<uint32_t>> replacements;
    for (auto id : stages) {
        const auto &stage = stages_.at(id);
        require(stage.round == 0 && stage.state == State::Waiting && !stage.task_set,
            "adaptive stage already attempted");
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
void DAGScheduler::replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages,
    const std::function<void()> &install_outputs) {
    require(bool(install_outputs), "missing adaptive output installation");
    auto replacements = replacement_tasks(plan, stages);

    install_outputs();
    // All stage IDs and domains were checked above. The callback cannot dispatch
    // work or change DAG facts; commit the prepared sets without rebuilding them.
    for (auto &entry : replacements) stages_.at(entry.first).tasks.swap(entry.second);
}
void DAGScheduler::replace_unstarted_tasks(std::shared_ptr<const ExecutionPlanSnapshot> plan,
    const std::vector<uint32_t> &stages, const std::function<void()> &install_outputs) {
    require(bool(plan), "missing adaptive plan snapshot");
    replace_unstarted_tasks(plan->plan(), stages, install_outputs);
    // All fallible preparation/output installation completed. Retain this exact
    // version before exposing its borrowed definitions to subsequent dispatch.
    plan_snapshot_ = std::move(plan);
    plan_ = &plan_snapshot_->plan();
}
void DAGScheduler::set_state(uint32_t id, State state, const std::string &detail, const TaskSetEvent *event) {
    auto &stage=stages_.at(id);
    if(stage.state==state)return;
    const bool round_ended = stage.state == State::Running;
    stage.state=state;
    capture_log([&] {
        const char *name="waiting";
        switch(state) {
            case State::Waiting: break;
            case State::Running: name="running";break;
            case State::Completed: name="completed";break;
            case State::Failed: name="failed";break;
            case State::Cancelled: name="cancelled";break;
        }
        auto context=outputs_.context();context.stage_id=id;
        if(stage.round)context.stage_round=stage.round;
        LogRecord record("master","dag_scheduler",state==State::Failed?"ERROR":"INFO","stage_state");
        record.context(context).field("state",name).field("message",detail);
        if (round_ended) {
            const auto elapsed = std::chrono::steady_clock::now() - stage.round_started;
            record.field("round_ended",uint64_t(1)).field("round_tasks",uint64_t(stage.round_tasks))
                .field("duration_ns",uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count()));
            if (event) {
                uint64_t rows = 0, bytes = 0;
                bool overflow = false;
                for (const auto &manifest : event->results) for (const auto &file : manifest.outputs) {
                    if (file.rows > UINT64_MAX - rows || file.bytes > UINT64_MAX - bytes) overflow = true;
                    else {rows += file.rows; bytes += file.bytes;}
                }
                record.field("round_selected_tasks",uint64_t(event->results.size()))
                    .field("failed_attempts",event->failed_attempts).field("retried_attempts",event->retried_attempts);
                if (!overflow) record.field("round_output_rows",rows).field("round_output_bytes",bytes);
            }
        }
        const auto message = log_message(std::move(record));
        emit_log(std::clog,message);
        history_.append(message);
    });
}
StageExecutionIdentity DAGScheduler::begin(uint32_t id, const std::vector<uint32_t> &tasks) {
    auto &stage = stages_.at(id);
    require(stage.state == State::Waiting && !stage.task_set, "stage is not waiting for submission");
    require(parents_ready(stage), "parent output not ready");
    std::set<uint32_t> unique;
    for (auto task : tasks) require(stage.tasks.count(task) && unique.insert(task).second, "invalid task subset");
    require(stage.round < std::numeric_limits<uint64_t>::max(), "round exhausted");
    ++stage.round;
    stage.round_tasks = tasks.size();
    stage.round_started = std::chrono::steady_clock::now();
    set_state(id,State::Running);
    return {id, stage.round};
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
    if (stage.state == State::Completed) {
        set_state(id,State::Waiting,"selected output unavailable"); stage.task_set.reset();
    }
}
bool DAGScheduler::output_lost(const TaskIdentity &identity, TaskSchedulerQuery &scheduler,
    const Callbacks &callbacks, const std::string &detail) {
    auto lock = scheduler.lock_state();
    if (!outputs_.invalidate(identity)) return false;
    if (callbacks.invalidated) callbacks.invalidated(identity, detail);
    scheduler.invalidate(identity, detail);
    invalidate_stage(identity.stage_id);
    const auto definition = std::find_if(plan_->stages.begin(), plan_->stages.end(),
        [&](const auto &value) { return value.id == identity.stage_id; });
    // A single output can also fan out into independently materialized branches
    // (e.g. numbered Full Join build rows and their matched identities). Retrying
    // that producer must not mix a new evaluation with old descendant results.
    const auto consumers = std::count_if(stages_.begin(), stages_.end(), [&](const auto &entry) {
        return entry.second.parents.count(identity.stage_id) != 0;
    });
    const bool versioned_scan = callbacks.versioned_scan_dependency && callbacks.versioned_scan_dependency(identity.stage_id);
    if (versioned_scan || consumers > 1 || (definition != plan_->stages.end() &&
            std::any_of(definition->tasks.begin(), definition->tasks.end(),
                [](const auto &task) { return task.output_ports.size() > 1; }))) {
        // A shared producer may change on retry. A versioned scan also uses
        // its chosen build generation to select file inputs. Retire affected
        // descendants before any partial output can be combined with a retry.
        // Fence every dependent round before revoking its selected/pending data.
        std::set<uint32_t> affected{identity.stage_id}, descendants;
        for (auto id : order_) {
            if (id == identity.stage_id) continue;
            const auto &parents = stages_.at(id).parents;
            if (std::any_of(parents.begin(), parents.end(), [&](auto parent) { return affected.count(parent); })) {
                affected.insert(id); descendants.insert(id);
            }
        }
        scheduler.retire_stages(descendants);
        for (auto id : descendants) {
            auto &stage = stages_.at(id);
            stage.task_set.reset();
            set_state(id, State::Waiting, versioned_scan ?
                "scan broadcast generation invalidated" : "shared producer generation invalidated");
            for (const auto &selected : outputs_.stage_identities(id)) {
                if (!outputs_.invalidate(selected)) continue;
                scheduler.invalidate(selected, detail);
                if (callbacks.invalidated) callbacks.invalidated(selected, detail);
            }
        }
    }
    return true;
}
std::set<uint32_t> DAGScheduler::required_stages() const {
    std::set<uint32_t> required;
    const auto visit = [&](const auto &self, uint32_t id) -> void {
        const auto &stage = stages_.at(id);
        if (stage.state == State::Completed || !required.insert(id).second) return;
        // Submitted consumers own fixed inputs. An upstream loss does not prove
        // those consumers still need it: they may already have fetched it. Wait
        // for their FetchFailed before repairing that dependency. This also
        // prevents an asynchronous loss notification overtaking consumer success.
        if (stage.state == State::Running) return;
        for (auto parent : stage.parents) self(self, parent);
    };
    visit(visit, plan_->result_stage);
    return required;
}
bool DAGScheduler::finished() const {
    return stages_.at(plan_->result_stage).state == State::Completed;
}
void DAGScheduler::submit_ready(TaskSchedulerQuery &scheduler, const Callbacks &callbacks) {
    auto lock = scheduler.lock_state();
    if (!callbacks.make_task && !callbacks.make_task_factory)
        throw std::invalid_argument("incomplete DAG callbacks");
    if (finished()) return;
    const auto required = required_stages();
    bool optionally_delayed = false;
    next_preparation_ = OptionalPreparation::Time::max();
    for (auto id : order_) {
        if (!required.count(id)) continue;
        auto &stage = stages_.at(id);
        if (stage.state != State::Waiting || !parents_ready(stage)) continue;
        if (callbacks.optional_preparation && !stage.optional_preparation.finished()) {
            const auto requested = callbacks.optional_preparation(id);
            if (!stage.optional_preparation.ready(OptionalPreparation::Clock::now(), requested)) {
                optionally_delayed = true;
                next_preparation_ = std::min(next_preparation_, *stage.optional_preparation.deadline());
                continue;
            }
        }
        if (callbacks.prepare) { StartupTrace timing("master", "stage.prepare", id, outputs_.query().c_str()); callbacks.prepare(id); }
        const auto missing = outputs_.missing(id);
        const auto definition = std::find_if(plan_->stages.begin(), plan_->stages.end(),
            [&](const auto &value) { return value.id == id; });
        require(definition != plan_->stages.end(), "stage definition missing");
        const std::set<uint32_t> missing_ids(missing.begin(), missing.end());
        auto materialize = [&] {
            StartupTrace timing("master", "stage.task_factory", id, outputs_.query().c_str());
            return callbacks.make_task_factory ? callbacks.make_task_factory(*definition)
                : std::function<RemoteTask(const TaskIdentity &)>{};
        }();
        require(bool(materialize) || bool(callbacks.make_task), "empty Task factory");
        std::vector<RemoteTask> tasks;
        for (const auto &task : definition->tasks)
            if (missing_ids.count(task.id)) {
                if (materialize) {
                    RemoteTask request;
                    request.spec.identity = {outputs_.query(), id, task.id, 0};
                    tasks.push_back(std::move(request));
                } else tasks.push_back(callbacks.make_task(*definition, task));
            }
        require(stage.round != std::numeric_limits<uint64_t>::max(), "stage round overflow");
        if (callbacks.before_begin) callbacks.before_begin(*definition, stage.round + 1, missing);
        const auto execution = begin(id, missing);
        try {
            StartupTrace timing("master", "stage.submit_tasks", id, outputs_.query().c_str());
            stage.task_set = scheduler.submit_tasks(execution, std::move(tasks), std::move(materialize));
        } catch (const Cancelled &) {
            set_state(id,State::Cancelled,"submission cancelled");
            throw;
        } catch (const std::exception &error) {
            set_state(id,State::Failed,error.what());
            throw;
        } catch (...) {
            set_state(id,State::Failed,"unknown submission failure");
            throw;
        }
    }
    if (!optionally_delayed && std::none_of(stages_.begin(), stages_.end(), [](const auto &entry) { return entry.second.state == State::Running; }))
        throw std::logic_error("DAG has waiting stages but no runnable work");
}
void DAGScheduler::handle_events(TaskSchedulerQuery &scheduler, const Callbacks &callbacks,
    const std::vector<TaskSetEvent> &events, const std::vector<SchedulingWorker> &losses) {
    auto lock = scheduler.lock_state();
    for (const auto &worker : losses) {
        if (!callbacks.worker_lost) throw std::logic_error("Worker loss requires output invalidation callback");
        for (auto id : callbacks.worker_lost(worker)) invalidate_stage(id);
    }
    for (const auto &event : events) {

        auto &stage = stages_.at(event.execution.stage_id);
        if (!stage.task_set || stage.state != State::Running || *stage.task_set != event.task_set ||
            stage.round != event.execution.round) continue; // old Stage Attempt
        stage.task_set.reset();
        if (event.kind == TaskSetEventKind::Completed) {
            {

                StartupTrace timing("master", "stage.collect_outputs", event.execution.stage_id, outputs_.query().c_str());
                outputs_.collect(event.execution.stage_id, event.results);
            }
            if (outputs_.missing(event.execution.stage_id).empty()) {
                {

                    StartupTrace timing("master", "stage.commit_outputs", event.execution.stage_id, outputs_.query().c_str());
                    outputs_.commit(event.execution.stage_id,event.execution.round);
                    stage.failed_rounds.clear();
                }
                {

                    // A complete selected downstream remains valid after an upstream loss.
                    set_state(event.execution.stage_id,State::Completed,{},&event);
                }
                if (callbacks.committed) callbacks.committed(event.execution.stage_id, event.execution.round);
                if (callbacks.completed) { StartupTrace timing("master", "stage.completed_callback", event.execution.stage_id, outputs_.query().c_str()); callbacks.completed(event.execution.stage_id); }
            } else {
                set_state(event.execution.stage_id,State::Waiting,"selected partitions lost during execution",&event);
            }
        } else {
            outputs_.collect(event.execution.stage_id, event.results);
            if (event.kind == TaskSetEventKind::FetchFailed) {
                stage.failed_rounds.insert(event.execution.round);
                if (stage.failed_rounds.size() >= scheduler.failure_limit()) {
                    set_state(event.execution.stage_id,State::Failed,event.detail,&event);
                    throw std::runtime_error("stage fetch failure limit reached: " + event.detail);
                }
                set_state(event.execution.stage_id,State::Waiting,event.detail,&event);
                if (!event.failed_task || !event.failed_input) throw std::logic_error("FetchFailed without input identity");
                const auto producer = outputs_.input_lost(*event.failed_task, *event.failed_input, event.failure ? event.failure->shuffle : std::nullopt);
                if (producer) {
                    if (!stage.parents.count(producer->stage)) throw std::logic_error("FetchFailed producer is not a Stage parent");
                    if (producer->identity)
                        output_lost(*producer->identity, scheduler, callbacks,
                            "shuffle input unavailable; producer invalidated by DAGScheduler");
                    else invalidate_stage(producer->stage);
                }
            } else {
                if (event.reason.kind == TaskFailureKind::Cancelled) {
                    set_state(event.execution.stage_id,State::Cancelled,event.detail,&event);
                    throw Cancelled();
                }
                set_state(event.execution.stage_id,State::Failed,event.detail,&event);
                throw std::runtime_error(event.detail);
            }
        }
    }
}
void DAGScheduler::abort(bool cancelled) {
    for (auto &entry : stages_) {
        auto &stage = entry.second;
        if (stage.state == State::Waiting || stage.state == State::Running) {
            set_state(entry.first,cancelled ? State::Cancelled : State::Failed,"query aborted");
            stage.task_set.reset();
        }
    }
}
void DAGScheduler::run(TaskSchedulerQuery &scheduler, const Callbacks &callbacks) {
    try {
        while (!finished()) {
            submit_ready(scheduler, callbacks);
            const auto events = [&] {
                StartupTrace timing("master", "stage.scheduler_poll", UINT64_MAX, outputs_.query().c_str());
                return scheduler.wait_events(next_preparation_);
            }();
            handle_events(scheduler, callbacks, events, scheduler.take_worker_losses());
            scheduler.acknowledge_events();
        }
    } catch (const Cancelled &) {
        abort(true);
        throw;
    } catch (...) {
        abort(false);
        throw;
    }
}
} // namespace cspark
