#include "lemo/common/startup_trace.hpp"
#include "lemo/master/dag_scheduler.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/query/query_error.hpp"
#include <algorithm>
#include <limits>
#include <stdexcept>

namespace lemo {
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
    require(!aborted_, "query already aborted");
    require(bool(install_outputs), "missing adaptive output installation");
    auto replacements = replacement_tasks(plan, stages);

    try { install_outputs(); }
    catch (const Cancelled &) { abort(true); throw; }
    catch (...) { abort(false); throw; }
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
void DAGScheduler::replace_unstarted_graph(const ValidatedAdaptivePlan &proof,
    const std::vector<uint32_t> &revised, const std::function<void()> &install_outputs) {
    require(!aborted_, "query already aborted");
    require(proof.graph_replacement() && proof.base() == plan_snapshot_ && bool(install_outputs),
        "graph replacement requires its exact current version and installation owner");
    require(graph_generation_ != std::numeric_limits<uint64_t>::max(), "graph generation exhausted");
    const auto next = proof.snapshot();
    require(next && next->query() == plan_snapshot_->query(), "graph replacement changed query");
    const std::set<uint32_t> changed(revised.begin(),revised.end());
    const std::set<uint32_t> retired(proof.retired_stages().begin(),proof.retired_stages().end());
    require(changed.size() == revised.size() && retired.size() == proof.retired_stages().size(),
        "graph replacement duplicated a Stage");
    const auto unstarted = [&](uint32_t id) {
        const auto &stage = stages_.at(id);
        require(stage.state == State::Waiting && stage.round == 0 && !stage.task_set,
            "graph replacement changes an attempted Stage");
    };
    unstarted(plan_->result_stage); // Result submission seals graph replanning.
    std::map<uint32_t,const PlanStage *> before, after;
    for (const auto &stage : plan_->stages) before.emplace(stage.id,&stage);
    for (const auto &stage : next->plan().stages) after.emplace(stage.id,&stage);
    for (auto id : retired) {
        require(before.count(id) && !after.count(id) && !changed.count(id), "invalid retired Stage domain");
        unstarted(id);
    }
    for (const auto &entry : before) {
        const auto found = after.find(entry.first);
        if (found == after.end()) require(retired.count(entry.first), "graph omitted an undeclared Stage");
        else if (!changed.count(entry.first)) require(plan_comparison_detail::Comparison::same(*entry.second,*found->second),
            "graph changed a retained Stage contract");
    }
    std::map<uint32_t,Stage> replacements;
    for (const auto &entry : after) {
        const bool existing = before.count(entry.first);
        if (!existing) require(changed.count(entry.first) && !retired_stage_ids_.count(entry.first),
            "graph reused a retired or undeclared Stage ID");
        if (!changed.count(entry.first)) continue;
        if (existing) unstarted(entry.first);
        Stage stage;
        if (existing) stage.optional_preparation = stages_.at(entry.first).optional_preparation;
        for (const auto &task : entry.second->tasks) {
            require(stage.tasks.insert(task.id).second, "graph duplicated a Task");
            for (const auto &input : task.inputs) if (input.producer) stage.parents.insert(input.producer->stage_id);
        }
        replacements.emplace(entry.first,std::move(stage));
    }
    require(replacements.size() == changed.size(), "graph revised Stage is absent");
    auto retired_ids = retired_stage_ids_;
    retired_ids.insert(retired.begin(),retired.end());
    auto order = next->topological_order();
    // All allocations and state checks precede output/Job installation. As in
    // task-only activation, an installation exception terminates the query.
    try { install_outputs(); }
    catch (const Cancelled &) { abort(true); throw; }
    catch (...) { abort(false); throw; }
    for (auto id : retired) stages_.erase(id);
    for (auto it = replacements.begin(); it != replacements.end();) {
        const auto found = stages_.find(it->first);
        if (found == stages_.end()) { ++it; continue; }
        found->second.parents.swap(it->second.parents);
        found->second.tasks.swap(it->second.tasks);
        it = replacements.erase(it);
    }
    stages_.merge(replacements);
    retired_stage_ids_.swap(retired_ids);
    order_.swap(order);
    plan_snapshot_ = next;
    plan_ = &plan_snapshot_->plan();
    ++graph_generation_;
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
    // The only caller supplies a subsequence of the tracker's validated,
    // unique Task IDs. The DAG still owns membership in its installed domain.
    for (auto task : tasks) require(stage.tasks.count(task), "invalid task subset");
    require(stage.round < std::numeric_limits<uint64_t>::max(), "round exhausted");
    ++stage.round;
    ++stage.attempts;
    stage.fetch_failed_task_set.reset();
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
    if (aborted_) return false;
    auto access = scheduler.access_dag();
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
    if (exchange_roots_.empty()) visit(visit, plan_->result_stage);
    else for (auto root : exchange_roots_) visit(visit, root);
    return required;
}
bool DAGScheduler::finished() const {
    if (!exchange_roots_.empty()) return std::all_of(exchange_roots_.begin(), exchange_roots_.end(),
        [&](auto id) { return stages_.at(id).state == State::Completed; });
    return stages_.at(plan_->result_stage).state == State::Completed;
}
std::optional<uint32_t> DAGScheduler::apply_fetch_failure(const TaskSetEvent &event,
    TaskSchedulerQuery &scheduler, const Callbacks &callbacks) {
    if (!event.failed_task || !event.failed_input) throw std::logic_error("FetchFailed without input identity");
    const auto &identity=event.failed_task->spec.identity;
    require(identity.query_id==outputs_.query() && identity.stage_id==event.execution.stage_id,
        "FetchFailed belongs to another query/stage");
    const auto producer=outputs_.input_lost(*event.failed_task,*event.failed_input,
        event.failure ? event.failure->shuffle : std::nullopt);
    if (!producer) return {};
    if (!stages_.at(event.execution.stage_id).parents.count(producer->stage))
        throw std::logic_error("FetchFailed producer is not a Stage parent");
    if (producer->identity) {
        if (!output_lost(*producer->identity,scheduler,callbacks,
            "shuffle input unavailable; producer invalidated by DAGScheduler")) return {};
    } else invalidate_stage(producer->stage);
    return producer->stage;
}
void DAGScheduler::defer_fetch_recovery(uint32_t consumer, std::optional<uint32_t> producer) {
    if (!resubmit_at_) resubmit_at_=OptionalPreparation::Clock::now()+std::chrono::milliseconds(200);
    std::set<uint32_t> affected{consumer};
    if (producer) affected.insert(*producer);
    for (auto id:order_) {
        const auto &parents=stages_.at(id).parents;
        if (std::any_of(parents.begin(),parents.end(),[&](auto parent){return affected.count(parent);}))
            affected.insert(id);
    }
    resubmit_stages_.insert(affected.begin(),affected.end());
}
void DAGScheduler::submit_ready(TaskSchedulerQuery &scheduler, const Callbacks &callbacks) {
    require(!plan_snapshot_ || plan_snapshot_->preparation_roots().empty() || !exchange_roots_.empty(),
        "Exchange graph cannot run as a Result action");
    require(!aborted_, "query already aborted");
    auto access = scheduler.access_dag();
    if (!callbacks.make_task && !callbacks.make_task_factory)
        throw std::invalid_argument("incomplete DAG callbacks");
    if (finished()) return;
    if (resubmit_at_ && OptionalPreparation::Clock::now()>=*resubmit_at_) {
        resubmit_at_.reset();resubmit_stages_.clear();
    }
    bool optionally_delayed = false;
    next_preparation_ = OptionalPreparation::Time::max();
    bool restart;
    do {
        restart = false;
        optionally_delayed = false;
        next_preparation_ = OptionalPreparation::Time::max();
        const auto required = required_stages();
        // Like Spark submitStage, reject an exhausted consumer before repairing
        // its missing parents. Topological traversal must not spend work first.
        for (auto id : required) {
            const auto &stage=stages_.at(id);
            if (stage.state==State::Waiting && stage.attempts>=scheduler.max_stage_attempts()) {
                set_state(id,State::Failed,"stage total attempt limit reached");
                throw std::runtime_error("stage total attempt limit reached: stage " + std::to_string(id) +
                    ", limit " + std::to_string(scheduler.max_stage_attempts()));
            }
        }
        const auto order = order_; // A prepare callback may install a new suffix.
        for (auto id : order) {
            if (!required.count(id)) continue;
            auto &stage = stages_.at(id);
            if (stage.state != State::Waiting || !parents_ready(stage)) continue;
            if (resubmit_at_ && resubmit_stages_.count(id)) {
                optionally_delayed=true;
                next_preparation_=std::min(next_preparation_,*resubmit_at_);
                continue;
            }
            if (callbacks.optional_preparation && !stage.optional_preparation.finished()) {
                const auto requested = callbacks.optional_preparation(id);
                if (!stage.optional_preparation.ready(OptionalPreparation::Clock::now(), requested)) {
                    optionally_delayed = true;
                    next_preparation_ = std::min(next_preparation_, *stage.optional_preparation.deadline());
                    continue;
                }
            }
            const auto generation = graph_generation_;
            if (callbacks.prepare) {
                StartupTrace timing("master", "stage.prepare", id, outputs_.query().c_str());
                // Keep DAG ownership until the query and all queued send gates
                // are stopped. The outer query catch runs after this guard drops.
                const auto stop = [&](bool cancelled) noexcept {
                    try { scheduler.abandon(cancelled); }
                    catch (...) {
                        capture_log([&] {
                            LogRecord record("master", "dag_scheduler", "WARN", "query_stop_cleanup_unconfirmed");
                            record.context(outputs_.context()).field("message", "preparation failed; query fenced, cleanup incomplete");
                            emit_log(std::clog, log_message(std::move(record)));
                        });
                    }
                };
                try { callbacks.prepare(id); }
                catch (const Cancelled &) { stop(true); throw; }
                catch (...) { stop(false); throw; }
            }
            // No Stage reference, old dependency fact or traversal iterator may
            // cross graph activation. Recompute readiness on the installed version.
            if (generation != graph_generation_) { restart = true; break; }
            stage.round=std::max(stage.round,scheduler.last_stage_round(id));
            const auto definition = std::find_if(plan_->stages.begin(), plan_->stages.end(),
                [&](const auto &value) { return value.id == id; });
            require(definition != plan_->stages.end(), "stage definition missing");
            const auto missing = outputs_.missing_tasks(id, &*definition);
            auto materialize = [&] {
                StartupTrace timing("master", "stage.task_factory", id, outputs_.query().c_str());
                return callbacks.make_task_factory ? callbacks.make_task_factory(*definition)
                    : std::function<RemoteTask(const TaskIdentity &)>{};
            }();
            require(bool(materialize) || bool(callbacks.make_task), "empty Task factory");
            std::vector<RemoteTask> tasks;
            tasks.reserve(missing.ids.size());
            const auto defer = [&](uint32_t task) {
                tasks.emplace_back().spec.identity = {outputs_.query(), id, task, 0};
            };
            if (missing.same_order && materialize) {
                for (auto task : missing.ids) defer(task);
            } else if (missing.same_order) {
                auto next = missing.ids.begin();
                for (const auto &task : definition->tasks) {
                    if (next == missing.ids.end()) break;
                    if (task.id != *next) continue;
                    tasks.push_back(callbacks.make_task(*definition, task));
                    ++next;
                }
            } else {
                // Independently supplied plans can enumerate the same IDs in
                // different orders. Requests follow the DAG, observers the tracker.
                const std::set<uint32_t> ids(missing.ids.begin(), missing.ids.end());
                for (const auto &task : definition->tasks) if (ids.count(task.id)) {
                    if (materialize) defer(task.id);
                    else tasks.push_back(callbacks.make_task(*definition, task));
                }
            }
            require(stage.round != std::numeric_limits<uint64_t>::max(), "stage round overflow");
            if (callbacks.before_begin) callbacks.before_begin(*definition, stage.round + 1, missing.ids);
            const auto execution = begin(id, missing.ids);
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
    } while (restart);
    if (!optionally_delayed && std::none_of(stages_.begin(), stages_.end(), [](const auto &entry) { return entry.second.state == State::Running; }))
        throw std::logic_error("DAG has waiting stages but no runnable work");
}
void DAGScheduler::handle_events(TaskSchedulerQuery &scheduler, const Callbacks &callbacks,
    const std::vector<TaskSetEvent> &events, const std::vector<SchedulingWorker> &losses) {
    if (aborted_) return;
    auto access = scheduler.access_dag();
    const auto check_cache_loss = [&](const TaskSetEvent &event) {
        if (!event.failed_task || !event.failed_input || (event.failure && event.failure->shuffle)) return;
        require(event.failed_task->spec.identity.stage_id == event.execution.stage_id,
            "FetchFailed belongs to another stage");
        if (const auto cache = outputs_.cached_input(*event.failed_task, *event.failed_input)) {
            set_state(event.execution.stage_id, State::Failed, event.detail, &event);
            throw CachePartitionUnavailable(cache->generation, cache->partition, true);
        }
    };
    for (const auto &worker : losses) {
        if (!callbacks.worker_lost) throw std::logic_error("Worker loss requires output invalidation callback");
        for (auto id : callbacks.worker_lost(worker)) invalidate_stage(id);
    }
    for (const auto &event : events) {

        const auto found=stages_.find(event.execution.stage_id);
        if (found==stages_.end()) continue; // retired AQE suffix
        auto &stage=found->second;
        if (event.kind==TaskSetEventKind::FetchFailureNotice) {
            if (stage.round!=event.execution.round || stage.fetch_failed_task_set!=event.task_set) continue;
            check_cache_loss(event);
            const auto producer=apply_fetch_failure(event,scheduler,callbacks);
            if (producer) defer_fetch_recovery(event.execution.stage_id,producer);
            continue;
        }
        if (!stage.task_set || stage.state != State::Running || *stage.task_set != event.task_set ||
            stage.round != event.execution.round) continue; // old Stage Attempt
        stage.task_set.reset();
        if (event.kind == TaskSetEventKind::Completed) {
            {

                StartupTrace timing("master", "stage.collect_outputs", event.execution.stage_id, outputs_.query().c_str());
                outputs_.collect(event.execution.stage_id, event.results);
            }
            bool committed;
            {
                StartupTrace timing("master", "stage.commit_outputs", event.execution.stage_id, outputs_.query().c_str());
                committed = outputs_.try_commit(event.execution.stage_id, event.execution.round);
            }
            if (committed) {
                stage.failed_rounds.clear();
                // A complete selected downstream remains valid after an upstream loss.
                set_state(event.execution.stage_id,State::Completed,{},&event);
                if (callbacks.committed) callbacks.committed(event.execution.stage_id, event.execution.round);
                if (callbacks.completed) { StartupTrace timing("master", "stage.completed_callback", event.execution.stage_id, outputs_.query().c_str()); callbacks.completed(event.execution.stage_id); }
            } else {
                set_state(event.execution.stage_id,State::Waiting,"selected partitions lost during execution",&event);
            }
        } else {
            outputs_.collect(event.execution.stage_id, event.results);
            if (event.kind == TaskSetEventKind::FetchFailed) {
                check_cache_loss(event);
                stage.failed_rounds.insert(event.execution.round);
                if (stage.failed_rounds.size() >= scheduler.max_consecutive_stage_attempts()) {
                    set_state(event.execution.stage_id,State::Failed,event.detail,&event);
                    throw std::runtime_error("stage fetch failure limit reached: " + event.detail);
                }
                set_state(event.execution.stage_id,State::Waiting,event.detail,&event);
                stage.fetch_failed_task_set=event.task_set;
                const auto producer=apply_fetch_failure(event,scheduler,callbacks);
                defer_fetch_recovery(event.execution.stage_id,producer);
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
    aborted_ = true;
    resubmit_at_.reset();resubmit_stages_.clear();
    for (auto &entry : stages_) {
        auto &stage = entry.second;
        stage.fetch_failed_task_set.reset();
        if (stage.state == State::Waiting || stage.state == State::Running) {
            set_state(entry.first,cancelled ? State::Cancelled : State::Failed,"query aborted");
            stage.task_set.reset();
        }
    }
}
void DAGScheduler::run(TaskSchedulerQuery &scheduler, const Callbacks &callbacks) {
    require(!aborted_, "query already aborted");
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
void DAGScheduler::run_exchanges(TaskSchedulerQuery &scheduler, const Callbacks &callbacks,
        const std::set<uint32_t> &producers) {
    if (plan_snapshot_ && !plan_snapshot_->preparation_roots().empty()) {
        const auto &roots = plan_snapshot_->preparation_roots();
        require(producers == std::set<uint32_t>(roots.begin(), roots.end()),
            "Exchange preparation changed the admitted root set");
    }
    require(!producers.empty() && exchange_roots_.empty(), "Exchange preparation requires fresh nonempty roots");
    for (auto id : producers) {
        const auto stage = std::find_if(plan_->stages.begin(), plan_->stages.end(),
            [&](const auto &value) { return value.id == id; });
        require(stage != plan_->stages.end() &&
            !stage->table_output && !stage->exchanges.empty(), "Exchange preparation root is not an actual producer");
    }
    exchange_roots_ = producers;
    // Keep the restricted roots through shutdown. Resetting them would allow
    // an accidental later pump to submit the unprepared Result suffix.
    run(scheduler, callbacks);
}
} // namespace lemo
