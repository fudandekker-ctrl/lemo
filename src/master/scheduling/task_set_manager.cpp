#include "cspark/master/task_scheduler.hpp"
#include "cspark/transport/client.hpp"
#include "cspark/common/cancellation.hpp"
#include <stdexcept>
#include <algorithm>

namespace cspark {
namespace {
void check(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error("network coordinator: " + message);
}
void release_completed(const SchedulingHooks &hooks, const SchedulingWorker &worker, const TaskIdentity &task,
    uint64_t sequence) {
    if (hooks.completed) hooks.completed(worker, task, sequence);
    else if (hooks.release) hooks.release(worker, task);
}
void validate_memory_selection(const RemoteTask &request, const ResultManifest &result,
    const std::string &publication, const std::vector<std::string> &hashes) {
    check(result.identity == request.spec.identity && result.operation == request.spec.operation, "selection identity/operation mismatch");
    validate_result_layout(request.spec, result);
    const auto digest = [](const std::string &s) { return s.size() == 64 && s.find_first_not_of("0123456789abcdef") == s.npos; };
    check(request.publication ? digest(publication) : publication.empty(), "selection publication digest mismatch");
    check(hashes.size() == result.outputs.size(), "missing output hashes");
    for (size_t i = 0; i < result.outputs.size(); ++i) {
        const auto &file = result.outputs[i];
        check(file.path == std::filesystem::path("/objects") / (remote_task_key(result.identity) +
            output_suffix(request.spec.operation, file.port, file.partition)), "unexpected selected artifact");
        check(digest(hashes[i]), "invalid output hash");
    }
    if (!publication.empty()) check(hashes.size() == 1 && hashes[0] == publication, "publication hash differs from output hash");
}
}
TaskSetManager::TaskSetManager(StageExecutionIdentity execution, std::vector<RemoteTask> work)
    : requests_(std::move(work)), tasks_(requests_.size()), execution_(execution) {
    std::vector<TaskIdentity> identities;
    for (const auto &request : requests_) identities.push_back(request.spec.identity);
    validate_task_set(identities);
    for (size_t i = 0; i < requests_.size(); ++i) {
        pending_.insert(i);
    }
}
bool TaskSetManager::finished() const {
    return selected_count_ == tasks_.size();
}
bool TaskSetManager::in_flight() const {
    return !active_.empty();
}
void TaskSetManager::WorkInbox::post(size_t index, uint32_t attempt) {
    std::lock_guard<std::mutex> lock(mutex); events.emplace_back(index, attempt);
}
std::vector<std::pair<size_t, uint32_t>> TaskSetManager::WorkInbox::take(size_t limit) {
    std::lock_guard<std::mutex> lock(mutex);
    std::vector<std::pair<size_t, uint32_t>> batch;
    while (!events.empty() && batch.size() < limit) { batch.push_back(events.front()); events.pop_front(); }
    return batch;
}
bool TaskSetManager::WorkInbox::pending() {
    std::lock_guard<std::mutex> lock(mutex); return !events.empty();
}
void TaskSetManager::enable_events(const NetworkOptions &options) {
    event_driven_ = true;
    for (auto i : pending_) arm(i, tasks_[i].waiting_since + std::chrono::milliseconds(options.admission_timeout_ms));
}
void TaskSetManager::arm(size_t index, Clock::time_point when) {
    auto &task = tasks_.at(index);
    if (task.wake_at) deadlines_.erase({*task.wake_at, index});
    task.wake_at = when;
    deadlines_[{when, index}] = requests_[index].spec.identity.attempt_id;
}
void TaskSetManager::queue_task(size_t index) {
    auto &task = tasks_.at(index);
    if (task.wake_at) { deadlines_.erase({*task.wake_at, index}); task.wake_at.reset(); }
    if (!task.work_queued) { task.work_queued = true; runnable_.push_back(index); }
}
std::function<void()> TaskSetManager::completion(size_t index, TaskSchedulerQuery &scheduler) {
    const auto attempt = requests_.at(index).spec.identity.attempt_id;
    return [inbox = inbox_, index, attempt, wake = scheduler.wake_scheduler_] {
        inbox->post(index, attempt);
        if (wake) wake();
    };
}
void TaskSetManager::refresh_task(size_t index) {
    auto &task = tasks_[index];
    const bool selected = task.selected.has_value(), active = task.active && !selected;
    if (task.counted_selected != selected) {
        if (selected) ++selected_count_; else --selected_count_;
        task.counted_selected = selected;
    }
    if (task.counted_active && (!active || task.counted_node != task.node)) {
        if (--active_by_node_.at(task.counted_node) == 0) active_by_node_.erase(task.counted_node);
        active_.erase(index); task.counted_active = false;
    }
    if (active && !task.counted_active) {
        ++active_by_node_[task.node]; active_.insert(index);
        task.counted_node = task.node; task.counted_active = true;
    }
    if (!task.active && !selected && !zombie_) pending_.insert(index);
    else pending_.erase(index);
}
void TaskSetManager::release_preparation(Task &task, TaskSchedulerQuery &scheduler) {
    if (!task.preparation_counted) return;
    check(scheduler.preparations_ > 0, "preparation accounting underflow");
    --scheduler.preparations_; task.preparation_counted = false;
    if (task.serial_preparation) scheduler.preparation_busy_ = false;
    if (scheduler.wake_scheduler_) scheduler.wake_scheduler_();
}
void TaskSetManager::release_result_read(Task &task, TaskSchedulerQuery &scheduler) {
    if (!task.result_read_counted) return;
    check(scheduler.result_reads_ > 0, "result read accounting underflow");
    --scheduler.result_reads_; task.result_read_counted = false;
    if (scheduler.wake_scheduler_) scheduler.wake_scheduler_();
}
void TaskSetManager::release_submission(Task &task, TaskSchedulerQuery &scheduler) {
    if (!task.submission_counted) return;
    check(scheduler.submissions_ > 0, "submission accounting underflow");
    --scheduler.submissions_; task.submission_counted = false;
    if (scheduler.wake_scheduler_) scheduler.wake_scheduler_();
}
void TaskSetManager::release_dispatch(Task &task, TaskSchedulerQuery &scheduler) {
    if (!task.dispatch_counted) return;
    check(scheduler.dispatch_pending_ > 0, "dispatch accounting underflow");
    --scheduler.dispatch_pending_; task.dispatch_counted = false;
    if (scheduler.wake_scheduler_) scheduler.wake_scheduler_();
}
void TaskSetManager::reschedule(size_t index, TaskSchedulerQuery &scheduler) {
    if (!event_driven_) return;
    auto &task = tasks_[index];
    if (task.work_queued) return;
    const auto now = Clock::now(), retry = now + std::chrono::milliseconds(5);
    if (task.wake_at) { deadlines_.erase({*task.wake_at, index}); task.wake_at.reset(); }
    if (task.selected || (zombie_ && !task.active)) return;
    if (!task.active) {
        const auto deadline = task.waiting_since + std::chrono::milliseconds(scheduler.options_.admission_timeout_ms);
        arm(index, deadline > now ? deadline : retry); return;
    }
    // Future readiness is delivered after its immutable reply is installed.
    // A callback may already be in the mailbox before the future is assigned.
    if (task.preparing.valid() || task.submitting.valid() || task.reading.valid() || task.reading_result.valid() || task.validating.valid() || task.retiring.valid()) {
        if (reply_ready(task.preparing) || reply_ready(task.submitting) || reply_ready(task.reading) ||
            reply_ready(task.reading_result) || reply_ready(task.validating) || reply_ready(task.retiring)) queue_task(index);
        return;
    }
    if (zombie_) {
        if (!task.cancel_sent || !scheduler.uses_task_status_updates(task.node)) arm(index, retry);
        else arm(index, task.deadline > now ? task.deadline + std::chrono::nanoseconds(1) : retry);
        return;
    }
    if (!task.submitted) {
        auto when = task.next_submit > now ? task.next_submit : retry;
        if (task.deadline > now) when = std::min(when, task.deadline);
        arm(index, when); return;
    }
    if (task.candidate) { arm(index, retry); return; } // Busy validation/selection fence or pool admission.
    if (scheduler.uses_task_status_updates(task.node)) {
        const auto *notice = scheduler.task_status_notice(task.node, requests_[index].spec.identity);
        if (notice && terminal_task_status(notice->state)) arm(index, retry);
        else arm(index, task.deadline > now ? task.deadline + std::chrono::nanoseconds(1) : retry);
    } else {
        auto when = task.next_status > now ? task.next_status : retry;
        if (task.deadline > now) when = std::min(when, task.deadline + std::chrono::nanoseconds(1));
        arm(index, when);
    }
}
std::vector<size_t> TaskSetManager::take_work(TaskSchedulerQuery &scheduler, SchedulingOfferBatch &offers, size_t &budget) {
    std::vector<size_t> work;
    if (scheduler.admitting_) {
        // Admission is bounded by actual preparation/dispatch permits. Never
        // reserve every pending task merely to enforce FIFO priority.
        size_t permits = scheduler.transport_pool_ ? std::min(
            TaskSchedulerQuery::preparation_limit_ - scheduler.preparations_,
            TaskSchedulerQuery::dispatch_pipeline_limit_ - scheduler.dispatch_pending_) : pending_.size();
        if (scheduler.preparation_busy_ || offers.empty()) return work;
        permits = std::min(permits, budget);
        for (auto i : pending_) { if (!permits) break; --permits; work.push_back(i); }
        budget -= work.size();
        return work;
    }
    if (!event_driven_) {
        for (size_t i = 0; i < tasks_.size(); ++i)
            if (tasks_[i].active || !tasks_[i].selected) work.push_back(i);
        return work;
    }
    const auto limit = std::min<size_t>(64, budget);
    for (const auto &event : inbox_->take(limit)) {
        const auto &task = tasks_[event.first];
        if (task.active && !task.selected && requests_[event.first].spec.identity.attempt_id == event.second)
            queue_task(event.first);
    }
    const auto now = Clock::now();
    size_t expired = 0;
    while (!deadlines_.empty() && deadlines_.begin()->first.first <= now && expired++ < limit) {
        const auto event = *deadlines_.begin(); deadlines_.erase(deadlines_.begin());
        const auto i = event.first.second;
        tasks_[i].wake_at.reset();
        if (requests_[i].spec.identity.attempt_id == event.second) queue_task(i);
    }
    while (!runnable_.empty() && work.size() < limit) {
        const auto i = runnable_.front(); runnable_.pop_front(); tasks_[i].work_queued = false;
        work.push_back(i);
    }
    budget -= work.size();
    return work;
}
void TaskSetManager::finish_work(const std::vector<size_t> &work, TaskSchedulerQuery &scheduler) {
    bool capacity_changed = false;
    for (auto i : work) {
        const auto &task = tasks_[i];
        capacity_changed |= task.counted_active && !(task.active && !task.selected);
        refresh_task(i); reschedule(i, scheduler);
    }
    if (capacity_changed && scheduler.wake_scheduler_) scheduler.wake_scheduler_();
}
bool TaskSetManager::has_work() {
    return !runnable_.empty() || inbox_->pending() || (!deadlines_.empty() && deadlines_.begin()->first.first <= Clock::now());
}
std::vector<ResultManifest> TaskSetManager::results() const {
    std::vector<ResultManifest> result;
    for (const auto &task : tasks_) if (task.selected) result.push_back(*task.selected);
    return result;
}
void TaskSetManager::fail(TaskFailureKind kind, const std::string &detail, size_t task, std::optional<uint32_t> input, bool terminal) {
    if (zombie_) return;
    zombie_ = true;
    failure_ = TaskSetEvent{0, execution_, kind == TaskFailureKind::FetchFailed && !terminal ? TaskSetEventKind::FetchFailed : TaskSetEventKind::Failed,
        {}, {kind}, detail, requests_.at(task), input};
}
void TaskSetManager::retire(TaskSchedulerQuery &scheduler, std::vector<uint32_t> &occupied, SchedulingOfferBatch &offers, size_t &budget) {
    scheduler.withdraw(*this);
    auto &nodes = scheduler.backend_->workers();
    if (event_driven_ && !retirement_started_) {
        retirement_started_ = true;
        for (auto i : runnable_) tasks_[i].work_queued = false;
        runnable_.clear(); deadlines_.clear(); pending_.clear();
        for (auto i : active_) { tasks_[i].wake_at.reset(); queue_task(i); }
    }
    const auto work = take_work(scheduler, offers, budget);
    for (auto i : work) {
        ++scheduler.work_stats_.task_steps;
        auto &task = tasks_[i];
        if (!task.active || task.selected) continue;
        const auto &request = requests_[i];
        try {
            if (scheduler.transport_pool_) {
                // An old-round operation must finish before cancellation/status
                // reconciliation. Never reinterpret its reply as new-round work.
                if (task.preparing.valid()) {
                    if (!reply_ready(task.preparing)) continue;
                    try { requests_[i] = task.preparing.get().request; } catch (...) {}
                    release_preparation(task, scheduler);
                }
                if (task.submitting.valid()) {
                    if (!reply_ready(task.submitting)) continue;
                    try { task.submitting.get(); } catch (...) {}
                    release_submission(task, scheduler);
                }
                if (task.reading.valid()) {
                    if (!reply_ready(task.reading)) continue;
                    try { task.reading.get(); } catch (...) {}
                }
                if (task.reading_result.valid()) {
                    if (!reply_ready(task.reading_result)) continue;
                    release_result_read(task, scheduler);
                    try { task.reading_result.get(); } catch (...) {}
                }
                if (task.validating.valid()) {
                    if (!reply_ready(task.validating)) continue;
                    try { task.validating.get(); } catch (...) {}
                    scheduler.validation_busy_ = false;
                }
                // Retain the future until the transport closure exits, even
                // past the task deadline. Erasing a retired manager while a
                // custom Backend call still owns its lifetime is unsafe.
                if (task.retiring.valid() && !reply_ready(task.retiring)) continue;
                release_preparation(task, scheduler);
                release_dispatch(task, scheduler);
                task.output_hashes.reset();
                if (std::chrono::steady_clock::now() > task.deadline ||
                    (scheduler.scheduling_.valid && !scheduler.scheduling_.valid(nodes[task.node].descriptor())))
                    throw NetworkError("retired Attempt termination unknown");
                RemoteStatus status;
                if(scheduler.uses_task_status_updates(task.node)) {
                    if(task.retiring.valid()) {task.retiring.get();task.cancel_sent=true;}
                    if(!task.cancel_sent) {
                        if (scheduler.backend_->asynchronous()) {
                            task.retiring = scheduler.backend_->retire_async(task.node, request.spec.identity, false, completion(i, scheduler));
                            continue;
                        }
                        auto cancel=scheduler.backend_->send_cancel(task.node,request.spec.identity);
                        auto work=scheduler.transport_pool_->submit([cancel]{cancel();return RemoteStatus{"queued",0,{},{},{}};}, completion(i, scheduler));
                        if(work)task.retiring=std::move(*work);
                        continue;
                    }
                    const auto *notice=scheduler.task_status_notice(task.node,request.spec.identity);
                    if(!notice || !terminal_task_status(notice->state))continue;
                    status.state=notice->state;
                    status.observation_sequence=notice->sequence;
                } else {
                if (!task.retiring.valid()) {
                    if (scheduler.backend_->asynchronous()) {
                        task.retiring = scheduler.backend_->retire_async(task.node, request.spec.identity, true, completion(i, scheduler));
                        continue;
                    }
                    auto cancel = scheduler.backend_->send_cancel(task.node, request.spec.identity);
                    auto status = scheduler.backend_->fetch_status(task.node, request.spec.identity);
                    auto work = scheduler.transport_pool_->submit([cancel, status] { cancel(); return status(); }, completion(i, scheduler));
                    if (work) task.retiring = std::move(*work);
                    continue;
                }
                if (!reply_ready(task.retiring)) continue;
                status = task.retiring.get();
                }
                if (status.state == "queued" || status.state == "running") continue;
                check(status.state == "succeeded" || status.state == "failed" || status.state == "fetch_failed" ||
                    status.state == "cancelled" || status.state == "lost", "invalid retired Attempt status");
                release_completed(scheduler.scheduling_, nodes[task.node].descriptor(), request.spec.identity, status.observation_sequence);
                task.active = false; --occupied[task.node];
                offers.update(task.node, nodes[task.node].alive && nodes[task.node].schedulable, occupied[task.node]);
                scheduler.pushed_status_.erase(remote_task_key(request.spec.identity));
                scheduler.record(task.history_index, "cancelled", "Stage Attempt retired; late result ignored");
                continue;
            }
            if (!task.cancel_sent) {
                scheduler.backend_->cancel(task.node, request.spec.identity);
                task.cancel_sent = true;
            }
            if (std::chrono::steady_clock::now() > task.deadline ||
                (scheduler.scheduling_.valid && !scheduler.scheduling_.valid(nodes[task.node].descriptor())))
                throw NetworkError("retired Attempt termination unknown");
            const auto status = scheduler.backend_->status(task.node, request.spec.identity);
            if (status.state == "queued" || status.state == "running") continue;
            check(status.state == "succeeded" || status.state == "failed" || status.state == "fetch_failed" ||
                status.state == "cancelled" || status.state == "lost", "invalid retired Attempt status");
            // Even succeeded old-round results are not validated or selected.
            release_completed(scheduler.scheduling_, nodes[task.node].descriptor(), request.spec.identity, status.observation_sequence);
            task.active = false; --occupied[task.node];
            offers.update(task.node, nodes[task.node].alive && nodes[task.node].schedulable, occupied[task.node]);
            scheduler.record(task.history_index, "cancelled", "Stage Attempt retired; late result ignored");
        } catch (const WorkerBusy &) {
            // Local/remote admission rejection does not prove Attempt loss.
            // Keep its reservation and retry retirement on the next turn.
        } catch (const NetworkError &) {
            // Unknown termination retains the global reservation. A direct
            // backend quarantines this node, so its capacity is not reused.
            nodes[task.node].alive = false;
            task.active = false; --occupied[task.node];
            offers.update(task.node, false, occupied[task.node]);
            scheduler.record(task.history_index, "abandoned", "retired Attempt termination unknown; reservation retained");
        }
    }
    finish_work(work, scheduler);
}
void TaskSetManager::advance(TaskSchedulerQuery &scheduler, std::vector<uint32_t> &occupied, SchedulingOfferBatch &offers, size_t &budget) {
    if (zombie_) { retire(scheduler, occupied, offers, budget); return; }
    check(scheduler.latest_round_.at(execution_.stage_id) == execution_.round, "stale TaskSet cannot select output");
    auto &manager = *this;
    auto &backend_ = scheduler.backend_;
    auto &nodes_ = backend_->workers();
    auto &scheduling_ = scheduler.scheduling_;
    auto &options_ = scheduler.options_;
    auto &callbacks_ = scheduler.callbacks_;
    auto &next_attempt_ = scheduler.next_attempt_;
    auto &history_ = scheduler.history_;
    const auto control = scheduler.control_timings();
    auto record = [&](size_t index, const std::string &state, const std::string &detail = std::string{}) {
        scheduler.record(index, state, detail);
    };
    auto &requests = manager.requests_;
    auto &running = manager.tasks_;
    auto lose = [&](size_t i, const std::string &detail) {
        auto &state = running[i];
        release_preparation(state, scheduler);
        // All pending replies are ready before lose() is reachable. Discard
        // them by Attempt identity, including a validity race after refresh;
        // never let a retry inherit an old submit/status/validation reply.
        if (state.submitting.valid()) { try { state.submitting.get(); } catch (...) {} }
        release_submission(state, scheduler); release_dispatch(state, scheduler);
        if (state.reading.valid()) { try { state.reading.get(); } catch (...) {} }
        if (state.reading_result.valid()) {
            release_result_read(state, scheduler);
            try { state.reading_result.get(); } catch (...) {}
        }
        if (state.validating.valid()) {
            try { state.validating.get(); } catch (...) {}
            scheduler.validation_busy_ = false;
        }
        state.candidate.reset(); state.candidate_sequence = 0; state.prepared_result.reset(); state.output_hashes.reset();
        nodes_[state.node].alive = false;
        // Unknown completion retains the global reservation until query close
        // or membership expiry. Do not make capacity available speculatively.
        if (scheduling_.discover) {
            if (scheduler.transport_pool_) {
                if (backend_->asynchronous()) {
                    scheduler.background_rpc_.push_back(backend_->retire_async(state.node, requests[i].spec.identity, false, {}));
                } else {
                    auto cancel = backend_->send_cancel(state.node, requests[i].spec.identity);
                    auto work = scheduler.transport_pool_->submit([cancel] { try { cancel(); } catch (...) {} });
                    if (work) scheduler.background_.push_back(std::move(*work));
                }
            } else { try { backend_->cancel(state.node, requests[i].spec.identity); } catch (const std::exception &) {} }
        }
        state.waiting_since=std::chrono::steady_clock::now();
        --occupied[state.node];
        offers.update(state.node, false, occupied[state.node]);
        state.active = false; state.submitted = false;
        scheduler.pushed_status_.erase(remote_task_key(requests[i].spec.identity));
        scheduler.attempt_locations_.erase(remote_task_key(requests[i].spec.identity));
        record(state.history_index, "lost", detail);
        const TaskFailureReason reason{TaskFailureKind::ExecutorLost};
        if (reason.counts_towards_task_failures()) ++state.failures;
        if (!reason.retry_task() || state.tries >= options_.max_attempts ||
            next_attempt_.at({execution_.stage_id, requests[i].spec.identity.task_id}) >= options_.max_attempts)
            fail(TaskFailureKind::ExecutorLost, "attempt limit reached for task " + std::to_string(i), i);
    };
    const auto diagnostics = [&](const RemoteAttempt &attempt, const SchedulingWorker &worker, bool profile) {
        if (scheduler.result_pool_) {
            auto timing = callbacks_.timing; auto collect = profile ? callbacks_.profile : decltype(callbacks_.profile){};
            if (!timing && !collect) return;
            auto work = scheduler.result_pool_->submit([timing, collect, attempt, worker] {
                if (timing) timing(attempt, worker);
                if (collect) collect(attempt.identity, worker);
            });
            if (work) scheduler.background_.push_back(std::move(*work));
        } else {
            if (callbacks_.timing) callbacks_.timing(attempt, worker);
            if (profile && callbacks_.profile) callbacks_.profile(attempt.identity, worker);
        }
    };
    const auto work = take_work(scheduler, offers, budget);
    for (auto i : work) {
        ++scheduler.work_stats_.task_steps;
        callbacks_.check_cancelled();
        auto &state = running[i];
        if (zombie_) break;
        if (state.selected) continue;
        // Pending operations retain their exact Attempt and reservation. No
        // control-thread wait and no retry can reuse their mutable request.
        if (state.preparing.valid()) {
            if (!reply_ready(state.preparing)) continue;
            release_preparation(state, scheduler);
            try { auto prepared = state.preparing.get(); requests[i] = std::move(prepared.request); state.request_snapshot = std::make_shared<const RemoteTask>(requests[i]); }
            catch (const NetworkError &error) {
                lose(i,error.what());
                continue;
            }
            state.prepared = true;
        }
        if (state.submitting.valid() && !reply_ready(state.submitting)) continue;
        if (state.reading.valid() && !reply_ready(state.reading)) continue;
        if (state.reading_result.valid() && !reply_ready(state.reading_result)) continue;
        if (state.validating.valid() && !reply_ready(state.validating)) continue;
        if (state.active && nodes_[state.node].outputs_lost) {
            if (state.submitting.valid()) { try { state.submitting.get(); } catch (...) {} }
            release_submission(state, scheduler);
            if (state.reading.valid()) { try { state.reading.get(); } catch (...) {} }
            if (state.validating.valid()) { try { state.validating.get(); } catch (...) {} scheduler.validation_busy_ = false; }
            state.candidate.reset(); state.candidate_sequence = 0; state.prepared_result.reset();
            lose(i, "Worker membership/session confirmed lost");
            continue;
        }
        auto &request = requests[i];
        if (!state.active) {
            if (!scheduler.admitting_) {
                if (scheduling_.discover) check(std::chrono::steady_clock::now() - state.waiting_since <
                    std::chrono::milliseconds(options_.admission_timeout_ms), "cluster capacity wait deadline exceeded");
                continue;
            }
            if (scheduler.transport_pool_ && (scheduler.preparation_busy_ ||
                scheduler.preparations_ >= TaskSchedulerQuery::preparation_limit_ ||
                scheduler.dispatch_pending_ >= TaskSchedulerQuery::dispatch_pipeline_limit_)) continue;
            check(state.tries < options_.max_attempts, "attempt limit reached");
            auto &attempt = next_attempt_[{request.spec.identity.stage_id, request.spec.identity.task_id}];
            if (attempt >= options_.max_attempts) {
                fail(TaskFailureKind::ExecutorLost, "attempt limit reached during lineage recovery", i); break;
            }
            request.spec.identity.attempt_id = attempt;
            const bool serial_preparation = !callbacks_.concurrent_preparation || !callbacks_.concurrent_preparation(request);
            if (scheduler.transport_pool_ && serial_preparation && scheduler.preparations_) continue;
            auto admission_timer = control->measure(ControlTimings::TaskAdmission);
            const auto placement = reserve_worker(offers, i + state.tries,
                request.spec.identity, scheduling_, [&](const SchedulingWorker &worker) {
                    return task_protocol_compatible(request.spec, worker.task_protocol);
                });
            admission_timer.stop();
            const auto selected = placement.value_or(nodes_.size());
            if (!scheduling_.discover) {
                check(std::any_of(nodes_.begin(), nodes_.end(), [](const auto &node) { return node.alive; }), "no live workers remain");
                check(std::any_of(nodes_.begin(), nodes_.end(), [&](const auto &node) {
                    return node.alive && node.schedulable && task_protocol_compatible(request.spec,node.task_protocol);
                }), "no compatible live workers support Task protocol");
            }
            if (selected == nodes_.size()) {
                if (scheduling_.discover) check(std::chrono::steady_clock::now()-state.waiting_since <
                    std::chrono::milliseconds(options_.admission_timeout_ms),"cluster capacity wait deadline exceeded");
                break; // A rejected offer does not probe every pending partition.
            }
            state.node = selected; state.prepared = false; state.cancel_sent=false;state.request_snapshot.reset(); state.next_status = {}; ++attempt;
            request.registration = nodes_[selected].registration;
            if (!scheduler.transport_pool_) {
                auto prepare_timer = control->measure(ControlTimings::TaskPrepare);
                { auto timer = control->measure(ControlTimings::TaskWorkerCheck);
                    if (callbacks_.validate_worker) callbacks_.validate_worker(request,nodes_[selected].descriptor()); }
                { auto timer = control->measure(ControlTimings::TaskPrepareCallback);
                    if (callbacks_.prepare_attempt) callbacks_.prepare_attempt(request); }
            }
            ++state.tries;
            state.history_index = history_.size();
            history_.push_back({request.spec.identity, nodes_[selected].endpoint, "pending", {}, execution_.round});
            const auto key = remote_task_key(request.spec.identity);
            scheduler.history_index_[key] = state.history_index;
            scheduler.attempt_locations_[key] = {this, i};
            record(state.history_index, "pending");
            if (!scheduler.transport_pool_) {
                auto prepare_timer = control->measure(ControlTimings::TaskPrepare);
                auto timer = control->measure(ControlTimings::TaskRequestSave);
                request = decode_remote_task(encode_remote_task(request));
                state.request_snapshot = std::make_shared<const RemoteTask>(request);
            }
            if (scheduling_.dispatched) scheduling_.dispatched(request.spec.identity, nodes_[selected].descriptor(),
                std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - state.waiting_since).count());
            state.active = true; ++occupied[selected];
            offers.update(selected, nodes_[selected].alive && nodes_[selected].schedulable, occupied[selected]);
            state.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(options_.admission_timeout_ms);
            if (scheduler.transport_pool_) {
                // Admission is authoritative before slow preparation. If the
                // bounded queue is full, keep the reservation and retry enqueue.
                state.serial_preparation = serial_preparation;
                state.preparation_counted = true; ++scheduler.preparations_;
                state.dispatch_counted = true; ++scheduler.dispatch_pending_;
                if (serial_preparation) scheduler.preparation_busy_ = true;
            }
        }
        if (scheduler.transport_pool_ && !state.prepared) {
            const auto worker = nodes_[state.node].descriptor();
            auto prepare = callbacks_.prepare_attempt;
            auto validate = callbacks_.validate_worker;
            auto work = scheduler.transport_pool_->submit([request, worker, prepare, validate, control]() mutable {
                auto prepare_timer = control->measure(ControlTimings::TaskPrepare);
                { auto timer = control->measure(ControlTimings::TaskWorkerCheck);
                    if (validate) validate(request,worker); }
                { auto timer = control->measure(ControlTimings::TaskPrepareCallback);
                    if (prepare) prepare(request); }
                { auto timer = control->measure(ControlTimings::TaskRequestSave);
                    request = decode_remote_task(encode_remote_task(request)); }
                return PreparedAttempt{std::move(request)};
            }, completion(i, scheduler));
            if (work) state.preparing = std::move(*work);
            continue;
        }
        if (!state.submitted) {
            if (scheduling_.valid && !scheduling_.valid(nodes_[state.node].descriptor())) {
                lose(i, "cluster membership expired before admission"); continue;
            }
            if (std::chrono::steady_clock::now() < state.next_submit) continue;
            check(std::chrono::steady_clock::now() < state.deadline, "worker capacity wait deadline exceeded");
            const auto selected = state.node;
            // A lost submit reply is ambiguous. Resend the SAME attempt once;
            // worker deduplication makes this safe, before moving to a new attempt.
            bool submitted = false, busy = false;
            if (scheduler.transport_pool_) {
                if (!state.submitting.valid()) {
                    if (scheduler.submissions_ >= TaskSchedulerQuery::submission_limit_) continue;
                    if (backend_->asynchronous() && callbacks_.acquire_dispatch) {
                        const auto begin = control->now();
                        auto completed = completion(i, scheduler);
                        state.submitting = backend_->submit_async(selected, request, callbacks_.acquire_dispatch,
                            [control, begin, completed] {
                                control->observe(ControlTimings::TaskSubmit, control->now() - begin); completed();
                            });
                        state.submission_counted = true; ++scheduler.submissions_;
                        continue;
                    }
                    auto send = backend_->send(selected, request);
                    auto fence = callbacks_.submit_fenced;
                    auto work = scheduler.transport_pool_->submit([send, fence, control] {
                        auto submit_timer = control->measure(ControlTimings::TaskSubmit);
                        for (int attempt = 0; attempt < 2; ++attempt) {
                            try { fence(send); return 0; }
                            catch (const WorkerBusy &) { return 1; }
                            catch (const NetworkError &) {}
                        }
                        return 2;
                    }, completion(i, scheduler));
                    if (work) {
                        state.submitting = std::move(*work);
                        state.submission_counted = true; ++scheduler.submissions_;
                    }
                    continue;
                }
                release_submission(state, scheduler);
                const auto outcome = state.submitting.get();
                submitted = outcome == 0; busy = outcome == 1;
            }
            for (int send = 0; !scheduler.transport_pool_ && send < 2; ++send) {
                try {
                    auto submit_timer = control->measure(ControlTimings::TaskSubmit);
                    // Serialize submit with cancel acceptance: no new RPC can
                    // start after request_cancel returns true.
                    callbacks_.submit_fenced([&] {
                        backend_->submit(selected, request);
                    });
                    submitted = true; break;
                } catch (const WorkerBusy &) { busy = true; break; }
                catch (const NetworkError &) {}
            }
            if (busy) {
                if (history_[state.history_index].state != "waiting_capacity") record(state.history_index, "waiting_capacity");
                state.next_submit = std::chrono::steady_clock::now() + std::chrono::milliseconds(50);
                continue;
            }
            if (!submitted) { lose(i, "submit unreachable/timeout"); continue; }
            state.submitted = true;
            release_dispatch(state, scheduler);
            state.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(options_.task_timeout_ms);
            record(state.history_index, "running");
            // A push-capable Worker will notify the terminal transition. Only
            // legacy peers need a running-task status probe after submission.
            if (!scheduler.transport_pool_) continue;

        }
        try {
            if (!state.candidate && std::chrono::steady_clock::now() > state.deadline) {
                lose(i, "task deadline exceeded"); continue;
            }
            if (scheduling_.valid && !scheduling_.valid(nodes_[state.node].descriptor()))
                throw NetworkError("cluster membership expired or replaced");
            const auto request_status = [&] {
                const auto now = std::chrono::steady_clock::now();
                if (now < state.next_status) return;
                if (backend_->asynchronous()) {
                    const auto begin = control->now();
                    auto completed = completion(i, scheduler);
                    state.reading = backend_->status_async(state.node, request.spec.identity,
                        [control, begin, completed] {
                            control->observe(ControlTimings::ResultStatus, control->now() - begin); completed();
                        });
                    state.next_status = now + std::chrono::milliseconds(5);
                    return;
                }
                auto fetch = backend_->fetch_status(state.node, request.spec.identity);
                auto work = scheduler.transport_pool_->submit([fetch, control] {
                    auto status_timer = control->measure(ControlTimings::ResultStatus);
                    return fetch();
                }, completion(i, scheduler));
                if (work) { state.reading = std::move(*work); state.next_status = now + std::chrono::milliseconds(5); }
            };
            RemoteStatus status;
            const bool pushed=scheduler.uses_task_status_updates(state.node);
            if (state.candidate) status = {"succeeded", 0, {}, state.candidate, {}, state.candidate_sequence};
            else if (scheduler.transport_pool_) {
                if (!state.reading.valid()) {
                    if(pushed) {
                        const auto *notice=scheduler.task_status_notice(state.node,request.spec.identity);
                        if(!notice || !terminal_task_status(notice->state))continue;
                    }
                    request_status();
                    continue;
                }
                status = state.reading.get();
                if(pushed) {
                    const auto *notice=scheduler.task_status_notice(state.node,request.spec.identity);
                    check(notice && status.state==notice->state,"terminal status notice/result mismatch");
                }
            } else {
                auto status_timer = control->measure(ControlTimings::ResultStatus);
                status = backend_->status(state.node, request.spec.identity);
            }
            if (status.state == "succeeded") {
                try {
                    check(status.result.has_value(), "successful status missing manifest");
                    state.candidate = *status.result;
                    state.candidate_sequence = status.observation_sequence;
                    if (callbacks_.read_result && !state.output_hashes) {
                        if (scheduler.result_pool_) {
                            if (!state.reading_result.valid()) {
                                if (scheduler.result_reads_ >= TaskSchedulerQuery::result_read_limit_) continue;
                                auto read = callbacks_.read_result;
                                const auto worker = nodes_[state.node].descriptor();
                                const auto result = *status.result;
                                auto work = scheduler.result_pool_->submit([read, request, worker, result, control] {
                                    auto timer = control->measure(ControlTimings::ResultValidate);
                                    return read(request, worker, result);
                                }, completion(i, scheduler));
                                if (work) {
                                    state.reading_result = std::move(*work);
                                    state.result_read_counted = true; ++scheduler.result_reads_;
                                }
                                continue;
                            }
                            release_result_read(state, scheduler);
                            state.output_hashes = state.reading_result.get();
                        } else state.output_hashes = callbacks_.read_result(request, nodes_[state.node].descriptor(), *status.result);
                    }
                    const auto make_prepare = [&] {
                        auto prepare = callbacks_.prepare_result;
                        if (callbacks_.confirm_result) {
                            const auto confirm = callbacks_.confirm_result;
                            prepare = [confirm, hashes = *state.output_hashes](const auto &task, const auto &worker, const auto &result) {
                                return confirm(task, worker, result, hashes);
                            };
                        }
                        return prepare;
                    };
                    if (scheduler.result_pool_ && !state.prepared_result) {
                        if (!state.validating.valid()) {
                            if (scheduler.validation_busy_) continue;
                            auto prepare = make_prepare();
                            const auto worker = nodes_[state.node].descriptor();
                            const auto result = *status.result;
                            auto work = scheduler.result_pool_->submit([prepare, request, worker, result, control] {
                                auto validation_timer = control->measure(ControlTimings::ResultValidate);
                                return std::make_shared<PreparedTaskResult>(prepare(request, worker, result));
                            }, completion(i, scheduler));
                            if (work) { state.validating = std::move(*work); scheduler.validation_busy_ = true; }
                            continue;
                        }
                        scheduler.validation_busy_ = false;
                        state.prepared_result = state.validating.get();
                    } else if (!scheduler.result_pool_ && !state.prepared_result) {
                        auto validation_timer = control->measure(ControlTimings::ResultValidate);
                        state.prepared_result = std::make_shared<PreparedTaskResult>(
                            make_prepare()(request, nodes_[state.node].descriptor(), *status.result));
                    }
                    auto selection_timer = control->measure(ControlTimings::ResultSelect);
                    const auto &prepared = *state.prepared_result;
                    check(bool(prepared.selected), "missing result selection callback");
                    const auto publish = [&] {
                        { auto timer = control->measure(ControlTimings::ResultCheckpoint);
                            check(bool(state.request_snapshot), "missing owned request snapshot");
                            validate_memory_selection(*state.request_snapshot, *status.result,
                                prepared.publication_sha256, prepared.output_sha256); }
                        { auto timer = control->measure(ControlTimings::ResultPublish); prepared.selected(); }
                        state.selected = *status.result;
                    };
                    const auto select = [&] {
                        if (scheduling_.accept) {
                            if (!scheduling_.accept(nodes_[state.node].descriptor(),publish))
                                throw NetworkError("late result belongs to an expired registration");
                        } else publish();
                    };
                    // Never wait for another task's slow submit while owning
                    // the master control thread or the Registry publication lock.
                    if (callbacks_.select_fenced) {
                        if (!callbacks_.select_fenced(select)) continue;
                    } else callbacks_.submit_fenced(select);
                    release_completed(scheduling_, nodes_[state.node].descriptor(),request.spec.identity, status.observation_sequence);
                    state.candidate.reset(); state.candidate_sequence = 0; state.prepared_result.reset(); state.output_hashes.reset();
                } catch (const Cancelled &) { throw; }
                catch (const NetworkError &) { throw; }
                catch (const std::exception &error) {
                    release_completed(scheduling_, nodes_[state.node].descriptor(), request.spec.identity, status.observation_sequence);
                    --occupied[state.node]; state.active = false;
                    offers.update(state.node, nodes_[state.node].alive && nodes_[state.node].schedulable, occupied[state.node]);
                    record(state.history_index, "invalid_result", error.what());
                    fail(TaskFailureKind::InvalidResult, error.what(), i); break;
                }
                --occupied[state.node];
                offers.update(state.node, nodes_[state.node].alive && nodes_[state.node].schedulable, occupied[state.node]);
                scheduler.attempt_locations_.erase(remote_task_key(request.spec.identity));
                record(state.history_index, "selected");
                diagnostics(history_[state.history_index], nodes_[state.node].descriptor(), true);
            } else if (status.state == "fetch_failed") {
                check(status.failed_input && *status.failed_input < request.files.size(), "invalid failed input index");
                diagnostics(history_[state.history_index], nodes_[state.node].descriptor(), false);
                scheduler.attempt_locations_.erase(remote_task_key(request.spec.identity));
                record(state.history_index, "fetch_failed", status.detail);
                release_completed(scheduling_, nodes_[state.node].descriptor(), request.spec.identity, status.observation_sequence);
                --occupied[state.node]; state.active = false; state.submitted = false;
                offers.update(state.node, nodes_[state.node].alive && nodes_[state.node].schedulable, occupied[state.node]);
                if (next_attempt_.at({request.spec.identity.stage_id, request.spec.identity.task_id}) >= options_.max_attempts)
                    fail(TaskFailureKind::FetchFailed, "attempt limit reached after fetch failure", i, status.failed_input, true);
                else fail(TaskFailureKind::FetchFailed, status.detail, i, status.failed_input);
            } else if (status.state == "failed") {
                diagnostics(history_[state.history_index], nodes_[state.node].descriptor(), false);
                scheduler.attempt_locations_.erase(remote_task_key(request.spec.identity));
                record(state.history_index, "failed", status.detail);
                release_completed(scheduling_, nodes_[state.node].descriptor(), request.spec.identity, status.observation_sequence);
                --occupied[state.node]; state.active = false; state.submitted = false;
                offers.update(state.node, nodes_[state.node].alive && nodes_[state.node].schedulable, occupied[state.node]);
                const TaskFailureReason reason{TaskFailureKind::TaskError};
                if (reason.counts_towards_task_failures()) ++state.failures;
                if (!reason.retry_task() || state.failures >= options_.max_attempts ||
                    next_attempt_.at({request.spec.identity.stage_id, request.spec.identity.task_id}) >= options_.max_attempts)
                    fail(reason.kind, "remote task error: " + status.detail, i);
                else state.waiting_since = std::chrono::steady_clock::now();
            } else if (status.state == "cancelled") {
                scheduler.attempt_locations_.erase(remote_task_key(request.spec.identity));
                record(state.history_index, "cancelled", status.detail);
                release_completed(scheduling_, nodes_[state.node].descriptor(), request.spec.identity, status.observation_sequence);
                --occupied[state.node]; state.active = false; state.submitted = false;
                offers.update(state.node, nodes_[state.node].alive && nodes_[state.node].schedulable, occupied[state.node]);
                fail(TaskFailureKind::Cancelled, "remote task cancelled", i);
            } else if (status.state == "queued" || status.state == "running") {
                // Consume and renew in one control turn. The per-Attempt 5ms
                // launch bound prevents notification-driven busy polling.
                if (scheduler.transport_pool_ && !pushed) request_status();
            } else if (status.state == "lost") {
                lose(i, status.detail);
            } else check(status.state == "queued" || status.state == "running", "unknown remote task state");
            if(!state.active || state.selected)scheduler.pushed_status_.erase(remote_task_key(request.spec.identity));
        } catch (const WorkerBusy &) {
            state.next_status = std::chrono::steady_clock::now() + std::chrono::milliseconds(50);
        } catch (const NetworkError &error) { callbacks_.check_cancelled(); lose(i, error.what()); }
    }

    finish_work(work, scheduler);
    check(std::chrono::steady_clock::now() - manager.started_ <
        std::chrono::milliseconds((static_cast<int64_t>(options_.task_timeout_ms) + options_.admission_timeout_ms + options_.rpc_timeout_ms * 8) *
            options_.max_attempts * (requests.size() + 1)), "stage deadline exceeded");
}
} // namespace cspark
