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
    for (size_t i = 0; i < tasks_.size(); ++i) pending_.push_back(i);
}
bool TaskSetManager::finished() const {
    return selected_count_ == tasks_.size();
}
bool TaskSetManager::in_flight() const {
    return !active_.empty();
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
void TaskSetManager::retire(TaskSchedulerQuery &scheduler, std::vector<uint32_t> &occupied) {
    scheduler.withdraw(*this);
    auto &nodes = scheduler.backend_->workers();
    for (size_t i = 0; i < tasks_.size(); ++i) {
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
                    scheduler.preparation_busy_ = false;
                }
                if (task.submitting.valid()) {
                    if (!reply_ready(task.submitting)) continue;
                    try { task.submitting.get(); } catch (...) {}
                }
                if (task.reading.valid()) {
                    if (!reply_ready(task.reading)) continue;
                    try { task.reading.get(); } catch (...) {}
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
                if (std::chrono::steady_clock::now() > task.deadline ||
                    (scheduler.scheduling_.valid && !scheduler.scheduling_.valid(nodes[task.node].descriptor())))
                    throw NetworkError("retired Attempt termination unknown");
                RemoteStatus status;
                if(scheduler.uses_task_status_updates(task.node)) {
                    if(task.retiring.valid()) {task.retiring.get();task.cancel_sent=true;}
                    if(!task.cancel_sent) {
                        auto cancel=scheduler.backend_->send_cancel(task.node,request.spec.identity);
                        auto work=scheduler.transport_pool_->submit([cancel]{cancel();return RemoteStatus{"queued",0,{},{},{}};});
                        if(work)task.retiring=std::move(*work);
                        continue;
                    }
                    const auto *notice=scheduler.task_status_notice(task.node,request.spec.identity);
                    if(!notice || !terminal_task_status(notice->state))continue;
                    status.state=notice->state;
                } else {
                if (!task.retiring.valid()) {
                    auto cancel = scheduler.backend_->send_cancel(task.node, request.spec.identity);
                    auto status = scheduler.backend_->fetch_status(task.node, request.spec.identity);
                    auto work = scheduler.transport_pool_->submit([cancel, status] { cancel(); return status(); });
                    if (work) task.retiring = std::move(*work);
                    continue;
                }
                if (!reply_ready(task.retiring)) continue;
                status = task.retiring.get();
                }
                if (status.state == "queued" || status.state == "running") continue;
                check(status.state == "succeeded" || status.state == "failed" || status.state == "fetch_failed" ||
                    status.state == "cancelled" || status.state == "lost", "invalid retired Attempt status");
                if (scheduler.scheduling_.release)
                    scheduler.scheduling_.release(nodes[task.node].descriptor(), request.spec.identity);
                task.active = false; active_.erase(i); --occupied[task.node];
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
            if (scheduler.scheduling_.release)
                scheduler.scheduling_.release(nodes[task.node].descriptor(), request.spec.identity);
            task.active = false; active_.erase(i); --occupied[task.node];
            scheduler.record(task.history_index, "cancelled", "Stage Attempt retired; late result ignored");
        } catch (const NetworkError &) {
            // Unknown termination retains the global reservation. A direct
            // backend quarantines this node, so its capacity is not reused.
            nodes[task.node].alive = false;
            task.active = false; active_.erase(i); --occupied[task.node];
            scheduler.record(task.history_index, "abandoned", "retired Attempt termination unknown; reservation retained");
        }
    }
}
void TaskSetManager::add_pending(size_t index) {
    active_.erase(index);
    pending_.push_back(index);
}
void TaskSetManager::resource_offers(TaskSchedulerQuery &scheduler,
    std::vector<SchedulingCandidate> &candidates, std::vector<uint32_t> &occupied) {
    if (zombie_) return;
    auto &nodes_ = scheduler.backend_->workers();
    if (!pending_.empty() && !scheduler.scheduling_.discover)
        check(std::any_of(nodes_.begin(), nodes_.end(), [](const auto &node) { return node.alive; }), "no live workers remain");
    auto &scheduling_ = scheduler.scheduling_;
    auto &options_ = scheduler.options_;
    auto &callbacks_ = scheduler.callbacks_;
    auto &next_attempt_ = scheduler.next_attempt_;
    auto &history_ = scheduler.history_;
    const auto control = scheduler.control_timings();
    const auto record = [&](size_t index, const std::string &state) { scheduler.record(index, state); };
    size_t offer = 0;
    while (!pending_.empty()) {
        callbacks_.check_cancelled();
        const auto i = pending_.front();
        auto &state = tasks_[i];
        auto &request = requests_[i];
        if (scheduling_.discover) check(std::chrono::steady_clock::now() - state.waiting_since <
            std::chrono::milliseconds(options_.admission_timeout_ms), "cluster capacity wait deadline exceeded");
        size_t examined = 0;
        while (examined < candidates.size() && (!candidates[offer].available ||
            candidates[offer].occupied >= candidates[offer].worker.slots)) {
            offer = (offer + 1) % candidates.size(); ++examined;
        }
        if (examined == candidates.size()) break;
        if (!state.active) {
            check(state.tries < options_.max_attempts, "attempt limit reached");
            auto &attempt = next_attempt_[{request.spec.identity.stage_id, request.spec.identity.task_id}];
            if (attempt >= options_.max_attempts) {
                fail(TaskFailureKind::ExecutorLost, "attempt limit reached during lineage recovery", i); break;
            }
            request.spec.identity.attempt_id = attempt;
            auto admission_timer = control->measure(ControlTimings::TaskAdmission);
            const auto placement = reserve_worker(candidates, offer,
                request.spec.identity, scheduling_);
            admission_timer.stop();
            const auto selected = placement.value_or(nodes_.size());
            if (!scheduling_.discover)
                check(std::any_of(nodes_.begin(), nodes_.end(), [](const auto &node) { return node.alive; }), "no live workers remain");
            if (selected == nodes_.size()) {
                if (scheduling_.discover) check(std::chrono::steady_clock::now()-state.waiting_since <
                    std::chrono::milliseconds(options_.admission_timeout_ms),"cluster capacity wait deadline exceeded");
                break;
            }
            pending_.pop_front();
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
            state.active = true; active_.insert(i); ++occupied[selected];
            ++candidates[selected].occupied;
            offer = (selected + 1) % candidates.size();
            if (scheduling_.dispatched) scheduling_.dispatched(request.spec.identity, nodes_[selected].descriptor(),
                static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - state.waiting_since).count()));
            state.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(options_.admission_timeout_ms);
        }
    }
}
void TaskSetManager::advance(TaskSchedulerQuery &scheduler, std::vector<uint32_t> &occupied) {
    if (zombie_) { retire(scheduler, occupied); return; }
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
        // All pending replies are ready before lose() is reachable. Discard
        // them by Attempt identity, including a validity race after refresh;
        // never let a retry inherit an old submit/status/validation reply.
        if (state.submitting.valid()) { try { state.submitting.get(); } catch (...) {} }
        if (state.reading.valid()) { try { state.reading.get(); } catch (...) {} }
        if (state.validating.valid()) {
            try { state.validating.get(); } catch (...) {}
            scheduler.validation_busy_ = false;
        }
        state.candidate.reset(); state.prepared_result.reset();
        nodes_[state.node].alive = false;
        // Unknown completion retains the global reservation until query close
        // or membership expiry. Do not make capacity available speculatively.
        if (scheduling_.discover) {
            if (scheduler.transport_pool_) {
                auto cancel = backend_->send_cancel(state.node, requests[i].spec.identity);
                auto work = scheduler.transport_pool_->submit([cancel] { try { cancel(); } catch (...) {} });
                if (work) scheduler.background_.push_back(std::move(*work));
            } else { try { backend_->cancel(state.node, requests[i].spec.identity); } catch (const std::exception &) {} }
        }
        state.waiting_since=std::chrono::steady_clock::now();
        --occupied[state.node];
        state.active = false; state.submitted = false;
        scheduler.attempt_locations_.erase(remote_task_key(requests[i].spec.identity));
        add_pending(i);
        scheduler.pushed_status_.erase(remote_task_key(requests[i].spec.identity));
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
    for (auto active = active_.begin(); active != active_.end();) {
        const auto i = *active++;
        callbacks_.check_cancelled();
        auto &state = running[i];
        if (zombie_) break;
        if (state.selected) continue;
        // Pending operations retain their exact Attempt and reservation. No
        // control-thread wait and no retry can reuse their mutable request.
        if (state.preparing.valid()) {
            if (!reply_ready(state.preparing)) continue;
            scheduler.preparation_busy_ = false;
            try { auto prepared = state.preparing.get(); requests[i] = std::move(prepared.request); state.request_snapshot = std::make_shared<const RemoteTask>(requests[i]); }
            catch (const NetworkError &error) {
                lose(i,error.what());
                continue;
            }
            state.prepared = true;
        }
        if (state.submitting.valid() && !reply_ready(state.submitting)) continue;
        if (state.reading.valid() && !reply_ready(state.reading)) continue;
        if (state.validating.valid() && !reply_ready(state.validating)) continue;
        if (state.active && nodes_[state.node].outputs_lost) {
            if (state.submitting.valid()) { try { state.submitting.get(); } catch (...) {} }
            if (state.reading.valid()) { try { state.reading.get(); } catch (...) {} }
            if (state.validating.valid()) { try { state.validating.get(); } catch (...) {} scheduler.validation_busy_ = false; }
            state.candidate.reset(); state.prepared_result.reset();
            lose(i, "Worker membership/session confirmed lost");
            continue;
        }
        auto &request = requests[i];
        if (scheduler.transport_pool_ && !state.prepared) {
            if (scheduler.preparation_busy_) continue;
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
            }, scheduler.wake_scheduler_);
            if (work) { state.preparing = std::move(*work); scheduler.preparation_busy_ = true; }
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
                    }, scheduler.wake_scheduler_);
                    if (work) state.submitting = std::move(*work);
                    continue;
                }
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
                auto fetch = backend_->fetch_status(state.node, request.spec.identity);
                auto terminal = std::make_shared<bool>(false);
                auto wake = scheduler.wake_scheduler_;
                auto work = scheduler.transport_pool_->submit([fetch, control, terminal] {
                    auto status_timer = control->measure(ControlTimings::ResultStatus);
                    auto result = fetch();
                    *terminal = result.state != "running" && result.state != "queued";
                    return result;
                }, [terminal, wake] { if (*terminal && wake) wake(); });
                if (work) { state.reading = std::move(*work); state.next_status = now + std::chrono::milliseconds(5); }
            };
            RemoteStatus status;
            const bool pushed=scheduler.uses_task_status_updates(state.node);
            if (state.candidate) status = {"succeeded", 0, {}, state.candidate, {}};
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
                    if (scheduler.result_pool_ && !state.prepared_result) {
                        if (!state.validating.valid()) {
                            if (scheduler.validation_busy_) continue;
                            auto prepare = callbacks_.prepare_result;
                            const auto worker = nodes_[state.node].descriptor();
                            const auto result = *status.result;
                            auto work = scheduler.result_pool_->submit([prepare, request, worker, result, control] {
                                auto validation_timer = control->measure(ControlTimings::ResultValidate);
                                return std::make_shared<PreparedTaskResult>(prepare(request, worker, result));
                            }, scheduler.wake_scheduler_);
                            if (work) { state.validating = std::move(*work); scheduler.validation_busy_ = true; }
                            continue;
                        }
                        scheduler.validation_busy_ = false;
                        state.prepared_result = state.validating.get();
                    } else if (!scheduler.result_pool_ && !state.prepared_result) {
                        auto validation_timer = control->measure(ControlTimings::ResultValidate);
                        state.prepared_result = std::make_shared<PreparedTaskResult>(
                            callbacks_.prepare_result(request, nodes_[state.node].descriptor(), *status.result));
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
                    if (scheduling_.release) scheduling_.release(nodes_[state.node].descriptor(),request.spec.identity);
                    state.candidate.reset(); state.prepared_result.reset();
                } catch (const Cancelled &) { throw; }
                catch (const NetworkError &) { throw; }
                catch (const std::exception &error) {
                    if (scheduling_.release) scheduling_.release(nodes_[state.node].descriptor(), request.spec.identity);
                    --occupied[state.node]; state.active = false; active_.erase(i);
                    record(state.history_index, "invalid_result", error.what());
                    fail(TaskFailureKind::InvalidResult, error.what(), i); break;
                }
                --occupied[state.node];
                ++selected_count_; active_.erase(i);
                scheduler.attempt_locations_.erase(remote_task_key(request.spec.identity));
                record(state.history_index, "selected");
                diagnostics(history_[state.history_index], nodes_[state.node].descriptor(), true);
            } else if (status.state == "fetch_failed") {
                check(status.failed_input && *status.failed_input < request.files.size(), "invalid failed input index");
                diagnostics(history_[state.history_index], nodes_[state.node].descriptor(), false);
                record(state.history_index, "fetch_failed", status.detail);
                if (scheduling_.release) scheduling_.release(nodes_[state.node].descriptor(), request.spec.identity);
                --occupied[state.node]; state.active = false; state.submitted = false;
                scheduler.attempt_locations_.erase(remote_task_key(request.spec.identity));
                active_.erase(i);
                if (next_attempt_.at({request.spec.identity.stage_id, request.spec.identity.task_id}) >= options_.max_attempts)
                    fail(TaskFailureKind::FetchFailed, "attempt limit reached after fetch failure", i, status.failed_input, true);
                else fail(TaskFailureKind::FetchFailed, status.detail, i, status.failed_input);
            } else if (status.state == "failed") {
                diagnostics(history_[state.history_index], nodes_[state.node].descriptor(), false);
                record(state.history_index, "failed", status.detail);
                if (scheduling_.release) scheduling_.release(nodes_[state.node].descriptor(), request.spec.identity);
                --occupied[state.node]; state.active = false; state.submitted = false;
                scheduler.attempt_locations_.erase(remote_task_key(request.spec.identity));
                active_.erase(i);
                const TaskFailureReason reason{TaskFailureKind::TaskError};
                if (reason.counts_towards_task_failures()) ++state.failures;
                if (!reason.retry_task() || state.failures >= options_.max_attempts ||
                    next_attempt_.at({request.spec.identity.stage_id, request.spec.identity.task_id}) >= options_.max_attempts)
                    fail(reason.kind, "remote task error: " + status.detail, i);
                else { state.waiting_since = std::chrono::steady_clock::now(); add_pending(i); }
            } else if (status.state == "cancelled") {
                record(state.history_index, "cancelled", status.detail);
                if (scheduling_.release) scheduling_.release(nodes_[state.node].descriptor(), request.spec.identity);
                --occupied[state.node]; state.active = false; state.submitted = false;
                scheduler.attempt_locations_.erase(remote_task_key(request.spec.identity));
                active_.erase(i);
                fail(TaskFailureKind::Cancelled, "remote task cancelled", i);
            } else if (status.state == "queued" || status.state == "running") {
                // Consume and renew in one control turn. The per-Attempt 5ms
                // launch bound prevents notification-driven busy polling.
                if (scheduler.transport_pool_ && !pushed) request_status();
            } else if (status.state == "lost") {
                lose(i, status.detail);
            } else check(status.state == "queued" || status.state == "running", "unknown remote task state");
            if(!state.active || state.selected)scheduler.pushed_status_.erase(remote_task_key(request.spec.identity));
        } catch (const NetworkError &error) { callbacks_.check_cancelled(); lose(i, error.what()); }
    }

    check(std::chrono::steady_clock::now() - manager.started_ <
        std::chrono::milliseconds((static_cast<int64_t>(options_.task_timeout_ms) + options_.admission_timeout_ms + options_.rpc_timeout_ms * 8) *
            options_.max_attempts * (requests.size() + 1)), "stage deadline exceeded");
}
} // namespace cspark
