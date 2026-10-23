#include "cspark/master/task_scheduler.hpp"
#include "cspark/master/attempt_checkpoint.hpp"
#include "cspark/transport/client.hpp"
#include "cspark/common/cancellation.hpp"
#include <stdexcept>
#include <algorithm>

namespace cspark {
namespace {
void check(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error("network coordinator: " + message);
}
}
TaskSetManager::TaskSetManager(StageExecutionIdentity execution, std::vector<RemoteTask> work)
    : requests_(std::move(work)), tasks_(requests_.size()), execution_(execution) {
    std::vector<TaskIdentity> identities;
    for (const auto &request : requests_) identities.push_back(request.spec.identity);
    validate_task_set(identities);
}
bool TaskSetManager::finished() const {
    return std::all_of(tasks_.begin(), tasks_.end(), [](const auto &task) { return task.selected.has_value(); });
}
bool TaskSetManager::in_flight() const {
    return std::any_of(tasks_.begin(), tasks_.end(), [](const auto &task) { return task.active && !task.selected; });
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
void TaskSetManager::retire(TaskSchedulerImpl &scheduler, std::vector<uint32_t> &occupied) {
    scheduler.withdraw(*this);
    auto &nodes = scheduler.backend_->workers();
    for (size_t i = 0; i < tasks_.size(); ++i) {
        auto &task = tasks_[i];
        if (!task.active || task.selected) continue;
        const auto &request = requests_[i];
        try {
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
            task.active = false; --occupied[task.node];
            scheduler.record(task.history_index, "cancelled", "Stage Attempt retired; late result ignored");
        } catch (const NetworkError &) {
            // Unknown termination retains the global reservation. A direct
            // backend quarantines this node, so its capacity is not reused.
            nodes[task.node].alive = false;
            task.active = false; --occupied[task.node];
            scheduler.record(task.history_index, "abandoned", "retired Attempt termination unknown; reservation retained");
        }
    }
}
void TaskSetManager::advance(TaskSchedulerImpl &scheduler, std::vector<uint32_t> &occupied) {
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
    auto &task_directory_ = scheduler.task_directory_;
    auto record = [&](size_t index, const std::string &state, const std::string &detail = std::string{}) {
        scheduler.record(index, state, detail);
    };
    auto &requests = manager.requests_;
    auto &running = manager.tasks_;
    auto lose = [&](size_t i, const std::string &detail) {
        auto &state = running[i];
        nodes_[state.node].alive = false;
        // Unknown completion retains the global reservation until query close
        // or membership expiry. Do not make capacity available speculatively.
        if (scheduling_.discover) {
            try { backend_->cancel(state.node, requests[i].spec.identity); } catch (const std::exception &) {}
        }
        state.waiting_since=std::chrono::steady_clock::now();
        --occupied[state.node];
        state.active = false; state.submitted = false;
        record(state.history_index, "lost", detail);
        const TaskFailureReason reason{TaskFailureKind::ExecutorLost};
        if (reason.counts_towards_task_failures()) ++state.failures;
        if (!reason.retry_task() || state.tries >= options_.max_attempts ||
            next_attempt_.at({execution_.stage_id, requests[i].spec.identity.task_id}) >= options_.max_attempts)
            fail(TaskFailureKind::ExecutorLost, "attempt limit reached for task " + std::to_string(i), i);
    };
    for (size_t i = 0; i < requests.size(); ++i) {
        callbacks_.check_cancelled();
        auto &state = running[i];
        if (zombie_) break;
        if (state.selected) continue;
        if (state.active && nodes_[state.node].outputs_lost) {
            lose(i, "Worker membership/session confirmed lost");
            continue;
        }
        auto &request = requests[i];
        if (!state.active) {
            check(state.tries < options_.max_attempts, "attempt limit reached");
            auto &attempt = next_attempt_[{request.spec.identity.stage_id, request.spec.identity.task_id}];
            if (attempt >= options_.max_attempts) {
                fail(TaskFailureKind::ExecutorLost, "attempt limit reached during lineage recovery", i); break;
            }
            request.spec.identity.attempt_id = attempt;
            std::vector<SchedulingCandidate> candidates;
            for (size_t candidate = 0; candidate < nodes_.size(); ++candidate) {
                const auto &node = nodes_[candidate];
                candidates.push_back({node.descriptor(), node.alive && node.schedulable, occupied[candidate]});
            }
            const auto placement = reserve_worker(candidates, i + state.tries,
                request.spec.identity, scheduling_);
            const auto selected = placement.value_or(nodes_.size());
            if (!scheduling_.discover)
                check(std::any_of(nodes_.begin(), nodes_.end(), [](const auto &node) { return node.alive; }), "no live workers remain");
            if (selected == nodes_.size()) {
                if (scheduling_.discover) check(std::chrono::steady_clock::now()-state.waiting_since <
                    std::chrono::milliseconds(options_.admission_timeout_ms),"cluster capacity wait deadline exceeded");
                continue;
            }
            state.node = selected; ++attempt;
            request.registration = nodes_[selected].registration;
            reserve_attempt(task_directory_, request.spec.identity, nodes_[selected].endpoint, nodes_[selected].incarnation);
            if (callbacks_.prepare_attempt) callbacks_.prepare_attempt(request);
            ++state.tries;
            state.history_index = history_.size();
            history_.push_back({request.spec.identity, nodes_[selected].endpoint, "pending", {}, execution_.round});
            record(state.history_index, "pending");
            save_attempt_request(task_directory_, request);
            state.active = true; ++occupied[selected];
            state.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(options_.admission_timeout_ms);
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
            for (int send = 0; send < 2; ++send) {
                try {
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
            continue;
        }
        try {
            if (std::chrono::steady_clock::now() > state.deadline) {
                lose(i, "task deadline exceeded"); continue;
            }
            if (scheduling_.valid && !scheduling_.valid(nodes_[state.node].descriptor()))
                throw NetworkError("cluster membership expired or replaced");
            auto status = backend_->status(state.node, request.spec.identity);
            if (status.state == "succeeded") {
                try {
                    check(status.result.has_value(), "successful status missing manifest");
                    auto prepared = callbacks_.prepare_result(request, nodes_[state.node].descriptor(), *status.result);
                    check(bool(prepared.selected), "missing result selection callback");
                    const auto publish = [&] {
                        save_attempt_selection(task_directory_, *status.result,
                            prepared.publication_sha256, prepared.output_sha256);
                        prepared.selected();
                        state.selected = *status.result;
                    };
                    if (scheduling_.accept) {
                        if (!scheduling_.accept(nodes_[state.node].descriptor(),publish))
                            throw NetworkError("late result belongs to an expired registration");
                        scheduling_.release(nodes_[state.node].descriptor(),request.spec.identity);
                    } else publish();
                } catch (const Cancelled &) { throw; }
                catch (const NetworkError &) { throw; }
                catch (const std::exception &error) {
                    if (scheduling_.release) scheduling_.release(nodes_[state.node].descriptor(), request.spec.identity);
                    --occupied[state.node]; state.active = false;
                    record(state.history_index, "invalid_result", error.what());
                    fail(TaskFailureKind::InvalidResult, error.what(), i); break;
                }
                --occupied[state.node];
                if (callbacks_.timing) callbacks_.timing(history_[state.history_index], nodes_[state.node].descriptor());
                record(state.history_index, "selected");
                if (callbacks_.profile) callbacks_.profile(request.spec.identity, nodes_[state.node].descriptor());
            } else if (status.state == "fetch_failed") {
                check(status.failed_input && *status.failed_input < request.files.size(), "invalid failed input index");
                if (callbacks_.timing) callbacks_.timing(history_[state.history_index], nodes_[state.node].descriptor());
                record(state.history_index, "fetch_failed", status.detail);
                if (scheduling_.release) scheduling_.release(nodes_[state.node].descriptor(), request.spec.identity);
                --occupied[state.node]; state.active = false; state.submitted = false;
                if (next_attempt_.at({request.spec.identity.stage_id, request.spec.identity.task_id}) >= options_.max_attempts)
                    fail(TaskFailureKind::FetchFailed, "attempt limit reached after fetch failure", i, status.failed_input, true);
                else fail(TaskFailureKind::FetchFailed, status.detail, i, status.failed_input);
            } else if (status.state == "failed") {
                if (callbacks_.timing) callbacks_.timing(history_[state.history_index], nodes_[state.node].descriptor());
                record(state.history_index, "failed", status.detail);
                if (scheduling_.release) scheduling_.release(nodes_[state.node].descriptor(), request.spec.identity);
                --occupied[state.node]; state.active = false; state.submitted = false;
                const TaskFailureReason reason{TaskFailureKind::TaskError};
                if (reason.counts_towards_task_failures()) ++state.failures;
                if (!reason.retry_task() || state.failures >= options_.max_attempts ||
                    next_attempt_.at({request.spec.identity.stage_id, request.spec.identity.task_id}) >= options_.max_attempts)
                    fail(reason.kind, "remote task error: " + status.detail, i);
                else state.waiting_since = std::chrono::steady_clock::now();
            } else if (status.state == "cancelled") {
                record(state.history_index, "cancelled", status.detail);
                if (scheduling_.release) scheduling_.release(nodes_[state.node].descriptor(), request.spec.identity);
                --occupied[state.node]; state.active = false; state.submitted = false;
                fail(TaskFailureKind::Cancelled, "remote task cancelled", i);
            } else if (status.state == "lost") {
                lose(i, status.detail);
            } else check(status.state == "queued" || status.state == "running", "unknown remote task state");
        } catch (const NetworkError &error) { callbacks_.check_cancelled(); lose(i, error.what()); }
    }

    check(std::chrono::steady_clock::now() - manager.started_ <
        std::chrono::milliseconds((static_cast<int64_t>(options_.task_timeout_ms) + options_.admission_timeout_ms + options_.rpc_timeout_ms * 8) *
            options_.max_attempts * (requests.size() + 1)), "stage deadline exceeded");
}
} // namespace cspark
