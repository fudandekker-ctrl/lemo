#include "cspark/master/task_scheduler.hpp"
#include "cspark/master/attempt_checkpoint.hpp"
#include "cspark/transport/client.hpp"
#include <stdexcept>
#include <algorithm>

namespace cspark {
namespace {
void check(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error("network coordinator: " + message);
}
}
TaskSetManager::TaskSetManager(std::vector<RemoteTask> work, RepairInput fix, uint64_t round)
    : requests_(std::move(work)), tasks_(requests_.size()), repair_(std::move(fix)), stage_round_(round) {
    std::vector<TaskIdentity> identities;
    for (const auto &request : requests_) identities.push_back(request.spec.identity);
    validate_task_set(identities);
}
bool TaskSetManager::finished() const {
    return std::all_of(tasks_.begin(), tasks_.end(), [](const auto &task) { return task.selected.has_value(); });
}
bool TaskSetManager::repairing() const {
    return std::any_of(tasks_.begin(), tasks_.end(), [](const auto &task) { return task.repair_input.has_value(); });
}
bool TaskSetManager::in_flight() const {
    return std::any_of(tasks_.begin(), tasks_.end(), [](const auto &task) { return task.active && !task.selected; });
}
std::vector<ResultManifest> TaskSetManager::results() const {
    std::vector<ResultManifest> result;
    for (const auto &task : tasks_) result.push_back(task.selected.value());
    return result;
}
void TaskSetManager::advance(TaskSchedulerImpl &scheduler, std::vector<uint32_t> &occupied, bool &repairing) {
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
        check(state.tries < options_.max_attempts, "attempt limit reached for task " + std::to_string(i));
    };
    for (size_t i = 0; i < requests.size(); ++i) {
        callbacks_.check_cancelled();
        auto &state = running[i];
        if (state.selected) continue;
        auto &request = requests[i];
        if (!state.active) {
            if (repairing) continue;
            check(state.tries < options_.max_attempts, "attempt limit reached");
            auto &attempt = next_attempt_[{request.spec.identity.stage_id, request.spec.identity.task_id}];
            check(attempt < options_.max_attempts, "attempt limit reached during lineage recovery");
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
            history_.push_back({request.spec.identity, nodes_[selected].endpoint, "pending", {}, manager.stage_round_});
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
                --occupied[state.node];
                record(state.history_index, "selected");
                if (callbacks_.profile) callbacks_.profile(request.spec.identity, nodes_[state.node].descriptor());
            } else if (status.state == "fetch_failed") {
                check(status.failed_input && *status.failed_input < request.files.size(), "invalid failed input index");
                record(state.history_index, "fetch_failed", status.detail);
                if (scheduling_.release) scheduling_.release(nodes_[state.node].descriptor(),request.spec.identity);
                --occupied[state.node];
                state.active = false; state.submitted = false;
                check(next_attempt_.at({request.spec.identity.stage_id, request.spec.identity.task_id}) < options_.max_attempts,
                      "attempt limit reached after fetch failure");
                check(bool(manager.repair_), "input repair callback required after fetch failure");
                state.repair_input = *status.failed_input;
                repairing = true;
            } else if (status.state == "failed") {
                record(state.history_index, "failed", status.detail);
                throw std::runtime_error("remote task error: " + status.detail);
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
