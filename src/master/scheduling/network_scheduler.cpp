#include "cspark/master/network_scheduler.hpp"
#include "cspark/master/attempt_checkpoint.hpp"
#include "cspark/worker/client.hpp"
#include <algorithm>
#include <chrono>
#include <stdexcept>
#include <thread>

namespace cspark {
namespace {
void check(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error("network coordinator: " + message);
}
}
NetworkTaskScheduler::NetworkTaskScheduler(std::string query_id, std::filesystem::path tasks, NetworkOptions settings,
    SchedulingHooks resources, NetworkSchedulingCallbacks hooks)
    : query_(std::move(query_id)), task_directory_(std::move(tasks)), options_(settings), scheduling_(std::move(resources)), callbacks_(std::move(hooks)) {
    check(!query_.empty(), "scheduler requires query identity");
    check(!scheduling_.discover || (scheduling_.reserve && scheduling_.release && scheduling_.valid && scheduling_.accept && scheduling_.finish_query),
        "incomplete scheduling hooks");
    check(callbacks_.check_cancelled && callbacks_.submit_fenced && callbacks_.prepare_result && callbacks_.event,
        "incomplete network scheduling callbacks");
    check(options_.max_attempts > 0 && options_.max_attempts <= 1000 && options_.rpc_timeout_ms > 0 && options_.rpc_timeout_ms <= 60000 &&
        options_.task_timeout_ms > 0 && options_.task_timeout_ms <= 3600000 && options_.admission_timeout_ms > 0 &&
        options_.admission_timeout_ms <= 3600000, "invalid retry/timeout settings");
}
void NetworkTaskScheduler::initialize(const std::vector<Endpoint> &workers, bool recovering) {
    check(!initialized_, "scheduler already initialized");
    initialized_ = true;
    for (const auto &endpoint : workers) {
        try {
            NetworkClient client(endpoint, options_.rpc_timeout_ms);
            const auto incarnation = client.health();
            nodes_.push_back({endpoint, incarnation, true, client.capacity(incarnation).slots});
        } catch (const NetworkError &) { nodes_.push_back({endpoint, {}, false}); }
    }
    const auto alive = std::any_of(nodes_.begin(), nodes_.end(), [](const auto &node) { return node.alive; });
    refresh_nodes();
    check(alive || recovering || scheduling_.discover, "no reachable workers");
}
void NetworkTaskScheduler::restore(std::map<std::pair<uint32_t, uint32_t>, uint32_t> attempts,
    std::vector<RemoteAttempt> restored) {
    check(!initialized_ && history_.empty() && next_attempt_.empty(), "scheduler history already initialized");
    for (const auto &attempt : restored) check(attempt.identity.query_id == query_, "restored attempt belongs to another query");
    next_attempt_ = std::move(attempts);
    history_ = std::move(restored);
}
void NetworkTaskScheduler::record(size_t index, const std::string &state, const std::string &detail) {
    auto &attempt = history_.at(index);
    attempt.state = state;
    attempt.detail = detail;
    callbacks_.event(attempt);
}
void NetworkTaskScheduler::invalidate(const TaskIdentity &identity, const std::string &detail) {
    for (size_t i = 0; i < history_.size(); ++i)
        if (history_[i].identity == identity) record(i, "invalidated", detail);
}
void NetworkTaskScheduler::abandon(bool cancelled) {
    for (size_t i = 0; i < history_.size(); ++i)
        if (history_[i].state == "running" || history_[i].state == "pending" || history_[i].state == "waiting_capacity")
            record(i, cancelled ? "cancelled" : "abandoned", "query aborted; late results will not be selected");
}
void NetworkTaskScheduler::refresh_nodes() {
    if (!scheduling_.discover) return;
    for (auto &node:nodes_) node.schedulable=false;
    for (const auto &worker:scheduling_.discover()) {
        auto found=std::find_if(nodes_.begin(),nodes_.end(),[&](const auto &node) {
            return node.endpoint.str()==worker.endpoint.str() && node.incarnation==worker.incarnation && node.registration==worker.registration;
        });
        if (found==nodes_.end()) nodes_.push_back({worker.endpoint,worker.incarnation,true,worker.slots,worker.registration,true});
        else found->schedulable=true;
    }
}
std::vector<ResultManifest> NetworkTaskScheduler::run(std::vector<RemoteTask> requests, const RepairInput &repair, uint64_t stage_round) {
    check(initialized_, "scheduler not initialized");
    std::vector<TaskIdentity> identities;
    for (const auto &request : requests) {
        check(request.spec.identity.query_id == query_, "task belongs to another query");
        identities.push_back(request.spec.identity);
    }
    validate_task_set(identities);
    struct WithdrawReady {
        const SchedulingHooks &hooks;
        const std::vector<TaskIdentity> &tasks;
        ~WithdrawReady() {
            if (hooks.withdraw) for (const auto &task : tasks) hooks.withdraw(task);
        }
    } withdraw{scheduling_, identities};
    struct Running {
        uint32_t tries = 0;
        size_t node = 0, history_index = 0;
        bool active = false, submitted = false;
        std::chrono::steady_clock::time_point next_submit;
        std::chrono::steady_clock::time_point deadline;
        std::chrono::steady_clock::time_point waiting_since = std::chrono::steady_clock::now();
        std::optional<ResultManifest> selected;
        std::optional<uint32_t> repair_input;
    };
    std::vector<Running> running(requests.size());
    std::vector<uint32_t> occupied(nodes_.size(), 0);
    const auto started = std::chrono::steady_clock::now();
    auto lose = [&](size_t i, const std::string &detail) {
        auto &state = running[i];
        nodes_[state.node].alive = false;
        // Unknown completion retains the global reservation until query close
        // or membership expiry. Do not make capacity available speculatively.
        if (scheduling_.discover) {
            try { NetworkClient(nodes_[state.node].endpoint,options_.rpc_timeout_ms).cancel(
                nodes_[state.node].incarnation,requests[i].spec.identity); } catch (const std::exception &) {}
        }
        state.waiting_since=std::chrono::steady_clock::now();
        --occupied[state.node];
        state.active = false; state.submitted = false;
        record(state.history_index, "lost", detail);
        check(state.tries < options_.max_attempts, "attempt limit reached for task " + std::to_string(i));
    };
    const auto repairing = [&] {
        return std::any_of(running.begin(), running.end(), [](const auto &state) { return state.repair_input.has_value(); });
    };
    const auto withdraw_pending = [&] {
        if (scheduling_.withdraw) for (size_t i = 0; i < requests.size(); ++i)
            if (!running[i].active && !running[i].selected) scheduling_.withdraw(requests[i].spec.identity);
    };
    while (true) {
        callbacks_.check_cancelled();
        refresh_nodes(); occupied.resize(nodes_.size(),0);
        // Publish the entire ready set before any task competes for a slot.
        // Active tasks are absent from the queue; retries rejoin with a new ID.
        if (scheduling_.ready && !repairing()) {
            std::vector<SchedulingCandidate> candidates;
            for (size_t n = 0; n < nodes_.size(); ++n)
                candidates.push_back({nodes_[n].descriptor(), nodes_[n].alive, occupied[n]});
            for (size_t i = 0; i < requests.size(); ++i) if (!running[i].active && !running[i].selected) {
                auto identity = requests[i].spec.identity;
                identity.attempt_id = next_attempt_[{identity.stage_id, identity.task_id}];
                scheduling_.ready(identity, candidates);
            }
        }
        bool done = true;
        for (size_t i = 0; i < requests.size(); ++i) {
            callbacks_.check_cancelled();
            auto &state = running[i];
            if (state.selected) continue;
            done = false;
            auto &request = requests[i];
            if (!state.active) {
                if (repairing()) continue;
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
                history_.push_back({request.spec.identity, nodes_[selected].endpoint, "pending", {}, stage_round});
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
                            NetworkClient(nodes_[selected].endpoint, options_.rpc_timeout_ms).submit(nodes_[selected].incarnation, request);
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
            }
            try {
                if (std::chrono::steady_clock::now() > state.deadline) {
                    lose(i, "task deadline exceeded"); continue;
                }
                if (scheduling_.valid && !scheduling_.valid(nodes_[state.node].descriptor()))
                    throw NetworkError("cluster membership expired or replaced");
                auto status = NetworkClient(nodes_[state.node].endpoint, options_.rpc_timeout_ms)
                                  .status(nodes_[state.node].incarnation, request.spec.identity);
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
                    if(callbacks_.timing)callbacks_.timing(history_[state.history_index],nodes_[state.node].descriptor());
                    record(state.history_index, "selected");
                    if (callbacks_.profile) callbacks_.profile(request.spec.identity, nodes_[state.node].descriptor());
                } else if (status.state == "fetch_failed") {
                    check(status.failed_input && *status.failed_input < request.files.size(), "invalid failed input index");
                    if(callbacks_.timing)callbacks_.timing(history_[state.history_index],nodes_[state.node].descriptor());
                    record(state.history_index, "fetch_failed", status.detail);
                    if (scheduling_.release) scheduling_.release(nodes_[state.node].descriptor(),request.spec.identity);
                    --occupied[state.node];
                    state.active = false; state.submitted = false;
                    check(next_attempt_.at({request.spec.identity.stage_id, request.spec.identity.task_id}) < options_.max_attempts,
                          "attempt limit reached after fetch failure");
                    check(bool(repair), "input repair callback required after fetch failure");
                    state.repair_input = *status.failed_input;
                    withdraw_pending();
                } else if (status.state == "failed") {
                    if(callbacks_.timing)callbacks_.timing(history_[state.history_index],nodes_[state.node].descriptor());
                    record(state.history_index, "failed", status.detail);
                    throw std::runtime_error("remote task error: " + status.detail);
                } else if (status.state == "lost") {
                    lose(i, status.detail);
                } else check(status.state == "queued" || status.state == "running", "unknown remote task state");
            } catch (const NetworkError &error) { callbacks_.check_cancelled(); lose(i, error.what()); }
        }
        // Drain the current task set before synchronously repairing a parent.
        // Otherwise its queued peers can win FIFO priority over that parent,
        // or retain every global reservation while this stack waits for repair.
        if (repairing() && std::none_of(running.begin(), running.end(), [](const auto &state) { return state.active && !state.selected; })) {
            withdraw_pending();
            for (size_t i = 0; i < requests.size(); ++i) if (running[i].repair_input) {
                requests[i] = repair(requests[i], *running[i].repair_input);
                running[i].repair_input.reset();
                running[i].waiting_since = std::chrono::steady_clock::now();
            }
            occupied.resize(nodes_.size(), 0);
        }
        if (done) break;
        check(std::chrono::steady_clock::now() - started <
              std::chrono::milliseconds(static_cast<int64_t>(options_.task_timeout_ms + options_.admission_timeout_ms + options_.rpc_timeout_ms * 8) *
                                        options_.max_attempts * (requests.size() + 1)), "stage deadline exceeded");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    std::vector<ResultManifest> selected;
    for (auto &state : running) selected.push_back(std::move(*state.selected));
    return selected;
}


} // namespace cspark
