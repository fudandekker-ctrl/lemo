#include "cspark/master/task_scheduler.hpp"
#include "cspark/master/attempt_checkpoint.hpp"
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
TaskSchedulerImpl::TaskSchedulerImpl(std::string query_id, std::filesystem::path tasks, NetworkOptions settings,
    SchedulingHooks resources, NetworkSchedulingCallbacks hooks, std::unique_ptr<SchedulerBackend> backend)
    : query_(std::move(query_id)), task_directory_(std::move(tasks)), options_(settings), scheduling_(std::move(resources)), callbacks_(std::move(hooks)),
      backend_(backend ? std::move(backend) : std::make_unique<NetworkSchedulerBackend>(settings.rpc_timeout_ms, scheduling_)) {
    check(!query_.empty(), "scheduler requires query identity");
    check(!scheduling_.discover || (scheduling_.reserve && scheduling_.release && scheduling_.valid && scheduling_.accept && scheduling_.finish_query),
        "incomplete scheduling hooks");
    check(callbacks_.check_cancelled && callbacks_.submit_fenced && callbacks_.prepare_result && callbacks_.event,
        "incomplete network scheduling callbacks");
    check(options_.max_attempts > 0 && options_.max_attempts <= 1000 && options_.rpc_timeout_ms > 0 && options_.rpc_timeout_ms <= 60000 &&
        options_.task_timeout_ms > 0 && options_.task_timeout_ms <= 3600000 && options_.admission_timeout_ms > 0 &&
        options_.admission_timeout_ms <= 3600000, "invalid retry/timeout settings");
}
void TaskSchedulerImpl::initialize(const std::vector<Endpoint> &workers, bool recovering) {
    check(!initialized_, "scheduler already initialized");
    initialized_ = true;
    backend_->initialize(workers, recovering);
}
void TaskSchedulerImpl::restore(std::map<std::pair<uint32_t, uint32_t>, uint32_t> attempts,
    std::vector<RemoteAttempt> restored) {
    check(!initialized_ && history_.empty() && next_attempt_.empty(), "scheduler history already initialized");
    for (const auto &attempt : restored) check(attempt.identity.query_id == query_, "restored attempt belongs to another query");
    next_attempt_ = std::move(attempts);
    history_ = std::move(restored);
}
void TaskSchedulerImpl::record(size_t index, const std::string &state, const std::string &detail) {
    auto &attempt = history_.at(index);
    attempt.state = state;
    attempt.detail = detail;
    callbacks_.event(attempt);
}
void TaskSchedulerImpl::invalidate(const TaskIdentity &identity, const std::string &detail) {
    for (size_t i = 0; i < history_.size(); ++i)
        if (history_[i].identity == identity) record(i, "invalidated", detail);
}
void TaskSchedulerImpl::abandon(bool cancelled) {
    stopped_ = true;
    for (auto &entry : task_sets_) { entry.second->zombie_ = true; withdraw(*entry.second); }
    for (size_t i = 0; i < history_.size(); ++i)
        if (history_[i].state == "running" || history_[i].state == "pending" || history_[i].state == "waiting_capacity")
            record(i, cancelled ? "cancelled" : "abandoned", "query aborted; late results will not be selected");
}
TaskSchedulerImpl::~TaskSchedulerImpl() {
    for (auto &entry : task_sets_) withdraw(*entry.second);
}
bool TaskSchedulerImpl::close_query(size_t worker) {
    return backend_->close_query(worker, query_);
}
void TaskSchedulerImpl::withdraw(TaskSetManager &manager) {
    for (auto &task : manager.tasks_) if (task.queued) {
        if (scheduling_.withdraw) scheduling_.withdraw(*task.queued);
        task.queued.reset();
    }
}
uint64_t TaskSchedulerImpl::submit_tasks(StageExecutionIdentity execution, std::vector<RemoteTask> requests) {
    callbacks_.check_cancelled();
    check(initialized_, "scheduler not initialized");
    check(!stopped_, "scheduler stopped");
    check(execution.round > latest_round_[execution.stage_id], "stale or duplicate Stage Attempt submission");
    for (const auto &request : requests)
        check(request.spec.identity.query_id == query_ && request.spec.identity.stage_id == execution.stage_id,
            "task belongs to another query/stage");
    for (const auto &entry : task_sets_)
        check(entry.second->zombie_ || entry.second->execution_.stage_id != execution.stage_id,
            "stage already has an active task set");
    auto manager = std::make_shared<TaskSetManager>(execution, std::move(requests));
    const auto id = next_task_set_++;
    task_sets_.emplace(id, std::move(manager));
    latest_round_[execution.stage_id] = execution.round;
    return id;
}
std::vector<SchedulingWorker> TaskSchedulerImpl::take_worker_losses() {
    auto losses = std::move(worker_losses_);
    worker_losses_.clear();
    return losses;
}
std::vector<TaskSetEvent> TaskSchedulerImpl::poll() {
    callbacks_.check_cancelled();
    backend_->refresh();
    const auto &nodes = backend_->workers();
    for (size_t n = 0; n < nodes.size(); ++n) {
        const auto &node = nodes[n];
        if (!node.outputs_lost || !reported_worker_losses_.emplace(
                node.endpoint.str(), node.incarnation, node.registration).second) continue;
        worker_losses_.push_back(node.descriptor());
        // Completed partitions can still belong to an unfinished TaskSet.
        // Revoke those selections before advance/results can publish them.
        for (auto &entry : task_sets_) {
            auto &manager = *entry.second;
            for (size_t i = 0; i < manager.tasks_.size(); ++i) {
                auto &task = manager.tasks_[i];
                if (task.node != n || !task.selected || manager.requests_[i].publication) continue;
                task.selected.reset();
                task.active = false;
                task.submitted = false;
                task.waiting_since = std::chrono::steady_clock::now();
            }
        }
    }
    std::vector<uint32_t> occupied(nodes.size(), 0);
    // Retired TaskSets still own resources until terminal status is confirmed.
    for (const auto &entry : task_sets_) for (const auto &task : entry.second->tasks_)
        if (task.active && !task.selected) ++occupied.at(task.node);
    for (const auto &entry : task_sets_) {
        auto &manager = *entry.second;
        if (manager.zombie_) { withdraw(manager); continue; }
        if (scheduling_.ready) {
            std::vector<SchedulingCandidate> candidates;
            for (size_t n = 0; n < nodes.size(); ++n)
                candidates.push_back({nodes[n].descriptor(), nodes[n].alive && nodes[n].schedulable, occupied[n]});
            for (size_t i = 0; i < manager.requests_.size(); ++i) if (!manager.tasks_[i].active && !manager.tasks_[i].selected) {
                auto identity = manager.requests_[i].spec.identity;
                identity.attempt_id = next_attempt_[{identity.stage_id, identity.task_id}];
                scheduling_.ready(identity, candidates);
                manager.tasks_[i].queued = identity;
            }
        }
    }
    for (auto &entry : task_sets_) entry.second->advance(*this, occupied);
    std::vector<TaskSetEvent> events;
    for (auto it = task_sets_.begin(); it != task_sets_.end();) {
        auto &manager = *it->second;
        if (manager.failure_ && !manager.event_emitted_) {
            auto event = *manager.failure_;
            event.task_set = it->first;
            event.results = manager.results();
            events.push_back(std::move(event));
            manager.event_emitted_ = true;
            withdraw(manager);
        }
        if (!manager.zombie_ && manager.finished()) {
            events.push_back({it->first, manager.execution_, TaskSetEventKind::Completed, manager.results(), {}, {}, {}, {}});
            withdraw(manager); it = task_sets_.erase(it);
        } else if (manager.zombie_ && !manager.in_flight()) {
            withdraw(manager); it = task_sets_.erase(it);
        } else ++it;
    }
    return events;
}
std::vector<ResultManifest> TaskSchedulerImpl::run(std::vector<RemoteTask> requests, uint64_t round) {
    for (const auto &entry : task_sets_) check(entry.second->zombie_, "isolated run cannot consume another task set's events");
    const uint32_t stage = requests.empty() ? 0 : requests.front().spec.identity.stage_id;
    if (!round) round = latest_round_[stage] + 1;
    const auto id = submit_tasks({stage, round}, std::move(requests));
    while (true) {
        for (auto &event : poll()) {
            check(event.task_set == id, "unexpected task set completion");
            check(event.kind == TaskSetEventKind::Completed, event.detail.empty() ? "FetchFailed requires DAGScheduler" : event.detail);
            return std::move(event.results);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}
} // namespace cspark
