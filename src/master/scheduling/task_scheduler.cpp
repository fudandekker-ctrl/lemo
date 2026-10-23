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
    for (size_t i = 0; i < history_.size(); ++i)
        if (history_[i].state == "running" || history_[i].state == "pending" || history_[i].state == "waiting_capacity")
            record(i, cancelled ? "cancelled" : "abandoned", "query aborted; late results will not be selected");
}
TaskSchedulerImpl::~TaskSchedulerImpl() {
    for (auto &entry : task_sets_) withdraw(*entry.second);
}
void TaskSchedulerImpl::withdraw(TaskSetManager &manager) {
    if (scheduling_.withdraw) for (const auto &request : manager.requests_)
        scheduling_.withdraw(request.spec.identity);
}
uint64_t TaskSchedulerImpl::submit_tasks(std::vector<RemoteTask> requests, const RepairInput &repair, uint64_t round) {
    check(initialized_, "scheduler not initialized");
    for (const auto &request : requests) check(request.spec.identity.query_id == query_, "task belongs to another query");
    auto manager = std::make_shared<TaskSetManager>(std::move(requests), repair, round);
    if (!manager->requests_.empty()) for (const auto &entry : task_sets_)
        check(entry.second->suspended_ || entry.second->requests_.empty() ||
            entry.second->requests_.front().spec.identity.stage_id != manager->requests_.front().spec.identity.stage_id,
            "stage already has an active task set");
    const auto id = next_task_set_++;
    task_sets_.emplace(id, std::move(manager));
    return id;
}
std::vector<TaskSchedulerImpl::Completion> TaskSchedulerImpl::poll() {
    callbacks_.check_cancelled();
    backend_->refresh();
    const auto &nodes = backend_->workers();
    std::vector<uint32_t> occupied(nodes.size(), 0);
    bool repairing = false;
    // Publish all active TaskSets before any offer competes for global capacity.
    for (const auto &entry : task_sets_) {
        const auto &manager = *entry.second;
        if (manager.suspended_) continue;
        repairing = repairing || manager.repairing();
        for (const auto &task : manager.tasks_) if (task.active && !task.selected) ++occupied.at(task.node);
    }
    for (const auto &entry : task_sets_) {
        auto &manager = *entry.second;
        if (manager.suspended_) continue;
        if (repairing) { withdraw(manager); continue; }
        if (scheduling_.ready) {
            std::vector<SchedulingCandidate> candidates;
            for (size_t n = 0; n < nodes.size(); ++n)
                candidates.push_back({nodes[n].descriptor(), nodes[n].alive && nodes[n].schedulable, occupied[n]});
            for (size_t i = 0; i < manager.requests_.size(); ++i) if (!manager.tasks_[i].active && !manager.tasks_[i].selected) {
                auto identity = manager.requests_[i].spec.identity;
                identity.attempt_id = next_attempt_[{identity.stage_id, identity.task_id}];
                scheduling_.ready(identity, candidates);
            }
        }
    }
    for (auto &entry : task_sets_) if (!entry.second->suspended_) entry.second->advance(*this, occupied, repairing);
    if (repairing) {
        bool in_flight = false;
        for (auto &entry : task_sets_) if (!entry.second->suspended_) {
            withdraw(*entry.second);
            in_flight = in_flight || entry.second->in_flight();
        }
        if (!in_flight) {
            // Compatibility bridge only: drain and suspend all current sets so
            // recursive repair cannot consume peers' completion events or slots.
            std::vector<std::shared_ptr<TaskSetManager>> paused;
            for (auto &entry : task_sets_) if (!entry.second->suspended_) {
                entry.second->suspended_ = true; paused.push_back(entry.second);
            }
            struct Resume {
                std::vector<std::shared_ptr<TaskSetManager>> &sets;
                ~Resume() { for (auto &set : sets) set->suspended_ = false; }
            } resume{paused};
            for (auto &manager : paused) for (size_t i = 0; i < manager->tasks_.size(); ++i) {
                auto &task = manager->tasks_[i];
                if (!task.repair_input) continue;
                manager->requests_[i] = manager->repair_(manager->requests_[i], *task.repair_input);
                task.repair_input.reset(); task.waiting_since = std::chrono::steady_clock::now();
            }
        }
    }
    std::vector<Completion> events;
    for (auto it = task_sets_.begin(); it != task_sets_.end();) {
        if (!it->second->suspended_ && it->second->finished()) {
            events.push_back({it->first, it->second->results()});
            withdraw(*it->second); it = task_sets_.erase(it);
        } else ++it;
    }
    return events;
}
std::vector<ResultManifest> TaskSchedulerImpl::run(std::vector<RemoteTask> requests, const RepairInput &repair, uint64_t round) {
    for (const auto &entry : task_sets_) check(entry.second->suspended_, "synchronous run would consume another task set's events");
    const auto id = submit_tasks(std::move(requests), repair, round);
    while (true) {
        for (auto &event : poll()) {
            check(event.task_set == id, "unexpected task set completion");
            return std::move(event.results);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}
} // namespace cspark
