#include "cspark/master/task_scheduler.hpp"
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
TaskSchedulerQuery::TaskSchedulerQuery(std::string query_id, std::filesystem::path tasks, NetworkOptions settings,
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
void TaskSchedulerQuery::initialize(const std::vector<Endpoint> &workers, bool recovering) {
    auto lock = lock_state();
    check(!initialized_, "scheduler already initialized");
    initialized_ = true;
    backend_->initialize(workers, recovering);
}
void TaskSchedulerQuery::restore(std::map<std::pair<uint32_t, uint32_t>, uint32_t> attempts,
    std::vector<RemoteAttempt> restored) {
    auto lock = lock_state();
    check(!initialized_ && history_.empty() && next_attempt_.empty(), "scheduler history already initialized");
    for (const auto &attempt : restored) check(attempt.identity.query_id == query_, "restored attempt belongs to another query");
    next_attempt_ = std::move(attempts);
    history_ = std::move(restored);
    for (size_t i = 0; i < history_.size(); ++i) history_index_[remote_task_key(history_[i].identity)] = i;
}
void TaskSchedulerQuery::record(size_t index, const std::string &state, const std::string &detail) {
    auto &attempt = history_.at(index);
    attempt.state = state;
    attempt.detail = detail;
    callbacks_.event(attempt);
}
bool TaskSchedulerQuery::uses_task_status_updates(size_t worker) const {
    return managed_ && backend_->workers().at(worker).task_status_updates;
}
const TaskStatusUpdate *TaskSchedulerQuery::task_status_notice(size_t worker,const TaskIdentity &identity) const {
    const auto found=pushed_status_.find(remote_task_key(identity));
    if(found==pushed_status_.end())return nullptr;
    const auto &node=backend_->workers().at(worker);const auto &sender=found->second.worker;
    return node.endpoint.str()==sender.endpoint.str() && node.incarnation==sender.incarnation && node.registration==sender.registration ?
        &found->second.update : nullptr;
}
bool TaskSchedulerQuery::receive_task_status(const SchedulingWorker &worker,const TaskStatusUpdate &update) {
    auto lock=lock_state();
    if(detached_ || !managed_ || update.identity.query_id!=query_)return false;
    const auto located = attempt_locations_.find(remote_task_key(update.identity));
    if (located == attempt_locations_.end()) return false;
    auto &manager = *located->second.manager;
    const auto i = located->second.index;
    const auto &task = manager.tasks_[i];
    if (!task.active || task.selected || !(manager.requests_[i].spec.identity == update.identity)) return false;
    const auto &node = backend_->workers().at(task.node);
    if (!node.task_status_updates || node.outputs_lost || node.endpoint.str() != worker.endpoint.str() ||
        node.incarnation != worker.incarnation || node.registration != worker.registration) return false;
    const auto key = remote_task_key(update.identity);
    const auto old = pushed_status_.find(key);
    if (old != pushed_status_.end() && (old->second.update.sequence >= update.sequence ||
        terminal_task_status(old->second.update.state) ||
        (old->second.update.state == "running" && update.state == "queued"))) return false;
    pushed_status_[key] = {worker, update};
    return true;
}
void TaskSchedulerQuery::invalidate(const TaskIdentity &identity, const std::string &detail) {
    auto lock = lock_state();
    const auto found = history_index_.find(remote_task_key(identity));
    if (found != history_index_.end()) record(found->second, "invalidated", detail);
}
void TaskSchedulerQuery::abandon(bool cancelled) {
    auto lock = lock_state();
    stopped_ = true;
    for (auto &entry : task_sets_) { entry.second->zombie_ = true; withdraw(*entry.second); }
    for (size_t i = 0; i < history_.size(); ++i)
        if (history_[i].state == "running" || history_[i].state == "pending" || history_[i].state == "waiting_capacity")
            record(i, cancelled ? "cancelled" : "abandoned", "query aborted; late results will not be selected");
}
TaskSchedulerQuery::~TaskSchedulerQuery() {
    detach();
    for (auto &entry : task_sets_) withdraw(*entry.second);
}
bool TaskSchedulerQuery::close_query(size_t worker) {
    return backend_->close_query(worker, query_);
}
void TaskSchedulerQuery::withdraw(TaskSetManager &manager) {
    if (scheduling_.task_set_pending)
        scheduling_.task_set_pending(manager.execution_.stage_id, manager.execution_.round, 0);
}
uint64_t TaskSchedulerQuery::submit_tasks(StageExecutionIdentity execution, std::vector<RemoteTask> requests) {
    auto lock = lock_state();
    callbacks_.check_cancelled();
    check(initialized_, "scheduler not initialized");
    check(!stopped_ && !detached_, "scheduler stopped");
    if (failure_) std::rethrow_exception(failure_);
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
    if (scheduling_.task_set_pending)
        scheduling_.task_set_pending(execution.stage_id, execution.round, task_sets_.at(id)->pending_.size());
    if (wake_scheduler_) wake_scheduler_();
    return id;
}
std::vector<SchedulingWorker> TaskSchedulerQuery::take_worker_losses() {
    auto lock = lock_state();
    auto &source = managed_ ? returned_losses_ : worker_losses_;
    auto losses = std::move(source);
    source.clear();
    return losses;
}
bool TaskSchedulerQuery::has_pending() const {
    return std::any_of(task_sets_.begin(), task_sets_.end(), [](const auto &entry) {
        return !entry.second->zombie_ && !entry.second->pending_.empty();
    });
}
void TaskSchedulerQuery::resource_offers(std::vector<SchedulingCandidate> *shared) {
    if (stopped_ || detached_ || failure_ || !has_pending()) return;
    auto timer = control_timings_->measure(ControlTimings::SchedulerReady);
    std::vector<uint32_t> occupied(backend_->workers().size(), 0);
    for (const auto &entry : task_sets_) for (const auto index : entry.second->active_)
        ++occupied.at(entry.second->tasks_[index].node);
    std::vector<SchedulingCandidate> local;
    if (!shared && scheduling_.offers) { local = scheduling_.offers(); shared = &local; }
    const auto key = [](const SchedulingWorker &worker) {
        return worker.endpoint.str() + "|" + worker.incarnation + "|" + worker.registration;
    };
    std::unordered_map<std::string, size_t> indexed;
    if (shared) for (size_t i = 0; i < shared->size(); ++i) indexed.emplace(key((*shared)[i].worker), i);
    std::vector<SchedulingCandidate> offers;
    std::vector<std::optional<size_t>> shared_indices;
    offers.reserve(backend_->workers().size());
    for (size_t n = 0; n < backend_->workers().size(); ++n) {
        const auto &node = backend_->workers()[n];
        const auto found = indexed.find(key(node.descriptor()));
        const bool known = shared && found != indexed.end();
        const bool available = node.alive && node.schedulable && (!shared || (known && (*shared)[found->second].available));
        const auto used = known ? std::max(occupied[n], (*shared)[found->second].occupied) : occupied[n];
        offers.push_back({node.descriptor(), available, used});
        shared_indices.push_back(known ? std::optional<size_t>(found->second) : std::nullopt);
    }
    const auto before = occupied;
    // Spark Pool FIFO: query priority is applied by the host; Stage ID breaks
    // ties inside a query. Offers are mutable for this round and shared by all
    // its TaskSets, never copied into individual pending Tasks.
    std::vector<std::shared_ptr<TaskSetManager>> ordered;
    for (const auto &entry : task_sets_) if (!entry.second->zombie_) ordered.push_back(entry.second);
    std::stable_sort(ordered.begin(), ordered.end(), [](const auto &a, const auto &b) {
        return a->execution_.stage_id < b->execution_.stage_id;
    });
    for (auto &manager : ordered) {
        manager->resource_offers(*this, offers, occupied);
        if (scheduling_.task_set_pending)
            scheduling_.task_set_pending(manager->execution_.stage_id, manager->execution_.round, manager->pending_.size());
    }
    if (shared) for (size_t i = 0; i < shared_indices.size(); ++i) if (shared_indices[i])
        (*shared)[*shared_indices[i]].occupied += occupied[i] - before[i];
}
std::vector<TaskSetEvent> TaskSchedulerQuery::advance() {
    auto timer = control_timings_->measure(ControlTimings::SchedulerTurn);
    callbacks_.check_cancelled();
    background_.erase(std::remove_if(background_.begin(), background_.end(), [](auto &work) {
        if (!reply_ready(work)) return false;
        try { work.get(); } catch (...) {} // Optional diagnostics cannot change execution.
        return true;
    }), background_.end());
    { auto refresh_timer = control_timings_->measure(ControlTimings::SchedulerRefresh); backend_->refresh(); }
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
                --manager.selected_count_;
                manager.add_pending(i);
                task.active = false;
                task.submitted = false;
                task.waiting_since = std::chrono::steady_clock::now();
            }
        }
    }
    if (!managed_) resource_offers();
    std::vector<uint32_t> occupied(nodes.size(), 0);
    // Retired TaskSets still own resources until terminal status is confirmed.
    for (const auto &entry : task_sets_) for (const auto index : entry.second->active_)
        ++occupied.at(entry.second->tasks_[index].node);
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
            for (const auto &request : manager.requests_) {
                const auto key = remote_task_key(request.spec.identity);
                pushed_status_.erase(key); attempt_locations_.erase(key);
            }
            withdraw(manager); it = task_sets_.erase(it);
        } else if (manager.zombie_ && !manager.in_flight()) {
            for (const auto &request : manager.requests_) {
                const auto key = remote_task_key(request.spec.identity);
                pushed_status_.erase(key); attempt_locations_.erase(key);
            }
            withdraw(manager); it = task_sets_.erase(it);
        } else ++it;
    }
    return events;
}
std::vector<TaskSetEvent> TaskSchedulerQuery::poll() {
    auto timer = control_timings_->measure(ControlTimings::DagPoll);
    auto lock = lock_state();
    if (!managed_) return advance();
    callbacks_.check_cancelled();
    if (failure_) std::rethrow_exception(failure_);
    changed_.wait_for(lock, std::chrono::milliseconds(10), [&] {
        return failure_ || !delivered_.empty() || !worker_losses_.empty() || detached_;
    });
    if (failure_) std::rethrow_exception(failure_);
    auto events = std::move(delivered_); delivered_.clear();
    // Losses and TaskSet events belong to the same control turn. A later loss
    // cannot overtake an already delivered completion and delete its handoff.
    // A caller may poll again before consuming the loss mailbox. Keep every
    // registration loss until take_worker_losses acknowledges it.
    for (auto &loss : worker_losses_) returned_losses_.push_back(std::move(loss));
    worker_losses_.clear();
    return events;
}
void TaskSchedulerQuery::drain_work() {
    for (auto &work : background_) if (work.valid()) work.wait();
    for (auto &entry : task_sets_) for (auto &task : entry.second->tasks_) {
        if (task.preparing.valid()) task.preparing.wait();
        if (task.submitting.valid()) task.submitting.wait();
        if (task.reading.valid()) task.reading.wait();
        if (task.validating.valid()) task.validating.wait();
        if (task.retiring.valid()) task.retiring.wait();
    }
}
void TaskSchedulerQuery::detach() {
    auto lock = lock_state();
    detached_ = true;
    // Stop advertising work immediately, even when this context remains alive
    // for Coordinator cleanup or has outstanding I/O to drain. Reservations
    // for dispatched/unknown attempts remain owned by the resource ledger.
    for (auto &entry : task_sets_) withdraw(*entry.second);
    changed_.notify_all();
    // No pool work can enter Task/Attempt state. The control thread skips a
    // detached context, so waiting here cannot block unrelated queries.
    drain_work();
}
TaskSchedulerImpl::TaskSchedulerImpl() : control_([this] { run(); }) {}
TaskSchedulerImpl::~TaskSchedulerImpl() {
    { std::lock_guard<std::mutex> lock(mutex_); stopping_ = true; }
    signal_->notify();
    if (control_.joinable()) control_.join();
    for (auto &weak : queries_) if (auto query = weak.lock()) {
        auto lock = query->lock_state();
        query->failure_ = std::make_exception_ptr(std::runtime_error("master scheduler stopped"));
        query->detach();
    }
}
std::shared_ptr<TaskSchedulerQuery> TaskSchedulerImpl::create_query(std::string query,
    std::filesystem::path tasks, NetworkOptions options, SchedulingHooks resources,
    NetworkSchedulingCallbacks callbacks, std::unique_ptr<SchedulerBackend> backend) {
    check(bool(backend) || bool(resources.discover), "shared scheduler requires registered workers or an injected nonblocking backend");
    auto context = std::make_shared<TaskSchedulerQuery>(std::move(query), std::move(tasks), options,
        std::move(resources), std::move(callbacks), std::move(backend));
    context->managed_ = true;
    context->transport_pool_ = &transport_; context->result_pool_ = &results_;
    context->wake_scheduler_ = [signal = signal_] { signal->notify(); };
    {
        std::lock_guard<std::mutex> lock(mutex_);
        check(!stopping_, "master scheduler stopping");
        const auto previous = queries_by_id_.find(context->query_);
        check(previous == queries_by_id_.end() || previous->second.expired(), "query already attached to master scheduler");
        queries_by_id_[context->query_] = context;
        queries_.push_back(context);
    }
    signal_->notify();
    return context;
}
void TaskSchedulerImpl::status_updates(const SchedulingWorker &worker,const std::vector<TaskStatusUpdate> &updates) {
    std::vector<std::pair<std::shared_ptr<TaskSchedulerQuery>, const TaskStatusUpdate *>> deliveries;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto &update : updates) {
            const auto found = queries_by_id_.find(update.identity.query_id);
            if (found != queries_by_id_.end()) if (auto query = found->second.lock())
                deliveries.emplace_back(std::move(query), &update);
        }
    }
    bool accepted = false;
    for (const auto &delivery : deliveries)
        accepted |= delivery.first->receive_task_status(worker, *delivery.second);
    if(accepted)signal_->notify();
}
void TaskSchedulerImpl::run() {
    while (true) {
        std::vector<std::shared_ptr<TaskSchedulerQuery>> queries;
        signal_->wait();
        {
            std::unique_lock<std::mutex> lock(mutex_);
            if (stopping_) return;
            for (auto it = queries_by_id_.begin(); it != queries_by_id_.end();)
                if (it->second.expired()) it = queries_by_id_.erase(it); else ++it;
            for (auto it = queries_.begin(); it != queries_.end();) {
                if (auto query = it->lock()) { queries.push_back(std::move(query)); ++it; }
                else it = queries_.erase(it);
            }
        }
        std::stable_sort(queries.begin(), queries.end(), [](const auto &a, const auto &b) {
            return a->scheduling_.priority < b->scheduling_.priority;
        });
        for (auto &query : queries) {
            std::unique_lock<std::recursive_mutex> lock(query->mutex_, std::try_to_lock);
            if (!lock || !query->initialized_ || query->detached_ || query->stopped_ || query->failure_) continue;
            if (!query->delivered_.empty() || !query->worker_losses_.empty()) continue;
            try {
                auto events = query->advance();
                for (auto &event : events) query->delivered_.push_back(std::move(event));
            } catch (...) { query->failure_ = std::current_exception(); }
            if (query->failure_ || !query->delivered_.empty() || !query->worker_losses_.empty()) query->changed_.notify_all();
        }
        // Complete transitions before offering newly free resources, then let
        // earlier TaskSets consume capacity first. Busy query owners yield;
        // their DAG preparation must not stall unrelated ready work.
        std::unordered_map<const void *, std::vector<SchedulingCandidate>> resource_pools;
        for (auto &query : queries) {
            std::unique_lock<std::recursive_mutex> lock(query->mutex_, std::try_to_lock);
            if (!lock || !query->initialized_ || query->detached_ || query->stopped_ || query->failure_ ||
                !query->worker_losses_.empty() || !query->has_pending()) continue;
            // Completed TaskSets may wait for DAG acknowledgement while their
            // ready siblings still have FIFO priority. Failure/loss handoffs
            // must be consumed before admitting more work in this query.
            if (std::any_of(query->delivered_.begin(), query->delivered_.end(), [](const auto &event) {
                    return event.kind != TaskSetEventKind::Completed;
                })) continue;
            try {
                auto &hooks = query->scheduling_;
                std::vector<SchedulingCandidate> *offers = nullptr;
                if (hooks.resource_domain && hooks.offers) {
                    auto found = resource_pools.find(hooks.resource_domain);
                    if (found == resource_pools.end())
                        found = resource_pools.emplace(hooks.resource_domain, hooks.offers()).first;
                    offers = &found->second;
                }
                query->resource_offers(offers);
            }
            catch (...) { query->failure_ = std::current_exception(); query->changed_.notify_all(); }
        }
    }
}
std::vector<ResultManifest> TaskSchedulerQuery::run(std::vector<RemoteTask> requests, uint64_t round) {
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
