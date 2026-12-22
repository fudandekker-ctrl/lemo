#include "lemo/master/task_scheduler.hpp"
#include <algorithm>
#include <chrono>
#include <stdexcept>
#include <thread>
#include <limits>
#include <iomanip>
#include <sstream>

namespace lemo {
namespace {
thread_local const TaskSchedulerImpl *active_scheduler_control = nullptr;
class SchedulerControlThreadScope {
public:
    explicit SchedulerControlThreadScope(const TaskSchedulerImpl *owner)
        : previous_(active_scheduler_control) { active_scheduler_control = owner; }
    ~SchedulerControlThreadScope() { active_scheduler_control = previous_; }
    SchedulerControlThreadScope(const SchedulerControlThreadScope &) = delete;
    SchedulerControlThreadScope &operator=(const SchedulerControlThreadScope &) = delete;
private:
    const TaskSchedulerImpl *previous_;
};
}
bool TaskSchedulerImpl::is_current_scheduler_thread() noexcept {
    return active_scheduler_control != nullptr;
}

// Per-resource-domain, per-host-round derived lookup. Candidate identities never
// change within a round; occupied counts remain mutable and Registry still reserves.
struct SharedResourceOffers {
    static std::string key(const SchedulingWorker &worker) {
        return worker.endpoint.str() + "|" + worker.incarnation + "|" + worker.registration;
    }
    explicit SharedResourceOffers(std::vector<SchedulingCandidate> snapshot) : candidates(std::move(snapshot)) {
        indexed.reserve(candidates.size());
        for (size_t i = 0; i < candidates.size(); ++i) indexed.emplace(key(candidates[i].worker), i);
    }
    std::vector<SchedulingCandidate> candidates;
    std::unordered_map<std::string, size_t> indexed;
};
std::optional<TaskSchedulerQuery::PipelineSnapshot> TaskSchedulerQuery::pipeline_snapshot(size_t limit) {
    std::unique_lock<SchedulingMutex<std::recursive_mutex>> lock(*state_mutex_, std::try_to_lock);
    if (!lock.owns_lock()) return {};
    PipelineSnapshot snapshot;
    snapshot.waits.reserve(16);
    snapshot.dag_handoff = dag_access_ != 0 || dag_handoff_pending_;
    snapshot.stopped = stopped_ || detached_ || bool(failure_);
    snapshot.offers = diagnostic_offers_;
    const auto now = std::chrono::steady_clock::now();
    for (const auto &entry : task_sets_) {
        if (snapshot.tasksets == limit) { snapshot.truncated = true; break; }
        ++snapshot.tasksets;
        const auto &manager = *entry.second;
        snapshot.preparing += manager.producing_.size();
        if (manager.zombie_) continue;
        snapshot.unprepared += manager.unprepared_.size();
        snapshot.ready += manager.pending_.size();
        if (snapshot.stopped) continue;
        const auto sample = [&](size_t index, bool preparation) {
            if (snapshot.waits.size() == 16) { snapshot.waits_truncated = true; return; }
            const auto &task = manager.tasks_.at(index);
            WaitSample value{manager.execution_.stage_id,manager.requests_.at(index).spec.identity.task_id,
                manager.execution_.round,task.dispatch_bytes,preparation,{},0};
            const auto &last = manager.placement_wait_;
            if (!preparation && task.prepared_task && last && last->task == index && last->prepared.lock() == task.prepared_task) {
                value.placement = last->observation;
                value.age_ms = std::chrono::duration_cast<std::chrono::milliseconds>(now-last->at).count();
            }
            snapshot.waits.push_back(std::move(value));
        };
        if (!manager.unprepared_.empty()) sample(*manager.unprepared_.begin(),true);
        if (!manager.pending_.empty()) {
            const auto &last = manager.placement_wait_;
            const auto index = last && manager.pending_.count(last->task) ? last->task : *manager.pending_.begin();
            sample(index,false);
        }
    }
    return snapshot;
}
std::string TaskSchedulerImpl::diagnostics() {
    constexpr size_t query_limit = 256, task_set_limit = 1024;
    std::vector<std::shared_ptr<TaskSchedulerQuery>> queries;
    queries.reserve(query_limit);
    size_t entries = 0, sampled = 0;
    {
        std::unique_lock<std::mutex> lock(mutex_, std::try_to_lock);
        if (!lock.owns_lock()) return "LEMO_DISPATCH 1 unavailable=scheduler_busy";
        entries = queries_.size();
        for (const auto &entry : queries_) {
            if (sampled == query_limit) break;
            ++sampled;
            if (auto query = entry.lock()) queries.push_back(std::move(query));
        }
    }
    std::ostringstream out;
    out << "LEMO_DISPATCH 1 query_entries=" << entries << " sampled_entries=" << sampled
        << " truncated=" << (sampled < entries);
    const auto global = dispatch_budget_.snapshot();
    if (!global) out << "\nglobal unavailable=budget_busy";
    else out << "\nglobal prepared=" << global->prepared_tasks << " prepared_limit=" << global->limits.prepared_tasks
        << " prepared_bytes=" << global->prepared_bytes << " prepared_bytes_limit=" << global->limits.prepared_bytes
        << " sends=" << global->sends << " sends_limit=" << global->limits.sends
        << " send_bytes=" << global->send_bytes << " send_bytes_limit=" << global->limits.send_bytes
        << " worker_sends_limit=" << global->limits.worker_sends
        << " worker_send_bytes_limit=" << global->limits.worker_send_bytes;
    for (const auto &query : queries) {
        const auto state = query->pipeline_snapshot(task_set_limit);
        out << "\nquery " << std::quoted(query->query_);
        if (!state) out << " unavailable=query_busy";
        else out << " unprepared=" << state->unprepared << " preparing=" << state->preparing << " ready=" << state->ready
            << " sampled_tasksets=" << state->tasksets
            << " truncated=" << state->truncated << " dag_handoff=" << state->dag_handoff
            << " stopped=" << state->stopped << " wait_samples=" << state->waits.size()
            << " waits_truncated=" << state->waits_truncated;
        const auto budget = dispatch_budget_.snapshot(query->query_);
        if (!budget) out << " budget_unavailable=budget_busy";
        else out << " prepared=" << budget->query_prepared_tasks << " prepared_limit=" << budget->limits.query_prepared_tasks
            << " prepared_bytes=" << budget->query_prepared_bytes << " prepared_bytes_limit=" << budget->limits.query_prepared_bytes
            << " sends=" << budget->query_sends << " sends_limit=" << budget->limits.query_sends
            << " send_bytes=" << budget->query_send_bytes << " send_bytes_limit=" << budget->limits.query_send_bytes;
        if (!state) continue;
        if (state->offers) {
            const auto &offers = *state->offers;
            const auto age = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now()-offers.at).count();
            out << "\noffers " << std::quoted(query->query_) << " evidence=last_offer age_ms=" << age
                << " workers=" << offers.workers << " available=" << offers.available << " free=" << offers.free;
        }
        for (const auto &wait : state->waits) {
            out << "\nwait " << std::quoted(query->query_) << " stage=" << wait.stage << " round=" << wait.round
                << " task=" << wait.task << " phase=" << (wait.preparation ? "prepare" : "send")
                << " charge_bytes=" << wait.bytes;
            if (!budget) out << " quota_unavailable=budget_busy";
            else if (!wait.bytes) out << " quota_unavailable=charge_unknown";
            else {
                const auto blocked = budget->blockers(wait.preparation,wait.bytes);
                out << " global_count_blocked=" << blocked.global_count << " query_count_blocked=" << blocked.query_count
                    << " global_bytes_blocked=" << blocked.global_bytes << " query_bytes_blocked=" << blocked.query_bytes;
            }
            if (!wait.placement || !wait.placement->observed) out << " placement=unobserved";
            else {
                const auto &p = *wait.placement;
                out << " placement=last_attempt age_ms=" << wait.age_ms << " workers=" << p.workers
                    << " available=" << p.available << " free=" << p.free << " capability_rejections=" << p.capability
                    << " sender_rejections=" << p.sender << " reservation_rejections=" << p.reservation
                    << " balance_wait=" << p.balance_wait;
            }
        }
    }
    return out.str();
}
namespace {
void check(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error("network coordinator: " + message);
}
}
TaskSchedulerQuery::TaskSchedulerQuery(std::string query_id, NetworkOptions settings,
    SchedulingHooks resources, NetworkSchedulingCallbacks hooks, std::unique_ptr<SchedulerBackend> backend,
    std::shared_ptr<SchedulingMutex<std::recursive_mutex>> state_mutex)
    : query_(std::move(query_id)), options_(settings), scheduling_(std::move(resources)), callbacks_(std::move(hooks)),
      backend_(backend ? std::move(backend) : std::make_unique<NetworkSchedulerBackend>(settings.rpc_timeout_ms, scheduling_, settings.task_definition_reuse, settings.broadcast_metadata_reuse)),
      state_mutex_(std::move(state_mutex)) {
    check(bool(state_mutex_), "scheduler requires owner state lock");
    check(!query_.empty(), "scheduler requires query identity");
    check(!scheduling_.discover || (scheduling_.reserve && scheduling_.release && scheduling_.valid && scheduling_.accept && scheduling_.finish_query),
        "incomplete scheduling hooks");
    check(callbacks_.check_cancelled && callbacks_.submit_fenced && callbacks_.acquire_dispatch &&
        (callbacks_.prepare_task || callbacks_.prepare_snapshot) && callbacks_.read_result && callbacks_.confirm_result && callbacks_.event,
        "incomplete network scheduling callbacks");
    check(options_.max_attempts > 0 && options_.max_attempts <= 1000 &&
        options_.max_consecutive_stage_attempts > 0 && options_.max_consecutive_stage_attempts <= uint32_t(INT32_MAX) &&
        options_.max_stage_attempts > 0 && options_.max_stage_attempts <= uint32_t(INT32_MAX) && options_.rpc_timeout_ms > 0 && options_.rpc_timeout_ms <= 60000 &&
        options_.task_timeout_ms >= 0 && options_.task_timeout_ms <= 3600000 && options_.admission_timeout_ms >= 0 &&
        options_.admission_timeout_ms <= 3600000, "invalid retry/timeout settings");
}
TaskSchedulerQuery::DagAccess::DagAccess(std::shared_ptr<TaskSchedulerQuery> query)
    : query_(std::move(query)) {
    auto lock = query_->lock_state();
    ++query_->dag_access_;
}
TaskSchedulerQuery::DagAccess::~DagAccess() {
    if (!query_) return;
    auto lock = query_->lock_state();
    if (!--query_->dag_access_ && query_->wake_scheduler_) query_->wake_scheduler_();
}
bool TaskSchedulerQuery::supports_task(const TaskSpec &spec) {
    auto lock = lock_state();
    return supports_task_locked(spec);
}
uint32_t TaskSchedulerQuery::default_parallelism() {
    auto lock = lock_state();
    return default_parallelism_locked();
}
std::vector<SchedulingNode> TaskSchedulerQuery::worker_snapshot() {
    auto lock = lock_state();
    return backend_->workers();
}
void TaskSchedulerQuery::rebind_job(NetworkSchedulingCallbacks callbacks) {
    std::lock_guard<std::mutex> closing(detach_mutex_);
    auto lock=lock_state();
    check(detached_ && task_sets_.empty() && background_.empty() && background_rpc_.empty(),
        "SQL Job boundary requires detached and drained scheduler");
    check(!result_reads_ && !validation_busy_, "SQL Job boundary retains result work");
    check(!dag_access_, "SQL Job boundary retains DAG handoff");
    check(callbacks.check_cancelled && callbacks.submit_fenced && callbacks.acquire_dispatch &&
        (callbacks.prepare_task || callbacks.prepare_snapshot) && callbacks.read_result && callbacks.confirm_result && callbacks.event,
        "SQL Job has incomplete scheduling callbacks");
    std::shared_ptr<void> subscription;
    auto epoch = std::make_shared<std::atomic<uint64_t>>(0);
    if (callbacks.subscribe_execution) subscription = callbacks.subscribe_execution(
        [wake=wake_scheduler_, dag=dag_wake_, epoch] { ++*epoch; wake(); dag->notify(); });
    execution_epoch_ = std::move(epoch);
    callbacks_=std::move(callbacks);execution_subscription_=std::move(subscription);
    delivered_.clear(); // Undelivered Worker losses belong to the SQL, not the old Job.
    failure_=nullptr;stopped_=false;initialized_=false;dag_handoff_pending_=false;
    task_failures_.clear();
    next_wake_=std::chrono::steady_clock::time_point::max();
    detached_=false;
    {std::lock_guard<std::mutex> inbox(status_mutex_);status_inbox_.clear();accepting_status_=true;}
}
uint64_t TaskSchedulerQuery::last_stage_round(uint32_t stage) {
    auto lock=lock_state();
    const auto found=latest_round_.find(stage);return found==latest_round_.end()?0:found->second;
}
void TaskSchedulerQuery::initialize() {
    auto lock = lock_state();
    check(!initialized_, "scheduler already initialized");
    check(!detached_, "scheduler detached");
    check(transport_pool_ && result_pool_ && wake_scheduler_, "scheduler host not attached");
    initialized_ = true;
    backend_->initialize();
    wake_scheduler_();
}
void TaskSchedulerQuery::record(size_t index, const std::string &state, const std::string &detail,
    std::optional<TaskFailure> failure) {
    auto &attempt = history_.at(index);
    attempt.state = state;
    attempt.detail = failure ? failure->message : detail;
    attempt.failure = std::move(failure);
    callbacks_.event(attempt);
}
bool TaskSchedulerQuery::supports_task_locked(const TaskSpec &spec) const {
    const auto &workers = backend_->workers();
    return std::any_of(workers.begin(), workers.end(), [&](const auto &worker) {
        return worker.alive && worker.schedulable &&
            task_protocol_compatible(spec, worker.task_protocol);
    });
}
uint32_t TaskSchedulerQuery::default_parallelism_locked() const {
    uint64_t slots = 0;
    for (const auto &worker : backend_->workers()) {
        if (worker.alive && worker.schedulable)
            slots = std::min<uint64_t>(UINT32_MAX, slots + worker.slots);
    }
    return static_cast<uint32_t>(std::max<uint64_t>(1, slots));
}
bool TaskSchedulerQuery::uses_task_status_updates(size_t worker) const {
    return backend_->workers().at(worker).task_status_updates;
}
const TaskStatusUpdate *TaskSchedulerQuery::task_status_notice(size_t worker,const TaskIdentity &identity) const {
    const auto found=pushed_status_.find(remote_task_key(identity));
    if(found==pushed_status_.end())return nullptr;
    const auto &node=backend_->workers().at(worker);const auto &sender=found->second.worker;
    return node.endpoint.str()==sender.endpoint.str() && node.incarnation==sender.incarnation && node.registration==sender.registration ?
        &found->second.update : nullptr;
}
bool TaskSchedulerQuery::post_task_status(const SchedulingWorker &worker,const TaskStatusUpdate &update) {
    std::lock_guard<std::mutex> lock(status_mutex_);
    if (!accepting_status_) return false;
    const auto key=worker.endpoint.str()+"|"+worker.incarnation+"|"+worker.registration+"|"+remote_task_key(update.identity);
    const auto found=status_inbox_.find(key);
    if (found!=status_inbox_.end()) {
        if (found->second.update.sequence>=update.sequence || terminal_task_status(found->second.update.state) ||
            (found->second.update.state=="running" && update.state=="queued")) return false;
        found->second={worker,update};
    } else {
        if (status_inbox_.size()>=4096) throw WorkerBusy("query status inbox full; retry notification");
        status_inbox_.emplace(key,PushedStatus{worker,update});
    }
    return true;
}
void TaskSchedulerQuery::consume_task_status() {
    std::vector<PushedStatus> batch;
    bool pending=false;
    {
        std::lock_guard<std::mutex> lock(status_mutex_);
        while(!status_inbox_.empty() && batch.size()<256) {
            auto it=status_inbox_.begin();batch.push_back(std::move(it->second));status_inbox_.erase(it);
        }
        pending=!status_inbox_.empty();
    }
    for (const auto &entry:batch) receive_task_status(entry.worker,entry.update);
    if(pending && wake_scheduler_)wake_scheduler_();
}
bool TaskSchedulerQuery::receive_task_status(const SchedulingWorker &worker,const TaskStatusUpdate &update) {
    auto lock=lock_state();
    if(detached_ || update.identity.query_id!=query_)return false;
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
    manager.queue_task(i);
    return true;
}
void TaskSchedulerQuery::invalidate(const TaskIdentity &identity, const std::string &detail) {
    auto lock = lock_state();
    const auto found = history_index_.find(remote_task_key(identity));
    if (found != history_index_.end()) record(found->second, "invalidated", detail);
}
void TaskSchedulerQuery::retire_stages(const std::set<uint32_t> &stages) {
    auto lock = lock_state();
    for (auto &entry : task_sets_) {
        auto &manager = *entry.second;
        if (!stages.count(manager.execution_.stage_id)) continue;
        manager.send_admission_->close();
        manager.zombie_ = true;
        cancel_results_and_withdraw(manager);
    }
    backend_->cancel_submission_waiters(stages);
    if (wake_scheduler_) wake_scheduler_();
}
void TaskSchedulerQuery::abandon(bool cancelled) {
    auto lock = lock_state();
    stopped_ = true;
    // Fence every queued send and result selection before invoking fallible
    // cancellation/readiness callbacks for any individual TaskSet.
    for (auto &entry : task_sets_) {
        entry.second->send_admission_->close();
        entry.second->zombie_ = true;
    }
    for (auto &entry : task_sets_) cancel_results_and_withdraw(*entry.second);
    backend_->cancel_submission_waiters();
    for (size_t i = 0; i < history_.size(); ++i)
        if (history_[i].state == "running" || history_[i].state == "pending" || history_[i].state == "waiting_capacity")
            record(i, cancelled ? "cancelled" : "abandoned", "query aborted; late results will not be selected");
}
TaskSchedulerQuery::~TaskSchedulerQuery() {
    detach();
}
bool TaskSchedulerQuery::close_query(size_t worker) {
    return backend_->close_query(worker, query_);
}
bool TaskSchedulerQuery::close_query(const SchedulingWorker &worker) {
    return backend_->close_query(worker, query_);
}
void TaskSchedulerQuery::close_queries(std::vector<SchedulingWorker> workers,
    const std::function<void(const SchedulingWorker &,bool,std::exception_ptr)> &observer) {
    {
        auto lock=lock_state();
        check(detached_ && cleanup_pool_ && bool(observer),"query close batch requires detach and observer");
    }
    if(workers.empty())return;
    // Backend and pool remain alive even when the scheduler host has gone away.
    const auto retained=shared_from_this();
    auto signal=std::make_shared<SchedulingEvent>();
    struct Active {size_t index;std::future<bool> reply;};
    std::vector<Active> active;active.reserve(4);
    struct Drain {
        std::vector<Active> &active;
        ~Drain() {for(auto &call:active)if(call.reply.valid())call.reply.wait();}
    } drain{active};
    std::exception_ptr observer_error;
    const auto report=[&](size_t index,bool closed,std::exception_ptr error) {
        try {observer(workers[index],closed,error);}
        catch(...) {if(!observer_error)observer_error=std::current_exception();}
    };
    size_t next=0;
    while(next<workers.size() || !active.empty()) {
        auto seen=signal->version();
        for(size_t i=0;i<active.size();) {
            auto &call=active[i];
            if(!reply_ready(call.reply)){++i;continue;}
            bool closed=false;std::exception_ptr error;
            try {closed=call.reply.get();}catch(...) {error=std::current_exception();}
            report(call.index,closed,error);
            active.erase(active.begin()+i);
        }
        while(next<workers.size() && active.size()<4) {
            const auto index=next++;
            if(workers[index].incarnation.empty())continue;
            try {
                auto work=cleanup_pool_->submit([this,worker=workers[index]] {return close_query(worker);},
                    [signal] {signal->notify();});
                if(!work)throw WorkerBusy("query close queue full; Registry must confirm exit");
                active.push_back({index,std::move(*work)});
            } catch(...) {report(index,false,std::current_exception());}
        }
        if(!active.empty())signal->wait(seen);
    }
    if(observer_error)std::rethrow_exception(observer_error);
}
std::vector<SchedulingWorker> TaskSchedulerQuery::cleanup_workers() const {
    std::vector<SchedulingWorker> result;
    for (const auto &entry : cleanup_workers_) result.push_back(entry.second);
    return result;
}
void TaskSchedulerQuery::withdraw(TaskSetManager &manager) {
    if (scheduling_.task_set_pending)
        scheduling_.task_set_pending(manager.execution_.stage_id, manager.execution_.round, 0);
}
void TaskSchedulerQuery::cancel_results_and_withdraw(TaskSetManager &manager) {
    for (auto &task : manager.tasks_)
        if (task.result_cancellation) task.result_cancellation->cancel();
    clear_result_waiters(manager);
    withdraw(manager);
}
void TaskSchedulerQuery::wait_for_result(TaskSetManager &manager, size_t index, bool confirm) {
    auto &task = manager.tasks_.at(index);
    auto &entry = confirm ? task.confirm_waiter : task.read_waiter;
    auto &queue = confirm ? result_confirm_waiters_ : result_read_waiters_;
    if (!entry) {
        queue.push_back({&manager, index, manager.requests_[index].spec.identity.attempt_id});
        entry = std::prev(queue.end());
    }
    // A notified Task can lose the slot to other already-runnable work. Keep
    // its FIFO position, and let normal admission recheck the actual budget.
    (**entry).notified = false;
}
void TaskSchedulerQuery::cancel_result_wait(TaskSetManager &manager, size_t index, bool confirm) {
    auto &task = manager.tasks_.at(index);
    auto &entry = confirm ? task.confirm_waiter : task.read_waiter;
    if (!entry) return;
    (confirm ? result_confirm_waiters_ : result_read_waiters_).erase(*entry);
    entry.reset();
}
void TaskSchedulerQuery::clear_result_waiters(TaskSetManager &manager) {
    for (size_t i = 0; i < manager.tasks_.size(); ++i) {
        cancel_result_wait(manager, i, false);
        cancel_result_wait(manager, i, true);
        auto &task = manager.tasks_[i];
        if (task.metrics_retry_at) {
            task.prepared_result.reset();
            task.metrics_retry_at.reset();
            if (task.wake_at) {
                manager.deadlines_.erase({*task.wake_at, i});
                task.wake_at.reset();
            }
        }
    }
}
void TaskSchedulerQuery::wake_result_waiters() {
    if (stopped_ || detached_ || failure_ || result_pool_blocked_) return;
    bool queued = false;
    const auto wake = [&](auto &queue, size_t permits, bool confirm) {
        for (auto it = queue.begin(); it != queue.end() && permits;) {
            auto &manager = *it->manager;
            auto &task = manager.tasks_.at(it->index);
            const auto round = latest_round_.find(manager.execution_.stage_id);
            const bool has_hashes = task.candidate && task.candidate->output_hashes;
            const bool eligible = !manager.zombie_ && task.active && task.submitted && !task.selected && (task.candidate || task.result_waiting) &&
                round != latest_round_.end() && round->second == manager.execution_.round &&
                manager.requests_[it->index].spec.identity.attempt_id == it->attempt &&
                (confirm ? has_hashes && task.needs_confirmation() && !task.validating.valid() :
                    !has_hashes && !task.reading_result.valid() && !task.reading_task_result.valid());
            if (!eligible) {
                (confirm ? task.confirm_waiter : task.read_waiter).reset();
                it = queue.erase(it);
                continue;
            }
            // A pending notification consumes a hint, not an execution permit.
            // Repeated releases/turns cannot wake more than the free capacity.
            --permits;
            if (!it->notified) {
                manager.queue_task(it->index);
                it->notified = true;
                queued = true;
            }
            ++it;
        }
    };
    wake(result_read_waiters_, result_read_limit_ - result_reads_, false);
    wake(result_confirm_waiters_, validation_busy_ ? 0 : 1, true);
    if (queued && wake_scheduler_) wake_scheduler_();
}
void TaskSchedulerQuery::announce_pending() {
    if (scheduling_.task_set_pending) for (const auto &entry : task_sets_) {
        const auto &manager = *entry.second;
        scheduling_.task_set_pending(manager.execution_.stage_id, manager.execution_.round,
            manager.zombie_ ? 0 : manager.pending_.size());
    }
}
uint64_t TaskSchedulerQuery::submit_tasks(StageExecutionIdentity execution, std::vector<RemoteTask> requests,
    std::function<RemoteTask(const TaskIdentity &)> materialize) {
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
    manager->materialize_ = std::move(materialize);
    manager->enable_events(options_);
    const auto id = next_task_set_++;
    task_sets_.emplace(id, std::move(manager));
    latest_round_[execution.stage_id] = execution.round;
    announce_pending();
    if (wake_scheduler_) wake_scheduler_();
    return id;
}
std::vector<SchedulingWorker> TaskSchedulerQuery::take_worker_losses() {
    auto lock = lock_state();
    auto &source = returned_losses_;
    auto losses = std::move(source);
    source.clear();
    return losses;
}
std::vector<uint32_t> TaskSchedulerQuery::active_occupancy() const {
    // Retired TaskSets still own resources until terminal status is confirmed.
    std::vector<uint32_t> occupied(backend_->workers().size(), 0);
    for (const auto &entry : task_sets_) for (const auto &active : entry.second->active_by_node_)
        occupied.at(active.first) += active.second;
    return occupied;
}
std::vector<SchedulingCandidate> TaskSchedulerQuery::resource_candidates(const std::vector<uint32_t> &occupied) const {
    std::vector<SchedulingCandidate> candidates;
    candidates.reserve(backend_->workers().size());
    for (size_t n = 0; n < backend_->workers().size(); ++n)
        candidates.push_back({backend_->workers()[n].descriptor(), backend_->workers()[n].alive && backend_->workers()[n].schedulable, occupied[n]});
    return candidates;
}
bool TaskSchedulerQuery::has_pending() const {
    return std::any_of(task_sets_.begin(), task_sets_.end(), [](const auto &entry) {
        return !entry.second->zombie_ && !entry.second->pending_.empty();
    });
}
bool TaskSchedulerQuery::can_place() const {
    if(!has_pending())return false;
    return dispatch_budget_->can_send(query_);
}
void TaskSchedulerQuery::resource_offers(SharedResourceOffers *shared) {
    if (stopped_ || detached_ || failure_ || !can_place()) return;

    auto occupied = active_occupancy();
    std::optional<SharedResourceOffers> snapshot;
    if (!shared && scheduling_.offers) { snapshot.emplace(scheduling_.offers()); shared = &*snapshot; }
    auto candidates = resource_candidates(occupied);
    // An index is always less than its vector size, so SIZE_MAX cannot match.
    constexpr size_t unmatched = std::numeric_limits<size_t>::max();
    std::vector<size_t> shared_indices;
    std::vector<uint32_t> before;
    if (shared) {
        shared_indices.resize(candidates.size(), unmatched);
        for (size_t n = 0; n < candidates.size(); ++n) {
            auto &candidate = candidates[n];
            const auto found = shared->indexed.find(SharedResourceOffers::key(candidate.worker));
            if (found == shared->indexed.end()) {
                candidate.available = false;
                continue;
            }
            const auto &offer = shared->candidates[found->second];
            candidate.available = candidate.available && offer.available;
            // Include reservations from other queries so a local update cannot reopen their slots.
            occupied[n] = std::max(occupied[n], offer.occupied);
            candidate.occupied = occupied[n];
            shared_indices[n] = found->second;
        }
        before = occupied;
    }
    SchedulingOfferBatch offers(std::move(candidates));
    diagnostic_offers_ = OfferSample{offers.candidates().size(),offers.available_workers(),offers.free_workers(),
        std::chrono::steady_clock::now()};
    std::vector<std::shared_ptr<TaskSetManager>> ordered;
    for (const auto &entry : task_sets_) if (!entry.second->zombie_) ordered.push_back(entry.second);
    std::stable_sort(ordered.begin(), ordered.end(), [](const auto &a, const auto &b) {
        return a->execution_.stage_id < b->execution_.stage_id;
    });
    const auto admission_budget = turn_budget_;
    const auto attempts_before = history_.size();
    admitting_ = true;
    try {
        for (auto &manager : ordered) {
            if (!turn_budget_ || offers.empty()) break;
            manager->advance(*this, occupied, offers, turn_budget_);
            if (manager->failure_) break;
        }
    } catch (...) { admitting_ = false; throw; }
    admitting_ = false;
    if (shared) for (size_t n = 0; n < shared_indices.size(); ++n) if (shared_indices[n] != unmatched)
        shared->candidates[shared_indices[n]].occupied += occupied[n] - before[n];
    work_stats_.maximum_turn_steps = std::max<uint64_t>(work_stats_.maximum_turn_steps,
        size_t(256) - turn_budget_);
    announce_pending();
    // Continue exhausted admission rounds only after a successful reservation.
    // A rejected last offer must wait for existing credit/deadline/resource
    // wakeups. Preserve the wakeup when normal progression already used the turn.
    if (wake_scheduler_ && !turn_budget_ &&
        (!admission_budget || history_.size() > attempts_before)) wake_scheduler_();
}
void TaskSchedulerQuery::reclaim_retired_workers() {
    // Loss descriptors are owned values. Keep the old slots until the loss
    // mailbox has crossed the DAG handoff, independently of remote cleanup.
    if (!worker_losses_.empty() || !returned_losses_.empty()) return;
    auto &nodes=backend_->workers();
    if (std::none_of(nodes.begin(),nodes.end(),[](const auto &node){return node.outputs_lost;})) return;
    for(const auto &node:nodes)if(node.outputs_lost && !reported_worker_losses_.count(
        {node.endpoint.str(),node.incarnation,node.registration}))return;
    std::set<size_t> pinned;
    for (const auto &entry:task_sets_) for (const auto &task:entry.second->tasks_) {
        if (task.active || task.selected || task.starting.valid() || task.submitting.valid() ||
            task.reading.valid() || task.reading_result.valid() || task.validating.valid() || task.retiring.valid())
            pinned.insert(task.node);
    }
    std::vector<std::tuple<std::string,std::string,std::string>> retired;
    for (size_t i=0;i<nodes.size();++i) if (nodes[i].outputs_lost && !pinned.count(i))
        retired.emplace_back(nodes[i].endpoint.str(),nodes[i].incarnation,nodes[i].registration);
    if (retired.empty()) return;
    const auto remap=backend_->reclaim_retired(pinned,[&](const auto &mapping) {
        // Allocate all replacement counters before mutating either side.
        std::vector<std::map<size_t,uint32_t>> counters;
        counters.reserve(task_sets_.size());
        for (const auto &entry:task_sets_) {
            std::map<size_t,uint32_t> active;
            for (const auto &item:entry.second->active_by_node_) active.emplace(mapping.at(item.first),item.second);
            counters.push_back(std::move(active));
        }
        size_t index=0;
        for (auto &entry:task_sets_) {
            auto &manager=*entry.second;
            for (auto &task:manager.tasks_) {
                if (task.node<mapping.size()) task.node=mapping[task.node];
                if (task.counted_active) task.counted_node=mapping[task.counted_node];
            }
            manager.active_by_node_=std::move(counters[index++]);
        }
    });
    if (remap.empty()) return;
    for (const auto &key:retired) reported_worker_losses_.erase(key);
}
std::vector<TaskSetEvent> TaskSchedulerQuery::advance() {

    callbacks_.check_cancelled();
    background_rpc_.erase(std::remove_if(background_rpc_.begin(), background_rpc_.end(), [](auto &work) {
        if (!reply_ready(work)) return false;
        try { work.get(); } catch (...) {}
        return true;
    }), background_rpc_.end());
    background_.erase(std::remove_if(background_.begin(), background_.end(), [](auto &work) {
        if (!reply_ready(work)) return false;
        try { work.get(); } catch (...) {} // Optional diagnostics cannot change execution.
        return true;
    }), background_.end());
    reclaim_retired_workers();
    {  backend_->refresh(); }
    consume_task_status();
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
                if (task.node != n) continue;
                if (task.active && !task.selected) manager.queue_task(i);
                if (!task.selected) continue;
                task.selected.reset();
                task.active = false;
                task.submitted = false;
                task.waiting_since = std::chrono::steady_clock::now();
                manager.refresh_task(i);
                manager.queue_task(i);
            }
        }
    }
    auto occupied = active_occupancy();
    SchedulingOfferBatch offers(std::vector<SchedulingCandidate>{});
    const auto before_steps = work_stats_.task_steps;
    turn_budget_ = 256;
    auto &budget = turn_budget_;
    auto next = task_sets_.lower_bound(advance_cursor_);
    if (next == task_sets_.end()) next = task_sets_.begin();
    size_t visited = 0;
    while (next != task_sets_.end() && visited++ < task_sets_.size() && budget) {
        next->second->advance(*this, occupied, offers, budget);
        if (++next == task_sets_.end()) next = task_sets_.begin();
    }
    if (next != task_sets_.end()) advance_cursor_ = next->first;
    work_stats_.maximum_turn_steps = std::max(work_stats_.maximum_turn_steps, work_stats_.task_steps - before_steps);
    if (wake_scheduler_ && budget == 0) wake_scheduler_();
    if (wake_scheduler_) for (auto &entry : task_sets_) if (entry.second->has_work()) { wake_scheduler_(); break; }
    std::vector<TaskSetEvent> events;
    for (auto it = task_sets_.begin(); it != task_sets_.end();) {
        auto &manager = *it->second;
        if (manager.failure_ && !manager.event_emitted_) {
            auto event = *manager.failure_;
            event.task_set = it->first;
            event.results = manager.take_results();
            event.failed_attempts = manager.failed_attempts_;
            event.retried_attempts = manager.retried_attempts_;
            events.push_back(std::move(event));
            manager.event_emitted_ = true;
            withdraw(manager);
        }
        // Preserve one terminal event, then deliver any additional input-loss
        // facts collected during retirement before the manager can be erased.
        for (auto &notice:manager.fetch_failure_notices_) {
            notice.task_set=it->first;events.push_back(std::move(notice));
        }
        manager.fetch_failure_notices_.clear();
        const bool completed = !manager.zombie_ && manager.finished();
        if (completed)
            events.push_back({it->first, manager.execution_, TaskSetEventKind::Completed, manager.take_results(), {}, {}, {}, {}, {},
                manager.failed_attempts_, manager.retried_attempts_});
        if (completed || (manager.zombie_ && !manager.in_flight())) {
            for (const auto &request : manager.requests_) {
                const auto key = remote_task_key(request.spec.identity);
                pushed_status_.erase(key); attempt_locations_.erase(key);
            }
            clear_result_waiters(manager);
            withdraw(manager); it = task_sets_.erase(it);
        } else ++it;
    }
    wake_result_waiters();
    announce_pending();
    return events;
}
void TaskSchedulerQuery::acknowledge_events() {
    auto lock = lock_state();
    if (!dag_handoff_pending_) return;
    dag_handoff_pending_ = false;
    if (wake_scheduler_) wake_scheduler_();
}
std::vector<TaskSetEvent> TaskSchedulerQuery::poll() {
    acknowledge_events();
    auto lock = lock_state();
    callbacks_.check_cancelled();
    if (failure_) std::rethrow_exception(failure_);
    auto events = std::move(delivered_); delivered_.clear();
    for (auto &loss : worker_losses_) returned_losses_.push_back(std::move(loss));
    worker_losses_.clear();
    // Explicit nonblocking observers retain the original consumption contract.
    dag_handoff_pending_ = false;
    if (wake_scheduler_) wake_scheduler_();
    return events;
}
std::vector<TaskSetEvent> TaskSchedulerQuery::wait_events(std::chrono::steady_clock::time_point until) {
    acknowledge_events();
    auto seen = dag_wake_->version();
    for (;;) {
        {
            auto lock = lock_state();
            callbacks_.check_cancelled();
            if (failure_) std::rethrow_exception(failure_);
            if (detached_ || !delivered_.empty() || !worker_losses_.empty()) {
                auto events = std::move(delivered_); delivered_.clear();
                for (auto &loss : worker_losses_) returned_losses_.push_back(std::move(loss));
                worker_losses_.clear();
                dag_handoff_pending_ = !events.empty() || !returned_losses_.empty();
                return events;
            }
        }
        if (std::chrono::steady_clock::now() >= until) return {};
        dag_wake_->wait(seen, until);
    }
}
void TaskSchedulerQuery::drain_work() {
    for (auto &work : background_rpc_) if (work.valid()) work.wait();
    for (auto &work : background_) if (work.valid()) work.wait();
    for (auto &entry : task_sets_) for (auto &task : entry.second->tasks_) {
        if (task.producing.valid()) {
            try { task.producing.get(); } catch (...) {}
        }
        if (task.starting.valid()) {
            try {auto started=task.starting.get();task.request_snapshot=std::move(started.snapshot);task.submitting=std::move(started.reply);}
            catch (...) {}
        }
        if (task.submitting.valid()) task.submitting.wait();
        if (task.reading.valid()) task.reading.wait();
        if (task.validating.valid()) task.validating.wait();
        if (task.reading_result.valid()) task.reading_result.wait();
        if(task.reading_task_result.valid()) {
            task.reading_task_result.wait();entry.second->release_result_read(task,*this);
        }
        if (task.retiring.valid()) task.retiring.wait();
        task.prepared_task.reset();task.prepared_credit.reset();task.send_credit.reset();
    }
}
void TaskSchedulerQuery::detach() {
    std::lock_guard<std::mutex> closing(detach_mutex_);
    {
        auto lock = lock_state();
        detached_ = true;
        {std::lock_guard<std::mutex> inbox(status_mutex_);accepting_status_=false;status_inbox_.clear();}
        // Withdraw readiness, retaining dispatched/unknown reservations.
        for (auto &entry : task_sets_) {
            entry.second->send_admission_->close();
            cancel_results_and_withdraw(*entry.second);
        }
        backend_->cancel_submission_waiters();
        dag_wake_->notify();
    }
    // No pool work can enter Task/Attempt state. The control thread skips a
    // detached context. Serialize repeated joins without holding scheduler state.
    drain_work();
    {
        auto lock = lock_state();
        // Pool callbacks have drained. Release input factories, request/Attempt
        // snapshots and selected handoff copies even if the detached query
        // context remains alive for result consumption or diagnostics.
        // Unknown remote occupancy stays in Registry until close confirmation.
        task_sets_.clear();
        background_.clear();background_rpc_.clear();
        validation_busy_=false;result_reads_=0;
        pushed_status_.clear(); attempt_locations_.clear();
    }
}
TaskSchedulerImpl::TaskSchedulerImpl(DispatchPipelineLimits limits)
    : dispatch_budget_(limits), preparations_(limits.preparation_threads,limits.prepared_tasks),
      senders_(limits.sender_threads,limits.sends), control_([this] { run(); }) {
    dispatch_budget_.set_wake([signal=signal_]{signal->notify_all_queries();});
    for (auto *pool : {&preparations_, &senders_, &transport_, &results_})
        pool->set_capacity_wake([signal=signal_] { signal->notify_all_queries(); });
}
TaskSchedulerImpl::~TaskSchedulerImpl() {
    { std::lock_guard<std::mutex> lock(mutex_); stopping_ = true; }
    signal_->notify();
    if (control_.joinable()) control_.join();
    for (auto &weak : queries_) if (auto query = weak.lock()) {
        {auto lock = query->lock_state();
        query->failure_ = std::make_exception_ptr(std::runtime_error("master scheduler stopped"));}
        query->detach();
    }
}
std::shared_ptr<TaskSchedulerQuery> TaskSchedulerImpl::create_query(std::string query, NetworkOptions options, SchedulingHooks resources,
    NetworkSchedulingCallbacks callbacks, std::unique_ptr<SchedulerBackend> backend) {
    check(bool(backend) || bool(resources.discover), "shared scheduler requires registered workers or an injected nonblocking backend");
    auto context = std::shared_ptr<TaskSchedulerQuery>(new TaskSchedulerQuery(std::move(query), options,
        std::move(resources), std::move(callbacks), std::move(backend), state_mutex_));
    context->transport_pool_ = &transport_; context->result_pool_ = &results_;
    context->preparation_pool_=&preparations_;context->sender_pool_=&senders_;context->dispatch_budget_=&dispatch_budget_;
    context->cleanup_pool_=cleanup_pool_;
    context->wake_scheduler_ = [signal = signal_, ready=context->ready_] { ready->store(true); signal->notify(); };
    if (context->scheduling_.subscribe_changes)
        context->resource_subscription_ = context->scheduling_.subscribe_changes(context->wake_scheduler_);
    if (context->callbacks_.subscribe_execution)
        context->execution_subscription_ = context->callbacks_.subscribe_execution(
            [wake=context->wake_scheduler_, dag=context->dag_wake_, epoch=context->execution_epoch_] {
                ++*epoch;
                wake();
                dag->notify();
            });
    {
        std::lock_guard<std::mutex> lock(mutex_);
        check(!stopping_, "master scheduler stopping");
        const auto prior = query_index_.find(context->query_);
        check(prior == query_index_.end() || prior->second.expired(), "query already attached to master scheduler");
        queries_.push_back(context);
        query_index_[context->query_] = context;
    }
    signal_->notify();
    return context;
}
void TaskSchedulerImpl::status_updates(const SchedulingWorker &worker,const std::vector<TaskStatusUpdate> &updates) {
    std::vector<std::pair<std::shared_ptr<TaskSchedulerQuery>, const TaskStatusUpdate *>> deliveries;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto &update : updates) {
            const auto found = query_index_.find(update.identity.query_id);
            if (found != query_index_.end()) if (auto query = found->second.lock())
                deliveries.emplace_back(std::move(query), &update);
        }
    }
    bool accepted=false;
    try {
        for (const auto &delivery : deliveries)
            if (delivery.first->post_task_status(worker, *delivery.second)) {
                accepted = true; delivery.first->wake_scheduler_();
            }
    } catch (...) {if(accepted)signal_->notify();throw;}
    if(accepted)signal_->notify();
}
void TaskSchedulerImpl::run() {
    SchedulerControlThreadScope observed_thread(this);
    using Clock = std::chrono::steady_clock;
    auto seen = uint64_t(0);
    auto next = Clock::time_point::max();
    while (true) {
        std::vector<std::shared_ptr<TaskSchedulerQuery>> queries;
        signal_->event.wait(seen, next);
        next = Clock::time_point::max();
        const bool all = signal_->all.exchange(false);
        {
            std::unique_lock<std::mutex> lock(mutex_);
            if (stopping_) return;
            for (auto it = queries_.begin(); it != queries_.end();) {
                if (auto query = it->lock()) { queries.push_back(std::move(query)); ++it; }
                else it = queries_.erase(it);
            }
            for (auto it = query_index_.begin(); it != query_index_.end();)
                if (it->second.expired()) it = query_index_.erase(it); else ++it;
        }
        // Spark's TaskSchedulerImpl likewise reads TaskSet state and spends
        // offers under one owner lock. A query cannot lose its FIFO turn merely
        // because another thread is taking its state snapshot.
        std::unique_lock<SchedulingMutex<std::recursive_mutex>> state_lock(*state_mutex_);
        const auto now = Clock::now();
        std::set<TaskSchedulerQuery *> progress;
        for (const auto &query : queries)
            if (query->ready_->exchange(false) || all || query->next_wake_ <= now) progress.insert(query.get());
        std::stable_sort(queries.begin(), queries.end(), [](const auto &a, const auto &b) {
            return a->scheduling_.priority < b->scheduling_.priority;
        });
        for (auto &query : queries) {
            if (!progress.count(query.get())) continue;
            if (!query->initialized_ || query->detached_ || query->stopped_ || query->failure_) continue;
            // The budget is per host round, even when a completion mailbox
            // prevents another progress pass before DAG acknowledgement.
            query->turn_budget_ = 256;
            if (all) query->result_pool_blocked_ = false;
            if (query->dag_access_ || query->dag_handoff_pending_ || !query->delivered_.empty() || !query->worker_losses_.empty()) continue;
            for (auto &entry : query->task_sets_) {
                auto &manager = *entry.second;
                for (auto index : manager.local_waiters_) manager.queue_task(index);
                manager.local_waiters_.clear();
            }
            try {
                auto events = query->advance();
                for (auto &event : events) query->delivered_.push_back(std::move(event));
            } catch (...) { query->failure_ = std::current_exception(); }
            if (query->failure_ || !query->delivered_.empty() || !query->worker_losses_.empty()) query->dag_wake_->notify();
        }
        // Progress every query before spending this round's released capacity.
        // A completed sibling awaiting DAG acknowledgement retains its priority.
        std::unordered_map<const void *, SharedResourceOffers> resource_pools;
        for (auto &query : queries) {
            if (!query->initialized_ || query->detached_ || query->stopped_ || query->failure_ ||
                query->dag_access_ || query->dag_handoff_pending_ || !query->worker_losses_.empty() || !query->can_place()) continue;
            if (std::any_of(query->delivered_.begin(), query->delivered_.end(), [](const auto &event) {
                    return event.kind != TaskSetEventKind::Completed;
                })) continue;
            if (!progress.count(query.get())) query->turn_budget_ = 256;
            try {
                auto &hooks = query->scheduling_;
                SharedResourceOffers *offers = nullptr;
                if (hooks.resource_domain && hooks.offers) {
                    auto found = resource_pools.find(hooks.resource_domain);
                    if (found == resource_pools.end())
                        found = resource_pools.emplace(hooks.resource_domain, hooks.offers()).first;
                    offers = &found->second;
                }
                query->resource_offers(offers);
                // Admission can fail before creating an active Attempt. Its
                // failure still needs the ordinary event collection turn.
                for (const auto &entry : query->task_sets_)
                    if (entry.second->failure_ && !entry.second->event_emitted_) query->wake_scheduler_();
            } catch (...) { query->failure_ = std::current_exception(); query->dag_wake_->notify(); }
        }
        for (auto &query : queries) {
            query->next_wake_ = Clock::time_point::max();
            if (query->initialized_ && !query->detached_ && !query->stopped_ && !query->failure_ &&
                !query->dag_access_ && !query->dag_handoff_pending_ && query->delivered_.empty() && query->worker_losses_.empty()) {
                for (const auto &entry : query->task_sets_) {
                    const auto &deadlines = entry.second->deadlines_;
                    if (!deadlines.empty()) query->next_wake_ = std::min(query->next_wake_, deadlines.begin()->first.first);
                }
            }
            next = std::min(next, query->next_wake_);
        }
    }
}
} // namespace lemo
