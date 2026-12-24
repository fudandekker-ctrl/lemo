#include "lemo/common/environment.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/common/rpc_trace.hpp"
#include "lemo/protocol/log_context.hpp"
#include "lemo/common/startup_trace.hpp"
#include <cstdlib>
#include "lemo/master/task_scheduler.hpp"
#include "lemo/transport/client.hpp"
#include "lemo/common/cancellation.hpp"
#include <stdexcept>
#include <algorithm>
#include <limits>

namespace lemo {
namespace {
void check(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error("network coordinator: " + message);
}
using DeadlineClock = std::chrono::steady_clock;
DeadlineClock::time_point deadline_after(DeadlineClock::time_point begin, int timeout_ms) {
    return timeout_ms == 0 ? DeadlineClock::time_point::max() : begin + std::chrono::milliseconds(timeout_ms);
}
DeadlineClock::time_point deadline_tick(DeadlineClock::time_point deadline) {
    return deadline == DeadlineClock::time_point::max() ? deadline : deadline + std::chrono::nanoseconds(1);
}
// Conservative local queue charge, computed once per logical Task. Shared base
// bytes are charged per entry as well, covering later full-message assembly.
uint64_t dispatch_charge(const RemoteTask &request) {
    uint64_t size=4096;
    const auto add=[&](uint64_t value) {
        check(value<=(std::numeric_limits<uint64_t>::max()-size)/2,"dispatch charge overflow"); size+=value*2;
    };
    const auto schema=[&](const Schema &fields) { for(const auto &f:fields)add(128+f.name.size()); };
    add(request.spec.identity.query_id.size()+request.spec.output_directory.native().size());
    for(const auto &input:request.spec.inputs)add(128+input.path.native().size()+input.uri.size());
    for(const auto &port:request.spec.input_ports)add(64+port.inputs.size()*16);
    for(const auto &port:request.spec.output_ports)add(128+port.key_fields.size()*16);
    if(request.spec.table_output){schema(request.spec.table_output->schema);schema(request.spec.table_output->storage_schema);add(request.spec.table_output->destination.size());}
    if(request.spec.computation_base)add(request.spec.computation_base->encoded_fragment().size());
    else if(const auto *fragment=task_native_fragment(request.spec)) {
        add(fragment->payload.size()*2);schema(fragment->output_schema);
        for(const auto &source:fragment->sources){add(128+source.identity.size());schema(source.schema);}
    }
    for(const auto &file:request.files)add(256+file.owner.host.size()+file.fallback.host.size()+file.key.size()+file.fallback_key.size());
    for(const auto &entry:request.input_sha256)add(128+entry.second.size());
    for (const auto &[index, qualification] : request.input_checks)
        add(256+qualification.tracker.host.size()+qualification.block.producer.query_id.size()+
            qualification.block.incarnation.size()+qualification.block.snapshot.size());
    for(const auto &entry:request.broadcast_inputs)add(256+entry.second.size());
    for (const auto &[endpoint,incarnation] : request.preferred_shuffle_workers)
        add(128+endpoint.size()+incarnation.size());
    for(const auto &domain:request.scan_keys) {
        add(128);schema(domain.schema);
        for(const auto &block:domain.blocks)add(512+block.producer.query_id.size()+block.incarnation.size()+
            block.file.owner.host.size()+block.file.fallback.host.size()+block.file.key.size()+block.file.fallback_key.size()+block.sha256.size());
    }
    check(size<=std::numeric_limits<uint64_t>::max()/2,"dispatch charge overflow");
    return size*2; // source/result ownership while a producer publishes its reply
}
void release_completed(const SchedulingHooks &hooks, const SchedulingWorker &worker, const TaskIdentity &task,
    uint64_t sequence) {
    if (hooks.completed) hooks.completed(worker, task, sequence);
    else if (hooks.release) hooks.release(worker, task);
}
void validate_memory_selection(const RemoteTask &request, const ResultManifest &result,
    const std::vector<std::string> &hashes) {
    check(result.identity == request.spec.identity, "selection identity/operation mismatch");
    validate_result_receipt(request.spec, result);
    const auto digest = [](const std::string &s) { return s.size() == 64 && s.find_first_not_of("0123456789abcdef") == s.npos; };
    check(hashes.size() == result.outputs.size(), "missing output hashes");
    const auto task_key = remote_task_key(result.identity);
    for (size_t i = 0; i < result.outputs.size(); ++i) {
        const auto &file = result.outputs[i];
        check(file.path == std::filesystem::path("/objects") / (task_key +
            output_suffix(file.port, file.partition)), "unexpected selected artifact");
        check(digest(hashes[i]), "invalid output hash");
    }
}
}
TaskSetManager::TaskSetManager(StageExecutionIdentity execution, std::vector<RemoteTask> work)
    : TaskSetManager(master_detail::TaskSetSubmission(execution, std::move(work))) {}
TaskSetManager::TaskSetManager(master_detail::TaskSetSubmission &&submission)
    : requests_(std::move(submission).take_requests()), tasks_(requests_.size()), execution_(submission.execution()) {
    for (size_t i = 0; i < requests_.size(); ++i) {
        unprepared_.insert(i);
    }
}
bool TaskSetManager::finished() const {
    return selected_count_ == tasks_.size();
}
bool TaskSetManager::in_flight() const {
    return !active_.empty() || !producing_.empty();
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

void TaskSetManager::produce(TaskSchedulerQuery &scheduler,size_t &budget) {
    if(zombie_ || scheduler.admitting_)return;
    size_t count=0;
    while(!unprepared_.empty() && budget && count++<64) {
        const auto i=*unprepared_.begin();auto &task=tasks_[i];
        if (materialize_ && !materialized_) {
            const auto identity = requests_[i].spec.identity;
            auto request = materialize_(identity);
            check(request.spec.identity == identity && request.registration.empty(), "materialization changed Task identity/session");
            requests_[i] = std::move(request);
            materialized_ = i;
        }
        if(!task.dispatch_bytes) {
            auto charge=dispatch_charge(requests_[i]);
            check(charge<=std::numeric_limits<uint64_t>::max()/2,"dispatch charge overflow");
            if(!requests_[i].scan_keys.empty() && !scheduler.dispatch_budget_->fits_preparation(charge*2)) {
                requests_[i].scan_keys.clear();
                charge=dispatch_charge(requests_[i]);
                check(charge<=std::numeric_limits<uint64_t>::max()/2,"dispatch charge overflow");
            }
            task.dispatch_bytes=charge*2;
        }
        auto credit=scheduler.dispatch_budget_->prepare(scheduler.query_,task.dispatch_bytes);
        if(!credit)break;
        const auto identity=requests_[i].spec.identity;
        auto source=std::make_shared<RemoteTask>(std::move(requests_[i]));
        source->registration.clear();source->spec.identity.attempt_id=0;
        requests_[i].spec.identity=source->spec.identity;
        auto prepare=scheduler.callbacks_.prepare_task;
        auto prepare_snapshot=scheduler.callbacks_.prepare_snapshot;
        auto work=scheduler.preparation_pool_->submit([source,prepare,prepare_snapshot,identity,charge=task.dispatch_bytes]() mutable {
            std::shared_ptr<const CheckedRemoteTaskSnapshot> checked;
            if (prepare_snapshot && !prepare) checked=std::make_shared<const CheckedRemoteTaskSnapshot>(prepare_snapshot(std::move(*source)));
            auto request=checked ? *checked->task() : prepare(std::move(*source));
            check(request.spec.identity.query_id==identity.query_id && request.spec.identity.stage_id==identity.stage_id &&
                request.spec.identity.task_id==identity.task_id && request.spec.identity.attempt_id==0 && request.registration.empty(),
                "independent preparation changed Task identity/session");
            check(dispatch_charge(request)<=charge,"preparation exceeded reserved request bytes");
            auto snapshot=checked ? checked->task() : std::make_shared<const RemoteTask>(request);
            return PreparedTask{std::move(request),std::move(snapshot),std::move(checked)};
        },completion(i,scheduler));
        if(!work){requests_[i]=std::move(*source);break;}
        task.producing=std::move(*work);task.prepared_credit=std::move(credit);
        materialized_.reset();
        unprepared_.erase(i);
        if (unprepared_.empty()) materialize_ = {};
        producing_.insert(i);--budget;++scheduler.work_stats_.task_steps;
    }
}
void TaskSetManager::consume_produced(size_t index) {
    auto &task=tasks_[index];
    try {
        auto result=task.producing.get();
        requests_[index]=std::move(result.request);task.prepared_task=std::move(result.snapshot);task.prepared_checked=std::move(result.checked);
        producing_.erase(index);
    } catch (...) {producing_.erase(index);task.prepared_credit.reset();throw;}
}
void TaskSetManager::discard_unreserved() {
    if (materialized_) {
        auto &request = requests_[*materialized_];
        const auto identity = request.spec.identity;
        request = RemoteTask{}; request.spec.identity = identity;
        materialized_.reset();
    }
    materialize_ = {};
    unprepared_.clear();pending_.clear();
    for(auto &task:tasks_)if(!task.active && !task.producing.valid()) {
        task.prepared_credit.reset();task.prepared_task.reset();task.prepared_checked.reset();
    }
    for(auto i=producing_.begin();i!=producing_.end();) {
        auto &task=tasks_[*i];
        if(!reply_ready(task.producing)){++i;continue;}
        try{task.producing.get();}catch(...){}
        task.prepared_credit.reset();task.prepared_task.reset();task.prepared_checked.reset();i=producing_.erase(i);
    }
}
void TaskSetManager::enable_events(const NetworkOptions &options) {
    for (auto i : pending_) arm(i, deadline_after(tasks_[i].waiting_since, options.admission_timeout_ms));
}
void TaskSetManager::arm(size_t index, Clock::time_point when) {
    auto &task = tasks_.at(index);
    if (task.wake_at) deadlines_.erase({*task.wake_at, index});
    if (when == Clock::time_point::max()) { task.wake_at.reset(); return; }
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
    if (!task.active && !selected && !zombie_) {
        if(task.prepared_task)pending_.insert(index);
        else if(!task.producing.valid())unprepared_.insert(index);
    } else {pending_.erase(index);unprepared_.erase(index);}
}
void TaskSetManager::remove_running_attempt(size_t index, TaskSchedulerQuery &scheduler,
    std::vector<uint32_t> &occupied, SchedulingOfferBatch &offers) {
    auto &task = tasks_.at(index);
    scheduler.cancel_result_wait(*this, index, false);
    scheduler.cancel_result_wait(*this, index, true);
    check(task.active && occupied.at(task.node) > 0, "running Attempt accounting underflow");
    const auto &node = scheduler.backend_->workers().at(task.node);
    const auto key = remote_task_key(requests_.at(index).spec.identity);
    scheduler.attempt_locations_.erase(key);
    scheduler.pushed_status_.erase(key);
    task.active = false;
    task.submitted = false;
    task.submission_unknown = false;
    --occupied[task.node];
    if (!offers.candidates().empty()) offers.update(task.node, node.alive && node.schedulable, occupied[task.node]);
}
void TaskSetManager::discard_candidate(Task &task) {
    if(task.result_cancellation)task.result_cancellation->cancel();task.result_cancellation.reset();
    task.result_waiting=false;task.result_legacy=false;
    task.candidate.reset();
    task.prepared_result.reset();
    task.metrics_retry_at.reset();
}

void TaskSetManager::release_result_read(Task &task, TaskSchedulerQuery &scheduler) {
    if (!task.result_read_counted) return;
    check(scheduler.result_reads_ > 0, "result read accounting underflow");
    --scheduler.result_reads_; task.result_read_counted = false;
    scheduler.wake_result_waiters();
    if (scheduler.wake_scheduler_) scheduler.wake_scheduler_();
}
void TaskSetManager::release_submission(Task &task) {
    task.send_credit.reset();
}

void TaskSetManager::reschedule(size_t index, TaskSchedulerQuery &scheduler) {
    auto &task = tasks_[index];
    local_waiters_.erase(index);
    if (task.work_queued) return;
    const auto now = Clock::now(), retry = now + std::chrono::milliseconds(5);
    if (task.wake_at) { deadlines_.erase({*task.wake_at, index}); task.wake_at.reset(); }
    if (task.selected || (zombie_ && !task.active)) return;
    if (task.producing.valid()) { if(reply_ready(task.producing))queue_task(index);return; }
    if (!task.active) {
        const auto deadline = task.reselecting ? task.deadline :
            deadline_after(task.waiting_since, scheduler.options_.admission_timeout_ms);
        auto when=deadline > now ? deadline : retry;
        if(task.reselecting && task.next_submit>now)when=std::min(when,task.next_submit);
        if(task.balance_wait_until && *task.balance_wait_until>now)when=std::min(when,*task.balance_wait_until);
        arm(index, when); return;
    }
    // Future readiness is delivered after its immutable reply is installed.
    // A callback may already be in the mailbox before the future is assigned.
    if (task.starting.valid() || task.submitting.valid() || task.reading.valid() || task.reading_result.valid() || task.reading_task_result.valid() || task.validating.valid() || task.retiring.valid()) {
        if (reply_ready(task.starting) || reply_ready(task.submitting) || reply_ready(task.reading) ||
            reply_ready(task.reading_result) || reply_ready(task.reading_task_result) || reply_ready(task.validating) || reply_ready(task.retiring)) queue_task(index);
        else if(!task.submitted) {
            // Only an unsent definition waiter gets this Task-local deadline;
            // an in-flight RPC retains its original transport/unknown lifecycle.
            const auto deadline=scheduler.backend_->submission_wait_deadline(requests_[index].spec.identity);
            if(deadline)arm(index,*deadline);
        }
        return;
    }
    if (zombie_) {
        if (!task.cancel_sent || !scheduler.uses_task_status_updates(task.node)) arm(index, retry);
        else arm(index, task.deadline > now ? deadline_tick(task.deadline) : retry);
        return;
    }
    if (task.submission_unknown) {
        if (task.next_status > now) arm(index, std::min(task.next_status, deadline_tick(task.deadline)));
        else if (!task.cancel_sent || !scheduler.uses_task_status_updates(task.node) ||
            (scheduler.task_status_notice(task.node, requests_[index].spec.identity) &&
             terminal_task_status(scheduler.task_status_notice(task.node, requests_[index].spec.identity)->state))) local_waiters_.insert(index);
        else arm(index, deadline_tick(task.deadline));
        return;
    }
    if (!task.submitted) {
        if (task.next_submit > now) {
            // A full preparation budget leaves the reservation active. Unlike
            // pending tasks it will not be revisited by the next offer pass.
            if (task.permit_wait) local_waiters_.insert(index);
            arm(index, std::min(task.next_submit, task.deadline));
        }
        else { local_waiters_.insert(index); arm(index, task.deadline > now ? task.deadline : retry); }
        return;
    }
    if (task.candidate || task.result_waiting) {
        if (task.metrics_retry_at && now < *task.metrics_retry_at) { arm(index, *task.metrics_retry_at); return; }
        if(task.result_waiting && task.next_status>now){arm(index,task.next_status);return;}
        if (!task.read_waiter && !task.confirm_waiter) local_waiters_.insert(index);
        return;
    }
    if (scheduler.uses_task_status_updates(task.node)) {
        const auto *notice = scheduler.task_status_notice(task.node, requests_[index].spec.identity);
        if (notice && terminal_task_status(notice->state)) {
            if (task.next_status > now) arm(index, task.next_status);
            else local_waiters_.insert(index);
        }
        else arm(index, task.deadline > now ? deadline_tick(task.deadline) : retry);
    } else {
        auto when = task.next_status > now ? task.next_status : retry;
        if (task.deadline > now) when = std::min(when, deadline_tick(task.deadline));
        arm(index, when);
    }
}
std::vector<size_t> TaskSetManager::take_work(TaskSchedulerQuery &scheduler, SchedulingOfferBatch &offers, size_t &budget) {
    std::vector<size_t> work;
    if (scheduler.admitting_) {
        // Admission is bounded by actual preparation/dispatch permits. Never
        // reserve every pending task merely to enforce FIFO priority.
        if (offers.empty()) return work;
        size_t permits = budget;
        for (auto i : pending_) { if (!permits) break; --permits; work.push_back(i); }
        budget -= work.size();
        return work;
    }

    const auto limit = std::min<size_t>(64, budget);
    for (const auto &event : inbox_->take(limit)) {
        const auto &task = tasks_[event.first];
        if ((task.active || task.producing.valid()) && !task.selected && requests_[event.first].spec.identity.attempt_id == event.second)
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
std::vector<ResultManifest> TaskSetManager::take_results() {
    // A single terminal event owns the payloads. Retiring a failed set
    // still needs the selected markers for accounting and Worker loss.
    std::vector<ResultManifest> result;
    result.reserve(selected_count_);
    for (auto &task : tasks_) if (task.selected) result.push_back(std::move(*task.selected));
    return result;
}
void TaskSetManager::fail(TaskFailureKind kind, const std::string &detail, size_t task, std::optional<uint32_t> input, bool terminal, std::optional<TaskFailure> failure) {
    if (zombie_) return;
    if (kind==TaskFailureKind::FetchFailed && !terminal) tasks_.at(task).fetch_failure_reported=true;
    send_admission_->close();
    zombie_ = true;
    for(auto &state:tasks_)if(state.result_cancellation)state.result_cancellation->cancel();
    failure_ = TaskSetEvent{0, execution_, kind == TaskFailureKind::FetchFailed && !terminal ? TaskSetEventKind::FetchFailed : TaskSetEventKind::Failed,
        {}, {kind}, detail, requests_.at(task), input, std::move(failure)};
}
void TaskSetManager::observe_fetch_failure(size_t index, const RemoteStatus &status, TaskSchedulerQuery &scheduler) {
    if (status.state!="fetch_failed" || !failure_ || failure_->kind!=TaskSetEventKind::FetchFailed ||
        scheduler.stopped_ || tasks_.at(index).fetch_failure_reported) return;
    validate_remote_status(status);
    const auto &request=requests_.at(index);
    check(status.failed_input() && *status.failed_input()<request.files.size(),"invalid retired failed input index");
    tasks_[index].fetch_failure_reported=true;
    const auto &node=scheduler.backend_->workers().at(tasks_[index].node);
    if (!node.alive || node.outputs_lost ||
        (scheduler.scheduling_.valid && !scheduler.scheduling_.valid(node.descriptor()))) return;
    fetch_failure_notices_.push_back({0,execution_,TaskSetEventKind::FetchFailureNotice,{},
        {TaskFailureKind::FetchFailed},status.detail(),request,status.failed_input(),status.failure});
}
void TaskSetManager::retire(TaskSchedulerQuery &scheduler, std::vector<uint32_t> &occupied, SchedulingOfferBatch &offers, size_t &budget) {
    scheduler.withdraw(*this);
    discard_unreserved();
    auto &nodes = scheduler.backend_->workers();
    if (!retirement_started_) {
        retirement_started_ = true;
        scheduler.backend_->cancel_submission_waiters({execution_.stage_id});
        for(auto &state:tasks_)if(state.result_cancellation)state.result_cancellation->cancel();
        scheduler.clear_result_waiters(*this);
        for (auto i : runnable_) tasks_[i].work_queued = false;
        runnable_.clear(); deadlines_.clear(); pending_.clear();
        for (auto i : active_) {
            if (tasks_[i].deadline == Clock::time_point::max())
                tasks_[i].deadline = deadline_after(Clock::now(), std::max({30000, scheduler.options_.rpc_timeout_ms * 8, scheduler.options_.admission_timeout_ms}));
            tasks_[i].wake_at.reset(); queue_task(i);
        }
    }
    const auto work = take_work(scheduler, offers, budget);
    for (auto i : work) {
        ++scheduler.work_stats_.task_steps;
        auto &task = tasks_[i];
        if (!task.active || task.selected) continue;
        const auto &request = requests_[i];
        try {
            {
                // An old-round operation must finish before cancellation/status
                // reconciliation. Never reinterpret its reply as new-round work.

                if (task.starting.valid()) {
                    if (!reply_ready(task.starting)) continue;
                    try { auto started=task.starting.get();task.request_snapshot=std::move(started.snapshot);task.submitting=std::move(started.reply); }
                    catch (...) { release_submission(task); }
                }
                if (task.submitting.valid()) {
                    if (!reply_ready(task.submitting)) continue;
                    try {
                        const auto outcome = task.submitting.get();
                        if (outcome == 0) task.submitted = true;
                        else if (outcome == 1) task.submission_started = false;
                    } catch (...) {}
                    release_submission(task);
                }
                if (task.reading.valid()) {
                    if (!reply_ready(task.reading)) continue;
                    try { const auto status=task.reading.get();observe_fetch_failure(i,status,scheduler); }
                    catch (...) {}
                }
                if (task.reading_result.valid()) {
                    if (!reply_ready(task.reading_result)) continue;
                    release_result_read(task, scheduler);
                    try { task.reading_result.get(); } catch (...) {}
                }
                if(task.reading_task_result.valid()) {
                    if(!reply_ready(task.reading_task_result))continue;
                    release_result_read(task,scheduler);
                    try{task.reading_task_result.get();}catch(...){}
                }
                if (task.validating.valid()) {
                    if (!reply_ready(task.validating)) continue;
                    try { task.validating.get(); } catch (...) {}
                    scheduler.validation_busy_ = false;
                    scheduler.wake_result_waiters();
                }
                // Retain the future until the transport closure exits, even
                // past the task deadline. Erasing a retired manager while a
                // custom Backend call still owns its lifetime is unsafe.
                if (task.retiring.valid() && !reply_ready(task.retiring)) continue;
                discard_candidate(task);
                // No send, or an authoritative rejection with no earlier unknown
                // submission, needs no remote cancellation or terminal notice.
                if (!task.submitted && !task.submission_started) {
                    if (scheduler.scheduling_.release)
                        scheduler.scheduling_.release(nodes[task.node].descriptor(), request.spec.identity);
                    remove_running_attempt(i, scheduler, occupied, offers);
                    scheduler.record(task.history_index, "cancelled", "Stage Attempt retired before Worker admission");
                    continue;
                }
                if (std::chrono::steady_clock::now() > task.deadline ||
                    (scheduler.scheduling_.valid && !scheduler.scheduling_.valid(nodes[task.node].descriptor())))
                    throw NetworkError("retired Attempt termination unknown");
                std::string observed_state;uint64_t observation_sequence=0;
                if(scheduler.uses_task_status_updates(task.node)) {
                    if(task.retiring.valid()) {task.retiring.get();task.cancel_sent=true;}
                    if(!task.cancel_sent) {
                        task.retiring = scheduler.backend_->retire_async(task.node, request.spec.identity, false, completion(i, scheduler));
                        continue;
                    }
                    const auto *notice=scheduler.task_status_notice(task.node,request.spec.identity);
                    if(!notice || !terminal_task_status(notice->state))continue;
                    if(notice->state=="fetch_failed" && failure_ && failure_->kind==TaskSetEventKind::FetchFailed &&
                        !task.fetch_failure_reported) {
                        // A pushed label contains no input identity. Fetch the
                        // immutable terminal Status before forwarding a loss.
                        task.reading=scheduler.backend_->status_async(task.node,request.spec.identity,completion(i,scheduler));
                        continue;
                    }
                    observed_state=notice->state;observation_sequence=notice->sequence;
                } else {
                if (!task.retiring.valid()) {
                    task.retiring = scheduler.backend_->retire_async(task.node, request.spec.identity, true, completion(i, scheduler));
                    continue;
                }
                if (!reply_ready(task.retiring)) continue;
                const auto status=task.retiring.get();validate_remote_status(status);
                observe_fetch_failure(i,status,scheduler);
                observed_state=status.state;observation_sequence=status.observation_sequence;
                }
                if (observed_state == "queued" || observed_state == "running") continue;
                check(observed_state == "succeeded" || observed_state == "failed" || observed_state == "fetch_failed" ||
                    observed_state == "cancelled" || observed_state == "lost", "invalid retired Attempt status");
                release_completed(scheduler.scheduling_, nodes[task.node].descriptor(), request.spec.identity, observation_sequence);
                remove_running_attempt(i, scheduler, occupied, offers);
                scheduler.record(task.history_index, "cancelled", "Stage Attempt retired; late result ignored");
                continue;
            }
        } catch (const WorkerBusy &) {
            // Local/remote admission rejection does not prove Attempt loss.
            // Keep its reservation and retry retirement on the next turn.
        } catch (const NetworkError &) {
            // Unknown termination retains the global reservation. A direct
            // backend quarantines this node, so its capacity is not reused.
            if (!scheduler.scheduling_.discover) nodes[task.node].alive = false;
            remove_running_attempt(i, scheduler, occupied, offers);
            scheduler.record(task.history_index, "abandoned", "retired Attempt termination unknown; reservation retained");
        }
    }
    finish_work(work, scheduler);
}
void TaskSetManager::advance(TaskSchedulerQuery &scheduler, std::vector<uint32_t> &occupied, SchedulingOfferBatch &offers, size_t &budget) {
    if (zombie_) { retire(scheduler, occupied, offers, budget); return; }
    produce(scheduler,budget);
    check(scheduler.latest_round_.at(execution_.stage_id) == execution_.round, "stale TaskSet cannot select output");
    auto &manager = *this;
    auto &backend_ = scheduler.backend_;
    auto &nodes_ = backend_->workers();
    auto &scheduling_ = scheduler.scheduling_;
    auto &options_ = scheduler.options_;
    auto &callbacks_ = scheduler.callbacks_;
    auto &next_attempt_ = scheduler.next_attempt_;
    auto &history_ = scheduler.history_;

    auto record = [&](size_t index, const std::string &state, const std::string &detail = std::string{},
        std::optional<TaskFailure> failure = {}) {
        if (state == "lost" || state == "failed" || state == "fetch_failed" || state == "invalid_result")
            ++failed_attempts_;
        scheduler.record(index, state, detail, std::move(failure));
    };
    auto &requests = manager.requests_;
    auto &running = manager.tasks_;
    auto lose = [&](size_t i, const std::string &detail, std::optional<TaskFailure> failure = {}) {
        auto &state = running[i];
        // All pending replies are ready before lose() is reachable. Discard
        // them by Attempt identity, including a validity race after refresh;
        // never let a retry inherit an old submit/status/validation reply.
        if (state.submitting.valid()) { try { state.submitting.get(); } catch (...) {} }
        if (state.retiring.valid()) { try { state.retiring.get(); } catch (...) {} }
        release_submission(state);
        if (state.reading.valid()) { try { state.reading.get(); } catch (...) {} }
        if (state.reading_result.valid()) {
            release_result_read(state, scheduler);
            try { state.reading_result.get(); } catch (...) {}
        }
        if(state.reading_task_result.valid()) {
            release_result_read(state,scheduler);try{state.reading_task_result.get();}catch(...){}
        }
        if (state.validating.valid()) {
            try { state.validating.get(); } catch (...) {}
            scheduler.validation_busy_ = false;
            scheduler.wake_result_waiters();
        }
        discard_candidate(state);
        state.prepared_task.reset();state.prepared_checked.reset();state.prepared_credit.reset();
        // Registered membership owns Worker liveness. An unknown RPC outcome
        // retires this Attempt, not the still-registered Worker. Its old slot
        // remains charged by the authoritative reservation below.
        if (!scheduling_.discover) nodes_[state.node].alive = false;
        // Unknown completion retains the global reservation until query close
        // or membership expiry. Do not make capacity available speculatively.
        if (scheduling_.discover && !state.submission_unknown) {
            {
                scheduler.background_rpc_.push_back(backend_->retire_async(state.node, requests[i].spec.identity, false, scheduler.wake_scheduler_));
            }
        }
        state.reselecting=false;state.rejected_worker.reset();
        state.permit_wait.reset();
        state.waiting_since=std::chrono::steady_clock::now();
        remove_running_attempt(i, scheduler, occupied, offers);
        record(state.history_index, "lost", detail, failure);
        const TaskFailureReason reason{TaskFailureKind::ExecutorLost};
        ++state.failures;
        auto &failures = scheduler.task_failures_[{execution_.stage_id, requests[i].spec.identity.task_id}];
        ++failures;
        if (!reason.retry_task() || failures >= options_.max_attempts)
            fail(TaskFailureKind::ExecutorLost, "attempt limit reached for task " + std::to_string(i), i, {}, false, std::move(failure));
    };
    auto work = take_work(scheduler, offers, budget);
    size_t visited = 0;
    struct RefundAdmissionBudget {
        size_t &budget;
        const size_t &visited;
        size_t reserved;
        bool admission;
        ~RefundAdmissionBudget() {if(admission)budget+=reserved-visited;}
    } refund{budget,visited,work.size(),scheduler.admitting_};
    for (auto i : work) {
        ++visited;
        ++scheduler.work_stats_.task_steps;
        callbacks_.check_cancelled();
        auto &state = running[i];
        if (zombie_) break;
        if (state.selected) continue;
        if(!state.submitted)backend_->expire_submission_waiter(requests[i].spec.identity);
        if (state.producing.valid()) {
            if(!reply_ready(state.producing))continue;
            consume_produced(i);
            if(!scheduler.admitting_)continue;
        }
        if (state.starting.valid()) {
            if(!reply_ready(state.starting))continue;
            try {
                auto started=state.starting.get();state.request_snapshot=std::move(started.snapshot);
                state.submitting=std::move(started.reply);
            } catch (const WorkerBusy &) {
                // An admission dependency is busy. No Worker rejected this
                // Task, so retain the exact pending binding and retry it.
                state.submission_started=false;
                state.next_submit=Clock::now()+std::chrono::milliseconds(50);
                continue;
            } catch(const NetworkError &error) {lose(i,error.what());continue;}
        }
        // Pending operations retain their exact Attempt and reservation. No
        // control-thread wait and no retry can reuse their mutable request.

        if (state.submitting.valid() && !reply_ready(state.submitting)) continue;
        if (state.retiring.valid() && !reply_ready(state.retiring)) continue;
        if (state.reading.valid() && !reply_ready(state.reading)) continue;
        if (state.reading_result.valid() && !reply_ready(state.reading_result)) continue;
        if(state.active && nodes_[state.node].outputs_lost && state.result_cancellation)state.result_cancellation->cancel();
        if (state.reading_task_result.valid() && !reply_ready(state.reading_task_result)) continue;
        if (state.validating.valid() && !reply_ready(state.validating)) continue;
        if (state.active && nodes_[state.node].outputs_lost) {
            // lose() drains all ready replies and releases local pipeline permits;
            // membership loss must not maintain a second partial drain sequence.
            lose(i, "Worker membership/session confirmed lost");
            continue;
        }
        auto &request = requests[i];
        if (state.permit_wait && (*state.permit_wait != scheduler.execution_epoch_->load() ||
                                  Clock::now() >= state.next_submit)) {
            state.permit_wait.reset();
            state.next_submit = {};
        }
        if (!state.active) {
            if(state.reselecting) {
                check(Clock::now()<state.deadline,"worker capacity wait deadline exceeded");
                if(Clock::now()<state.next_submit)continue;
            }
            if (!scheduler.admitting_) {
                if (scheduling_.discover) check(options_.admission_timeout_ms==0 || (state.reselecting ? Clock::now()<state.deadline :
                    Clock::now()-state.waiting_since<std::chrono::milliseconds(options_.admission_timeout_ms)),
                    "cluster capacity wait deadline exceeded");
                continue;
            }
            if(!state.prepared_task)continue;
            check(state.reselecting || state.tries < options_.max_attempts, "attempt limit reached");
            auto &attempt = next_attempt_[{request.spec.identity.stage_id, request.spec.identity.task_id}];
            check(attempt < std::numeric_limits<uint32_t>::max(), "task attempt identity exhausted");
            if (!state.reselecting) {
                request.spec.identity.attempt_id = attempt;
                state.permit_retry_used = false;
            }
            SchedulingReadiness readiness;
            {
                readiness.ready=[&](const SchedulingWorker &worker) {
                    return scheduler.dispatch_budget_->can_send(scheduler.query_,state.dispatch_bytes,worker);
                };
                readiness.wait_for_balance=!state.balance_wait_until || Clock::now()<*state.balance_wait_until;
                if (!request.preferred_shuffle_workers.empty()) {
                    readiness.preferred=[&](const SchedulingWorker &worker) {
                        const auto key=std::make_pair(worker.endpoint.str(),worker.incarnation);
                        const auto &preferred=request.preferred_shuffle_workers;
                        return std::binary_search(preferred.begin(),preferred.end(),key);
                    };
                }
            }
            const auto different_target=[&](const SchedulingWorker &worker) {
                const auto &old=state.rejected_worker;
                return !old || worker.endpoint.str()!=old->endpoint.str() || worker.incarnation!=old->incarnation ||
                    worker.registration!=old->registration;
            };
            // File formats belong to this request, independent of how many
            // candidates we inspect during placement or busy reselection.
            const auto *native_storage = lemo::get_environment("LEMO_WORKER_SHUFFLE_NATIVE_STORAGE_ENABLED");
            const bool needs_duckdb = (native_storage && std::string_view(native_storage) == "1") ||
                std::any_of(request.files.begin(), request.files.end(),
                    [](const auto &file) { return file.format == ShuffleFormat::DuckDB; });
            const auto *native_copy = lemo::get_environment("LEMO_WORKER_SHUFFLE_NATIVE_COPY_ENABLED");
            const bool multipart = !needs_duckdb && ((native_copy && std::string_view(native_copy) == "1") ||
                std::any_of(request.files.begin(), request.files.end(),
                    [](const auto &file) { return !file.parquet_parts.empty(); }));
            const auto protocol_ok = [&](uint32_t version) {
                if (needs_duckdb) return version >= 14;
                if (multipart) return version>=13;
                return request.shuffle_reads.empty() || !version || version>=12;
            };
            const bool alternative=state.rejected_worker && std::any_of(offers.candidates().begin(),offers.candidates().end(),
                [&](const SchedulingCandidate &candidate) {
                    return candidate.available && candidate.occupied<candidate.worker.slots && different_target(candidate.worker) &&
                        task_protocol_compatible(request.spec,candidate.worker.task_protocol) &&
                        protocol_ok(candidate.worker.remote_protocol) &&
                        scheduler.dispatch_budget_->can_send(scheduler.query_,state.dispatch_bytes,candidate.worker);
                });
            PlacementObservation observation;
            const auto placement = reserve_worker(offers, i + state.tries,
                request.spec.identity, scheduling_, [&](const SchedulingWorker &worker) {
                    return (!alternative || different_target(worker)) && task_protocol_compatible(request.spec, worker.task_protocol) &&
                        protocol_ok(worker.remote_protocol);
                },std::move(readiness),&observation);
            if (!placement) placement_wait_ = PlacementWait{i,state.prepared_task,observation,Clock::now()};
            else placement_wait_.reset();

            const auto selected = placement.value_or(nodes_.size());
            if (!scheduling_.discover) {
                check(std::any_of(nodes_.begin(), nodes_.end(), [](const auto &node) { return node.alive; }), "no live workers remain");
                check(std::any_of(nodes_.begin(), nodes_.end(), [&](const auto &node) {
                    return node.alive && node.schedulable && task_protocol_compatible(request.spec,node.task_protocol) &&
                        protocol_ok(node.remote_protocol);
                }), "no compatible live workers support Task protocol");
            }
            if (selected == nodes_.size()) {
                // Do not turn faster Submit replies into permanently heavier
                // execution placement. No reservation is held during this grace.
                if(!state.balance_wait_until)
                    state.balance_wait_until=Clock::now()+std::chrono::milliseconds(50);
                if (scheduling_.discover) check(options_.admission_timeout_ms==0 || (state.reselecting ? Clock::now()<state.deadline :
                    Clock::now()-state.waiting_since<std::chrono::milliseconds(options_.admission_timeout_ms)),
                    "cluster capacity wait deadline exceeded");
                break; // A rejected offer does not probe every pending partition.
            }
            {
                state.send_credit=scheduler.dispatch_budget_->send(scheduler.query_,state.dispatch_bytes,nodes_[selected].descriptor());
                check(bool(state.send_credit),"dispatch credits changed during single-owner placement");
            }
            state.balance_wait_until.reset();
            state.node = selected; state.cancel_sent=false;state.submission_started=false;state.request_snapshot.reset(); state.next_status = {}; if(!state.reselecting)++attempt;
            request.registration = nodes_[selected].registration;
            request.log_context = {scheduling_.request_id, execution_.round, scheduling_.master_session, scheduling_.trace_parent};
            const auto cleanup_worker = nodes_[selected].descriptor();
            scheduler.cleanup_workers_.emplace(std::make_tuple(cleanup_worker.endpoint.str(),
                cleanup_worker.incarnation, cleanup_worker.registration), cleanup_worker);

            if(!state.reselecting) {
                if (state.tries) ++retried_attempts_;
                ++state.tries;
                state.history_index = history_.size();
                history_.push_back({request.spec.identity, nodes_[selected].endpoint, "pending", {}, execution_.round,
                    nodes_[selected].incarnation, nodes_[selected].registration, nodes_[selected].worker_id});
            } else {
                // The old target explicitly never admitted this Attempt. Only
                // its pending binding moves; no executing identity is recycled.
                auto &pending=history_.at(state.history_index);
                pending.worker=nodes_[selected].endpoint;pending.incarnation=nodes_[selected].incarnation;
                pending.registration=nodes_[selected].registration;pending.worker_id=nodes_[selected].worker_id;
            }
            const auto key = remote_task_key(request.spec.identity);
            scheduler.history_index_[key] = state.history_index;
            scheduler.attempt_locations_[key] = {this, i};
            record(state.history_index, "pending");

            if (scheduling_.dispatched) scheduling_.dispatched(request.spec.identity, nodes_[selected].descriptor(),
                std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - state.waiting_since).count(), execution_.round);
            state.active = true; ++occupied[selected];
            offers.update(selected, nodes_[selected].alive && nodes_[selected].schedulable, occupied[selected]);
            if(!state.reselecting)
                state.deadline = deadline_after(Clock::now(), options_.admission_timeout_ms);
            state.prepared_credit.reset();
            queue_task(i);
            continue;
        }
        if (state.submission_unknown) {
            // Submit may have run even when both acknowledgements were lost.
            // Keep the original Attempt routable until its terminal notice (or
            // legacy Status) proves that Registry may release its reservation.
            if (state.retiring.valid() && !reply_ready(state.retiring)) continue;
            const auto *notice = scheduler.uses_task_status_updates(state.node) ?
                scheduler.task_status_notice(state.node, request.spec.identity) : nullptr;
            if (notice && terminal_task_status(notice->state)) {
                // A fenced terminal notice is sufficient even when Cancel's
                // acknowledgement was lost. Drain its closure before removal.
                if (state.retiring.valid()) {
                    try { state.retiring.get(); }
                    catch (const NetworkError &) {}
                    catch (const WorkerBusy &) {}
                }
                release_completed(scheduling_, nodes_[state.node].descriptor(), request.spec.identity, notice->sequence);
                lose(i, "submit unknown; original Attempt termination confirmed");
                continue;
            }
            if (Clock::now() > state.deadline) {
                lose(i, "submit unknown; termination confirmation deadline exceeded");
                continue;
            }
            if (Clock::now() < state.next_status) continue;
            try {
                std::string terminal;
                uint64_t sequence = 0;
                const bool pushed = scheduler.uses_task_status_updates(state.node);
                if (state.retiring.valid()) {
                    if (!reply_ready(state.retiring)) continue;
                    const auto status = state.retiring.get();
                    if (!pushed) {
                        validate_remote_status(status);
                        terminal = status.state; sequence = status.observation_sequence;
                    }
                    state.cancel_sent = true;
                } else if (!state.cancel_sent || !pushed) {
                    state.retiring = backend_->retire_async(state.node, request.spec.identity, !pushed, completion(i, scheduler));
                    continue;
                }
                if (pushed) {
                    const auto *notice = scheduler.task_status_notice(state.node, request.spec.identity);
                    if (notice) { terminal = notice->state; sequence = notice->sequence; }
                }
                if (!terminal.empty() && terminal_task_status(terminal)) {
                    release_completed(scheduling_, nodes_[state.node].descriptor(), request.spec.identity, sequence);
                    lose(i, "submit unknown; original Attempt termination confirmed");
                } else if (!pushed) state.next_status = Clock::now() + std::chrono::milliseconds(50);
            } catch (const WorkerBusy &) {
                state.next_status = Clock::now() + std::chrono::milliseconds(50);
            } catch (const NetworkError &) {
                // Cancellation failure is still unknown, never release capacity.
                state.next_status = Clock::now() + std::chrono::milliseconds(50);
            }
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
            {
                if (!state.submitting.valid()) {
                    const auto worker=nodes_[state.node].descriptor();
                    if(!state.send_credit)state.send_credit=scheduler.dispatch_budget_->send(scheduler.query_,state.dispatch_bytes,worker);
                    if(!state.send_credit)continue;
                    auto source=state.request_snapshot ? state.request_snapshot : state.prepared_task;
                    auto checked=state.prepared_checked;
                    check(bool(source),"pipeline request template missing");
                    auto send=backend_->owned_submission_until(selected,state.deadline);auto validate=callbacks_.validate_worker;
                    auto admit=callbacks_.admit_attempt;const auto rejected=state.rejected_worker;
                    const auto identity=request.spec.identity;const auto registration=request.registration;
                    const auto log_context=request.log_context;
                    auto acquire=callbacks_.acquire_dispatch;auto gate=send_admission_;
                    auto epoch = scheduler.execution_epoch_;
                    auto completed=completion(i,scheduler);
                    auto work=scheduler.sender_pool_->submit([source,checked,send,validate,admit,rejected,worker,identity,registration,log_context,acquire,gate,completed,epoch,i]() mutable {
                        std::shared_ptr<const RemoteTask> snapshot;
                        if (checked) {
                            check(checked->task()->spec.identity.query_id==identity.query_id &&
                                checked->task()->spec.identity.stage_id==identity.stage_id &&
                                checked->task()->spec.identity.task_id==identity.task_id,
                                "checked preparation differs from Attempt Task");
                            auto candidate=checked->bind_attempt(identity.attempt_id,registration,log_context);
                            if(validate)validate(candidate.task(),worker);
                            if(admit)admit(candidate.task(),worker,rejected);
                            snapshot=std::move(candidate).finish();
                        } else {
                            auto request=*source;request.spec.identity=identity;request.registration=registration;request.log_context=log_context;
                            if(validate)validate(request,worker);
                            if(admit)admit(request,worker,rejected);
                            snapshot=std::make_shared<const RemoteTask>(make_remote_task_snapshot(std::move(request)));
                        }
                        auto reply = send(snapshot, [gate, acquire, epoch, i, attempt=identity.attempt_id] {
                            // Sample before try_lock: unlock can precede both
                            // the rejection callback and the next scheduler turn.
                            const auto seen = epoch->load();
                            return gate->acquire(acquire(), i, attempt, seen);
                        }, [completed] { completed(); });
                        return StartedSubmit{std::move(snapshot),std::move(reply)};
                    },completion(i,scheduler));
                    if(work){state.starting=std::move(*work);state.submission_started=true;}
                    continue;
                }
                // Busy retries keep the same target and reservation. Keep
                // their send credit too, so new ready work cannot accumulate
                // extra reserved Tasks behind a saturated sender.
                auto credit=std::move(state.send_credit);
                release_submission(state);
                const auto outcome = state.submitting.get();
                submitted = outcome == 0; busy = outcome == 1;
                // A refused second send cannot settle an earlier lost reply.
                if (outcome == 2) send_admission_->take_denial(i, request.spec.identity.attempt_id);
                if (busy) state.submission_started = false;
                if (busy) state.send_credit=std::move(credit);
            }

            if (busy) {
                // A prepared request must remain charged while unreserved. If
                // the ready budget is full, retain the original bounded send
                // charge/reservation and retry rather than park uncharged data.
                auto ready=scheduler.dispatch_budget_->prepare(scheduler.query_,state.dispatch_bytes);
                if(ready) {
                    const auto rejected=nodes_[state.node].descriptor();
                    if(scheduling_.release)scheduling_.release(rejected,request.spec.identity);
                    state.prepared_credit=std::move(ready);
                    state.send_credit.reset();
                    state.request_snapshot.reset();
                    const auto identity=request.spec.identity;
                    request=*state.prepared_task;
                    request.spec.identity=identity;
                    remove_running_attempt(i,scheduler,occupied,offers);
                    state.reselecting=true;state.rejected_worker=rejected;
                }
                if (history_[state.history_index].state != "waiting_capacity") record(state.history_index, "waiting_capacity");
                state.next_submit = Clock::now() + std::chrono::milliseconds(50);
                const auto denied = send_admission_->take_denial(i, request.spec.identity.attempt_id);
                if (denied && !state.permit_retry_used) {
                    state.permit_retry_used = true;
                    state.permit_wait = denied;
                    // The notification may already have been consumed while
                    // the submit reply was pending. Recheck on this turn.
                    if (*denied != scheduler.execution_epoch_->load()) {
                        state.next_submit = {};
                        state.permit_wait.reset();
                        if (state.active) queue_task(i);
                    }
                }
                continue;
            }
            if (!submitted) {
                if (!scheduling_.discover) { lose(i, "submit unreachable/timeout"); continue; }
                state.submission_unknown = true;
                state.next_status = {};
                queue_task(i);
                continue;
            }
            state.submitted = true;
            state.reselecting=false;state.rejected_worker.reset();
            state.prepared_task.reset();state.prepared_checked.reset();
            state.deadline = deadline_after(Clock::now(), options_.task_timeout_ms);
            record(state.history_index, "running");
            // A push-capable Worker will notify the terminal transition. Only
            // legacy peers need a running-task status probe after submission.

        }
        try {
            // Result work may outlive this scheduler turn. Retain the exact
            // submitted Attempt, including its trace decision, across the queue.
            const auto submit_result = [&](auto action) {
                if (!state.request_snapshot || !(state.request_snapshot->spec.identity == request.spec.identity) ||
                    state.request_snapshot->registration != request.registration)
                    throw std::logic_error("missing or stale result request snapshot");
                return scheduler.result_pool_->submit(
                    [snapshot = state.request_snapshot, action = std::move(action)] {
                        RpcTraceContext trace(snapshot->log_context.trace_parent);
                        return action(*snapshot);
                    }, completion(i, scheduler));
            };
            const auto *success_notice=scheduler.uses_task_status_updates(state.node)?
                scheduler.task_status_notice(state.node,request.spec.identity):nullptr;
            if(!state.candidate && !state.result_legacy && callbacks_.read_task_result && nodes_[state.node].task_result_protocol==1 &&
                success_notice && success_notice->state=="succeeded" && Clock::now()<=state.deadline)state.result_waiting=true;
            if (!state.candidate && !state.result_waiting && !state.result_legacy && std::chrono::steady_clock::now() > state.deadline) {
                lose(i, "task deadline exceeded"); continue;
            }
            if (scheduling_.valid && !scheduling_.valid(nodes_[state.node].descriptor()))
                throw NetworkError("cluster membership expired or replaced");
            if(state.result_waiting && !state.candidate) {
                if(!state.reading_task_result.valid()) {
                    if(Clock::now()<state.next_status)continue;
                    if(scheduler.result_reads_>=TaskSchedulerQuery::result_read_limit_) {
                        scheduler.wait_for_result(*this,i,false);continue;
                    }
                    scheduler.cancel_result_wait(*this,i,false);
                    auto read=callbacks_.read_task_result;const auto worker=nodes_[state.node].descriptor();
                    if(!state.result_cancellation)state.result_cancellation.emplace();
                    const auto cancelled=CancellationContext{}.with(state.result_cancellation->token());
                    auto work=submit_result([read=std::move(read),worker,cancelled](const RemoteTask &task) {
                        cancelled();return read(task,worker,cancelled);
                    });
                    if(work) {
                        state.reading_task_result=std::move(*work);state.result_read_counted=true;++scheduler.result_reads_;
                        scheduler.result_pool_blocked_=false;
                    } else scheduler.result_pool_blocked_=true;
                    continue;
                }
                release_result_read(state,scheduler);
                try {
                    auto receipt=state.reading_task_result.get();
                    validate_task_result_metadata(receipt,request.spec.identity);
                    state.result_waiting=false;
                    if(receipt.use_legacy){state.result_legacy=true;queue_task(i);continue;}
                    state.candidate = std::make_shared<CandidateOutput>(
                        CandidateOutput{std::move(*receipt.result), receipt.observation_sequence, std::move(receipt.sha256)});
                } catch(const Cancelled &){throw;}
                catch(const WorkerBusy &){throw;}
                catch(const NetworkError &){throw;}
                catch(const std::exception &error) {
                    // A malformed receipt is not terminal confirmation and
                    // cannot release Registry's unknown reservation.
                    record(state.history_index,"invalid_result",error.what());
                    fail(TaskFailureKind::InvalidResult,error.what(),i);continue;
                }
            }
            const auto request_status = [&] {
                const auto now = std::chrono::steady_clock::now();
                if (now < state.next_status) return;

                auto completed = completion(i, scheduler);
                state.reading = backend_->status_async(state.node, request.spec.identity,
                    [completed] {
                        completed();
                    });
                state.next_status = now + std::chrono::milliseconds(5);
            };
            RemoteStatus status;
            const bool pushed=scheduler.uses_task_status_updates(state.node);
            if (!state.candidate) {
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
            }
            if(!state.candidate && status.state!="succeeded")validate_remote_status(status);
            if (state.candidate || status.state == "succeeded") {
                const auto observation_sequence = state.candidate ? state.candidate->observation_sequence : status.observation_sequence;
                try {
                    if (!state.candidate) {
                        validate_remote_status(status);
                        check(status.result.has_value(), "successful status missing manifest");
                        state.candidate = std::make_shared<CandidateOutput>(
                            CandidateOutput{std::move(*status.result), observation_sequence});
                    }
                    if (state.metrics_retry_at && Clock::now() < *state.metrics_retry_at) continue;
                    const auto &result = state.candidate->manifest;
                    if (!state.candidate->output_hashes) {
                        {
                            if (!state.reading_result.valid()) {
                                if (scheduler.result_reads_ >= TaskSchedulerQuery::result_read_limit_) {
                                    scheduler.wait_for_result(*this, i, false);
                                    continue;
                                }
                                scheduler.cancel_result_wait(*this, i, false);
                                auto read = callbacks_.read_result;
                                const auto worker = nodes_[state.node].descriptor();
                                auto work = submit_result([read = std::move(read), worker,
                                        candidate = std::shared_ptr<const CandidateOutput>(state.candidate)](const RemoteTask &task) {
                                    return read(task, worker, candidate->manifest);
                                });
                                if (work) {
                                    state.reading_result = std::move(*work);
                                    state.result_read_counted = true; ++scheduler.result_reads_;
                                    scheduler.result_pool_blocked_ = false;
                                } else scheduler.result_pool_blocked_ = true;
                                continue;
                            }
                            release_result_read(state, scheduler);
                            state.candidate->output_hashes = state.reading_result.get();
                        }
                    }
                    if (state.needs_confirmation()) {
                        if (!state.validating.valid()) {
                            if (scheduler.validation_busy_) {
                                scheduler.wait_for_result(*this, i, true);
                                continue;
                            }
                            scheduler.cancel_result_wait(*this, i, true);
                            const auto worker = nodes_[state.node].descriptor();
                            auto work = submit_result([confirm = callbacks_.confirm_result, worker,
                                    retry = state.prepared_result,
                                    candidate = std::shared_ptr<const CandidateOutput>(state.candidate)](const RemoteTask &task) {
                                const auto &result = candidate->manifest;
                                const auto &hashes = *candidate->output_hashes;
                                const auto begin = Clock::now();
                                if (!retry) validate_memory_selection(task, result, hashes);
                                const auto validated = Clock::now();
                                auto prepared = retry ? retry :
                                    std::make_shared<PreparedTaskResult>(confirm(task, worker, result, hashes));
                                if (prepared->prepare_metrics)
                                    prepared->before_selected = prepared->prepare_metrics(task, result);
                                if (lemo_query_trace_enabled()) capture_log([&] {
                                    const auto finish = Clock::now();
                                    const auto ns = [](auto end, auto start) { return uint64_t(
                                        std::chrono::duration_cast<std::chrono::nanoseconds>(end-start).count()); };
                                    LogRecord record("master","task_result","DEBUG","task_result_confirmation_timing");
                                    record.context(task_log_context(task.spec.identity,task.log_context)).field("message","")
                                        .field("receipt_validation_ns",ns(validated,begin))
                                        .field("confirmation_ns",ns(finish,validated));
                                    emit_log(std::clog,std::move(record));
                                });
                                return prepared;
                            });
                            if (work) {
                                // Only an admitted pool job takes ownership. A full pool
                                // or an occupied confirmation slot keeps the retry intact.
                                state.prepared_result.reset();
                                state.metrics_retry_at.reset();
                                state.validating = std::move(*work); scheduler.validation_busy_ = true;
                                scheduler.result_pool_blocked_ = false;
                            } else scheduler.result_pool_blocked_ = true;
                            continue;
                        }
                        scheduler.validation_busy_ = false;
                        scheduler.wake_result_waiters();
                        state.prepared_result = state.validating.get();
                    }

                    auto &prepared = *state.prepared_result;
                    check(bool(prepared.selected), "missing result selection callback");
                    bool retry_metrics = false;
                    const auto publish = [&] {
                        check(bool(state.request_snapshot) && result.identity == state.request_snapshot->spec.identity,
                            "selection identity/operation mismatch");
                        if (prepared.before_selected && !prepared.before_selected()) { retry_metrics = true; return; }
                        prepared.selected();
                        if (prepared.compact_receipt) state.selected = std::move(*prepared.compact_receipt);
                        // Both pool reads have returned via future::get. No retry
                        // or rejected selection can consume the candidate early.
                        else state.selected = std::move(state.candidate->manifest);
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
                    if (retry_metrics) {
                        if (prepared.prepare_metrics) prepared.before_selected = {};
                        else state.prepared_result.reset();
                        // Contention or a stale prepared version needs fresh pool
                        // work, even when no other completion can wake this Query.
                        state.metrics_retry_at = Clock::now() + std::chrono::milliseconds(5);
                        continue;
                    }
                    release_completed(scheduling_, nodes_[state.node].descriptor(),request.spec.identity, observation_sequence);
                    discard_candidate(state);
                } catch (const Cancelled &) { throw; }
                catch (const NetworkError &) { throw; }
                catch (const std::exception &error) {
                    release_completed(scheduling_, nodes_[state.node].descriptor(), request.spec.identity, observation_sequence);
                    remove_running_attempt(i, scheduler, occupied, offers);
                    record(state.history_index, "invalid_result", error.what());
                    fail(TaskFailureKind::InvalidResult, error.what(), i); break;
                }
                remove_running_attempt(i, scheduler, occupied, offers);
                scheduler.task_failures_.erase({request.spec.identity.stage_id, request.spec.identity.task_id});
                record(state.history_index, "selected");
                // An unfinished TaskSet may revoke this selection after Worker
                // output loss. Retain the full request for re-preparation until
                // the TaskSet completes or query detach drains and releases it.
            } else if (status.state == "fetch_failed") {
                check(status.failed_input() && *status.failed_input() < request.files.size(), "invalid failed input index");
                record(state.history_index, "fetch_failed", status.detail(), status.failure);
                release_completed(scheduling_, nodes_[state.node].descriptor(), request.spec.identity, status.observation_sequence);
                remove_running_attempt(i, scheduler, occupied, offers);
                fail(TaskFailureKind::FetchFailed, status.detail(), i, status.failed_input(), false, status.failure);
            } else if (status.state == "failed") {
                record(state.history_index, "failed", status.detail(), status.failure);
                release_completed(scheduling_, nodes_[state.node].descriptor(), request.spec.identity, status.observation_sequence);
                remove_running_attempt(i, scheduler, occupied, offers);
                const TaskFailureReason reason{TaskFailureKind::TaskError};
                if (reason.counts_towards_task_failures()) {
                    ++state.failures;
                    ++scheduler.task_failures_[{request.spec.identity.stage_id, request.spec.identity.task_id}];
                }
                if (!reason.retry_task() || scheduler.task_failures_[{request.spec.identity.stage_id, request.spec.identity.task_id}] >= options_.max_attempts)
                    fail(reason.kind, "remote task error: " + status.detail(), i, {}, false, status.failure);
                else state.waiting_since = std::chrono::steady_clock::now();
            } else if (status.state == "cancelled") {
                record(state.history_index, "cancelled", status.detail());
                release_completed(scheduling_, nodes_[state.node].descriptor(), request.spec.identity, status.observation_sequence);
                remove_running_attempt(i, scheduler, occupied, offers);
                fail(TaskFailureKind::Cancelled, "remote task cancelled", i);
            } else if (status.state == "queued" || status.state == "running") {
                // Consume and renew in one control turn. The per-Attempt 5ms
                // launch bound prevents notification-driven busy polling.
                if (!pushed) request_status();
            } else if (status.state == "lost") {
                lose(i, status.detail(), status.failure);
            } else check(status.state == "queued" || status.state == "running", "unknown remote task state");
        } catch (const WorkerBusy &) {
            state.next_status = std::chrono::steady_clock::now() + std::chrono::milliseconds(50);
        } catch (const NetworkError &error) { callbacks_.check_cancelled(); lose(i, error.what()); }
    }

    if (zombie_) scheduler.clear_result_waiters(*this);
    if (scheduler.admitting_) {
        // Admission snapshots pending without dequeuing events. Only the visited
        // prefix (including a rejected offer) needs accounting and finalization.
        // Normal progression must still finish every dequeued event.
        work.resize(visited);
    }
    finish_work(work, scheduler);
    check(options_.task_timeout_ms==0 || options_.admission_timeout_ms==0 || std::chrono::steady_clock::now() - manager.started_ <
        std::chrono::milliseconds((static_cast<int64_t>(options_.task_timeout_ms) + options_.admission_timeout_ms + options_.rpc_timeout_ms * 8) *
            options_.max_attempts * (requests.size() + 1)), "stage deadline exceeded");
}
} // namespace lemo
