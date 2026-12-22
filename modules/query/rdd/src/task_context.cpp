/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/rdd/task_context.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include "lemo/rdd/metrics_system.hpp"
#include <atomic>
#include <algorithm>
#include <sstream>

namespace lemo {
namespace {
thread_local TaskContext *current_context = nullptr;
std::recursive_mutex interrupt_monitor;
std::string exception_message(std::exception_ptr error) {
    if (!error) return {};
    try { std::rethrow_exception(error); }
    catch (const std::exception &e) { return e.what(); }
    catch (...) { return "non-std exception"; }
}
std::string listener_message(const std::vector<util::ListenerError> &errors, std::exception_ptr previous) {
    std::ostringstream message;
    for (size_t i = 0; i < errors.size(); ++i) {
        if (i) message << '\n';
        if (errors.size() != 1) message << "Exception " << i << ": ";
        message << exception_message(errors[i].error);
    }
    if (previous) message << "\n\nPrevious exception in task: " << exception_message(previous);
    return message.str();
}
class CompletionClosure final : public util::TaskCompletionListener {
public:
    explicit CompletionClosure(TaskContext::Completion f) : f_(std::move(f)) {}
    void on_task_completion(TaskContext &context) override { f_(context); }
private: TaskContext::Completion f_;
};
class FailureClosure final : public util::TaskFailureListener {
public:
    explicit FailureClosure(TaskContext::Failure f) : f_(std::move(f)) {}
    void on_task_failure(TaskContext &context, std::exception_ptr error) override { f_(context, error); }
private: TaskContext::Failure f_;
};
} // namespace
util::TaskCompletionListenerException::TaskCompletionListenerException(
    std::vector<ListenerError> errors, std::exception_ptr previous)
    : std::runtime_error(listener_message(errors, previous)), errors_(std::move(errors)), previous_error_(previous) {}
TaskContext *TaskContext::get() { return current_context; }
int32_t TaskContext::get_partition_id() { return get() ? get()->partition_id() : 0; }
void TaskContext::set_task_context(TaskContext *context) { current_context = context; }
void TaskContext::unset() { current_context = nullptr; }
std::recursive_mutex &TaskContext::interruption_mutex() { return interrupt_monitor; }
TaskContext &TaskContext::add_task_completion_listener(Completion f) {
    return add_task_completion_listener(std::make_shared<CompletionClosure>(std::move(f)));
}
TaskContext &TaskContext::add_task_failure_listener(Failure f) {
    return add_task_failure_listener(std::make_shared<FailureClosure>(std::move(f)));
}
TaskContextImpl::TaskContextImpl(int32_t stage, int32_t stage_attempt, int32_t partition,
    int64_t task_attempt, int32_t attempt, int32_t partitions,
    std::shared_ptr<memory::TaskMemoryManager> memory, std::shared_ptr<LocalProperties> properties,
    std::shared_ptr<metrics::MetricsSystem> system, std::shared_ptr<executor::TaskMetrics> metrics,
    int32_t cpus, Resources resources)
    : metrics_system_(std::move(system)),
      source_(SourceIdentity{stage, stage_attempt, partition, task_attempt, attempt, partitions, cpus,
          std::move(memory), std::move(properties), std::move(metrics), std::move(resources)}) {}
TaskContextImpl::TaskContextImpl(NativeExecutionIdentity identity, NativeCancellationView cancellation)
    : native_(std::move(identity)), native_cancellation_(std::move(cancellation)) {
    if (!native_cancellation_.cancelled || !native_cancellation_.check)
        throw std::invalid_argument("native TaskContext requires its cancellation owner");
}
TaskContextDomain TaskContextImpl::domain() const {
    return native_ ? TaskContextDomain::NativeExecution : TaskContextDomain::SourceTask;
}
const NativeExecutionIdentity *TaskContextImpl::native_execution_identity() const {
    return native_ ? &*native_ : nullptr;
}
const TaskContextImpl::SourceIdentity &TaskContextImpl::require_source() const {
    if (!source_) throw UnsupportedTaskContextPath("native execution has no source Task metadata/provider");
    return *source_;
}
TaskContextScope::TaskContextScope(std::shared_ptr<TaskContext> context)
    : context_(std::move(context)), previous_(TaskContext::get()) {
    if (!context_) throw std::invalid_argument("TaskContext scope requires context");
    TaskContext::set_task_context(context_.get());
}
TaskContextScope::~TaskContextScope() { TaskContext::set_task_context(previous_); }
void TaskContext::run_task_with_listeners(const std::function<void()> &body, TaskExecutionErrors &errors) {
    errors = {};
    try {
        kill_task_if_interrupted();
        body();
    } catch (...) {
        errors.primary = std::current_exception();
        try { mark_task_failed(errors.primary); }
        catch (...) { errors.listener_errors.push_back(std::current_exception()); }
        try { mark_task_completed(errors.primary); }
        catch (...) { errors.listener_errors.push_back(std::current_exception()); }
        // The source finally is idempotent after the first markCompleted.
        mark_task_completed();
        std::rethrow_exception(errors.primary);
    }
    try { mark_task_completed(); }
    catch (...) { errors.primary = std::current_exception(); throw; }
}
namespace {
void append_error(std::ostringstream &out, std::exception_ptr error, size_t depth,
    std::vector<std::exception_ptr> &ancestors) {
    out << std::string(depth * 2, ' ');
    if (!error) { out << "null exception\n"; return; }
    if (std::find(ancestors.begin(), ancestors.end(), error) != ancestors.end()) {
        out << "ancestor exception reference\n"; return;
    }
    ancestors.push_back(error);
    try { std::rethrow_exception(error); }
    catch (const util::TaskCompletionListenerException &e) {
        out << "TaskCompletionListenerException\n";
        for (const auto &listener : e.listener_errors()) {
            append_error(out, listener.error, depth + 1, ancestors);
            for (const auto &suppressed : listener.suppressed)
                append_error(out, suppressed, depth + 2, ancestors);
        }
        if (e.previous_error()) append_error(out, e.previous_error(), depth + 1, ancestors);
    } catch (const std::exception &e) { out << e.what() << '\n'; }
    catch (...) { out << "non-std exception\n"; }
    ancestors.pop_back();
}
}
std::string format_task_execution_errors(const TaskExecutionErrors &errors) {
    std::ostringstream out;
    std::vector<std::exception_ptr> ancestors;
    if (errors.primary) append_error(out, errors.primary, 0, ancestors);
    for (const auto &error : errors.listener_errors) append_error(out, error, 0, ancestors);
    return out.str();
}

std::vector<std::shared_ptr<metrics::source::Source>> TaskContextImpl::get_metrics_sources(const std::string &name) const {
    require_source();
    if (!metrics_system_) throw std::logic_error("TaskContext has no MetricsSystem");
    return metrics_system_->get_sources_by_name(name);
}
void TaskContextImpl::register_accumulator(std::shared_ptr<util::AccumulatorV2Node> value) {
    const auto &task_metrics_ = require_source().task_metrics;
    if (!task_metrics_) throw std::logic_error("TaskContext has no TaskMetrics for accumulator registration");
    task_metrics_->register_accumulator(std::move(value));
}
bool TaskContextImpl::is_completed() const { std::lock_guard<std::mutex> guard(lock_); return completed_; }
bool TaskContextImpl::is_failed() const { std::lock_guard<std::mutex> guard(lock_); return bool(failure_cause_); }
bool TaskContextImpl::is_interrupted() const { return native_ ? native_cancellation_.cancelled() : bool(std::atomic_load(&reason_if_killed_)); }
TaskContext &TaskContextImpl::add_task_completion_listener(std::shared_ptr<util::TaskCompletionListener> listener) {
    bool completed;
    { std::lock_guard<std::mutex> guard(lock_); completion_callbacks_.push_back(std::move(listener)); completed = completed_; }
    if (completed) invoke_listeners(ListenerKind::Completion, {});
    return *this;
}
TaskContext &TaskContextImpl::add_task_failure_listener(std::shared_ptr<util::TaskFailureListener> listener) {
    std::exception_ptr cause;
    { std::lock_guard<std::mutex> guard(lock_); failure_callbacks_.push_back(std::move(listener)); cause = failure_cause_; }
    if (cause) invoke_listeners(ListenerKind::Failure, cause);
    return *this;
}
void TaskContextImpl::mark_task_failed(std::exception_ptr error) {
    if (!error) throw std::invalid_argument("mark_task_failed requires a Throwable");
    { std::lock_guard<std::mutex> guard(lock_); if (failure_cause_) return; failure_cause_ = error; }
    invoke_listeners(ListenerKind::Failure, error);
}
void TaskContextImpl::mark_task_completed(std::exception_ptr error) {
    { std::lock_guard<std::mutex> guard(lock_); if (completed_) return; completed_ = true; }
    invoke_listeners(ListenerKind::Completion, error);
}
void TaskContextImpl::invoke_listeners(ListenerKind kind, std::exception_ptr error) {
    {
        std::lock_guard<std::mutex> guard(lock_);
        if (listener_invocation_thread_) return;
        listener_invocation_thread_ = std::this_thread::get_id();
    }
    std::vector<util::ListenerError> errors;
    while (true) {
        std::shared_ptr<util::TaskCompletionListener> completion;
        std::shared_ptr<util::TaskFailureListener> failure;
        {
            std::lock_guard<std::mutex> guard(lock_);
            const bool empty = kind == ListenerKind::Completion ? completion_callbacks_.empty() : failure_callbacks_.empty();
            if (empty) { listener_invocation_thread_.reset(); break; }
            if (kind == ListenerKind::Completion) {
                completion = std::move(completion_callbacks_.back()); completion_callbacks_.pop_back();
            } else {
                failure = std::move(failure_callbacks_.back()); failure_callbacks_.pop_back();
            }
        }
        try {
            if (kind == ListenerKind::Completion) {
                if (!completion) throw std::runtime_error("null TaskCompletionListener");
                completion->on_task_completion(*this);
            } else {
                if (!failure) throw std::runtime_error("null TaskFailureListener");
                failure->on_task_failure(*this, error);
            }
        } catch (...) {
            util::ListenerError listener_error{std::current_exception(), {}};
            { std::lock_guard<std::mutex> guard(lock_); listener_invocation_thread_.reset(); }
            try { mark_task_failed(listener_error.error); }
            catch (...) { listener_error.suppressed.push_back(std::current_exception()); }
            {
                std::lock_guard<std::mutex> guard(lock_);
                if (!listener_invocation_thread_) listener_invocation_thread_ = std::this_thread::get_id();
            }
            errors.push_back(std::move(listener_error));
        }
    }
    if (!errors.empty()) throw util::TaskCompletionListenerException(std::move(errors), error);
}
std::optional<std::string> TaskContextImpl::get_local_property(const std::string &key) const {
    const auto &local_properties_ = require_source().local_properties;
    if (!local_properties_) throw std::logic_error("null task localProperties");
    return local_properties_->get_property(key);
}
void TaskContextImpl::mark_interrupted(std::string reason) {
    require_source();
    std::atomic_store(&reason_if_killed_, std::make_shared<const std::string>(std::move(reason)));
}
std::optional<std::string> TaskContextImpl::get_kill_reason() const {
    require_source();
    const auto reason = std::atomic_load(&reason_if_killed_);
    return reason ? std::optional<std::string>(*reason) : std::nullopt;
}
void TaskContextImpl::kill_task_if_interrupted() const {
    if (native_) { native_cancellation_.check(); return; }
    const auto reason = get_kill_reason();
    if (reason) throw TaskKilledException(*reason);
}
void TaskContextImpl::set_fetch_failed(std::shared_ptr<shuffle::FetchFailedException> error) { require_source(); std::atomic_store(&fetch_failed_, std::move(error)); }
std::shared_ptr<shuffle::FetchFailedException> TaskContextImpl::fetch_failed() const { require_source(); return std::atomic_load(&fetch_failed_); }
bool TaskContextImpl::interruptible() const { std::lock_guard<std::recursive_mutex> guard(interruption_mutex()); return interruptible_; }
void TaskContextImpl::pending_interrupt(InterruptSignal signal, std::string reason) {
    require_source();
    std::lock_guard<std::recursive_mutex> guard(interruption_mutex());
    pending_interrupt_ = PendingInterrupt{std::move(signal), std::move(reason)};
}
void TaskContextImpl::interrupt_if_required() {
    if (pending_interrupt_) {
        // Copy before invoking a native signal: a signal may reenter the monitor.
        const auto request = *pending_interrupt_;
        mark_interrupted(request.reason);
        if (request.signal) request.signal();
    }
    kill_task_if_interrupted();
}
void TaskContextImpl::begin_resource_creation() {
    std::lock_guard<std::recursive_mutex> guard(interruption_mutex());
    interrupt_if_required();
    interruptible_ = false;
}
void TaskContextImpl::end_resource_creation() {
    std::lock_guard<std::recursive_mutex> guard(interruption_mutex());
    interruptible_ = true;
    interrupt_if_required();
}
} // namespace lemo

namespace lemo {
void TaskContext::record_native_metric(NativeTaskMetricContribution value) {
    if (value.accumulator < 0 || value.definition.size() != 64 ||
        value.definition.find_first_not_of("0123456789abcdef") != std::string::npos || is_completed())
        throw std::logic_error("invalid or late native metric candidate");
    std::lock_guard<std::mutex> lock(native_metrics_mutex_);
    if (native_metrics_sealed_) throw std::logic_error("native metric candidates are already sealed");
    if (native_metrics_.size() == 64) throw std::logic_error("native metric candidate limit");
    native_metrics_.push_back(std::move(value));
}
std::vector<NativeTaskMetricContribution> TaskContext::seal_native_metric_candidates() {
    std::lock_guard<std::mutex> lock(native_metrics_mutex_);
    if (native_metrics_sealed_) throw std::logic_error("native metrics already sealed");
    auto result = native_metrics_; native_metrics_sealed_ = true; return result;
}
void TaskContext::require_native_metric_completion() const {
    if (!is_completed() || is_failed() || is_interrupted())
        throw std::logic_error("native metrics require successful Task completion");
}
std::size_t TaskContext::completed_native_metric_count() const {
    require_native_metric_completion();
    std::lock_guard<std::mutex> lock(native_metrics_mutex_);
    return native_metrics_.size();
}
std::vector<NativeTaskMetricContribution> TaskContext::completed_native_metrics() const {
    require_native_metric_completion();
    std::lock_guard<std::mutex> lock(native_metrics_mutex_);
    return native_metrics_;
}
} // namespace lemo
