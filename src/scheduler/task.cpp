/* C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Apache License, Version 2.0. https://www.apache.org/licenses/LICENSE-2.0
 */
#include "lemo/scheduler/task.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include <atomic>
#include <iostream>

namespace lemo::scheduler {
Task::Task(int32_t stage, int32_t stage_attempt, int32_t partition, int32_t partitions,
    std::shared_ptr<JobArtifactSet> artifacts, std::shared_ptr<LocalProperties> properties,
    MetricBytes bytes, std::optional<int32_t> job, std::optional<std::string> app,
    std::optional<std::string> app_attempt, bool barrier)
    : stage_id(stage), stage_attempt_id(stage_attempt), partition_id(partition), num_partitions(partitions),
      artifacts(std::move(artifacts)), job_id(job), app_id(std::move(app)),
      app_attempt_id(std::move(app_attempt)), is_barrier(barrier), local_properties(std::move(properties)),
      serialized_task_metrics_(std::move(bytes)) {}
std::shared_ptr<TaskContext> Task::context() const { return std::atomic_load(&context_); }
void Task::set_context(std::shared_ptr<TaskContext> context) { std::atomic_store(&context_, std::move(context)); }
void Task::set_task_memory_manager(std::shared_ptr<memory::TaskMemoryManager> manager) {
    task_memory_manager_ = std::move(manager);
}
Task::TaskResult Task::run(int64_t, int32_t, std::shared_ptr<metrics::MetricsSystem>, int32_t cpus,
    TaskContext::Resources, std::optional<std::shared_ptr<internal::plugin::PluginContainer>>) {
    if (cpus <= 0) throw std::invalid_argument("CPUs per task should be > 0");
    throw UnsupportedTaskPath("Task.run native environment/listener cleanup and complete execution handoff unavailable");
}
std::shared_ptr<executor::TaskMetrics> Task::metrics() const {
    const auto keep_alive = weak_from_this().lock();
    std::call_once(metrics_once_, [] {
        // Source ordinary lazy val retries initialization failures. Do not
        // manufacture empty metrics or treat opaque bytes as a generic codec.
        throw UnsupportedTaskPath("Task metrics serializer/restoration provider unavailable");
    });
    return metrics_;
}
std::optional<std::string> Task::reason_if_killed() const {
    const auto value = std::atomic_load(&reason_if_killed_);
    return value ? std::optional<std::string>(*value) : std::nullopt;
}
void Task::kill(bool interrupt_thread, std::string reason) {
    const auto keep_alive = weak_from_this().lock();
    std::atomic_store(&reason_if_killed_, std::make_shared<const std::string>(reason));
    const auto current_context = context();
    if (!current_context) return;
    std::lock_guard<std::recursive_mutex> guard(TaskContext::interruption_mutex());
    if (current_context->interruptible()) {
        current_context->mark_interrupted(std::move(reason));
        if (interrupt_thread) {
            const auto thread = std::atomic_load(&task_thread_interrupt_);
            if (thread) (*thread)();
        }
    } else {
        log_not_interruptible(current_context->task_attempt_id());
        TaskContext::InterruptSignal signal;
        if (interrupt_thread) {
            const auto thread = std::atomic_load(&task_thread_interrupt_);
            if (thread) signal = [thread] { (*thread)(); };
        }
        current_context->pending_interrupt(std::move(signal), std::move(reason));
    }
}
Task::Accumulators Task::collect_accumulator_updates(bool task_failed) const {
    const auto keep_alive = weak_from_this().lock();
    const auto current_context = context();
    if (!current_context) return {};
    const auto internal_metrics = current_context->task_metrics();
    if (!internal_metrics) throw std::logic_error("Task context has no internal TaskMetrics");
    auto result = internal_metrics->non_zero_internal_accums();
    if (!task_failed && current_context->is_completed()) {
        for (const auto &metric : current_context->completed_native_metrics()) {
            const auto original = util::AccumulatorContext::get(metric.accumulator);
            // A late update after the query releases its original is no longer
            // observable, matching driver-side accumulator cleanup.
            if (original) result.push_back(original->native_metric_update(metric.definition, metric.state));
        }
    }

    const auto external_metrics = current_context->task_metrics();
    if (!external_metrics) throw std::logic_error("Task context has no external TaskMetrics");
    auto external = external_metrics->with_external_accums([&](const auto &values) {
        Accumulators selected;
        for (const auto &value : values) {
            if (!task_failed) selected.push_back(value);
            else {
                if (!value) throw std::logic_error("null external accumulator in failed Task");
                if (value->count_failed_values()) selected.push_back(value);
            }
        }
        return selected;
    });
    result.insert(result.end(), external.begin(), external.end());
    return result;
}
void Task::log_not_interruptible(int64_t task_attempt_id) const {
    std::clog << "Task " << task_attempt_id << " is currently not interruptible.\n";
}
}
