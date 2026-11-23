/* C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Apache License, Version 2.0. https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/task_context.hpp"
#include "cspark/scheduler/task_location.hpp"
#include <any>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>

namespace cspark {
class JobArtifactSet;
namespace internal::plugin { class PluginContainer; }
namespace scheduler {
class UnsupportedTaskPath : public std::logic_error {
public:
    using std::logic_error::logic_error;
};
// Erased source Task[T]. TaskResult is an opaque control/result lease, not a
// row codec or local evaluator. Actual ResultTask/ShuffleMapTask bodies belong
// to the complete DuckDB task execution handoff.
class Task : public std::enable_shared_from_this<Task> {
public:
    using TaskResult = std::any;
    using MetricBytes = std::shared_ptr<std::vector<uint8_t>>;
    using Accumulators = std::vector<std::shared_ptr<util::AccumulatorV2Node>>;
    Task(int32_t stage_id, int32_t stage_attempt_id, int32_t partition_id, int32_t num_partitions,
        std::shared_ptr<JobArtifactSet> artifacts, std::shared_ptr<LocalProperties> local_properties,
        MetricBytes serialized_task_metrics, std::optional<int32_t> job_id = {},
        std::optional<std::string> app_id = {}, std::optional<std::string> app_attempt_id = {},
        bool is_barrier = false);
    virtual ~Task() = default;
    Task(const Task &) = delete;
    Task &operator=(const Task &) = delete;
    const int32_t stage_id, stage_attempt_id, partition_id, num_partitions;
    const std::shared_ptr<JobArtifactSet> artifacts;
    const std::optional<int32_t> job_id;
    const std::optional<std::string> app_id, app_attempt_id;
    const bool is_barrier;
    std::shared_ptr<LocalProperties> local_properties;
    int64_t epoch = -1;
    std::shared_ptr<TaskContext> context() const;
    void set_context(std::shared_ptr<TaskContext>);
    virtual void set_task_memory_manager(std::shared_ptr<memory::TaskMemoryManager>);
    virtual TaskResult run(int64_t task_attempt_id, int32_t attempt_number,
        std::shared_ptr<metrics::MetricsSystem>, int32_t cpus, TaskContext::Resources,
        std::optional<std::shared_ptr<internal::plugin::PluginContainer>> plugins = {}) final;
    virtual TaskResult run_task(TaskContext &) = 0;
    virtual std::vector<TaskLocation::Ptr> preferred_locations() const { return {}; }
    virtual std::shared_ptr<executor::TaskMetrics> metrics() const;
    virtual void kill(bool interrupt_thread, std::string reason);
    virtual std::optional<std::string> reason_if_killed() const;
    virtual int64_t executor_deserialize_time_ns() const { return executor_deserialize_time_ns_; }
    virtual int64_t executor_deserialize_cpu_time() const { return executor_deserialize_cpu_time_; }
    virtual Accumulators collect_accumulator_updates(bool task_failed = false) const;
protected:
    virtual void log_not_interruptible(int64_t task_attempt_id) const;
    int64_t executor_deserialize_time_ns_ = 0;
    int64_t executor_deserialize_cpu_time_ = 0;
private:
    friend class TaskTestProbe;
    const MetricBytes serialized_task_metrics_;
    std::shared_ptr<memory::TaskMemoryManager> task_memory_manager_;
    std::shared_ptr<TaskContext> context_;
    std::shared_ptr<const std::string> reason_if_killed_;
    std::shared_ptr<const TaskContext::InterruptSignal> task_thread_interrupt_;
    mutable std::once_flag metrics_once_;
    mutable std::shared_ptr<executor::TaskMetrics> metrics_;
};
}
}
