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
#pragma once
#include "lemo/rdd/local_properties.hpp"
#include "lemo/common/task_metrics_state.hpp"
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace lemo {
namespace executor { class TaskMetrics; }
namespace memory { class TaskMemoryManager; }
namespace metrics { class MetricsSystem; namespace source { class Source; } }
namespace resource { class ResourceInformation; }
namespace shuffle { class FetchFailedException; }
namespace util { class AccumulatorV2Node; }
class TaskContext;
namespace util {
class TaskCompletionListener {
public:
    virtual ~TaskCompletionListener() = default;
    virtual void on_task_completion(TaskContext &) = 0;
};
class TaskFailureListener {
public:
    virtual ~TaskFailureListener() = default;
    virtual void on_task_failure(TaskContext &, std::exception_ptr) = 0;
};
// C++ exceptions cannot acquire JVM Throwable.addSuppressed attachments. Keep
// the original exception_ptr and its nested listener errors in the aggregate.
struct ListenerError {
    std::exception_ptr error;
    std::vector<std::exception_ptr> suppressed;
};
class TaskCompletionListenerException : public std::runtime_error {
public:
    TaskCompletionListenerException(std::vector<ListenerError>, std::exception_ptr previous_error);
    const std::vector<ListenerError> &listener_errors() const { return errors_; }
    std::exception_ptr previous_error() const { return previous_error_; }
private:
    const std::vector<ListenerError> errors_;
    const std::exception_ptr previous_error_;
};
} // namespace util
class TaskKilledException : public std::runtime_error {
public:
    explicit TaskKilledException(std::string reason = "unknown reason")
        : std::runtime_error(reason), reason_(std::move(reason)) {}
    const std::string &reason() const { return reason_; }
private:
    const std::string reason_;
};
enum class TaskContextDomain { SourceTask, NativeExecution };
// Value projection of the existing canonical EP identity; never a source Task
// identity or an independently allocated execution ID.
struct NativeExecutionIdentity {
    std::string query_id;
    uint32_t stage_id, task_id, attempt_id;
};
// Observes the original host cancellation owner, with no request authority.
// check() preserves the host exception type; callback captures must remain valid
// for the context lifetime and must not retain the context itself.
struct NativeCancellationView {
    std::function<bool()> cancelled;
    std::function<void()> check;
};
class UnsupportedTaskContextPath : public std::logic_error {
public:
    using std::logic_error::logic_error;
};
// Owned per invocation by the host and handed to its outer terminal diagnostics.
// Retains the original body exception and each actual listener exception; the
// original exception is rethrown without replacement by this sidecar.
struct TaskExecutionErrors {
    std::exception_ptr primary;
    std::vector<std::exception_ptr> listener_errors;
};
std::string format_task_execution_errors(const TaskExecutionErrors &);
class TaskContext : public std::enable_shared_from_this<TaskContext> {
public:
    // TaskContext keeps the supplied property object's shared identity.
    using LocalProperties = lemo::LocalProperties;
    using Resources = std::map<std::string, std::shared_ptr<resource::ResourceInformation>>;
    using Completion = std::function<void(TaskContext &)>;
    using Failure = std::function<void(TaskContext &, std::exception_ptr)>;
    // Native adapter for source Option[Thread].interrupt; no forced C++ thread kill.
    using InterruptSignal = std::function<void()>;
    virtual ~TaskContext() = default;
    virtual TaskContextDomain domain() const { return TaskContextDomain::SourceTask; }
    virtual const NativeExecutionIdentity *native_execution_identity() const { return nullptr; }
    void run_task_with_listeners(const std::function<void()> &, TaskExecutionErrors &);
    // Private execution candidates only. Hosts may export them after the
    // original run_task_with_listeners success boundary; heartbeat never reads them.
    void record_native_metric(NativeTaskMetricContribution);
    std::vector<NativeTaskMetricContribution> seal_native_metric_candidates();
    std::size_t completed_native_metric_count() const;
    std::vector<NativeTaskMetricContribution> completed_native_metrics() const;
    static TaskContext *get();
    static int32_t get_partition_id();
    static void set_task_context(TaskContext *);
    static void unset();
    // The task runner must hold this monitor across interruptible/test + request.
    static std::recursive_mutex &interruption_mutex();
    virtual bool is_completed() const = 0;
    virtual bool is_failed() const = 0;
    virtual bool is_interrupted() const = 0;
    virtual TaskContext &add_task_completion_listener(std::shared_ptr<util::TaskCompletionListener>) = 0;
    virtual TaskContext &add_task_failure_listener(std::shared_ptr<util::TaskFailureListener>) = 0;
    TaskContext &add_task_completion_listener(Completion);
    TaskContext &add_task_failure_listener(Failure);
    virtual int32_t stage_id() const = 0;
    virtual int32_t stage_attempt_number() const = 0;
    virtual int32_t partition_id() const = 0;
    virtual int32_t num_partitions() const = 0;
    virtual int32_t attempt_number() const = 0;
    virtual int64_t task_attempt_id() const = 0;
    virtual int32_t cpus() const = 0;
    virtual const Resources &resources() const = 0;
    virtual std::optional<std::string> get_local_property(const std::string &) const = 0;
    virtual std::shared_ptr<LocalProperties> get_local_properties() const = 0;
    virtual std::shared_ptr<executor::TaskMetrics> task_metrics() const = 0;
    virtual std::vector<std::shared_ptr<metrics::source::Source>> get_metrics_sources(const std::string &) const = 0;
    virtual std::shared_ptr<memory::TaskMemoryManager> task_memory_manager() const = 0;
    virtual void register_accumulator(std::shared_ptr<util::AccumulatorV2Node>) = 0;
    virtual void kill_task_if_interrupted() const = 0;
    virtual std::optional<std::string> get_kill_reason() const = 0;
    virtual void mark_interrupted(std::string) = 0;
    virtual void mark_task_failed(std::exception_ptr) = 0;
    virtual void mark_task_completed(std::exception_ptr error = {}) = 0;
    virtual void set_fetch_failed(std::shared_ptr<shuffle::FetchFailedException>) = 0;
    virtual std::shared_ptr<shuffle::FetchFailedException> fetch_failed() const = 0;
    virtual bool interruptible() const = 0;
    virtual void pending_interrupt(InterruptSignal, std::string) = 0;

    // Shared ownership is the native equivalent of the JVM resource reference.
    // close() runs at completion, including when the final interruption check
    // throws. Do not put the throwing finally check in a C++ destructor.
    template<class Builder> auto create_resource_uninterruptibly(Builder builder) {
        begin_resource_creation();
        using ResourcePtr = decltype(builder());
        ResourcePtr result;
        std::exception_ptr error;
        try {
            result = builder();
            add_task_completion_listener([result](TaskContext &) {
                if (!result) throw std::runtime_error("null closeable resource");
                result->close();
            });
        } catch (...) { error = std::current_exception(); }
        end_resource_creation(); // Scala finally overrides a builder exception.
        if (error) std::rethrow_exception(error);
        return result;
    }
private:
    void require_native_metric_completion() const;
    mutable std::mutex native_metrics_mutex_;
    std::vector<NativeTaskMetricContribution> native_metrics_;
    bool native_metrics_sealed_ = false;

protected:
    // C++ template/virtual bridge for source polymorphic Closeable method.
    virtual void begin_resource_creation() = 0;
    virtual void end_resource_creation() = 0;
};

// Thread-local scope: enter and leave on the same thread in stack order. The
// host keeps any previous context alive until this scope restores its pointer.
class TaskContextScope {
public:
    explicit TaskContextScope(std::shared_ptr<TaskContext>);
    ~TaskContextScope();
    TaskContextScope(const TaskContextScope &) = delete;
    TaskContextScope &operator=(const TaskContextScope &) = delete;
private:
    std::shared_ptr<TaskContext> context_;
    TaskContext *previous_;
};

// Source lifecycle, TaskMetrics registration and MetricsSystem lookup delegation.
class TaskContextImpl : public TaskContext {
public:
    TaskContextImpl(int32_t stage_id, int32_t stage_attempt_number, int32_t partition_id,
                    int64_t task_attempt_id, int32_t attempt_number, int32_t num_partitions,
                    std::shared_ptr<memory::TaskMemoryManager>, std::shared_ptr<LocalProperties>,
                    std::shared_ptr<metrics::MetricsSystem>, std::shared_ptr<executor::TaskMetrics>,
                    int32_t cpus, Resources resources = {});
    TaskContextImpl(NativeExecutionIdentity, NativeCancellationView);
    TaskContextDomain domain() const override;
    const NativeExecutionIdentity *native_execution_identity() const override;
    using TaskContext::add_task_completion_listener;
    using TaskContext::add_task_failure_listener;
    bool is_completed() const override;
    bool is_failed() const override;
    bool is_interrupted() const override;
    TaskContext &add_task_completion_listener(std::shared_ptr<util::TaskCompletionListener>) override;
    TaskContext &add_task_failure_listener(std::shared_ptr<util::TaskFailureListener>) override;
    int32_t stage_id() const override { return require_source().stage_id; }
    int32_t stage_attempt_number() const override { return require_source().stage_attempt_number; }
    int32_t partition_id() const override { return require_source().partition_id; }
    int32_t num_partitions() const override { return require_source().num_partitions; }
    int32_t attempt_number() const override { return require_source().attempt_number; }
    int64_t task_attempt_id() const override { return require_source().task_attempt_id; }
    int32_t cpus() const override { return require_source().cpus; }
    const Resources &resources() const override { return require_source().resources; }
    std::optional<std::string> get_local_property(const std::string &) const override;
    std::shared_ptr<LocalProperties> get_local_properties() const override { return require_source().local_properties; }
    std::shared_ptr<executor::TaskMetrics> task_metrics() const override { return require_source().task_metrics; }
    std::vector<std::shared_ptr<metrics::source::Source>> get_metrics_sources(const std::string &) const override;
    void register_accumulator(std::shared_ptr<util::AccumulatorV2Node>) override;
    std::shared_ptr<memory::TaskMemoryManager> task_memory_manager() const override { return require_source().task_memory_manager; }
    void kill_task_if_interrupted() const override;
    std::optional<std::string> get_kill_reason() const override;
    void mark_interrupted(std::string) override;
    void mark_task_failed(std::exception_ptr) override;
    void mark_task_completed(std::exception_ptr error = {}) override;
    void set_fetch_failed(std::shared_ptr<shuffle::FetchFailedException>) override;
    std::shared_ptr<shuffle::FetchFailedException> fetch_failed() const override;
    bool interruptible() const override;
    void pending_interrupt(InterruptSignal, std::string) override;
protected:
    void begin_resource_creation() override;
    void end_resource_creation() override;
    const std::shared_ptr<metrics::MetricsSystem> metrics_system_;
private:
    enum class ListenerKind { Completion, Failure };
    void invoke_listeners(ListenerKind, std::exception_ptr);
    void interrupt_if_required(); // caller holds companion monitor
    struct SourceIdentity {
        int32_t stage_id, stage_attempt_number, partition_id;
        int64_t task_attempt_id;
        int32_t attempt_number, num_partitions, cpus;
        std::shared_ptr<memory::TaskMemoryManager> task_memory_manager;
        std::shared_ptr<LocalProperties> local_properties;
        std::shared_ptr<executor::TaskMetrics> task_metrics;
        Resources resources;
    };
    const SourceIdentity &require_source() const;
    const std::optional<SourceIdentity> source_;
    const std::optional<NativeExecutionIdentity> native_;
    const NativeCancellationView native_cancellation_;
    mutable std::mutex lock_;
    bool completed_ = false;
    std::exception_ptr failure_cause_;
    std::vector<std::shared_ptr<util::TaskCompletionListener>> completion_callbacks_;
    std::vector<std::shared_ptr<util::TaskFailureListener>> failure_callbacks_;
    std::optional<std::thread::id> listener_invocation_thread_;
    // Atomic shared_ptr publication adapts source volatile references.
    std::shared_ptr<const std::string> reason_if_killed_;
    std::shared_ptr<shuffle::FetchFailedException> fetch_failed_;
    struct PendingInterrupt { InterruptSignal signal; std::string reason; };
    std::optional<PendingInterrupt> pending_interrupt_; // companion monitor
    bool interruptible_ = true; // companion monitor
};
} // namespace lemo
