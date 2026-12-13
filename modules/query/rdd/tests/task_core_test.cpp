#include "gtest_runner.hpp"
// Oracle: Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// scheduler/Task.scala fields/kill/collectAccumulatorUpdates and
// TaskContextSuite.scala:430-478. No Task.run or task-local computation is installed.
#include "lemo/scheduler/task.hpp"
#include "lemo/scheduler/task_set.hpp"
#include "lemo/scheduler/dag_scheduler_event.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include "lemo/rdd/accumulator.hpp"
#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <thread>
#include <type_traits>

namespace lemo::scheduler {
class TaskTestProbe {
public:
    static Task::MetricBytes bytes(const Task &task) { return task.serialized_task_metrics_; }
    static auto memory_manager(const Task &task) { return task.task_memory_manager_; }
    static void install_signal(Task &task, std::shared_ptr<const TaskContext::InterruptSignal> signal) {
        std::atomic_store(&task.task_thread_interrupt_, std::move(signal));
    }
};
}
namespace {
namespace s = lemo::scheduler;
namespace e = lemo::executor;
namespace u = lemo::util;
using Context = lemo::TaskContextImpl;
using Probe = s::TaskTestProbe;
using Signal = lemo::TaskContext::InterruptSignal;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error("expected task contract operation to reject");
}
struct FixtureTask final : s::Task {
    using Task::Task;
    int body_calls = 0;
    mutable std::vector<int64_t> logged_ids;
    std::function<void()> on_log;
    TaskResult run_task(lemo::TaskContext &) override {
        ++body_calls;
        throw std::logic_error("task execution is outside this fixture");
    }
    void set_deserialize_times(int64_t elapsed, int64_t cpu) {
        executor_deserialize_time_ns_ = elapsed;
        executor_deserialize_cpu_time_ = cpu;
    }
    void log_not_interruptible(int64_t id) const override {
        logged_ids.push_back(id);
        if (on_log) on_log();
    }
};
std::shared_ptr<FixtureTask> task(int32_t partition = 5) {
    return std::make_shared<FixtureTask>(17, 2, partition, 31, nullptr,
        std::make_shared<lemo::LocalProperties>(), std::make_shared<std::vector<uint8_t>>());
}
std::shared_ptr<Context> context(std::shared_ptr<e::TaskMetrics> metrics = e::TaskMetrics::empty()) {
    return std::make_shared<Context>(17, 2, 5, 1234, 3, 31, nullptr,
        std::make_shared<lemo::LocalProperties>(), nullptr, std::move(metrics), 1);
}
struct ObservingContext final : Context {
    using Context::Context;
    std::function<void()> on_mark;
    mutable int metrics_calls = 0;
    void mark_interrupted(std::string reason) override {
        Context::mark_interrupted(std::move(reason));
        if (on_mark) on_mark();
    }
    std::shared_ptr<e::TaskMetrics> task_metrics() const override {
        ++metrics_calls;
        return Context::task_metrics();
    }
};
std::shared_ptr<ObservingContext> observing(std::shared_ptr<e::TaskMetrics> metrics = e::TaskMetrics::empty()) {
    return std::make_shared<ObservingContext>(17, 2, 5, 1234, 3, 31, nullptr,
        std::make_shared<lemo::LocalProperties>(), nullptr, std::move(metrics), 1);
}
struct Resource { int &closes; void close() { ++closes; } };
void construction_and_refusals() {
    static_assert(std::is_abstract_v<s::Task> && !std::is_copy_constructible_v<s::Task>);
#define CONST_FIELD(field) static_assert(std::is_const_v<decltype(s::Task::field)>);
    CONST_FIELD(stage_id) CONST_FIELD(stage_attempt_id) CONST_FIELD(partition_id)
    CONST_FIELD(num_partitions) CONST_FIELD(artifacts) CONST_FIELD(job_id)
    CONST_FIELD(app_id) CONST_FIELD(app_attempt_id) CONST_FIELD(is_barrier)
#undef CONST_FIELD
    auto properties = std::make_shared<lemo::LocalProperties>();
    auto bytes = std::make_shared<std::vector<uint8_t>>(std::initializer_list<uint8_t>{0, 128, 255});
    FixtureTask value(17, 2, 19, 31, {}, properties, bytes, 9, std::string(""), std::string("attempt"), true);
    check(value.stage_id == 17 && value.stage_attempt_id == 2 && value.partition_id == 19 &&
        value.num_partitions == 31 && !value.artifacts && value.local_properties == properties &&
        Probe::bytes(value) == bytes && value.job_id == std::optional<int32_t>(9) &&
        value.app_id == std::optional<std::string>("") && value.app_attempt_id == "attempt" && value.is_barrier,
        "source constructor keeps independent identities, optional presence and object references");
    bytes->at(1) = 13; properties->set_property("key", "value");
    check(Probe::bytes(value)->at(1) == 13 && value.local_properties->get_property("key") == "value",
        "opaque byte array and Properties are shared references, not encoded or cloned");
    check(value.epoch == -1 && !value.context() && !value.reason_if_killed() &&
        value.preferred_locations().empty() && !Probe::memory_manager(value) &&
        value.executor_deserialize_time_ns() == 0 && value.executor_deserialize_cpu_time() == 0,
        "source initial epoch/context/cancellation/locations/deserialization defaults");
    value.set_deserialize_times(42, 29); value.epoch = 8; value.set_task_memory_manager({});
    check(value.executor_deserialize_time_ns() == 42 && value.executor_deserialize_cpu_time() == 29 &&
        value.epoch == 8 && !Probe::memory_manager(value), "source setter and protected timing getters");
    FixtureTask defaults(0, 0, 0, 1, {}, {}, {});
    check(!defaults.job_id && !defaults.app_id && !defaults.app_attempt_id && !defaults.is_barrier &&
        !defaults.local_properties && !Probe::bytes(defaults), "None and source nullable references remain distinct from empty");
    rejects<std::invalid_argument>([&] { value.run(1, 0, {}, 0, {}); });
    rejects<s::UnsupportedTaskPath>([&] { value.run(1, 0, {}, 1, {}); });
    std::optional<std::shared_ptr<lemo::internal::plugin::PluginContainer>> some_null{
        std::shared_ptr<lemo::internal::plugin::PluginContainer>{}};
    rejects<s::UnsupportedTaskPath>([&] { value.run(1, 0, {}, 1, {}, some_null); });
    rejects<s::UnsupportedTaskPath>([&] { value.metrics(); });
    rejects<s::UnsupportedTaskPath>([&] { value.metrics(); });
    check(value.body_calls == 0 && !value.context() && !lemo::TaskContext::get() &&
        Probe::bytes(value) == bytes, "unported run/metrics never execute body or fabricate a context/metrics payload");
}
void immediate_kill_and_monitor() {
    auto value = task(); int signals = 0;
    Probe::install_signal(*value, std::make_shared<const Signal>([&] { ++signals; }));
    value->kill(true, "before-context");
    check(value->reason_if_killed() == "before-context" && signals == 0, "kill before run only stores source reason");
    auto current = context(); value->set_context(current);
    check(!current->is_interrupted(), "plain context assignment does not pretend to install Task.run pre-kill propagation");
    value->kill(false, "no-thread");
    check(current->get_kill_reason() == "no-thread" && signals == 0, "false marks context without thread signal");
    value->kill(true, "again"); value->kill(true, "again");
    check(signals == 2 && value->reason_if_killed() == "again" && current->get_kill_reason() == "again",
        "source code repeats thread interrupt and reason writes rather than deduplicating calls");
    value->kill(false, "");
    check(value->reason_if_killed().has_value() && value->reason_if_killed()->empty() &&
        current->get_kill_reason().has_value() && current->get_kill_reason()->empty(), "empty reason is present, not null");

    auto monitored = task(); auto monitor_context = context(); monitored->set_context(monitor_context);
    bool published = false, untouched_while_locked = false;
    std::thread killer;
    {
        std::lock_guard<std::recursive_mutex> guard(lemo::TaskContext::interruption_mutex());
        killer = std::thread([&] { monitored->kill(false, "monitored"); });
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!(published = monitored->reason_if_killed().has_value()) && std::chrono::steady_clock::now() < until)
            std::this_thread::yield();
        untouched_while_locked = !monitor_context->is_interrupted();
    }
    killer.join();
    check(published && untouched_while_locked && monitor_context->get_kill_reason() == "monitored",
        "reason is published before the shared monitor, context mutation waits for it");
}
void pending_interrupt_and_signal_publication() {
    auto value = task(); auto current = context(); value->set_context(current);
    int closes = 0; std::vector<int> calls;
    auto signal = std::make_shared<const Signal>([n = 0, &calls]() mutable { calls.push_back(++n); });
    Probe::install_signal(*value, signal);
    rejects<lemo::TaskKilledException>([&] {
        current->create_resource_uninterruptibly([&] {
            value->kill(true, "pending");
            check(!current->is_interrupted() && calls.empty() && value->reason_if_killed() == "pending" &&
                value->logged_ids == std::vector<int64_t>{1234}, "protected resource defers mark and signal after recording reason/log");
            (*signal)(); // Another call to the same original thread signal.
            return std::make_shared<Resource>(Resource{closes});
        });
    });
    check(current->get_kill_reason() == "pending" && calls == std::vector<int>({1, 2}) && closes == 0,
        "pending signal shares its mutable callable identity instead of cloning it");
    current->mark_task_completed(); check(closes == 1, "resource registered before deferred cancellation closes at completion");

    auto overwritten = task(); auto deferred = context(); overwritten->set_context(deferred); int unwanted = 0;
    Probe::install_signal(*overwritten, std::make_shared<const Signal>([&] { ++unwanted; }));
    rejects<lemo::TaskKilledException>([&] {
        deferred->create_resource_uninterruptibly([&] {
            overwritten->kill(true, "old"); overwritten->kill(false, "latest");
            return std::make_shared<Resource>(Resource{closes});
        });
    });
    check(unwanted == 0 && deferred->get_kill_reason() == "latest" && overwritten->reason_if_killed() == "latest",
        "last pending request replaces both reason and optional thread");
    deferred->mark_task_completed();

    auto late = task(); auto on_mark = observing(); late->set_context(on_mark); int late_signals = 0;
    on_mark->on_mark = [&] { Probe::install_signal(*late, std::make_shared<const Signal>([&] { ++late_signals; })); };
    late->kill(true, "late-published");
    check(late_signals == 1, "interruptible branch reads source taskThread after markInterrupted");
    auto logged = task(); auto in_resource = context(); logged->set_context(in_resource);
    logged->on_log = [&] { Probe::install_signal(*logged, std::make_shared<const Signal>([&] { ++late_signals; })); };
    rejects<lemo::TaskKilledException>([&] {
        in_resource->create_resource_uninterruptibly([&] {
            logged->kill(true, "log-published"); return std::make_shared<Resource>(Resource{closes});
        });
    });
    check(late_signals == 2, "noninterruptible branch reads source taskThread after logging");
    in_resource->mark_task_completed();
}
void receiver_lifetime() {
    auto value = task(); auto current = context(); value->set_context(current);
    std::weak_ptr<FixtureTask> weak = value; bool signaled_alive = false;
    Probe::install_signal(*value, std::make_shared<const Signal>([&] {
        value.reset();
        signaled_alive = !weak.expired() && current->get_kill_reason() == "release-owner";
    }));
    value->kill(true, "release-owner");
    check(signaled_alive && !value && weak.expired(), "same Task survives signal callback then releases after completed call");
}
std::shared_ptr<u::LongAccumulator> external(int64_t id, bool count_failed, int64_t value) {
    auto accumulator = std::make_shared<u::LongAccumulator>();
    accumulator->set_metadata(u::AccumulatorMetadata{id, std::string("external"), count_failed});
    if (value != 0) accumulator->add(value);
    return accumulator;
}
void accumulator_collection() {
    auto value = task(); check(value->collect_accumulator_updates().empty(), "no context means source empty sequence");
    auto metrics = e::TaskMetrics::empty(); metrics->inc_memory_bytes_spilled(10);
    auto current = observing(metrics); value->set_context(current);
    auto internal = value->collect_accumulator_updates();
    check(internal.size() == 2 && internal[0]->name() == "internal.metrics.resultSize" &&
        std::any_cast<int64_t>(internal[0]->value_any()) == 0 && internal[1]->name() == "internal.metrics.memoryBytesSpilled" &&
        std::any_cast<int64_t>(internal[1]->value_any()) == 10 && current->metrics_calls == 2,
        "TaskContextSuite oracle: resultSize zero exception plus updated spill, source two context metrics reads");
    auto excluded = external(900, false, 0); auto included = external(901, true, 1);
    metrics->register_accumulator(excluded); metrics->register_accumulator(excluded); metrics->register_accumulator(included);
    auto success = value->collect_accumulator_updates(false);
    check(success == s::Task::Accumulators({internal[0], internal[1], excluded, excluded, included}),
        "success retains zero external values, order, duplicate objects and original identities");
    auto failed = value->collect_accumulator_updates(true);
    check(failed == s::Task::Accumulators({internal[0], internal[1], included}),
        "failed task filters only external countFailedValues, keeping internal metrics");
    metrics->register_accumulator({});
    check(!value->collect_accumulator_updates(false).back(), "successful external sequence does not dereference nullable entries");
    rejects<std::logic_error>([&] { value->collect_accumulator_updates(true); });
    value->set_context(context({})); rejects<std::logic_error>([&] { value->collect_accumulator_updates(); });
    value->set_context({}); check(!value->context(), "context reference supports the source null assignment");
}
void actual_task_set_and_event_consumers() {
    auto first = task(5); auto second = task(19); std::weak_ptr<s::Task> weak = first;
    {
        auto tasks = std::make_shared<s::TaskSet::Tasks>(s::TaskSet::Tasks{second, first, second});
        s::TaskSet set(tasks, 17, 2, 9, first->local_properties, 0, std::nullopt);
        s::BeginEvent begin(first, {}); s::CompletionEvent completion(first, {}, {}, {}, {}, {});
        s::SpeculativeTaskSubmitted speculative(second, 0);
        check(set.tasks == tasks && set.tasks->at(0) == second && set.tasks->at(1) == first &&
            set.tasks->at(2) == second && set.tasks->at(0)->partition_id == 19 &&
            begin.task == first && completion.task == first && speculative.task == second,
            "permanent TaskSet and DAG events hold ordered nonnull original Tasks, not partition-index copies");
        first->epoch = 7; first.reset();
        check(!weak.expired() && begin.task->epoch == 7 && completion.task == weak.lock(),
            "real consumers retain Task after producer release and observe same metadata");
    }
    check(weak.expired() && second->body_calls == 0, "metadata consumer release introduces no Task owning cycle or execution");
}
}

TEST(TaskCore, ConstructionAndRefusals) {
    construction_and_refusals();
}

TEST(TaskCore, ImmediateKillAndMonitor) {
    immediate_kill_and_monitor();
}

TEST(TaskCore, PendingInterruptAndSignalPublication) {
    pending_interrupt_and_signal_publication();
}

TEST(TaskCore, ReceiverLifetime) {
    receiver_lifetime();
}

TEST(TaskCore, AccumulatorCollection) {
    accumulator_collection();
}

TEST(TaskCore, ActualTaskSetAndEventConsumers) {
    actual_task_set_and_event_consumers();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
