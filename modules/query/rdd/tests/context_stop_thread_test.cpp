#include "gtest_runner.hpp"
/*
 * Contract adaptation of Spark 4.0.1, commit
 * 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * SparkContext.scala:2278-2297, AsyncEventQueue.scala and LiveListenerBus.scala.
 * Licensed under Apache License 2.0. https://www.apache.org/licenses/LICENSE-2.0
 * These fixtures install narrow stop consumers, not the complete Context.stop
 * state machine, listener guard, scheduler shutdown or exit-code overload.
 */
#include "lemo/rdd/control_throwable.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/rdd/live_listener_bus.hpp"
#include "lemo/rdd/rdd_base.hpp"
#include "lemo/configuration/spark_conf.hpp"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>

namespace {
namespace u = lemo::util;
namespace scheduler = lemo::scheduler;
namespace metrics = lemo::metrics;
using namespace std::chrono_literals;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
template<class E, class F> void rejects(F body) {
    try { body(); } catch (const E &) { return; }
    throw std::runtime_error("expected explicit refusal");
}
template<class F> bool eventually(F predicate) {
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    do {
        if (predicate()) return true;
        std::this_thread::sleep_for(1ms);
    } while (std::chrono::steady_clock::now() < deadline);
    return predicate();
}
struct Gate {
    std::mutex mutex;
    std::condition_variable changed;
    bool entered = false, released = false, timed_out = false;
    void park() {
        std::unique_lock<std::mutex> lock(mutex);
        entered = true;
        changed.notify_all();
        if (!changed.wait_for(lock, 5s, [&] { return released; })) timed_out = true;
    }
    bool wait() {
        std::unique_lock<std::mutex> lock(mutex);
        return changed.wait_for(lock, 2s, [&] { return entered; });
    }
    void release() {
        { std::lock_guard<std::mutex> lock(mutex); released = true; }
        changed.notify_all();
    }
    bool timeout() {
        std::lock_guard<std::mutex> lock(mutex);
        return timed_out;
    }
};
struct ReleaseGate {
    std::shared_ptr<Gate> gate;
    ~ReleaseGate() { gate->release(); }
};
struct State {
    std::promise<void> stopped, logged, destroyed;
    std::atomic<int> calls{0}, logs{0};
    // Read only after the matching promise publishes these worker writes.
    std::thread::id worker, destroyer;
    const lemo::SparkContext *identity = nullptr;
    bool marker = false;
    int inherited_value = 0;
    std::exception_ptr observed_error;
};
struct Context : lemo::SparkContext {
    explicit Context(std::shared_ptr<State> value) : state(std::move(value)) {}
    std::shared_ptr<State> state;
    std::function<void(Context &)> stop_body;
    std::function<void(std::exception_ptr)> log_body;
    ~Context() override {
        state->destroyer = std::this_thread::get_id();
        state->destroyed.set_value();
    }
    int32_t new_rdd_id() override {
        throw std::logic_error("not an RDD execution fixture");
    }
    void stop() override {
        ++state->calls;
        state->worker = std::this_thread::get_id();
        state->identity = this;
        if (stop_body) stop_body(*this);
        else lemo::SparkContext::stop();
        state->stopped.set_value();
    }
protected:
    void log_stop_error(std::exception_ptr error) const override {
        ++state->logs;
        state->observed_error = error;
        if (log_body) log_body(error);
        state->logged.set_value();
    }
};

void unbound_and_unowned_refuse() {
    check(!u::ThreadContext::is_bound(), "test entry must be unbound");
    auto state = std::make_shared<State>();
    auto context = std::make_shared<Context>(state);
    rejects<std::logic_error>([&] { context->stop_in_new_thread(); });
    check(state->calls == 0 && !u::ThreadContext::is_bound(),
        "unbound entry refuses before stop and cannot bootstrap an inherited context");
    auto root = u::ThreadContext::bind_root();
    Context stack(std::make_shared<State>());
    rejects<std::bad_weak_ptr>([&] { stack.stop_in_new_thread(); });
    check(stack.state->calls == 0, "stack Context cannot start a dangling asynchronous stop");
}

// Source constructs a fresh daemon inside the caller's current inherited scope.
void inherited_scope_identity_and_worker_release() {
    auto state = std::make_shared<State>();
    auto done = state->stopped.get_future();
    auto destroyed = state->destroyed.get_future();
    auto gate = std::make_shared<Gate>();
    ReleaseGate release{gate};
    auto variable = std::make_shared<u::DynamicVariable<int>>(0);
    variable->set_value(11);
    auto context = std::make_shared<Context>(state);
    const auto original = context.get();
    const auto caller = std::this_thread::get_id();
    context->stop_body = [gate, state, variable](Context &) {
        gate->park();
        state->marker = scheduler::LiveListenerBus::within_listener_thread().value();
        state->inherited_value = variable->value();
        variable->set_value(99);
        scheduler::LiveListenerBus::within_listener_thread().set_value(false);
    };
    scheduler::LiveListenerBus::within_listener_thread().with_value(true, [&] {
        variable->with_value(21, [&] { context->stop_in_new_thread(); });
    });
    const bool entered = gate->wait();
    const bool returned_while_blocked = done.wait_for(0ms) != std::future_status::ready;
    variable->set_value(12);
    std::weak_ptr<Context> weak = context;
    context.reset();
    const bool retained = !weak.expired();
    gate->release();
    const bool completed = done.wait_for(2s) == std::future_status::ready;
    const bool released = destroyed.wait_for(2s) == std::future_status::ready;
    check(entered && returned_while_blocked && retained && completed && released && !gate->timeout(),
        "stop returns without joining blocked work and retains its Context until body completion");
    check(eventually([&] { return weak.expired(); }) && state->calls == 1 && state->logs == 0 &&
        state->identity == original && state->worker != caller && state->destroyer == state->worker,
        "real stop targets original Context on a separate worker and safely drops its last owner there");
    check(state->marker && state->inherited_value == 21 && variable->value() == 12 &&
        !scheduler::LiveListenerBus::within_listener_thread().value(),
        "construction inherits marker and dynamic slot while parent and child writes remain independent");
}

struct RepeatState {
    std::atomic<int> calls{0}, completed{0};
    std::shared_ptr<Gate> gate = std::make_shared<Gate>();
    std::promise<void> done;
};
struct RepeatContext : lemo::SparkContext {
    explicit RepeatContext(std::shared_ptr<RepeatState> value) : state(std::move(value)) {}
    const std::shared_ptr<RepeatState> state;
    int32_t new_rdd_id() override { throw std::logic_error("not an RDD fixture"); }
    void stop() override {
        ++state->calls;
        state->gate->park();
        if (++state->completed == 2) state->done.set_value();
    }
};
void every_request_invokes_the_stop_consumer() {
    auto state = std::make_shared<RepeatState>();
    auto done = state->done.get_future();
    ReleaseGate release{state->gate};
    auto context = std::make_shared<RepeatContext>(state);
    context->stop_in_new_thread();
    context->stop_in_new_thread();
    const bool both_started = eventually([&] { return state->calls == 2; });
    std::weak_ptr<RepeatContext> weak = context;
    context.reset();
    state->gate->release();
    const bool both_finished = done.wait_for(2s) == std::future_status::ready;
    check(both_started && both_finished && state->calls == 2 && !state->gate->timeout() &&
        eventually([&] { return weak.expired(); }),
        "each helper request starts a daemon and invokes stop; dedup belongs to the unported full stop lifecycle");
}

struct StopControl final : u::control::ControlThrowable {};
// stopInNewThread catches every Throwable; it must not use Utils' NonFatal filter.
void all_stop_failures_keep_identity_and_log_owner() {
    const std::exception_ptr failures[] = {
        std::make_exception_ptr(std::runtime_error("ordinary stop failure")),
        std::make_exception_ptr(std::bad_alloc()),
        std::make_exception_ptr(73),
        std::make_exception_ptr(StopControl())
    };
    for (const auto &failure : failures) {
        auto state = std::make_shared<State>();
        auto logged = state->logged.get_future();
        auto destroyed = state->destroyed.get_future();
        auto stop_gate = std::make_shared<Gate>(), log_gate = std::make_shared<Gate>();
        ReleaseGate release_stop{stop_gate}, release_log{log_gate};
        auto context = std::make_shared<Context>(state);
        const auto original = context.get();
        context->stop_body = [stop_gate, failure](Context &) {
            stop_gate->park();
            std::rethrow_exception(failure);
        };
        context->log_body = [log_gate](std::exception_ptr) { log_gate->park(); };
        context->stop_in_new_thread();
        const bool started = stop_gate->wait();
        std::weak_ptr<Context> weak = context;
        context.reset();
        const bool retained_in_body = !weak.expired();
        stop_gate->release();
        const bool logging = log_gate->wait();
        const bool retained_in_log = !weak.expired() &&
            destroyed.wait_for(0ms) != std::future_status::ready;
        log_gate->release();
        const bool log_finished = logged.wait_for(2s) == std::future_status::ready;
        const bool owner_released = destroyed.wait_for(2s) == std::future_status::ready;
        check(started && retained_in_body && logging && retained_in_log && log_finished && owner_released &&
            !stop_gate->timeout() && !log_gate->timeout(),
            "last external Context owner may leave before failed stop and logging finish safely");
        check(eventually([&] { return weak.expired(); }) && state->calls == 1 && state->logs == 1 &&
            state->observed_error == failure && state->identity == original && state->worker == state->destroyer,
            "all exception categories reach original Context logger with original exception_ptr identity");
        // The local daemon handle is intentionally not exposed by the API.
        // Identity after the logger's rethrow is source-reviewed, not asserted
        // through a synthetic API that production callers do not possess.
    }
}

void default_stop_is_an_observable_refusal() {
    auto state = std::make_shared<State>();
    auto logged = state->logged.get_future();
    auto destroyed = state->destroyed.get_future();
    auto context = std::make_shared<Context>(state);
    context->stop_in_new_thread();
    check(logged.wait_for(2s) == std::future_status::ready,
        "uninstalled default Context.stop is logged as a failed asynchronous stop");
    check(state->calls == 1 && state->logs == 1, "default stop never silently succeeds");
    bool precise_refusal = false;
    try { std::rethrow_exception(state->observed_error); }
    catch (const std::logic_error &error) {
        precise_refusal = std::string(error.what()).find("lifecycle is not connected") != std::string::npos;
    }
    check(precise_refusal, "default stop states the missing lifecycle contract");
    // Let the body finish while its caller still owns the Context, then drop
    // that owner. Neither ordering may leave a daemon-owned Context cycle.
    context.reset();
    check(destroyed.wait_for(2s) == std::future_status::ready,
        "release after stop logging also permits eventual Context destruction");
}

struct SourceMetricsSystem : metrics::MetricsSystem {
    explicit SourceMetricsSystem(std::shared_ptr<lemo::SparkConf> conf) : metrics::MetricsSystem("test", std::move(conf)) {}
    std::shared_ptr<metrics::MetricRegistry> registry = std::make_shared<metrics::MetricRegistry>();
    void register_source(std::shared_ptr<metrics::source::Source> source) override {
        registry->register_metric(source->source_name(), source->metric_registry());
    }
};
struct StopBus {
    std::weak_ptr<scheduler::LiveListenerBus> bus;
    ~StopBus() {
        try { if (auto live = bus.lock()) live->stop(); }
        catch (...) { /* Assertion unwinding must retain the original failure. */ }
    }
};
struct FailureState {
    std::thread::id dispatcher;
    bool marker = false;
    std::atomic<int> calls{0};
};
struct FatalListener : scheduler::SparkListener {
    explicit FatalListener(std::shared_ptr<FailureState> value) : state(std::move(value)) {}
    std::shared_ptr<FailureState> state;
    void on_other_event(const scheduler::SparkListenerEvent &) override {
        state->dispatcher = std::this_thread::get_id();
        state->marker = scheduler::LiveListenerBus::within_listener_thread().value();
        ++state->calls;
        throw std::bad_alloc();
    }
};

// Actual production handoff: AsyncEventQueue -> Utils -> base stopInNewThread
// -> fixture stop consumer -> the very same LiveListenerBus.stop and queue join.
void real_listener_failure_stops_original_bus_from_another_thread() {
    auto conf = std::make_shared<lemo::SparkConf>(false);
    auto bus = std::make_shared<scheduler::LiveListenerBus>(conf);
    auto system = std::make_shared<SourceMetricsSystem>(conf);
    auto failure = std::make_shared<FailureState>();
    auto state = std::make_shared<State>();
    auto stopped = state->stopped.get_future();
    auto destroyed = state->destroyed.get_future();
    auto context = std::make_shared<Context>(state);
    const auto original = context.get();
    const std::weak_ptr<scheduler::LiveListenerBus> weak_bus = bus;
    context->stop_body = [weak_bus](Context &) {
        auto original_bus = weak_bus.lock();
        if (!original_bus) throw std::logic_error("fixture bus expired before stop");
        original_bus->stop();
    };
    // Weak backlink avoids fixture Context -> bus -> Context ownership cycles.
    bus->add_to_shared_queue(std::make_shared<FatalListener>(failure));
    bus->start(context, system);
    StopBus cleanup{bus};
    check(system->registry->get_counters().get("LiveListenerBus.numEventsPosted") ==
        bus->metrics()->num_events_posted, "actual Source registration feeds a real metric consumer");
    bus->post(std::make_shared<scheduler::SparkListenerEvent>());
    const bool completed = stopped.wait_for(2s) == std::future_status::ready;
    // Idempotent external teardown also reclaims the fixture on assertion paths.
    bus->stop();
    check(completed && state->calls == 1 && state->logs == 0 && failure->calls == 1 &&
        state->identity == original && state->worker != failure->dispatcher && failure->marker &&
        bus->active_queues().empty(),
        "fatal dispatch uses real asynchronous Context stop and joins original bus without self-join");
    context.reset();
    bus.reset();
    check(destroyed.wait_for(2s) == std::future_status::ready,
        "listener integration releases all Context references after worker and bus teardown");
}
} // namespace

TEST(ContextStopThread, UnboundAndUnownedRefuse) {
    unbound_and_unowned_refuse();
}

TEST(ContextStopThread, InheritedScopeIdentityAndWorkerRelease) {
    auto root = u::ThreadContext::bind_root();
    inherited_scope_identity_and_worker_release();
}

TEST(ContextStopThread, EveryRequestInvokesTheStopConsumer) {
    auto root = u::ThreadContext::bind_root();
    every_request_invokes_the_stop_consumer();
}

TEST(ContextStopThread, AllStopFailuresKeepIdentityAndLogOwner) {
    auto root = u::ThreadContext::bind_root();
    all_stop_failures_keep_identity_and_log_owner();
}

TEST(ContextStopThread, DefaultStopIsAnObservableRefusal) {
    auto root = u::ThreadContext::bind_root();
    default_stop_is_an_observable_refusal();
}

TEST(ContextStopThread, RealListenerFailureStopsOriginalBusFromAnotherThread) {
    auto root = u::ThreadContext::bind_root();
    real_listener_failure_stops_original_bus_from_another_thread();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
