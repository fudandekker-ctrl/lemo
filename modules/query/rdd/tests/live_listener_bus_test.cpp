#include "gtest_runner.hpp"
/*
 * Contract adaptation of Apache Spark 4.0.1, commit
 * 29434ea766b0fc3c3bf6eaadb43a8f931133649e, SparkListenerSuite.scala,
 * LiveListenerBus.scala and AsyncEventQueue.scala. Apache License, Version 2.0.
 * JobEnd is not a migrated payload: numbered other_event values exercise the
 * same queue transitions without claiming JobEnd support.
 */
#include "lemo/rdd/live_listener_bus.hpp"
#include "lemo/rdd/rdd_base.hpp"
#include "lemo/rdd/resource_profile_manager.hpp"
#include "lemo/rdd/thread_interruption.hpp"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <thread>

namespace {
using namespace std::chrono_literals;
using namespace lemo::scheduler;
using lemo::SparkConf;
namespace metrics = lemo::metrics;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
template<class E = std::exception, class F> void rejects(F body) {
    try { body(); } catch (const E &) { return; }
    throw std::runtime_error("expected rejected operation");
}
template<class F> bool eventually(F predicate, std::chrono::milliseconds timeout = 2000ms) {
    const auto until = std::chrono::steady_clock::now() + timeout;
    do {
        if (predicate()) return true;
        std::this_thread::sleep_for(1ms);
    } while (std::chrono::steady_clock::now() < until);
    return predicate();
}
struct Event : SparkListenerEvent {
    explicit Event(int value) : value(value) {}
    const int value;
};
void post(const std::shared_ptr<LiveListenerBus> &bus, int id = 0) {
    bus->post(std::make_shared<Event>(id));
}
struct Listener : SparkListener {
    std::atomic<int> calls{0};
    std::atomic<bool> marker{false};
    std::function<void(const SparkListenerEvent &)> callback;
    void on_other_event(const SparkListenerEvent &event) override {
        ++calls;
        marker = LiveListenerBus::within_listener_thread().value();
        if (callback) callback(event);
    }
};
struct DerivedListener final : Listener {};
struct Context : lemo::SparkContext {
    std::atomic<int> stop_requests{0};
    std::atomic<bool> marker_at_request{false};
    int32_t new_rdd_id() override { throw std::logic_error("not an RDD execution fixture"); }
    // This records the existing narrow failure role, not a working context host.
    void stop_in_new_thread() override {
        marker_at_request = LiveListenerBus::within_listener_thread().value();
        ++stop_requests;
    }
};
struct MetricsSystem : metrics::MetricsSystem {
    explicit MetricsSystem(std::shared_ptr<SparkConf> conf) : metrics::MetricsSystem("test", std::move(conf)) {}
    std::shared_ptr<metrics::MetricRegistry> registry = std::make_shared<metrics::MetricRegistry>();
    std::shared_ptr<metrics::source::Source> source;
    std::function<void()> on_register;
    int registrations = 0;
    void register_source(std::shared_ptr<metrics::source::Source> value) override {
        ++registrations;
        source = std::move(value);
        // Exercise an actual metric consumer. Registry children propagate later
        // queue/class additions and removals; this is not a no-op source mock.
        registry->register_metric(source->source_name(), source->metric_registry());
        if (on_register) on_register();
    }
};
struct Fixture {
    std::shared_ptr<SparkConf> conf = std::make_shared<SparkConf>(false);
    std::shared_ptr<LiveListenerBus> bus = std::make_shared<LiveListenerBus>(conf);
    std::shared_ptr<Context> context = std::make_shared<Context>();
    std::shared_ptr<MetricsSystem> system = std::make_shared<MetricsSystem>(conf);
    bool start_attempted = false;
    ~Fixture() {
        if (!bus || !start_attempted) return;
        try {
            // Callback gates unwind first; do not leave an ordinary assertion
            // failure holding a running queue's native ownership lease.
            conf->set("spark.scheduler.listenerbus.exitTimeout", "0ms");
            bus->stop();
        } catch (const std::exception &error) {
            ADD_FAILURE() << "bus fixture cleanup: " << error.what();
        } catch (...) {
            ADD_FAILURE() << "bus fixture cleanup raised a non-standard exception";
        }
    }
    void start() { start_attempted = true;bus->start(context, system); }
    std::shared_ptr<metrics::Gauge<int32_t>> size(const std::string &queue) const {
        auto gauge = std::dynamic_pointer_cast<metrics::Gauge<int32_t>>(
            bus->metrics()->metric_registry()->get_gauges().get("queue." + queue + ".size"));
        check(bool(gauge), "queue publishes its typed FIFO gauge");
        return gauge;
    }
    std::shared_ptr<metrics::Counter> drops(const std::string &queue) const {
        return bus->metrics()->metric_registry()->counter("queue." + queue + ".numDroppedEvents");
    }
    std::shared_ptr<metrics::Timer> timer(const std::string &queue) const {
        return bus->metrics()->metric_registry()->timer("queue." + queue + ".listenerProcessingTime");
    }
};
struct Gate {
    std::mutex mutex;
    std::condition_variable condition;
    bool entered = false, released = false;
    void block() {
        std::unique_lock<std::mutex> lock(mutex);
        entered = true;
        condition.notify_all();
        condition.wait(lock, [&] { return released; });
    }
    bool await_entered() {
        std::unique_lock<std::mutex> lock(mutex);
        return condition.wait_for(lock, 2s, [&] { return entered; });
    }
    void release() {
        { std::lock_guard<std::mutex> lock(mutex); released = true; }
        condition.notify_all();
    }
};
struct ReleaseGate {
    std::shared_ptr<Gate> gate;
    ~ReleaseGate() { gate->release(); }
};
// Failure paths release the callback and never leave a thread with references
// to a dead test stack. A genuine monitor deadlock is reported by the bounded
// completion assertion, rather than hanging the thread object's destructor.
struct StopTask {
    struct State {
        std::atomic<bool> entered{false}, done{false};
        std::exception_ptr error;
    };
    std::shared_ptr<State> state = std::make_shared<State>();
    std::shared_ptr<Gate> gate;
    std::thread thread;
    StopTask(std::shared_ptr<LiveListenerBus> bus, std::shared_ptr<Gate> unblock)
        : gate(std::move(unblock)), thread([bus, result = state] {
            result->entered = true;
            try { bus->stop(); } catch (...) { result->error = std::current_exception(); }
            result->done = true;
        }) {}
    ~StopTask() {
        gate->release();
        if (thread.joinable()) {
            if (state->done.load()) thread.join(); else thread.detach();
        }
    }
    void finish() {
        gate->release();
        check(eventually([&] { return state->done.load(); }), "bus stop completes without monitor deadlock");
        thread.join();
        if (state->error) std::rethrow_exception(state->error);
    }
};

void basic_buffer_and_lifecycle() {
    Fixture f;
    const auto initial_buffer = f.bus->queued_events();
    check(f.bus->metrics()->num_events_posted->get_count() == 0 && initial_buffer && initial_buffer->empty(),
        "new bus has an empty pre-start buffer and no posts");
    rejects<std::logic_error>([&] { f.bus->stop(); });
    for (int id = 0; id < 5; ++id) post(f.bus, id);
    auto buffer = f.bus->queued_events();
    check(buffer && buffer->size() == 5 && f.bus->metrics()->num_events_posted->get_count() == 5,
        "pre-start posts count once and remain buffered without queues");
    buffer->clear();
    check(f.bus->queued_events()->size() == 5, "buffer inspection returns an independent copy");
    auto shared = std::make_shared<Listener>(), status = std::make_shared<Listener>();
    f.bus->add_to_shared_queue(shared);
    f.bus->add_to_status_queue(status);
    check(shared->calls == 0 && status->calls == 0, "late pre-start listeners see no early callbacks");
    f.start();
    f.bus->wait_until_empty();
    check(shared->calls == 5 && status->calls == 5 && shared->marker && status->marker,
        "start flushes all buffered events to each late listener");
    check(!f.bus->queued_events() && f.size("shared")->get_value() == 0 && f.timer("shared")->get_count() == 5,
        "start clears buffer and drain includes completed event timers");
    check(f.system->registrations == 1 && f.system->source == f.bus->metrics() &&
        f.system->registry->get_counters().get("LiveListenerBus.numEventsPosted") == f.bus->metrics()->num_events_posted,
        "start registers the original Source and exposes original counter through parent registry");
    check(f.bus->metrics()->num_events_posted->get_count() == 5, "flush does not count per queue or repost buffered events");
    rejects<std::logic_error>([&] { f.start(); });
    post(f.bus);
    f.bus->wait_until_empty();
    check(shared->calls == 6 && status->calls == 6 && f.bus->metrics()->num_events_posted->get_count() == 6,
        "one live post counts once across multiple queues");
    f.bus->stop();
    f.bus->stop();
    post(f.bus);
    check(shared->calls == 6 && f.bus->metrics()->num_events_posted->get_count() == 6 && f.bus->active_queues().empty(),
        "stop clears queues and later post changes neither delivery nor posted metric");
    rejects<std::logic_error>([&] { f.bus->add_to_shared_queue(std::make_shared<Listener>()); });
    check(!LiveListenerBus::within_listener_thread().value(), "parent marker stays false");
}

void named_queues_and_exact_classes() {
    Fixture f;
    f.conf->set("spark.scheduler.listenerbus.eventqueue.capacity", "5")
        .set("spark.scheduler.listenerbus.eventqueue.shared.capacity", "1")
        .set("spark.scheduler.listenerbus.eventqueue.eventLog.capacity", "2");
    auto first = std::make_shared<Listener>(), second = std::make_shared<Listener>();
    auto derived = std::make_shared<DerivedListener>();
    f.bus->add_to_shared_queue(first);
    f.bus->add_to_status_queue(second);
    f.bus->add_to_status_queue(derived);
    f.bus->add_to_event_log_queue(first);
    f.bus->add_to_management_queue(second);
    check(f.bus->active_queues() == std::set<std::string>{"shared", "appStatus", "eventLog", "executorManagement"},
        "all named wrappers route to source queue names");
    check(f.bus->get_queue_capacity("shared") == 1 && f.bus->get_queue_capacity("appStatus") == 5 &&
        f.bus->get_queue_capacity("eventLog") == 2 && !f.bus->get_queue_capacity("missing"),
        "named capacities override the global default and unknown queues are absent");
    check(f.bus->listeners().size() == 5 && f.bus->find_listeners_by_class<Listener>().size() == 4 &&
        f.bus->find_listeners_by_class<DerivedListener>().size() == 1,
        "listener queries preserve per-queue duplicates and match exact dynamic class");
    f.bus->remove_listener(first);
    check(f.bus->active_queues() == std::set<std::string>{"appStatus", "executorManagement"},
        "removal visits every queue and deletes newly empty pre-start queues");
    f.bus->remove_listener(second);
    check(f.bus->active_queues() == std::set<std::string>{"appStatus"}, "nonempty queue survives removal");
    f.bus->remove_listener(derived);
    check(f.bus->active_queues().empty() && f.bus->listeners().empty(), "last listener removes last queue");
    f.start();
    f.bus->stop();
}

void stop_drain_and_native_keepalive() {
    for (bool timed : {false, true}) {
        Fixture f;
        f.conf->set("spark.scheduler.listenerbus.exitTimeout", timed ? "10ms" : "0ms");
        auto gate = std::make_shared<Gate>();
        ReleaseGate release{gate};
        auto listener = std::make_shared<Listener>();
        auto completed = std::make_shared<std::atomic<int>>(0);
        listener->callback = [gate, completed](const auto &) { gate->block(); ++*completed; };
        f.bus->add_to_shared_queue(listener);
        f.start();
        post(f.bus);
        check(gate->await_entered(), "stop fixture reaches an in-flight callback");
        rejects<lemo::util::TimeoutException>([&] { f.bus->wait_until_empty(10); });
        StopTask stopping(f.bus, gate);
        check(eventually([&] { return stopping.state->entered.load(); }), "stopper entered");
        const bool returned = eventually([&] { return stopping.state->done.load(); }, 100ms);
        check(returned == timed && *completed == 0, "default stop drains; timed stop returns while callback remains alive");
        if (timed) {
            stopping.thread.join();
            if (stopping.state->error) std::rethrow_exception(stopping.state->error);
            std::weak_ptr<LiveListenerBus> weak = f.bus;
            f.bus.reset();
            check(!weak.expired(), "timed-stop worker retains bus until its callback finishes");
            gate->release();
            check(eventually([&] { return *completed == 1 && weak.expired(); }),
                "callback exit releases the worker's bus ownership lease");
        } else {
            stopping.finish();
            check(*completed == 1 && f.bus->active_queues().empty(), "unbounded stop returns only after drain and queue cleanup");
        }
    }
}

void bounded_fifo_and_buffer_flush() {
    {
        Fixture f;
        f.conf->set("spark.scheduler.listenerbus.eventqueue.capacity", "1");
        auto gate = std::make_shared<Gate>();
        ReleaseGate release{gate};
        auto listener = std::make_shared<Listener>();
        listener->callback = [gate](const auto &) { gate->block(); };
        f.bus->add_to_shared_queue(listener);
        f.start();
        post(f.bus);
        check(gate->await_entered(), "first post leaves FIFO and blocks in callback");
        check(f.size("shared")->get_value() == 0 && f.drops("shared")->get_count() == 0, "in-flight event is excluded from FIFO gauge");
        post(f.bus);
        post(f.bus);
        check(f.size("shared")->get_value() == 1 && f.drops("shared")->get_count() == 1 &&
            f.bus->metrics()->num_events_posted->get_count() == 3,
            "bounded queue drops exactly the excess event but bus counts every accepted post call");
        gate->release();
        f.bus->stop();
        check(listener->calls == 2 && f.timer("shared")->get_count() == 2, "stop drains both admitted events without timing poison");
    }
    {
        Fixture f;
        f.conf->set("spark.scheduler.listenerbus.eventqueue.capacity", "1");
        auto gate = std::make_shared<Gate>();
        ReleaseGate release{gate};
        auto listener = std::make_shared<Listener>();
        listener->callback = [gate](const auto &) { gate->block(); };
        for (int id = 0; id < 5; ++id) post(f.bus, id);
        f.bus->add_to_shared_queue(listener);
        f.start();
        check(gate->await_entered(), "buffer flush delivers an admitted event");
        // The worker can take zero or one event while start offers the buffer.
        // At most two are admitted (one in flight and one in the capacity-one FIFO).
        check(!f.bus->queued_events() && f.drops("shared")->get_count() >= 3 &&
            f.bus->metrics()->num_events_posted->get_count() == 5,
            "pre-start unbounded buffer is flushed through bounded, dropping queue admission");
        gate->release();
        f.bus->stop();
        check(listener->calls + f.drops("shared")->get_count() == 5 && f.timer("shared")->get_count() == listener->calls,
            "buffered posts are each either delivered once or dropped once");
    }
}

void interrupt(bool throw_interrupt) {
    if (throw_interrupt) throw lemo::util::EventLoopInterrupted();
    lemo::util::ThreadInterruption::interrupt_current_thread();
}
void interrupts_remove_across_queues() {
    for (bool throwing : {true, false}) {
        Fixture f;
        f.conf->set("spark.scheduler.listenerbus.eventqueue.capacity", "5");
        auto good = std::make_shared<Listener>(), good_status = std::make_shared<Listener>();
        auto broken = std::make_shared<Listener>();
        auto lone = std::make_shared<Listener>();
        broken->callback = [throwing](const auto &) { interrupt(throwing); };
        lone->callback = [throwing](const auto &) { interrupt(throwing); };
        // Same broken listener is present in two nonempty queues. Concurrent
        // callbacks may both see the old listener snapshot; removal still
        // visits both queues, while the lone event-log listener deletes its queue.
        f.bus->add_to_shared_queue(good);
        f.bus->add_to_shared_queue(broken);
        f.bus->add_to_status_queue(good_status);
        f.bus->add_to_status_queue(broken);
        f.bus->add_to_event_log_queue(lone);
        f.start();
        post(f.bus);
        f.bus->wait_until_empty();
        check(eventually([&] { return f.bus->active_queues() == std::set<std::string>{"shared", "appStatus"}; }),
            "interruption removes broken listeners globally and stops all resulting empty queues");
        check(f.bus->listeners().size() == 2 && good->calls == 1 && good_status->calls == 1 && lone->calls == 1,
            "healthy listener survives both interruption modes");
        for (int id = 0; id < 5; ++id) post(f.bus, id);
        f.bus->wait_until_empty();
        f.bus->stop();
        check(good->calls == 6 && good_status->calls == 6 && f.context->stop_requests == 0, "removed interrupted listeners cannot poison subsequent healthy delivery");
    }
}

void stop_does_not_hold_monitor_spark_30285() {
    for (bool throwing : {true, false}) {
        Fixture f;
        auto good_shared = std::make_shared<Listener>(), good_log = std::make_shared<Listener>();
        auto delayed = std::make_shared<Listener>();
        auto counted = std::make_shared<std::atomic<int>>(0);
        auto gate = std::make_shared<Gate>();
        ReleaseGate release{gate};
        delayed->callback = [gate, counted, throwing](const auto &raw) {
            gate->block();
            // Match DelayInterruptingJobCounter(3): IDs 0, 1 and 2
            // increment its counter; ID 3 interrupts without incrementing.
            if (static_cast<const Event &>(raw).value == 3) interrupt(throwing);
            else ++*counted;
        };
        f.bus->add_to_shared_queue(good_shared);
        f.bus->add_to_shared_queue(delayed);
        f.bus->add_to_event_log_queue(good_log);
        f.start();
        for (int id = 0; id < 5; ++id) post(f.bus, id);
        check(gate->await_entered(), "delayed interrupt fixture blocks first callback");
        StopTask stopping(f.bus, gate);
        check(eventually([&] { return stopping.state->entered.load(); }), "SPARK-30285 stopper entered");
        check(!eventually([&] { return stopping.state->done.load(); }, 50ms), "stop waits for blocked first callback");
        stopping.finish();
        check(f.bus->active_queues().empty() && good_shared->calls == 5 && good_log->calls == 5 && *counted == 3 && delayed->calls == 4,
            "SPARK-30285: stop joins without bus monitor, good counters reach five and delayed counter stays three");
    }
}

struct GaugeObserver : metrics::MetricRegistryListenerBase {
    std::function<void(const std::string &)> observe;
    void on_gauge_added(const std::string &name, const std::shared_ptr<metrics::GaugeMetric> &) override {
        if (observe) observe(name);
    }
};
void registration_reentry_and_live_queue_publication() {
    Fixture f;
    auto original = std::make_shared<Listener>(), registered = std::make_shared<Listener>();
    f.bus->add_to_shared_queue(original);
    post(f.bus);
    auto cleared_at_registration = std::make_shared<std::atomic<bool>>(false);
    const std::weak_ptr<LiveListenerBus> weak = f.bus;
    f.system->on_register = [weak, registered, cleared_at_registration] {
        auto bus = weak.lock();
        *cleared_at_registration = !bus->queued_events();
        bus->add_to_queue(registered, "registration");
        post(bus);
    };
    f.start();
    f.bus->wait_until_empty();
    check(*cleared_at_registration && original->calls == 2 && registered->calls == 1,
        "source registration reenters after buffer clearing and starts newly added queues");
    check(f.system->registry->get_gauges().get("LiveListenerBus.queue.registration.size") == f.size("registration"),
        "already registered parent registry observes dynamically added queue gauge");
    auto observer = std::make_shared<GaugeObserver>();
    auto unpublished_at_construction = std::make_shared<std::atomic<bool>>(false);
    observer->observe = [weak, unpublished_at_construction](const auto &name) {
        if (name == "queue.late.size") {
            auto bus = weak.lock();
            *unpublished_at_construction = bus->active_queues().count("late") == 0;
            post(bus); // construction precedes start and publication: old queues only
        }
    };
    f.bus->metrics()->metric_registry()->add_listener(observer);
    auto late = std::make_shared<Listener>();
    f.bus->add_to_queue(late, "late");
    post(f.bus);
    f.bus->wait_until_empty();
    check(*unpublished_at_construction && original->calls == 4 && registered->calls == 3 && late->calls == 1,
        "new queue is absent during construction, starts before add returns, and never replays prior live events");
    // Constructor callback supplies the observation above. The precise start
    // before queues.add order is additionally source-backed (no test-only hook).
    f.bus->stop();

    Fixture failed;
    auto listener = std::make_shared<Listener>();
    failed.bus->add_to_shared_queue(listener);
    failed.system->on_register = [] { throw std::runtime_error("source registration failure"); };
    rejects<std::runtime_error>([&] { failed.start(); });
    check(!failed.bus->queued_events() && failed.system->registrations == 1, "failed registration occurs after started flag and buffer clearing");
    rejects<std::logic_error>([&] { failed.start(); });
    post(failed.bus);
    failed.bus->wait_until_empty();
    failed.bus->stop();
    check(listener->calls == 1, "registration failure does not roll back already running queues");
}

void callbacks_modify_listener_snapshot() {
    Fixture f;
    auto editor = std::make_shared<Listener>(), removed = std::make_shared<Listener>();
    auto added = std::make_shared<Listener>();
    const std::weak_ptr<LiveListenerBus> weak = f.bus;
    auto once = std::make_shared<std::atomic<bool>>(false);
    editor->callback = [weak, removed, added, once](const auto &) {
        if (!once->exchange(true)) {
            auto bus = weak.lock();
            bus->remove_listener(removed);
            bus->add_to_shared_queue(added);
        }
    };
    f.bus->add_to_shared_queue(editor);
    f.bus->add_to_shared_queue(removed);
    f.start();
    post(f.bus);
    f.bus->wait_until_empty();
    check(editor->calls == 1 && removed->calls == 1 && added->calls == 0,
        "callback removal and addition retain the current copy-on-write listener snapshot");
    post(f.bus);
    f.bus->wait_until_empty();
    f.bus->stop();
    check(editor->calls == 2 && removed->calls == 1 && added->calls == 1, "next event sees callback's revised listener set");
}

void listener_created_child_restores_inherited_marker() {
    Fixture f;
    auto creator = std::make_shared<Listener>(), fatal = std::make_shared<Listener>();
    auto once = std::make_shared<std::atomic<bool>>(false);
    auto inherited = std::make_shared<std::atomic<bool>>(false);
    const std::weak_ptr<LiveListenerBus> weak = f.bus;
    fatal->callback = [inherited](const auto &) {
        *inherited = LiveListenerBus::within_listener_thread().value();
        throw std::bad_alloc();
    };
    creator->callback = [weak, fatal, once](const auto &) {
        if (!once->exchange(true)) {
            auto bus = weak.lock();
            bus->add_to_queue(fatal, "child");
            post(bus);
        }
    };
    f.bus->add_to_shared_queue(creator);
    f.start();
    post(f.bus);
    check(eventually([&] { return f.context->stop_requests.load() == 1; }), "child fatal dispatch requests context failure handling");
    check(*inherited && f.context->marker_at_request && !LiveListenerBus::within_listener_thread().value(),
        "child worker inherits true marker and restores true before failure role, while parent remains false");
    f.bus->stop();
}

struct ProfileListener : SparkListener {
    std::mutex mutex;
    lemo::resource::ResourceProfile::Ptr received;
    void on_resource_profile_added(const SparkListenerResourceProfileAdded &event) override {
        std::lock_guard<std::mutex> lock(mutex);
        received = event.resource_profile;
    }
    lemo::resource::ResourceProfile::Ptr profile() {
        std::lock_guard<std::mutex> lock(mutex);
        return received;
    }
};
void actual_resource_profile_producer() {
    using Profile = lemo::resource::ResourceProfile;
    Profile::clear_default_profile();
    struct Clear { ~Clear() { Profile::clear_default_profile(); } } clear;
    Fixture f;
    f.conf->set_master("yarn").set("spark.executor.memory", "1g")
        .set("spark.executor.cores", "4").set("spark.dynamicAllocation.enabled", "false");
    const lemo::internal::config::SystemProvider properties(
        [](const std::string &) { return std::optional<std::string>{}; });
    lemo::resource::ResourceProfileManager manager(f.conf, f.bus, properties);
    auto expected = manager.default_resource_profile();
    auto buffer = f.bus->queued_events();
    check(buffer && buffer->size() == 1 && f.bus->metrics()->num_events_posted->get_count() == 1,
        "real manager constructor posts its default resource profile into real bus buffer");
    auto event = std::dynamic_pointer_cast<const SparkListenerResourceProfileAdded>(buffer->front());
    check(event && event->resource_profile == expected, "buffer keeps producer's original profile object");
    auto listener = std::make_shared<ProfileListener>();
    f.bus->add_to_management_queue(listener);
    f.start();
    f.bus->wait_until_empty();
    f.bus->stop();
    check(listener->profile() == expected && manager.resource_profile_from_id(0) == expected,
        "real manager event passes through actual async bus and typed SparkListener dispatch unchanged");
}
}

TEST(LiveListenerBus, BasicBufferAndLifecycle) {
    auto root = lemo::util::ThreadContext::bind_root();
    basic_buffer_and_lifecycle();
}

TEST(LiveListenerBus, NamedQueuesAndExactClasses) {
    auto root = lemo::util::ThreadContext::bind_root();
    named_queues_and_exact_classes();
}

TEST(LiveListenerBus, StopDrainAndNativeKeepalive) {
    auto root = lemo::util::ThreadContext::bind_root();
    stop_drain_and_native_keepalive();
}

TEST(LiveListenerBus, BoundedFifoAndBufferFlush) {
    auto root = lemo::util::ThreadContext::bind_root();
    bounded_fifo_and_buffer_flush();
}

TEST(LiveListenerBus, InterruptsRemoveAcrossQueues) {
    auto root = lemo::util::ThreadContext::bind_root();
    interrupts_remove_across_queues();
}

TEST(LiveListenerBus, StopDoesNotHoldMonitorSpark30285) {
    auto root = lemo::util::ThreadContext::bind_root();
    stop_does_not_hold_monitor_spark_30285();
}

TEST(LiveListenerBus, RegistrationReentryAndLiveQueuePublication) {
    auto root = lemo::util::ThreadContext::bind_root();
    registration_reentry_and_live_queue_publication();
}

TEST(LiveListenerBus, CallbacksModifyListenerSnapshot) {
    auto root = lemo::util::ThreadContext::bind_root();
    callbacks_modify_listener_snapshot();
}

TEST(LiveListenerBus, ListenerCreatedChildRestoresInheritedMarker) {
    auto root = lemo::util::ThreadContext::bind_root();
    listener_created_child_restores_inherited_marker();
}

TEST(LiveListenerBus, ActualResourceProfileProducer) {
    auto root = lemo::util::ThreadContext::bind_root();
    actual_resource_profile_producer();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
