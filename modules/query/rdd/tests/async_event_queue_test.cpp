#include "gtest_runner.hpp"
// Contract evidence: Spark 4.0.1 AsyncEventQueue.scala and SparkListenerSuite.scala;
// Scala 2.13.16 ControlThrowable.scala. These fixtures supply only the posting,
// removal and context-stop roles; they do not implement a LiveListenerBus host.
#include "lemo/rdd/async_event_queue.hpp"
#include "lemo/rdd/control_throwable.hpp"
#include "lemo/rdd/live_listener_bus.hpp"
#include "lemo/rdd/rdd_base.hpp"
#include "lemo/rdd/thread_interruption.hpp"
#include "lemo/rdd/utils.hpp"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <thread>
#include <type_traits>

namespace {
using namespace std::chrono_literals;
using namespace lemo::scheduler;
using lemo::SparkConf;
using lemo::util::ThreadContext;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
int64_t deadline(int64_t offset = 2000) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count() + offset;
}
template<class F> bool eventually(F predicate, std::chrono::milliseconds timeout = 2000ms) {
    const auto end = std::chrono::steady_clock::now() + timeout;
    do {
        if (predicate()) return true;
        std::this_thread::sleep_for(1ms);
    } while (std::chrono::steady_clock::now() < end);
    return predicate();
}
template<class F> void rejects(F body) {
    try { body(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected a rejected operation");
}
struct Gate {
    std::mutex mutex;
    std::condition_variable changed;
    bool entered = false, released = false;
    void block() {
        std::unique_lock<std::mutex> lock(mutex);
        entered = true;changed.notify_all();
        changed.wait(lock, [&] { return released; });
    }
    bool await_entered() {
        std::unique_lock<std::mutex> lock(mutex);
        return changed.wait_for(lock, 2s, [&] { return entered; });
    }
    void release() {
        { std::lock_guard<std::mutex> lock(mutex);released = true; }
        changed.notify_all();
    }
};
struct ReleaseGate {
    std::shared_ptr<Gate> gate;
    ~ReleaseGate() { gate->release(); }
};
// Both the callback and the worker completion state are owned. Assertion failure
// releases the listener before joining, so no worker retains stack references.
struct StopTask {
    struct State { std::atomic<bool> entered{false}, done{false};std::exception_ptr error; };
    std::shared_ptr<State> state = std::make_shared<State>();
    std::shared_ptr<Gate> gate;
    std::thread thread;
    StopTask(std::shared_ptr<AsyncEventQueue> queue, std::shared_ptr<Gate> unblock)
        : gate(std::move(unblock)), thread([queue, result = state] {
            result->entered = true;
            try { queue->stop(); } catch (...) { result->error = std::current_exception(); }
            result->done = true;
        }) {}
    ~StopTask() { gate->release();if (thread.joinable()) thread.join(); }
    void finish() {
        gate->release();thread.join();
        if (state->error) std::rethrow_exception(state->error);
    }
};
struct Listener : SparkListener {
    std::atomic<int> calls{0};
    std::atomic<bool> marker{false};
    std::function<void()> callback;
    void on_other_event(const SparkListenerEvent &) override {
        ++calls;marker = LiveListenerBus::within_listener_thread().value();
        if (callback) callback();
    }
};
struct Context : lemo::SparkContext {
    std::atomic<int> stops{0};
    std::atomic<bool> marker{true};
    int32_t new_rdd_id() override { throw std::logic_error("not an RDD fixture"); }
    void stop_in_new_thread() override {
        marker = LiveListenerBus::within_listener_thread().value();++stops;
    }
};
struct RemovalBus : LiveListenerBus {
    explicit RemovalBus(std::shared_ptr<SparkConf> conf) : LiveListenerBus(std::move(conf)) {}
    std::vector<std::weak_ptr<AsyncEventQueue>> queues;
    std::atomic<int> removals{0};
    void post(SparkListenerEvent::Ptr) override { throw std::logic_error("posting host is outside fixture"); }
    void remove_listener(const std::shared_ptr<SparkListenerInterface> &listener) override {
        for (const auto &weak : queues) if (auto queue = weak.lock()) queue->remove_listener(listener);
        ++removals;
    }
};
struct Fixture {
    std::shared_ptr<SparkConf> conf = std::make_shared<SparkConf>(false);
    std::shared_ptr<RemovalBus> bus = std::make_shared<RemovalBus>(conf);
    std::shared_ptr<LiveListenerBusMetrics> metrics = std::make_shared<LiveListenerBusMetrics>(conf);
    ~Fixture() {
        if (!bus) return;
        for (const auto &weak : bus->queues) if (auto queue = weak.lock()) {
            try {
                // NEW and failed/finished dispatchers need no poison pill.
                // ReleaseGate/StopTask locals unwind before this fixture.
                if (queue->await_termination(1)) continue;
                conf->set("spark.scheduler.listenerbus.exitTimeout", "0ms");
                queue->stop();
                if (!queue->await_termination(2000)) ADD_FAILURE() << "queue fixture failed to terminate";
            } catch (const std::exception &error) {
                ADD_FAILURE() << "queue fixture cleanup: " << error.what();
            } catch (...) {
                ADD_FAILURE() << "queue fixture cleanup raised a non-standard exception";
            }
        }
    }
    std::shared_ptr<AsyncEventQueue> make(const std::string &name = "test") {
        auto queue = std::make_shared<AsyncEventQueue>(name, conf, metrics, bus);
        bus->queues.push_back(queue);return queue;
    }
    std::shared_ptr<lemo::metrics::Gauge<int32_t>> gauge(const std::string &name = "test") {
        auto value = std::dynamic_pointer_cast<lemo::metrics::Gauge<int32_t>>(
            metrics->metric_registry()->get_gauges().get("queue." + name + ".size"));
        check(bool(value), "queue size is a typed integer gauge");return value;
    }
    std::shared_ptr<lemo::metrics::Counter> dropped(const std::string &name = "test") {
        return metrics->metric_registry()->counter("queue." + name + ".numDroppedEvents");
    }
    std::shared_ptr<lemo::metrics::Timer> timer(const std::string &name = "test") {
        return metrics->metric_registry()->timer("queue." + name + ".listenerProcessingTime");
    }
};
void post(const std::shared_ptr<AsyncEventQueue> &queue) { queue->post(std::make_shared<SparkListenerEvent>()); }

// AsyncEventQueue.scala: capacity getter eagerly evaluates the global default,
// even for a queue override. Its later value does not resize the original FIFO.
void capacities_and_lifecycle() {
    Fixture f;
    auto queue = f.make();check(queue->capacity() == 10000, "default capacity is 10000");
    rejects([&] { queue->stop(); });
    f.conf->set("spark.scheduler.listenerbus.eventqueue.capacity", "3");
    auto global = f.make("global");check(global->capacity() == 3, "global configured capacity");
    f.conf->set("spark.scheduler.listenerbus.eventqueue.test.capacity", "1");
    auto one = f.make();check(one->capacity() == 1, "per-queue override");
    f.conf->set("spark.scheduler.listenerbus.eventqueue.test.capacity", "2");
    check(one->capacity() == 2, "capacity getter remains dynamic");
    post(one);post(one);
    check(f.gauge()->get_value() == 1 && f.dropped()->get_count() == 1,
        "constructed FIFO keeps original capacity despite dynamic getter");
    auto listener = std::make_shared<Listener>();one->add_listener(listener);
    one->start({});rejects([&] { one->start({}); });one->stop();one->stop();
    check(listener->calls == 1 && one->wait_until_empty(deadline()), "pre-start event drains exactly once and repeated stop is harmless");
    f.conf->set("spark.scheduler.listenerbus.exitTimeout", "-1ms");
    rejects([&] { one->stop(); });
    f.conf->set("spark.scheduler.listenerbus.exitTimeout", "0ms");one->stop();
    for (const auto &value : {"0", "-1", "bad"}) {
        f.conf->set("spark.scheduler.listenerbus.eventqueue.bad.capacity", value);
        rejects([&] { f.make("bad"); });
    }
    f.conf->set("spark.scheduler.listenerbus.eventqueue.test.capacity", "7");
    for (const auto &value : {"0", "bad"}) {
        f.conf->set("spark.scheduler.listenerbus.eventqueue.capacity", value);
        rejects([&] { f.make(); });
    }
}

// SparkListenerSuite: in-flight delivery is excluded from FIFO size but included
// in waitUntilEmpty; dropped posts and poison pills never count as processed events.
void bounded_queue_metrics_and_drain() {
    Fixture f;f.conf->set("spark.scheduler.listenerbus.eventqueue.capacity", "1");
    auto queue = f.make();auto gate = std::make_shared<Gate>();ReleaseGate release{gate};
    auto listener = std::make_shared<Listener>();listener->callback = [gate] { gate->block(); };
    queue->add_listener(listener);queue->start({});post(queue);
    check(gate->await_entered(), "first event reached listener");
    check(f.gauge()->get_value() == 0 && !queue->wait_until_empty(deadline(20)),
        "dequeued in-flight callback is not empty");
    lemo::util::ThreadInterruption::interrupt_current_thread();bool interrupted=false;
    try { queue->wait_until_empty(deadline()); } catch (const lemo::util::EventLoopInterrupted &) { interrupted=true; }
    check(interrupted && !lemo::util::ThreadInterruption::interrupted(),"nonempty wait observes and clears pending native interrupt");
    post(queue);post(queue);
    check(f.gauge()->get_value() == 1 && f.dropped()->get_count() == 1, "capacity one rejects exactly one excess event");
    check(f.timer()->get_count() == 0, "queue timer completes only after callback returns");
    gate->release();check(queue->wait_until_empty(deadline()), "accepted events finish");
    queue->stop();post(queue);
    auto per_class = f.metrics->get_timer_for_listener_class(typeid(Listener));
    check(listener->calls == 2 && listener->marker && f.timer()->get_count() == 2 && per_class->get_count() == 2,
        "queue and listener-class timers each count accepted callbacks");
    check(f.dropped()->get_count() == 1 && f.gauge()->get_value() == 0 && queue->wait_until_empty(deadline()),
        "post-stop events do not increase drops; poison drains without timing");
    check(f.metrics->num_events_posted->get_count() == 0, "queue does not impersonate the parent posting counter");
}
void stop_boundaries() {
    for (bool timed : {false, true}) {
        Fixture f;f.conf->set("spark.scheduler.listenerbus.exitTimeout", timed ? "10ms" : "0ms");
        auto queue = f.make();auto gate = std::make_shared<Gate>();ReleaseGate release{gate};
        auto listener = std::make_shared<Listener>();listener->callback = [gate] { gate->block(); };
        queue->add_listener(listener);queue->start({});post(queue);
        check(gate->await_entered(), "stop fixture callback entered");
        StopTask stopping(queue, gate);
        check(eventually([&] { return stopping.state->entered.load(); }), "stop task entered");
        const bool returned = eventually([&] { return stopping.state->done.load(); }, 100ms);
        const bool inflight = !queue->wait_until_empty(deadline(10));
        const bool worker_alive = !queue->await_termination(1);
        stopping.finish();queue->stop();
        check(returned == timed && inflight && worker_alive && listener->calls == 1 && queue->wait_until_empty(deadline()),
            "default stop drains; timed stop may return with the worker callback alive");
    }
    Fixture f;f.conf->set("spark.scheduler.listenerbus.exitTimeout", "10ms");
    f.conf->set("spark.scheduler.listenerbus.eventqueue.capacity", "1");
    auto queue = f.make();auto gate = std::make_shared<Gate>();ReleaseGate release{gate};
    auto listener = std::make_shared<Listener>();listener->callback = [gate] { gate->block(); };
    queue->add_listener(listener);queue->start({});post(queue);
    check(gate->await_entered(), "full FIFO fixture entered");post(queue);
    StopTask stopping(queue, gate);
    check(eventually([&] { return stopping.state->entered.load(); }), "full FIFO stopper entered");
    const bool early = eventually([&] { return stopping.state->done.load(); }, 100ms);
    stopping.finish();queue->stop();
    check(!early && listener->calls == 2 && queue->wait_until_empty(deadline()),
        "poison insertion into full FIFO blocks before timed join and preserves drain order");
}
void self_stop_and_bus_removal() {
    Fixture f;auto queue = f.make();auto listener = std::make_shared<Listener>();
    std::weak_ptr<AsyncEventQueue> weak = queue;
    listener->callback = [weak] { if (auto current = weak.lock()) current->stop(); };
    queue->add_listener(listener);queue->start({});post(queue);
    check(queue->wait_until_empty(deadline()), "listener may stop its own queue without self-join");queue->stop();
    check(listener->calls == 1, "self stop delivers the triggering event");

    auto first = f.make("first"), second = f.make("second");
    auto broken = std::make_shared<Listener>(), good = std::make_shared<Listener>();
    broken->callback = [] { lemo::util::ThreadInterruption::interrupt_current_thread(); };
    first->add_listener(broken);second->add_listener(broken);first->add_listener(good);
    first->start({});second->start({});post(first);
    check(first->wait_until_empty(deadline()) && f.bus->removals == 1, "interrupted listener invokes parent removal role");
    post(second);check(second->wait_until_empty(deadline()), "second queue remains operational");
    first->stop();second->stop();
    check(broken->calls == 1 && good->calls == 1 && first->listeners().size() == 1 && second->listeners().empty(),
        "interruption removes listener from every fixture queue and continues healthy delivery");
}

struct FailingTimer : lemo::metrics::Timer {
    bool fail_start;
    explicit FailingTimer(bool start) : fail_start(start) {}
    struct Context : lemo::metrics::Timer::Context {
        int64_t stop() override { throw std::runtime_error("timer stop failure"); }
    };
    std::unique_ptr<lemo::metrics::Timer::Context> time() override {
        if (fail_start) throw std::runtime_error("timer start failure");
        return std::make_unique<Context>();
    }
};
void failures_restore_marker_and_keep_pending_count() {
    // Ordinary listener errors remain local to ListenerBus, so later callbacks run.
    {
        Fixture f;auto queue = f.make();auto broken = std::make_shared<Listener>(), good = std::make_shared<Listener>();
        broken->callback = [] { throw std::runtime_error("ordinary listener failure"); };
        auto context = std::make_shared<Context>();queue->add_listener(broken);queue->add_listener(good);
        queue->start(context);post(queue);post(queue);
        check(queue->wait_until_empty(deadline()), "ordinary listener errors do not kill dispatcher");queue->stop();
        check(broken->calls == 2 && good->calls == 2 && context->stops == 0, "ordinary failures continue without context stop");
    }
    // Fatal listener failure and Timer.time/Context.stop failures escape dispatch.
    for (int kind = 0;kind < 3;++kind) {
        Fixture f;auto context = std::make_shared<Context>();
        if (kind != 0) f.metrics->metric_registry()->register_metric(
            "queue.test.listenerProcessingTime", std::make_shared<FailingTimer>(kind == 1));
        auto queue = f.make();auto listener = std::make_shared<Listener>();
        if (kind == 0) listener->callback = [] { throw std::bad_alloc(); };
        queue->add_listener(listener);queue->start(context);post(queue);
        check(eventually([&] { return context->stops.load() == 1; }), "dispatcher failure requests context stop");
        check(queue->await_termination(2000), "failed dispatcher reaches terminal state");
        bool expected_uncaught = kind == 0;
        check(bool(queue->uncaught_error()) == expected_uncaught,
            "fatal error is retained by native thread; ordinary timer error is consumed by Utils");
        if (kind == 0) {
            bool allocation = false;
            try { std::rethrow_exception(queue->uncaught_error()); }
            catch (const std::bad_alloc &) { allocation = true; }
            check(allocation, "fatal dispatcher error retains its dynamic exception type");
        }
        check(!context->marker && !queue->wait_until_empty(deadline(20)),
            "marker restored before context stop and failed event count is not falsely decremented");
        check(listener->calls == (kind == 1 ? 0 : 1), "timer start failure precedes callback; other failures follow entry");
        if (kind==0) {
            lemo::util::ThreadInterruption::interrupt_current_thread();bool interrupted=false;
            try { queue->stop(); } catch (const lemo::util::EventLoopInterrupted &) { interrupted=true; }
            check(interrupted && !lemo::util::ThreadInterruption::interrupted(),"poison put observes pending interrupt even when capacity is available");
        }
        std::weak_ptr<AsyncEventQueue> weak = queue;queue.reset();
        check(eventually([&] { return weak.expired(); }), "failed worker exits and releases its lease without poison");
    }
    check(!LiveListenerBus::within_listener_thread().value(), "parent thread marker remains false");
}
struct Control final : lemo::util::control::ControlThrowable {
    std::shared_ptr<int> identity;
    explicit Control(std::shared_ptr<int> value) : identity(std::move(value)) {}
};
struct Fatal { std::shared_ptr<int> identity; };
void utils_exception_policy() {
    static_assert(std::is_abstract_v<lemo::util::control::ControlThrowable>);
    static_assert(!std::is_base_of_v<std::exception, Control>);
    for (bool has_context : {false, true}) {
        auto context = std::make_shared<Context>();
        std::shared_ptr<lemo::SparkContext> target = has_context ? context : nullptr;
        lemo::util::Utils::try_or_stop_spark_context(target, [] {});
        lemo::util::Utils::try_or_stop_spark_context(target, [] { throw std::runtime_error("ordinary"); });
        check(context->stops == (has_context ? 1 : 0), "Utils swallows ordinary error and requests context stop when present");
        auto identity = std::make_shared<int>(42);
        bool fatal = false;
        try { lemo::util::Utils::try_or_stop_spark_context(target, [identity] { throw Fatal{identity}; }); }
        catch (const Fatal &error) { fatal = error.identity == identity; }
        check(fatal && context->stops == (has_context ? 2 : 0), "fatal native throw retains its identity and requests context stop");
        bool control = false;
        try { lemo::util::Utils::try_or_stop_spark_context(target, [identity] { throw Control(identity); }); }
        catch (const Control &error) { control = error.identity == identity; }
        check(control && context->stops == (has_context ? 2 : 0), "ControlThrowable preserves identity and bypasses stop entirely");
        bool interrupted = false;
        try { lemo::util::Utils::try_or_stop_spark_context(target, [] { throw lemo::util::EventLoopInterrupted(); }); }
        catch (const lemo::util::EventLoopInterrupted &) { interrupted = true; }
        check(interrupted && context->stops == (has_context ? 3 : 0), "Utils rethrows interruption after requesting context stop");
        const auto allocation = std::make_exception_ptr(std::bad_alloc());
        std::exception_ptr caught;
        try { lemo::util::Utils::try_or_stop_spark_context(target, [allocation] { std::rethrow_exception(allocation); }); }
        catch (...) { caught = std::current_exception(); }
        check(caught == allocation && context->stops == (has_context ? 4 : 0),
            "fatal standard exception retains the exact exception object with or without a context");
    }
}
struct MarkingTimer : lemo::metrics::Timer {
    struct Context : lemo::metrics::Timer::Context {
        int64_t stop() override { lemo::util::ThreadInterruption::interrupt_current_thread();return 0; }
    };
    std::unique_ptr<lemo::metrics::Timer::Context> time() override { return std::make_unique<Context>(); }
};
void interrupted_take_and_control_exit() {
    {
        Fixture f;auto context=std::make_shared<Context>();
        f.metrics->metric_registry()->register_metric("queue.test.listenerProcessingTime",std::make_shared<MarkingTimer>());
        auto queue=f.make();auto listener=std::make_shared<Listener>();queue->add_listener(listener);
        queue->start(context);post(queue);
        check(eventually([&] { return context->stops.load()==1; }) && queue->await_termination(2000),"next take observes interrupt left by queue timer finally");
        bool interrupted=false;
        try { std::rethrow_exception(queue->uncaught_error()); } catch (const lemo::util::EventLoopInterrupted &) { interrupted=true; }
        check(interrupted && !context->marker && queue->wait_until_empty(deadline()),"completed event decrements before interrupted next take and marker restores");
    }
    {
        Fixture f;auto context=std::make_shared<Context>();auto queue=f.make();auto listener=std::make_shared<Listener>();
        auto identity=std::make_shared<int>(8);listener->callback=[identity] { throw Control(identity); };
        queue->add_listener(listener);queue->start(context);post(queue);
        check(queue->await_termination(2000) && bool(queue->uncaught_error()),"flow-control escape terminates dispatcher without being swallowed");
        bool same=false;try { std::rethrow_exception(queue->uncaught_error()); } catch (const Control &e) { same=e.identity==identity; }
        check(same && context->stops==0 && !queue->wait_until_empty(deadline(10)),"flow control bypasses context stop and does not fake event completion");
    }
}
struct CaptureAfterGauge : lemo::metrics::MetricRegistryListenerBase {
    std::shared_ptr<lemo::util::DynamicVariable<int>> value;
    explicit CaptureAfterGauge(std::shared_ptr<lemo::util::DynamicVariable<int>> binding)
        : value(std::move(binding)) {}
    void on_gauge_added(const std::string &name, const std::shared_ptr<lemo::metrics::GaugeMetric> &) override {
        if (name == "queue.capture.size") value->set_value(73);
    }
};
void construction_capture_and_null_count() {
    Fixture f;auto value = std::make_shared<lemo::util::DynamicVariable<int>>(11);
    auto hook = std::make_shared<CaptureAfterGauge>(value);
    f.metrics->metric_registry()->add_listener(hook);
    auto queue = f.make("capture");
    check(value->value() == 73, "gauge registration executes observer before constructor returns");
    value->set_value(99);
    auto seen = std::make_shared<std::atomic<int>>(0);
    auto listener = std::make_shared<Listener>();
    listener->callback = [value, seen] { *seen = value->value(); };
    queue->add_listener(listener);queue->start({});post(queue);
    check(queue->wait_until_empty(deadline()), "construction capture event completes");queue->stop();
    check(*seen == 73 && value->value() == 99,
        "worker snapshot captures after gauge callback, before delayed start, and keeps parent binding independent");
    auto invalid = f.make("null");
    rejects([&] { invalid->post({}); });
    invalid->start({});invalid->stop();
    check(invalid->await_termination(2000) && !invalid->uncaught_error() &&
        !invalid->wait_until_empty(deadline(20)) && f.gauge("null")->get_value() == 0 &&
        f.dropped("null")->get_count() == 0 && f.timer("null")->get_count() == 0,
        "null offer fails after eventCount increment; it is neither an admitted event nor a capacity drop");
}
void native_ownership_and_reincarnation() {
    Fixture f;auto original = f.make();auto old_gauge = f.gauge();
    auto dropped = f.dropped();auto timer = f.timer();
    std::weak_ptr<AsyncEventQueue> old = original;original.reset();
    check(old.expired() && old_gauge->get_value() == 0, "registry gauge retains FIFO storage without retaining outer queue");
    auto replacement = f.make();
    check(f.gauge() != old_gauge && f.dropped() == dropped && f.timer() == timer,
        "same-name queue replaces gauge while reusing counter and timer");
    post(replacement);
    check(f.gauge()->get_value() == 1 && old_gauge->get_value() == 0, "old and replacement gauge observe their own FIFO");
    replacement->start({});replacement->stop();replacement.reset();

    f.conf->set("spark.scheduler.listenerbus.exitTimeout", "10ms");
    auto queue = f.make("lease");auto gauge = f.gauge("lease");
    auto gate = std::make_shared<Gate>();ReleaseGate release{gate};
    auto listener = std::make_shared<Listener>();listener->callback = [gate] { gate->block(); };
    queue->add_listener(listener);queue->start({});post(queue);
    check(gate->await_entered(), "ownership fixture entered");
    StopTask stopping(queue, gate);
    const bool returned = eventually([&] { return stopping.state->done.load(); });
    if (!returned) { stopping.finish();check(false, "timed stop must return before listener release"); }
    stopping.thread.join();
    if (stopping.state->error) std::rethrow_exception(stopping.state->error);
    std::weak_ptr<AsyncEventQueue> weak_queue = queue;
    std::weak_ptr<RemovalBus> weak_bus = f.bus;
    queue.reset();f.bus.reset();
    const bool retained = !weak_queue.expired() && !weak_bus.expired();
    gate->release();
    check(retained && eventually([&] { return weak_queue.expired() && weak_bus.expired(); }),
        "worker lease retains queue and parent after timed stop, then releases both after callback exit");
    check(gauge->get_value() == 0 && listener->calls == 1, "retained gauge remains safe after worker and queue destruction");
}
}

TEST(AsyncEventQueue, CapacitiesAndLifecycle) {
    auto root = ThreadContext::bind_root();
    capacities_and_lifecycle();
}

TEST(AsyncEventQueue, BoundedQueueMetricsAndDrain) {
    auto root = ThreadContext::bind_root();
    bounded_queue_metrics_and_drain();
}

TEST(AsyncEventQueue, StopBoundaries) {
    auto root = ThreadContext::bind_root();
    stop_boundaries();
}

TEST(AsyncEventQueue, SelfStopAndBusRemoval) {
    auto root = ThreadContext::bind_root();
    self_stop_and_bus_removal();
}

TEST(AsyncEventQueue, FailuresRestoreMarkerAndKeepPendingCount) {
    auto root = ThreadContext::bind_root();
    failures_restore_marker_and_keep_pending_count();
}

TEST(AsyncEventQueue, UtilsExceptionPolicy) {
    auto root = ThreadContext::bind_root();
    utils_exception_policy();
}

TEST(AsyncEventQueue, InterruptedTakeAndControlExit) {
    auto root = ThreadContext::bind_root();
    interrupted_take_and_control_exit();
}

TEST(AsyncEventQueue, ConstructionCaptureAndNullCount) {
    auto root = ThreadContext::bind_root();
    construction_capture_and_null_count();
}

TEST(AsyncEventQueue, NativeOwnershipAndReincarnation) {
    auto root = ThreadContext::bind_root();
    native_ownership_and_reincarnation();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
