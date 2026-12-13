#include "gtest_runner.hpp"
#include "lemo/rdd/listener_bus.hpp"
#include "lemo/rdd/spark_listener_bus.hpp"
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <iostream>
#include <thread>
#include <type_traits>

namespace {
using lemo::util::ThreadInterruption;
using lemo::util::EventLoopInterrupted;
using namespace std::chrono_literals;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
template<class F> void rejects(F callback, const std::string &fragment) {
    try { callback(); }
    catch (const std::exception &error) {
        if (std::string(error.what()).find(fragment) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected exception: " + fragment);
}
struct Listener {
    virtual ~Listener() = default;
    virtual bool equals(const Listener &other) const { return this == &other; }
    int count = 0;
    std::function<void(int)> callback;
    void receive(int event) { ++count;if (callback) callback(event); }
};
struct Child : Listener {};
struct EqualListener : Listener {
    explicit EqualListener(int value) : key(value) {}
    bool equals(const Listener &other) const override {
        auto equal = dynamic_cast<const EqualListener *>(&other);
        return equal && equal->key == key;
    }
    int key;
};
class Timer : public lemo::metrics::Timer {
public:
    int starts = 0, stops = 0;
    int64_t elapsed = 0;
    bool fail_start = false, fail_stop = false, null_context = false;
    class Context final : public lemo::metrics::Timer::Context {
    public:
        explicit Context(Timer &timer) : timer_(timer) {}
        int64_t stop() override {
            ++timer_.stops;
            if (timer_.fail_stop) throw std::runtime_error("timer stop failed");
            return timer_.elapsed;
        }
    private:
        Timer &timer_;
    };
    std::unique_ptr<lemo::metrics::Timer::Context> time() override {
        ++starts;
        if (fail_start) throw std::runtime_error("timer start failed");
        if (null_context) return {};
        return std::make_unique<Context>(*this);
    }
};
class Bus final : public lemo::util::ListenerBus<Listener, int> {
public:
    int timer_lookups = 0, removals_on_error = 0;
    mutable int errors = 0, interrupts = 0, slow_events = 0;
    bool ignorable = false, fail_lookup = false, fail_remove = false;
    mutable bool fail_log = false, fail_slow_log = false;
    std::shared_ptr<Timer> timer;
    std::function<std::shared_ptr<lemo::metrics::Timer>(const ListenerPtr &)> timer_for;
    void remove_listener_on_error(const ListenerPtr &listener) override {
        ++removals_on_error;
        if (fail_remove) throw std::runtime_error("remove failed");
        ListenerBus::remove_listener_on_error(listener);
    }
protected:
    std::shared_ptr<lemo::metrics::Timer> get_timer(const ListenerPtr &listener) override {
        ++timer_lookups;
        if (fail_lookup) throw std::runtime_error("timer lookup failed");
        return timer_for ? timer_for(listener) : timer;
    }
    void do_post_event(const ListenerPtr &listener, const int &event) override { listener->receive(event); }
    bool is_ignorable_exception(std::exception_ptr) const override { return ignorable; }
    void log_listener_error(const ListenerPtr &, std::exception_ptr, bool interrupted) const override {
        ++errors;if (interrupted) ++interrupts;
        if (fail_log) throw std::runtime_error("error log failed");
    }
    void log_slow_event(const ListenerPtr &, const int &, int64_t) const override {
        ++slow_events;
        if (fail_slow_log) throw std::runtime_error("slow log failed");
    }
};
class Env final : public lemo::SparkEnv {
public:
    lemo::SparkConf settings{false};
    mutable int conf_calls = 0;
    const lemo::SparkConf &conf() const override { ++conf_calls;return settings; }
    std::shared_ptr<lemo::serializer::Serializer> serializer() const override { return {}; }
    std::shared_ptr<lemo::shuffle::ShuffleManager> shuffle_manager() const override { return {}; }
    std::shared_ptr<lemo::shuffle::ShuffleWriteProcessor> new_shuffle_write_processor() const override { return {}; }
};
class ScopedEnv {
public:
    explicit ScopedEnv(std::shared_ptr<lemo::SparkEnv> env) : old_(lemo::SparkEnv::get()) { lemo::SparkEnv::set(std::move(env)); }
    ~ScopedEnv() { lemo::SparkEnv::set(std::move(old_)); }
private:
    std::shared_ptr<lemo::SparkEnv> old_;
};

// ListenerBus.scala:67-85,153-155: duplicate registration, tuple removal and exact class.
void registration() {
    Bus bus;
    auto listener = std::make_shared<Listener>();
    bus.add_listener(listener);bus.add_listener(listener);
    check(bus.timer_lookups == 2 && bus.listeners().size() == 2, "getTimer runs for each duplicate registration");
    bus.post_to_all(1);check(listener->count == 2, "duplicates each receive the event");
    bus.remove_listener(listener);bus.post_to_all(2);
    check(listener->count == 3 && bus.listeners().size() == 1, "removeListener removes one duplicate at a time");
    bus.remove_listener(std::make_shared<Listener>());
    check(bus.listeners().size() == 1, "absent identity does not remove anything");
    bus.fail_lookup = true;
    rejects([&] { bus.add_listener(listener); }, "timer lookup failed");
    check(bus.listeners().size() == 1, "getTimer failure leaves registration unchanged");
    bus.fail_lookup = false;
    auto child = std::make_shared<Child>();bus.add_listener(child);
    check(bus.find_listeners_by_class<Listener>().size() == 1 && bus.find_listeners_by_class<Child>().size() == 1,
        "ClassTag lookup uses exact runtime class, excluding subclasses");
    auto snapshot = bus.listeners();bus.remove_all_listeners();
    check(bus.listeners().empty() && snapshot.size() == 2, "listeners getter returns a stable snapshot");

    auto earlier = std::make_shared<EqualListener>(7), target = std::make_shared<EqualListener>(7);
    bus.add_listener(earlier);bus.add_listener(target);
    bus.remove_listener(std::make_shared<EqualListener>(7));
    check(bus.listeners().size() == 2, "value equality alone does not satisfy the initial identity search");
    bus.remove_listener(target);
    check(bus.listeners().size() == 1 && bus.listeners().front() == target,
        "after identity search COW remove deletes the first value-equal tuple");
    bus.remove_all_listeners();
    auto first_timer = std::make_shared<Timer>(), second_timer = std::make_shared<Timer>();
    bus.timer_for = [&](const Bus::ListenerPtr &value) { return value == earlier ? first_timer : second_timer; };
    bus.add_listener(earlier);bus.add_listener(target);bus.remove_listener(target);
    check(bus.listeners().size() == 1 && bus.listeners().front() == earlier,
        "tuple equality includes the timer identity, not only listener equality");
}

// Native ownership adaptation: clearing the final owner must not run user destruction
// under the registration lock (JVM COW publication does not synchronously finalize objects).
class ReentrantListener final : public Listener {
public:
    explicit ReentrantListener(std::function<void()> cleanup) : cleanup_(std::move(cleanup)) {}
    ~ReentrantListener() override { cleanup_(); }
private:
    std::function<void()> cleanup_;
};
class ReentrantTimer final : public Timer {
public:
    explicit ReentrantTimer(std::function<void()> cleanup) : cleanup_(std::move(cleanup)) {}
    ~ReentrantTimer() override { cleanup_(); }
private:
    std::function<void()> cleanup_;
};
void clear_reentrant_destruction() {
    Bus bus;auto replacement = std::make_shared<Listener>();
    bool destroyed = false;
    bus.add_listener(std::make_shared<ReentrantListener>([&] {
        destroyed = true;bus.add_listener(replacement);
    }));
    bus.remove_all_listeners();
    check(destroyed && bus.listeners() == std::vector<Bus::ListenerPtr>{replacement},
        "clear releases last listener outside writer lock and preserves reentrant registration");
    bus.remove_all_listeners();destroyed = false;
    bus.timer = std::make_shared<ReentrantTimer>([&] {
        destroyed = true;bus.add_listener(replacement);
    });
    bus.add_listener(std::make_shared<Listener>());bus.timer.reset();
    bus.remove_all_listeners();
    check(destroyed && bus.listeners() == std::vector<Bus::ListenerPtr>{replacement},
        "clear also releases last timer outside writer lock");
}

// ListenerBus.scala:106: every post keeps the COW iterator snapshot through callbacks.
void snapshot_dispatch() {
    Bus bus;
    auto first = std::make_shared<Listener>(), second = std::make_shared<Listener>(), added = std::make_shared<Listener>();
    first->callback = [&](int value) {
        if (value == 1) { bus.remove_listener(second);bus.add_listener(added); }
    };
    bus.add_listener(first);bus.add_listener(second);bus.post_to_all(1);
    check(first->count == 1 && second->count == 1 && added->count == 0,
        "callback changes only affect later event snapshots");
    bus.post_to_all(2);
    check(first->count == 2 && second->count == 1 && added->count == 1, "next event sees changed registrations");
    bus.remove_all_listeners();
    first->callback = [&](int) { bus.remove_all_listeners(); };
    bus.add_listener(first);bus.add_listener(second);bus.post_to_all(3);
    check(second->count == 2 && bus.listeners().empty(), "clear during a post does not truncate its snapshot");

    std::mutex lock;std::condition_variable changed;bool entered = false, released = false;
    first->callback = [&](int) {
        std::unique_lock<std::mutex> guard(lock);entered = true;changed.notify_all();
        changed.wait(guard, [&] { return released; });
    };
    bus.add_listener(first);bus.add_listener(second);
    std::weak_ptr<Listener> old_second = second;
    std::exception_ptr post_error;
    std::thread posting([&] { try { bus.post_to_all(4); } catch (...) { post_error = std::current_exception(); } });
    bool started;
    { std::unique_lock<std::mutex> guard(lock);started = changed.wait_for(guard, 2s, [&] { return entered; }); }
    // One posting thread, concurrent registry writer: this is the source's supported concurrency.
    bus.remove_listener(second);second.reset();bus.add_listener(added);
    const bool retained = !old_second.expired();
    { std::lock_guard<std::mutex> guard(lock);released = true; }changed.notify_all();posting.join();
    check(started && !post_error && retained && old_second.expired() && added->count == 1,
        "dispatch snapshot retains removed listeners until delivery completes without seeing concurrent additions");
}

// ListenerBus.scala:117-131; SparkListenerSuite.scala:490-509,551-591.
void errors_and_interrupts() {
    Bus bus;
    auto bad = std::make_shared<Listener>(), good = std::make_shared<Listener>();
    bad->callback = [](int) { throw std::runtime_error("listener failed"); };
    bus.add_listener(bad);bus.add_listener(good);
    for (int i = 0;i < 5;++i) bus.post_to_all(i);
    check(bad->count == 5 && good->count == 5 && bus.errors == 5 && bus.listeners().size() == 2,
        "ordinary listener failure is logged, retained and does not prevent later listeners");
    bus.ignorable = true;
    rejects([&] { bus.post_to_all(6); }, "listener failed");
    check(good->count == 5 && bus.errors == 5,
        "isIgnorableException true makes the catch guard fail and propagates instead of swallowing");
    bus.ignorable = false;bad->callback = [](int) { throw std::bad_alloc(); };
    bool allocation = false;try { bus.post_to_all(7); } catch (const std::bad_alloc &) { allocation = true; }
    check(allocation && good->count == 5 && bus.errors == 5, "native fatal allocation exception propagates without ordinary-error logging");
    bad->callback = [](int) { throw 71; };
    bool nonstandard = false;try { bus.post_to_all(8); } catch (int value) { nonstandard = value == 71; }
    check(nonstandard && good->count == 5, "non-standard native exception keeps its identity and stops dispatch");

    for (bool direct : {false, true}) {
        Bus interrupted;auto broken = std::make_shared<Listener>(), healthy = std::make_shared<Listener>();
        broken->callback = [direct](int) {
            if (direct) throw EventLoopInterrupted();
            ThreadInterruption::interrupt_current_thread();
        };
        interrupted.add_listener(broken);interrupted.add_listener(healthy);
        interrupted.post_to_all(1);interrupted.post_to_all(2);
        check(broken->count == 1 && healthy->count == 2 && interrupted.interrupts == 1 && interrupted.removals_on_error == 1 &&
            interrupted.listeners().size() == 1 && !ThreadInterruption::interrupted(),
            "explicit or flagged interrupt removes its listener, clears flag and continues future dispatch");
    }
    Bus pending;auto setter = std::make_shared<Listener>(), next = std::make_shared<Listener>(), last = std::make_shared<Listener>();
    setter->callback = [](int) { ThreadInterruption::interrupt_current_thread();throw std::runtime_error("before flag check"); };
    pending.add_listener(setter);pending.add_listener(next);pending.add_listener(last);pending.post_to_all(1);
    check(pending.errors == 2 && pending.interrupts == 1 && pending.listeners().size() == 2 && last->count == 1 && !ThreadInterruption::interrupted(),
        "a throwing callback skips Thread.interrupted; next successful callback observes and clears its pending flag");
}

// ListenerBus.scala:111-115 is outside try;132-139 is finally and may supersede errors.
void timers_and_finally() {
    ScopedEnv no_env({});
    Bus bus;bus.timer = std::make_shared<Timer>();
    auto bad = std::make_shared<Listener>(), good = std::make_shared<Listener>();
    bus.add_listener(bad);bus.add_listener(good);bus.timer->fail_start = true;
    rejects([&] { bus.post_to_all(1); }, "timer start failed");
    check(bad->count == 0 && good->count == 0 && bus.timer->stops == 0 && bus.errors == 0,
        "Timer.time failure runs neither callback, catch nor finally");
    bus.timer->fail_start = false;bus.timer->null_context = true;bus.post_to_all(2);
    check(bad->count == 1 && good->count == 1 && bus.timer->stops == 0, "null Timer.Context performs no stop or slow-log work");
    bus.timer->null_context = false;bus.ignorable = true;
    bad->callback = [](int) { throw std::runtime_error("primary callback failure"); };
    rejects([&] { bus.post_to_all(3); }, "primary callback failure");
    check(bus.timer->stops == 1 && good->count == 1, "finally stops timer once even when original callback failure propagates");
    bus.timer->fail_stop = true;
    rejects([&] { bus.post_to_all(4); }, "timer stop failed");
    check(bus.timer->stops == 2 && good->count == 1, "finally timer-stop failure supersedes pending callback error");
    bus.timer->fail_stop = false;bus.ignorable = false;bus.fail_log = true;
    rejects([&] { bus.post_to_all(5); }, "error log failed");
    check(bus.timer->stops == 3, "error-logging failure still runs finally");
    bus.fail_log = false;bus.fail_remove = true;bad->callback = [](int) { throw EventLoopInterrupted(); };
    rejects([&] { bus.post_to_all(6); }, "remove failed");
    check(bus.timer->stops == 4 && bus.listeners().size() == 2, "removeOnError failure still stops timer and propagates");
}

// ListenerBus.scala:44-56,132-139: lazy environment/config, default true and strict threshold.
void slow_configuration() {
    auto env = std::make_shared<Env>();ScopedEnv scoped(env);
    Bus no_timer;auto listener = std::make_shared<Listener>();no_timer.add_listener(listener);no_timer.post_to_all(0);
    check(env->conf_calls == 0, "ordinary untimed callbacks do not demand SparkEnv config");
    no_timer.remove_all_listeners();no_timer.timer = std::make_shared<Timer>();no_timer.timer->elapsed = 1000000001;
    no_timer.add_listener(listener);no_timer.post_to_all(1);
    check(env->conf_calls == 2 && no_timer.slow_events == 1, "first timed callback reads real default-enabled configuration and one-second threshold");
    no_timer.timer->elapsed = 1000000000;no_timer.post_to_all(2);
    check(env->conf_calls == 2 && no_timer.slow_events == 1, "slow-log config is lazy cached and elapsed must be strictly greater than threshold");
    env->settings.set("spark.scheduler.listenerbus.logSlowEvent", "false");
    env->settings.set("spark.scheduler.listenerbus.logSlowEvent.threshold", "invalid");
    Bus disabled;disabled.timer = std::make_shared<Timer>();disabled.timer->elapsed = INT64_MAX;
    disabled.add_listener(listener);const int previous = env->conf_calls;disabled.post_to_all(1);
    check(env->conf_calls == previous + 1 && disabled.slow_events == 0, "disabled slow logging short-circuits malformed threshold conversion");
    env->settings.set("spark.scheduler.listenerbus.logSlowEvent", "true");
    Bus malformed;malformed.timer = std::make_shared<Timer>();malformed.ignorable = true;
    listener->callback = [](int) { throw std::runtime_error("original failure"); };
    malformed.add_listener(listener);
    rejects([&] { malformed.post_to_all(1); }, "Time must be specified");
    check(malformed.timer->stops == 1, "threshold conversion failure in finally replaces pending callback failure after stop");
    listener->callback = {};
    env->settings.set("spark.scheduler.listenerbus.logSlowEvent.threshold", "1us");
    Bus logging;logging.timer = std::make_shared<Timer>();logging.timer->elapsed = 1001;logging.fail_slow_log = true;
    logging.add_listener(listener);
    rejects([&] { logging.post_to_all(1); }, "slow log failed");
    check(logging.timer->stops == 1 && logging.slow_events == 1, "slow-log failure propagates only after the timer has stopped");
    {
        ScopedEnv missing({});Bus cached_missing;cached_missing.timer = std::make_shared<Timer>();cached_missing.add_listener(listener);
        cached_missing.post_to_all(1);const int before = env->conf_calls;lemo::SparkEnv::set(env);cached_missing.post_to_all(2);
        check(env->conf_calls == before && cached_missing.slow_events == 0,
            "a null lazy environment remains cached even after a process environment is installed");
    }
}

class RecordedListener final : public lemo::scheduler::SparkListener {
public:
    lemo::resource::ResourceProfile::Ptr profile;
    const lemo::scheduler::SparkListenerEvent *other = nullptr;
    void on_resource_profile_added(const lemo::scheduler::SparkListenerResourceProfileAdded &event) override { profile = event.resource_profile; }
    void on_other_event(const lemo::scheduler::SparkListenerEvent &event) override { other = &event; }
};
class DefaultListener final : public lemo::scheduler::SparkListener {};
class CustomEvent final : public lemo::scheduler::SparkListenerEvent {};
void typed_dispatch() {
    static_assert(std::is_abstract_v<lemo::scheduler::SparkListenerInterface>);
    static_assert(std::is_abstract_v<lemo::scheduler::SparkListener>);
    lemo::scheduler::SparkListenerBus bus;
    auto listener = std::make_shared<RecordedListener>();bus.add_listener(listener);bus.add_listener(std::make_shared<DefaultListener>());
    auto profile = std::make_shared<lemo::resource::TaskResourceProfile>(lemo::resource::ResourceProfile::TaskRequests{});
    auto added = std::make_shared<lemo::scheduler::SparkListenerResourceProfileAdded>(profile);
    bus.post_to_all(added);
    check(listener->profile == profile && !listener->other, "typed ResourceProfileAdded preserves original resource profile and bypasses Other");
    auto custom = std::make_shared<CustomEvent>();bus.post_to_all(custom);
    check(listener->other == custom.get() && custom->log_event(), "custom event reaches onOtherEvent and base event log flag");
}
}

TEST(ListenerBus, Registration) {
    registration();
}

TEST(ListenerBus, ClearReentrantDestruction) {
    clear_reentrant_destruction();
}

TEST(ListenerBus, SnapshotDispatch) {
    snapshot_dispatch();
}

TEST(ListenerBus, ErrorsAndInterrupts) {
    errors_and_interrupts();
}

TEST(ListenerBus, TimersAndFinally) {
    timers_and_finally();
}

TEST(ListenerBus, SlowConfiguration) {
    slow_configuration();
}

TEST(ListenerBus, TypedDispatch) {
    typed_dispatch();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
