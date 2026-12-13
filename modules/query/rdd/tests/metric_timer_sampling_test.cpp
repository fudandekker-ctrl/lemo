#include "gtest_runner.hpp"
#include "lemo/rdd/exponentially_decaying_reservoir.hpp"
#include "lemo/rdd/listener_bus.hpp"
#include "lemo/rdd/listener_timer.hpp"
#include <atomic>
#include <cmath>
#include <functional>
#include <iostream>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <vector>

namespace {
namespace m = lemo::metrics;
using lemo::util::TimeUnit;
static_assert(!std::is_base_of_v<m::Sampling, m::Reservoir>, "Reservoir retains the independent upstream interface");
static_assert(std::is_base_of_v<m::Sampling, m::Histogram> && std::is_base_of_v<m::Sampling, m::Timer>);
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
void near(double actual, double expected, double tolerance, const char *message) {
    if (!std::isfinite(actual) || std::abs(actual - expected) > tolerance)
        throw std::runtime_error(message);
}
template<class F> void rejects(F action, const std::string &text) {
    try { action(); }
    catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected failure: " + text);
}
int64_t signed_long(uint64_t bits) {
    return bits <= uint64_t(INT64_MAX) ? static_cast<int64_t>(bits)
        : -1 - static_cast<int64_t>(UINT64_MAX - bits);
}
class ManualClock : public m::Clock {
public:
    explicit ManualClock(int64_t tick = 0) : tick_(static_cast<uint64_t>(tick)) {}
    int64_t get_tick() const override { return signed_long(tick_.load()); }
    int64_t get_time() const override {
        ++time_calls;
        auto callback = on_time;
        if (callback) callback();
        return signed_long(wall_.load());
    }
    void add_millis(int64_t value) {
        wall_.fetch_add(static_cast<uint64_t>(value));
        tick_.fetch_add(static_cast<uint64_t>(value) * uint64_t(1000000));
    }
    mutable std::function<void()> on_time;
    mutable std::atomic<int> time_calls{0};
private:
    std::atomic<uint64_t> tick_, wall_{0};
};
class RecordedReservoir final : public m::Reservoir {
public:
    int32_t size() const override { return static_cast<int32_t>(updates.size()); }
    void update(int64_t value) override {
        if (steps) steps->push_back("reservoir");
        if (on_update) on_update();
        updates.push_back(value);
        if (fail) throw std::runtime_error("reservoir failed");
    }
    std::shared_ptr<m::Snapshot> get_snapshot() override { return snapshot; }
    std::shared_ptr<m::Snapshot> snapshot = std::make_shared<m::WeightedSnapshot>(std::vector<m::WeightedSnapshot::WeightedSample>{});
    std::vector<int64_t> updates;
    std::vector<std::string> *steps = nullptr;
    std::function<void()> on_update;
    bool fail = false;
};
class RecordedMeter final : public m::Meter {
public:
    explicit RecordedMeter(std::shared_ptr<m::Clock> clock) : Meter(std::move(clock)) {}
    void mark(int64_t n = 1) override {
        if (steps) steps->push_back("meter");
        if (fail) throw std::runtime_error("meter failed");
        Meter::mark(n);
    }
    std::vector<std::string> *steps = nullptr;
    bool fail = false;
};

// WeightedSnapshotTest: original weighted values/statistics and source-derived edge cases.
void weighted_snapshot_contracts() {
    m::WeightedSnapshot snapshot({{5,1},{1,2},{2,3},{3,2},{4,2}});
    check(snapshot.size() == 5 && snapshot.get_values() == std::vector<int64_t>{1,2,3,4,5}, "snapshot sorts owned values");
    check(snapshot.get_value(0) == 1 && snapshot.get_value(1) == 5 && snapshot.get_median() == 3 &&
        snapshot.get_75th_percentile() == 4 && snapshot.get_95th_percentile() == 5 &&
        snapshot.get_98th_percentile() == 5 && snapshot.get_99th_percentile() == 5 && snapshot.get_999th_percentile() == 5,
        "original weighted quantile values");
    check(snapshot.get_min() == 1 && snapshot.get_max() == 5, "original snapshot extrema");
    near(snapshot.get_mean(), 2.7, 1e-15, "original weighted mean");
    near(snapshot.get_std_dev(), 1.2688, 0.0001, "original weighted two-pass standard deviation");
    auto copy = snapshot.get_values();copy[0] = 99;check(snapshot.get_min() == 1, "getValues returns a copy");
    std::ostringstream output;snapshot.dump(output);check(output.str() == "1\n2\n3\n4\n5\n", "original dump values and line endings");
    m::WeightedSnapshot empty({});
    check(empty.size() == 0 && empty.get_min() == 0 && empty.get_max() == 0 && empty.get_mean() == 0 &&
        empty.get_std_dev() == 0 && empty.get_median() == 0, "empty snapshot returns zero statistics");
    for (double bad : {-0.5, 1.5, std::numeric_limits<double>::quiet_NaN()}) {
        bool rejected = false;try { empty.get_value(bad); } catch (const std::invalid_argument &) { rejected = true; }
        check(rejected, "invalid quantiles are rejected before empty snapshot fast path");
    }
    m::WeightedSnapshot single({{1,1}});check(single.get_std_dev() == 0, "singleton deviation is zero");
    const double tiny = std::numeric_limits<double>::denorm_min();
    m::WeightedSnapshot low({{1,tiny},{2,tiny},{3,tiny}});
    near(low.get_mean(), 2, 1e-15, "original subnormal weights normalize without overflow");
    m::WeightedSnapshot zeros({{1,0},{2,0},{3,0}});
    check(zeros.get_mean() == 0 && zeros.get_std_dev() == 0, "zero weights do not create NaN");
    // The inspected JDK midpoint binary search hits index 1 for [+0,+0,+0].
    check(zeros.get_value(0.0) == 2 && zeros.get_value(-0.0) == 1 && zeros.get_value(1.0) == 3,
        "duplicate quantiles preserve midpoint hit and signed-zero search order rather than lower_bound");
    m::WeightedSnapshot extremes({{INT64_MIN,1},{INT64_MAX,1}});
    check(std::isfinite(extremes.get_std_dev()) && extremes.get_std_dev() > 0,
        "two-pass deviation converts long values before subtraction");
}

// HistogramTest and TimerTest plus failure order from Histogram:39-41/Timer:197-200.
void timer_update_contracts() {
    auto clock = std::make_shared<ManualClock>();auto reservoir = std::make_shared<RecordedReservoir>();
    auto histogram = std::make_shared<m::Histogram>(reservoir);auto meter = std::make_shared<RecordedMeter>(clock);
    auto timer = std::make_shared<m::Timer>(meter, histogram, clock);
    check(timer->get_count() == 0 && timer->get_mean_rate() == 0 && timer->get_one_minute_rate() == 0 &&
        timer->get_five_minute_rate() == 0 && timer->get_fifteen_minute_rate() == 0, "original timer starts with no observations or rates");
    check(histogram->get_snapshot() == reservoir->snapshot && timer->get_snapshot() == reservoir->snapshot,
        "histogram and timer return the original reservoir Snapshot identity");
    timer->update(-1, TimeUnit::SECONDS);check(reservoir->updates.empty() && timer->get_count() == 0, "negative durations do not touch histogram or meter");
    std::vector<std::string> steps;reservoir->steps = &steps;meter->steps = &steps;
    reservoir->on_update = [&] { check(timer->get_count() == int64_t(reservoir->updates.size()) + 1,
        "histogram count publishes before the reservoir callback"); };
    timer->update(0, TimeUnit::NANOSECONDS);
    check(timer->get_count() == 1 && meter->get_count() == 1 && reservoir->updates == std::vector<int64_t>{0} &&
        steps == std::vector<std::string>{"reservoir","meter"}, "zero duration is recorded and histogram precedes meter");
    steps.clear();reservoir->fail = true;
    rejects([&] { timer->update(1, TimeUnit::SECONDS); }, "reservoir failed");
    check(timer->get_count() == 2 && meter->get_count() == 1 && steps == std::vector<std::string>{"reservoir"},
        "reservoir failure retains published histogram count and skips meter");
    reservoir->fail = false;meter->fail = true;steps.clear();
    rejects([&] { timer->update(2, TimeUnit::SECONDS); }, "meter failed");
    check(timer->get_count() == 3 && meter->get_count() == 1 && reservoir->updates.back() == 2000000000LL &&
        steps == std::vector<std::string>{"reservoir","meter"}, "meter failure follows recorded histogram and does not roll it back");
    meter->fail = false;steps.clear();timer->update(INT64_MAX, TimeUnit::DAYS);
    check(timer->get_count() == 4 && reservoir->updates.back() == INT64_MAX, "duration unit conversion preserves saturation");
    timer->update(INT64_MIN, TimeUnit::DAYS);check(timer->get_count() == 4, "negative saturated duration remains ignored");
    clock->add_millis(1000);near(timer->get_mean_rate(), 2, 1e-15, "timer rates delegate to meter while count delegates to histogram");
    reservoir->on_update = {};reservoir->steps = nullptr;meter->steps = nullptr;
    histogram->update(-5);check(histogram->get_count() == 5 && reservoir->updates.back() == -5,
        "standalone histogram accepts signed values rather than inheriting Timer negative-duration filtering");
}

class ObservedTimer final : public m::Timer {
public:
    using Timer::Timer;
    void update(int64_t duration, TimeUnit unit) override { ++updates;Timer::update(duration, unit); }
    int updates = 0;
};
void timer_context_contracts() {
    auto clock = std::make_shared<ManualClock>();auto reservoir = std::make_shared<RecordedReservoir>();
    auto timer = std::make_shared<m::Timer>(reservoir, clock);auto context = timer->time();
    clock->add_millis(100);check(context->stop() == 100000000, "first context elapsed duration");
    clock->add_millis(100);check(context->stop() == 200000000, "repeated stop measures from original start and records again");
    clock->add_millis(100);context->close();context.reset();
    check(timer->get_count() == 3 && reservoir->updates == std::vector<int64_t>{100000000,200000000,300000000},
        "close records again but context destruction does not auto-stop");
    { auto unused = timer->time(); }
    check(timer->get_count() == 3, "destroying an unstopped context does not invent an observation");
    std::weak_ptr<m::Timer> weak = timer;context = timer->time();timer.reset();
    check(!weak.expired(), "Context strongly retains its original Timer after external owner release");
    clock->add_millis(10);check(context->stop() == 10000000, "retained Timer remains functional");
    context.reset();check(weak.expired(), "last Context releases Timer ownership without a cycle");
    auto wrap_clock = std::make_shared<ManualClock>(INT64_MAX - 5000000LL);
    auto wrap_reservoir = std::make_shared<RecordedReservoir>();auto wrap_timer = std::make_shared<m::Timer>(wrap_reservoir, wrap_clock);
    auto wrapped = wrap_timer->time();wrap_clock->add_millis(10);
    check(wrapped->stop() == 10000000 && wrap_reservoir->updates == std::vector<int64_t>{10000000},
        "Context nanosecond subtraction preserves signed-long clock wrap");
    m::Timer unowned(std::make_shared<RecordedReservoir>(), clock);
    rejects([&] { unowned.time(); }, "shared ownership");
    check(unowned.get_count() == 0, "unowned Context creation rejects without inventing observations");
    auto derived = std::make_shared<ObservedTimer>(std::make_shared<RecordedReservoir>(), clock);
    auto derived_context = derived->time();clock->add_millis(1);derived_context->stop();
    check(derived->updates == 1 && derived->get_count() == 1,
        "Context dispatches update to the original dynamic Timer object");
    auto real = std::make_shared<m::Timer>();real->update(1, TimeUnit::MILLISECONDS);
    check(real->get_count() == 1 && real->get_snapshot()->get_min() == 1000000,
        "default Timer uses an actual default reservoir and clock");
}

void values_between(const std::shared_ptr<m::Snapshot> &snapshot, int64_t first, int64_t last) {
    for (auto value : snapshot->get_values()) check(value >= first && value < last, "reservoir snapshot values stay in the recorded domain");
}
// ExponentiallyDecayingReservoirTest normal capacity, weights, rescale, and wrap themes.
void reservoir_contracts() {
    auto clock = std::make_shared<ManualClock>();m::ExponentiallyDecayingReservoir reservoir(100,0.99,clock);
    for (int i = 0; i < 1000; ++i) reservoir.update(i);
    check(reservoir.size() == 100 && reservoir.get_snapshot()->size() == 100, "bounded priority reservoir keeps configured sample count");
    values_between(reservoir.get_snapshot(),0,1000);
    m::ExponentiallyDecayingReservoir small(100,0.99,clock);
    for (int i = 0; i < 10; ++i) small.update(i);
    check(small.get_snapshot()->size() == 10, "reservoir below capacity retains each sample");
    m::ExponentiallyDecayingReservoir weighted(1000,0.015,clock);
    for (int i = 0; i < 40; ++i) weighted.update(177);
    clock->add_millis(120000);
    for (int i = 0; i < 10; ++i) weighted.update(9999);
    check(weighted.get_snapshot()->size() == 50 && weighted.get_snapshot()->get_median() == 9999 &&
        weighted.get_snapshot()->get_75th_percentile() == 9999, "source weighted quantiles bias newer observations");
    auto idle_clock = std::make_shared<ManualClock>();m::ExponentiallyDecayingReservoir idle(10,0.015,idle_clock);
    for (int i = 0; i < 1000; ++i) { idle.update(1000+i);idle_clock->add_millis(100); }
    check(idle.get_snapshot()->size() == 10, "pre-idle reservoir is full");
    idle_clock->add_millis(20LL*3600000);auto empty = idle.get_snapshot();
    check(empty->size() == 0 && empty->get_max() == 0 && empty->get_mean() == 0 && empty->get_median() == 0,
        "snapshot alone rescales after long idle and clears underflowed samples");
    idle.update(2000);check(idle.size() == 1 && idle.get_snapshot()->size() == 1, "rescale resets count to stored samples before new updates");
    for (int i = 0; i < 100; ++i) { idle.update(3000+i);idle_clock->add_millis(100); }
    check(idle.get_snapshot()->size() == 10, "sampling recovers after underflow clearing");
    auto decay_clock = std::make_shared<ManualClock>();auto decay = std::make_shared<m::ExponentiallyDecayingReservoir>(1028,0.015,decay_clock);
    auto timer = std::make_shared<m::Timer>(decay,decay_clock);auto context = timer->time();decay_clock->add_millis(100);context->stop();
    for (int hour = 1; hour < 48; ++hour) {
        decay_clock->add_millis(3600000);check(std::isfinite(decay->get_snapshot()->get_mean()), "hourly rescale discards zero-weight samples instead of creating NaN");
    }
    for (int64_t start : {int64_t(0), INT64_MAX - int64_t(1800000000000LL)}) {
        auto wrap_clock = std::make_shared<ManualClock>(start);m::ExponentiallyDecayingReservoir wrapping(10,1,wrap_clock);
        wrapping.update(1000);wrap_clock->add_millis(20*60000);
        auto retained = wrapping.get_snapshot();check(retained->size() == 1 && retained->get_mean() == 1000,
            "sub-hour elapsed across signed-long nanosecond boundary must not rescale");
    }
    m::ExponentiallyDecayingReservoir zero(0,0.015,clock);zero.update(1);
    check(zero.size() == 0 && zero.get_snapshot()->size() == 1, "source zero capacity still admits a value through empty-map branch");
    m::ExponentiallyDecayingReservoir negative(-2,0.015,clock);negative.update(1);
    check(negative.size() == -2 && negative.get_snapshot()->size() == 1, "source negative capacity is preserved rather than silently redefined");
    m::ExponentiallyDecayingReservoir nan(3,std::numeric_limits<double>::quiet_NaN(),clock);nan.update(1);nan.update(2);
    check(nan.size() == 2 && nan.get_snapshot()->get_values() == std::vector<int64_t>{2},
        "NaN priority keys compare equal as Java Double keys and overwrite during initial fill");
    m::ExponentiallyDecayingReservoir raw_compare(1,std::numeric_limits<double>::infinity(),std::make_shared<ManualClock>());
    raw_compare.update(1,1);raw_compare.update(2,0);
    check(raw_compare.get_snapshot()->get_values() == std::vector<int64_t>{1},
        "full-reservoir qualification remains raw first<priority, not Double total order for NaN");
}

void reservoir_reentry_and_failure() {
    auto clock = std::make_shared<ManualClock>();m::ExponentiallyDecayingReservoir reservoir(10,0.015,clock);reservoir.update(7);
    clock->add_millis(3600000);bool nested = false;
    clock->on_time = [&] {
        clock->on_time = {};
        auto inner = reservoir.get_snapshot();nested = inner->get_values() == std::vector<int64_t>{7};
    };
    auto outer = reservoir.get_snapshot();
    check(nested && outer->get_values() == std::vector<int64_t>{7}, "Clock callback under write lock may reenter snapshot using source write-to-read lock behavior");
    auto failing_clock = std::make_shared<ManualClock>();m::ExponentiallyDecayingReservoir failure(10,0.015,failing_clock);failure.update(9);
    failing_clock->add_millis(3600000);failing_clock->on_time = [] { throw std::runtime_error("rescale wall clock failed"); };
    rejects([&] { failure.get_snapshot(); }, "rescale wall clock failed");
    const auto calls = failing_clock->time_calls.load();failing_clock->on_time = {};
    check(failure.get_snapshot()->get_values() == std::vector<int64_t>{9} && failing_clock->time_calls == calls,
        "failed rescale retains CAS-published last tick; next same-tick snapshot does not retry wall clock");
}

void concurrent_rescale() {
    auto clock = std::make_shared<ManualClock>();m::ExponentiallyDecayingReservoir reservoir(10,0.015,clock);
    std::atomic<bool> failed{false};
    for (int round = 0; round < 20; ++round) {
        clock->add_millis(15LL*3600000);
        std::atomic<int> ready{0};std::atomic<bool> go{false};
        auto operation = [&](bool snapshot) {
            ++ready;while (!go.load()) std::this_thread::yield();
            try { if (snapshot) reservoir.get_snapshot();else reservoir.update(1000); }
            catch (...) { failed.store(true); }
        };
        std::thread first(operation,false),second(operation,false),reader(operation,true);
        while (ready.load() != 3) std::this_thread::yield();go.store(true);
        first.join();second.join();reader.join();
        check(!failed && std::isfinite(reservoir.get_snapshot()->get_mean()), "competing updates/snapshot after long idle preserve finite sampling state");
    }
}

struct Listener { virtual ~Listener() = default;int calls = 0;bool fail = false; };
class TimedBus final : public lemo::util::ListenerBus<Listener,int> {
public:
    TimedBus(std::shared_ptr<m::Timer> timer, std::shared_ptr<ManualClock> clock) : timer_(std::move(timer)),clock_(std::move(clock)) {}
    mutable int errors = 0;
protected:
    std::shared_ptr<m::Timer> get_timer(const ListenerPtr &) override { return timer_; }
    void do_post_event(const ListenerPtr &listener,const int &) override {
        ++listener->calls;clock_->add_millis(25);
        if (listener->fail) throw std::runtime_error("listener failed");
    }
    void log_listener_error(const ListenerPtr &,std::exception_ptr,bool) const override { ++errors; }
private:
    std::shared_ptr<m::Timer> timer_;
    std::shared_ptr<ManualClock> clock_;
};
void real_listener_consumer() {
    auto clock = std::make_shared<ManualClock>();auto reservoir = std::make_shared<m::ExponentiallyDecayingReservoir>(1028,0.015,clock);
    auto timer = std::make_shared<m::Timer>(reservoir,clock);TimedBus bus(timer,clock);
    auto good = std::make_shared<Listener>(),bad = std::make_shared<Listener>();bad->fail = true;
    bus.add_listener(good);bus.add_listener(bad);bus.post_to_all(1);
    check(good->calls == 1 && bad->calls == 1 && bus.errors == 1 && timer->get_count() == 2 &&
        timer->get_snapshot()->get_values() == std::vector<int64_t>{25000000,25000000},
        "real ListenerBus callbacks consume actual Timer Context/Histogram/Meter/priority reservoir including failed callback finally");
}
}

TEST(MetricTimerSampling, WeightedSnapshotContracts) {
    weighted_snapshot_contracts();
}

TEST(MetricTimerSampling, TimerUpdateContracts) {
    timer_update_contracts();
}

TEST(MetricTimerSampling, TimerContextContracts) {
    timer_context_contracts();
}

TEST(MetricTimerSampling, ReservoirContracts) {
    reservoir_contracts();
}

TEST(MetricTimerSampling, ReservoirReentryAndFailure) {
    reservoir_reentry_and_failure();
}

TEST(MetricTimerSampling, ConcurrentRescale) {
    concurrent_rescale();
}

TEST(MetricTimerSampling, RealListenerConsumer) {
    real_listener_consumer();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
