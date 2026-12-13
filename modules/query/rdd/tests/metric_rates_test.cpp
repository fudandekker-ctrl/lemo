#include "gtest_runner.hpp"
#include "lemo/rdd/counter.hpp"
#include "lemo/rdd/meter.hpp"
#include <atomic>
#include <cmath>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {
namespace m = lemo::metrics;
using lemo::util::TimeUnit;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
void near(double actual, double expected, double tolerance, const char *message) {
    if (!std::isfinite(actual) || std::abs(actual - expected) > tolerance)
        throw std::runtime_error(std::string(message) + ": expected " + std::to_string(expected) + ", actual " + std::to_string(actual));
}
template<class F> void rejects(F action, const std::string &message) {
    try { action(); }
    catch (const std::runtime_error &error) { if (error.what() == message) return;throw; }
    throw std::runtime_error("missing failure: " + message);
}
class ManualClock final : public m::Clock {
public:
    explicit ManualClock(int64_t value = 0) : value_(value) {}
    int64_t get_tick() const override { ++calls;return value_.load(); }
    void set(int64_t value) { value_.store(value); }
    mutable std::atomic<int> calls{0};
private:
    std::atomic<int64_t> value_;
};
class SequenceClock final : public m::Clock {
public:
    explicit SequenceClock(std::vector<int64_t> values) : values_(std::move(values)) {}
    int64_t get_tick() const override {
        check(calls < values_.size(), "unexpected constructor/reader clock evaluation");
        return values_[calls++];
    }
    mutable size_t calls = 0;
private:
    const std::vector<int64_t> values_;
};
class RecordedAverages final : public m::MovingAverages {
public:
    void tick_if_necessary() override {
        steps.push_back("tick");
        if (fail_tick) throw std::runtime_error("tick failed");
    }
    void update(int64_t n) override {
        steps.push_back("update:" + std::to_string(n));
        if (fail_update) throw std::runtime_error("update failed");
    }
    double get_m1_rate() const override { steps.push_back("m1");return 1; }
    double get_m5_rate() const override { steps.push_back("m5");return 5; }
    double get_m15_rate() const override { steps.push_back("m15");return 15; }
    mutable std::vector<std::string> steps;
    bool fail_tick = false, fail_update = false;
};

// Dropwizard 4.2.30 CounterTest; wrap and concurrency supplement the source scenarios.
void counter_contracts() {
    m::Counter counter;
    check(counter.get_count() == 0, "counter starts at zero");
    counter.inc();check(counter.get_count() == 1, "default increment");
    counter.inc(12);check(counter.get_count() == 13, "arbitrary increment");
    counter.dec();counter.dec(12);check(counter.get_count() == 0, "default and arbitrary decrement");
    counter.inc(-12);check(counter.get_count() == -12, "negative increment");
    counter.dec(-12);check(counter.get_count() == 0, "negative decrement");
    counter.inc(INT64_MAX);counter.inc();check(counter.get_count() == INT64_MIN, "long positive addition wraps without signed C++ overflow");
    counter.dec();check(counter.get_count() == INT64_MAX, "long decrement wraps at minimum");
    counter.inc(1);counter.dec(INT64_MIN);check(counter.get_count() == 0, "dec Long.MIN_VALUE uses Java long negation wrap");
    std::vector<std::thread> workers;
    for (int i = 0; i < 8; ++i) workers.emplace_back([&] {
        for (int j = 0; j < 10000; ++j) { counter.inc(2);counter.dec(); }
    });
    for (auto &worker : workers) worker.join();
    check(counter.get_count() == 80000, "concurrent updates are not lost");
}

// The original EWMATest supplies all three 0..15 minute value sequences.
void ewma_contracts() {
    auto one = m::EWMA::one_minute_ewma();
    auto five = m::EWMA::five_minute_ewma();
    auto fifteen = m::EWMA::fifteen_minute_ewma();
    const double one_expected[] = {0.6,0.22072766,0.08120117,0.02987224,0.01098938,0.00404277,0.00148725,0.00054713,0.00020128,0.00007405,0.00002724,0.00001002,0.00000369,0.00000136,0.00000050,0.00000018};
    const double five_expected[] = {0.6,0.49123845,0.40219203,0.32928698,0.26959738,0.22072766,0.18071653,0.14795818,0.12113791,0.09917933,0.08120117,0.06648190,0.05443077,0.04456415,0.03648604,0.02987224};
    const double fifteen_expected[] = {0.6,0.56130419,0.52510399,0.49123845,0.45955700,0.42991879,0.40219203,0.37625345,0.35198773,0.32928698,0.30805027,0.28818318,0.26959738,0.25221023,0.23594443,0.22072766};
    check(one.get_rate(TimeUnit::SECONDS) == 0 && five.get_rate(TimeUnit::SECONDS) == 0 &&
        fifteen.get_rate(TimeUnit::SECONDS) == 0, "new EWMAs have no rate");
    one.update(3);five.update(3);fifteen.update(3);
    one.tick();five.tick();fifteen.tick();
    for (size_t minute = 0; minute < 16; ++minute) {
        near(one.get_rate(TimeUnit::SECONDS), one_expected[minute], 0.000001, "one minute source EWMA values");
        near(five.get_rate(TimeUnit::SECONDS), five_expected[minute], 0.000001, "five minute source EWMA values");
        near(fifteen.get_rate(TimeUnit::SECONDS), fifteen_expected[minute], 0.000001, "fifteen minute source EWMA values");
        if (minute != 15) for (int tick = 0; tick < 12; ++tick) { one.tick();five.tick();fifteen.tick(); }
    }
    auto custom = m::EWMA(0.5, 2, TimeUnit::SECONDS);custom.update(4);custom.tick();
    near(custom.get_rate(TimeUnit::MILLISECONDS), 0.002, 1e-15, "custom interval and requested rate units");
    custom.update(-2);custom.tick();near(custom.get_rate(TimeUnit::SECONDS), 0.5, 1e-15, "updates may be negative and consumed once per tick");
    custom.reset();check(custom.get_rate(TimeUnit::NANOSECONDS) == std::numeric_limits<double>::min(), "reset uses smallest positive normal, not zero or denormal");
    custom.tick();check(custom.get_rate(TimeUnit::NANOSECONDS) == std::numeric_limits<double>::min() * 0.5,
        "reset preserves initialized state and next tick decays its rate");
    auto fresh = m::EWMA::one_minute_ewma();fresh.update(9);fresh.reset();fresh.tick();
    check(fresh.get_rate(TimeUnit::SECONDS) == 0, "reset clears uncounted updates without initializing a fresh EWMA");
    auto wrapped = m::EWMA(1, 1, TimeUnit::NANOSECONDS);wrapped.update(INT64_MAX);wrapped.update(1);wrapped.tick();
    check(wrapped.get_rate(TimeUnit::NANOSECONDS) == static_cast<double>(INT64_MIN), "EWMA pending long count wraps");
}

// ExponentialMovingAveragesTest::testMaxTicks plus source-derived timing/CAS boundaries.
void moving_average_contracts() {
    auto clock = std::make_shared<ManualClock>();m::ExponentialMovingAverages averages(clock);
    check(clock->calls == 1, "EMA captures one constructor tick");
    averages.update(3);clock->set(5000000000LL);averages.tick_if_necessary();
    check(averages.get_m1_rate() == 0, "age equal to five seconds does not tick");
    clock->set(5000000001LL);averages.tick_if_necessary();
    near(averages.get_m1_rate(), 0.6, 1e-15, "first tick consumes complete pending updates");
    clock->set(10000000000LL);averages.tick_if_necessary();
    near(averages.get_m1_rate(), 0.6, 1e-15, "interval start rounds down rather than using tick observation time");
    clock->set(10000000001LL);averages.tick_if_necessary();
    near(averages.get_m1_rate(), 0.6 * std::exp(-5.0/60.0), 1e-15, "next required tick applies source decay");

    auto multiple_clock = std::make_shared<ManualClock>();m::ExponentialMovingAverages multiple(multiple_clock);
    multiple.update(3);multiple_clock->set(15000000001LL);multiple.tick_if_necessary();
    near(multiple.get_m1_rate(), 0.6 * std::exp(-10.0/60.0), 1e-15, "multiple elapsed ticks include empty decay intervals");
    multiple_clock->set(0);multiple.tick_if_necessary();
    near(multiple.get_m1_rate(), 0.6 * std::exp(-10.0/60.0), 1e-15, "backwards clock does not tick");

    auto long_clock = std::make_shared<ManualClock>();m::ExponentialMovingAverages long_idle(long_clock);
    long_idle.update(INT64_MAX);long_clock->set(INT64_MAX);long_idle.tick_if_necessary();
    const double tiny = std::numeric_limits<double>::min() * 1000000000.0;
    check(long_idle.get_m1_rate() == tiny && long_idle.get_m5_rate() == tiny && long_idle.get_m15_rate() == tiny,
        "source huge idle interval resets all three rates instead of looping unboundedly");

    auto wrap_clock = std::make_shared<ManualClock>(INT64_MAX - 4000000000LL);
    m::ExponentialMovingAverages wrapping(wrap_clock);wrapping.update(3);
    wrap_clock->set(INT64_MIN + 2000000000LL);wrapping.tick_if_necessary();
    near(wrapping.get_m1_rate(), 0.6, 1e-15, "nanosecond clock crossing signed long boundary retains positive wrapped elapsed time");

    auto concurrent_clock = std::make_shared<ManualClock>();m::ExponentialMovingAverages concurrent(concurrent_clock);
    concurrent.update(3);concurrent_clock->set(10000000001LL);
    std::vector<std::thread> readers;
    for (int i = 0; i < 8; ++i) readers.emplace_back([&] { concurrent.tick_if_necessary(); });
    for (auto &reader : readers) reader.join();
    near(concurrent.get_m1_rate(), 0.6 * std::exp(-5.0/60.0), 1e-15, "competing callers do not tick the same interval twice");
}

// MeterTest plus original constructor and collaborator ordering/failure contracts.
void meter_contracts() {
    auto clock = std::make_shared<ManualClock>();m::Meter meter(clock);
    check(clock->calls == 2, "clock constructor creates EMA before capturing meter start time");
    check(meter.get_count() == 0 && meter.get_mean_rate() == 0 && clock->calls == 2,
        "empty mean rate short-circuits without reading clock");
    check(meter.get_one_minute_rate() == 0 && meter.get_five_minute_rate() == 0 && meter.get_fifteen_minute_rate() == 0,
        "source new meter has zero moving rates");
    meter.mark();clock->set(10000000000LL);meter.mark(2);
    check(meter.get_count() == 3, "source meter mark default and arbitrary amount");
    near(meter.get_mean_rate(), 0.3, 0.001, "source mean rate");
    near(meter.get_one_minute_rate(), 0.1840, 0.001, "source one-minute rate");
    near(meter.get_five_minute_rate(), 0.1966, 0.001, "source five-minute rate");
    near(meter.get_fifteen_minute_rate(), 0.1988, 0.001, "source fifteen-minute rate");

    auto ordered_clock = std::make_shared<SequenceClock>(std::vector<int64_t>{10,20,20,1000000020LL});
    m::Meter ordered(ordered_clock);ordered.mark(2);
    check(ordered_clock->calls == 3 && ordered.get_count() == 2,
        "constructor observes EMA baseline first and meter start second, then mark reads its own tick");
    near(ordered.get_mean_rate(), 2.0, 1e-15, "mean rate uses second constructor clock observation as meter origin");
    check(ordered_clock->calls == 4, "mean rate performs exactly its source clock read");
}

void collaborator_contracts() {
    auto averages = std::make_shared<RecordedAverages>();auto clock = std::make_shared<ManualClock>();
    m::Meter meter(averages, clock);
    check(clock->calls == 1 && averages->steps.empty(), "injected averages are retained, not replaced or eagerly ticked");
    meter.mark(-2);
    check(meter.get_count() == -2 && averages->steps == std::vector<std::string>{"tick","update:-2"},
        "mark ticks before updating meter count then original averages");
    averages->steps.clear();averages->fail_tick = true;
    rejects([&] { meter.mark(7); }, "tick failed");
    check(meter.get_count() == -2 && averages->steps == std::vector<std::string>{"tick"},
        "tick failure does not publish count or call update");
    averages->fail_tick = false;averages->fail_update = true;averages->steps.clear();
    rejects([&] { meter.mark(7); }, "update failed");
    check(meter.get_count() == 5 && averages->steps == std::vector<std::string>{"tick","update:7"},
        "update failure propagates after count publication without rollback");
    averages->fail_update = false;averages->steps.clear();
    check(meter.get_one_minute_rate() == 1 && meter.get_five_minute_rate() == 5 && meter.get_fifteen_minute_rate() == 15 &&
        averages->steps == std::vector<std::string>{"tick","m1","tick","m5","tick","m15"},
        "rate getters tick before consulting the same injected averages");
    averages->steps.clear();averages->fail_tick = true;
    rejects([&] { meter.get_one_minute_rate(); }, "tick failed");
    check(averages->steps == std::vector<std::string>{"tick"}, "rate query does not hide tick failure");
    clock->set(1000000000LL);averages->steps.clear();
    near(meter.get_mean_rate(), 5.0, 1e-15, "mean rate reads clock/count without consulting moving averages");
    check(averages->steps.empty(), "mean rate never ticks averages");

    auto wrap_averages = std::make_shared<RecordedAverages>();auto wrap_clock = std::make_shared<ManualClock>(INT64_MAX - 5);
    m::Meter wrap(wrap_averages, wrap_clock);wrap.mark(INT64_MAX);wrap.mark(1);
    check(wrap.get_count() == INT64_MIN, "meter count uses long wrap");
    wrap.mark(INT64_MIN + 1);check(wrap.get_count() == 1, "meter supports signed arbitrary mark deltas");
    wrap_clock->set(INT64_MIN + 4);
    near(wrap.get_mean_rate(), 100000000.0, 0.001, "mean rate uses wrapped elapsed long subtraction");
}

void real_clock_contract() {
    auto clock = m::Clock::default_clock();
    check(clock && clock == m::Clock::default_clock() && dynamic_cast<m::UserTimeClock *>(clock.get()),
        "default clock keeps one real UserTimeClock identity");
    const auto before = clock->get_tick();const auto after = clock->get_tick();
    check(after >= before, "default clock uses real monotonic time without assuming each read advances");
    check(clock->get_time() > 0, "default wall clock returns actual epoch milliseconds");
    m::Meter real;real.mark();check(real.get_count() == 1, "default meter uses actual clock and moving averages");
}
}

TEST(MetricRates, CounterContracts) {
    counter_contracts();
}

TEST(MetricRates, EwmaContracts) {
    ewma_contracts();
}

TEST(MetricRates, MovingAverageContracts) {
    moving_average_contracts();
}

TEST(MetricRates, MeterContracts) {
    meter_contracts();
}

TEST(MetricRates, CollaboratorContracts) {
    collaborator_contracts();
}

TEST(MetricRates, RealClockContract) {
    real_clock_contract();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
