/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#include "cspark/rdd/counter.hpp"
#include "cspark/rdd/meter.hpp"
#include <chrono>
#include <cmath>
#include <limits>
#include <stdexcept>
namespace cspark::metrics {
namespace {
// Preserve Java long wrap explicitly without C++ signed overflow or out-of-range casts.
int64_t signed_long(uint64_t bits) {
    return bits <= uint64_t(INT64_MAX) ? static_cast<int64_t>(bits)
        : -1 - static_cast<int64_t>(UINT64_MAX - bits);
}
int64_t subtract(int64_t left, int64_t right) {
    return signed_long(static_cast<uint64_t>(left) - static_cast<uint64_t>(right));
}
std::shared_ptr<Clock> require_clock(std::shared_ptr<Clock> clock) {
    if (!clock) throw std::invalid_argument("null metric Clock");
    return clock;
}
std::shared_ptr<MovingAverages> require_averages(std::shared_ptr<MovingAverages> averages) {
    if (!averages) throw std::invalid_argument("null MovingAverages");
    return averages;
}
}
int64_t Counter::get_count() const { return signed_long(count_.load()); }
int64_t Clock::get_time() const {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
int64_t UserTimeClock::get_tick() const {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}
std::shared_ptr<Clock> Clock::default_clock() {
    static const auto clock = std::make_shared<UserTimeClock>();
    return clock;
}
EWMA::EWMA(double alpha, int64_t interval, util::TimeUnit unit)
    : alpha_(alpha), interval_(static_cast<double>(util::TimeUnit::NANOSECONDS.convert(interval, unit))) {}
EWMA EWMA::one_minute_ewma() { return EWMA(1 - std::exp(-5.0 / 60.0), 5, util::TimeUnit::SECONDS); }
EWMA EWMA::five_minute_ewma() { return EWMA(1 - std::exp(-5.0 / 60.0 / 5.0), 5, util::TimeUnit::SECONDS); }
EWMA EWMA::fifteen_minute_ewma() { return EWMA(1 - std::exp(-5.0 / 60.0 / 15.0), 5, util::TimeUnit::SECONDS); }
void EWMA::reset() {
    uncounted_.store(0);
    rate_.store(std::numeric_limits<double>::min());
    // Source reset does not change initialized.
}
void EWMA::tick() {
    const auto count = signed_long(uncounted_.exchange(0));
    const double instant_rate = static_cast<double>(count) / interval_;
    if (initialized_.load()) {
        const auto old_rate = rate_.load();
        rate_.store(old_rate + alpha_ * (instant_rate - old_rate));
    } else {
        rate_.store(instant_rate);
        initialized_.store(true);
    }
}
double EWMA::get_rate(util::TimeUnit unit) const {
    return rate_.load() * static_cast<double>(util::TimeUnit::NANOSECONDS.convert(1, unit));
}
ExponentialMovingAverages::ExponentialMovingAverages(std::shared_ptr<Clock> clock)
    : clock_(require_clock(std::move(clock))), last_tick_(clock_->get_tick()) {}
int ExponentialMovingAverages::max_ticks() {
    static const int maximum = [] {
        int ticks = 1;
        auto m3 = EWMA::fifteen_minute_ewma();
        m3.update(INT64_MAX);
        do { m3.tick();++ticks; } while (m3.get_rate(util::TimeUnit::SECONDS) > 0.0001);
        return ticks;
    }();
    return maximum;
}
void ExponentialMovingAverages::update(int64_t n) {
    m1_rate_.update(n);m5_rate_.update(n);m15_rate_.update(n);
}
void ExponentialMovingAverages::tick_if_necessary() {
    auto old_tick = last_tick_.load();
    const auto new_tick = clock_->get_tick();
    const auto age = subtract(new_tick, old_tick);
    if (age > tick_interval_) {
        const auto new_interval_start = subtract(new_tick, age % tick_interval_);
        if (last_tick_.compare_exchange_strong(old_tick, new_interval_start)) {
            const auto required_ticks = age / tick_interval_;
            if (required_ticks >= max_ticks()) {
                m1_rate_.reset();m5_rate_.reset();m15_rate_.reset();
            } else for (int64_t i = 0; i < required_ticks; ++i) {
                m1_rate_.tick();m5_rate_.tick();m15_rate_.tick();
            }
        }
    }
}
double ExponentialMovingAverages::get_m1_rate() const { return m1_rate_.get_rate(util::TimeUnit::SECONDS); }
double ExponentialMovingAverages::get_m5_rate() const { return m5_rate_.get_rate(util::TimeUnit::SECONDS); }
double ExponentialMovingAverages::get_m15_rate() const { return m15_rate_.get_rate(util::TimeUnit::SECONDS); }
Meter::Meter() : Meter(Clock::default_clock()) {}
Meter::Meter(std::shared_ptr<Clock> clock)
    : moving_averages_(std::make_shared<ExponentialMovingAverages>(require_clock(clock))),
      clock_(std::move(clock)), start_time_(clock_->get_tick()) {}
Meter::Meter(std::shared_ptr<MovingAverages> averages) : Meter(std::move(averages), Clock::default_clock()) {}
Meter::Meter(std::shared_ptr<MovingAverages> averages, std::shared_ptr<Clock> clock)
    : moving_averages_(require_averages(std::move(averages))), clock_(require_clock(std::move(clock))),
      start_time_(clock_->get_tick()) {}
void Meter::mark(int64_t n) {
    moving_averages_->tick_if_necessary();
    count_.fetch_add(static_cast<uint64_t>(n));
    moving_averages_->update(n);
}
int64_t Meter::get_count() const { return signed_long(count_.load()); }
double Meter::get_fifteen_minute_rate() {
    moving_averages_->tick_if_necessary();return moving_averages_->get_m15_rate();
}
double Meter::get_five_minute_rate() {
    moving_averages_->tick_if_necessary();return moving_averages_->get_m5_rate();
}
double Meter::get_one_minute_rate() {
    moving_averages_->tick_if_necessary();return moving_averages_->get_m1_rate();
}
double Meter::get_mean_rate() {
    if (get_count() == 0) return 0.0;
    const auto elapsed = static_cast<double>(subtract(clock_->get_tick(), start_time_));
    return static_cast<double>(get_count()) / elapsed * 1000000000.0;
}
}
