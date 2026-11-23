/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#include "cspark/rdd/listener_timer.hpp"
#include "cspark/rdd/exponentially_decaying_reservoir.hpp"
#include "metric_primitives.hpp"
#include <stdexcept>
namespace cspark::metrics {
namespace {
template<class T> std::shared_ptr<T> require(std::shared_ptr<T> value) {
    if (!value) throw std::invalid_argument("null Timer collaborator");
    return value;
}
}
class Timer::TimingContext : public Timer::Context {
public:
    TimingContext(std::shared_ptr<Timer> timer, std::shared_ptr<Clock> clock)
        : timer_(std::move(timer)), clock_(std::move(clock)), start_time_(clock_->get_tick()) {}
    int64_t stop() override {
        const auto elapsed = detail::subtract(clock_->get_tick(), start_time_);
        timer_->update(elapsed, util::TimeUnit::NANOSECONDS);
        return elapsed;
    }
private:
    const std::shared_ptr<Timer> timer_;
    const std::shared_ptr<Clock> clock_;
    const int64_t start_time_;
};
Timer::Timer() : Timer(std::make_shared<ExponentiallyDecayingReservoir>()) {}
Timer::Timer(std::shared_ptr<Reservoir> reservoir) : Timer(std::move(reservoir), Clock::default_clock()) {}
Timer::Timer(std::shared_ptr<Reservoir> reservoir, std::shared_ptr<Clock> clock)
    : meter_(std::make_shared<Meter>(require(clock))), histogram_(std::make_shared<Histogram>(std::move(reservoir))),
      clock_(std::move(clock)) {}
Timer::Timer(std::shared_ptr<Meter> meter, std::shared_ptr<Histogram> histogram, std::shared_ptr<Clock> clock)
    : meter_(require(std::move(meter))), histogram_(require(std::move(histogram))), clock_(require(std::move(clock))) {}
void Timer::update(int64_t duration, util::TimeUnit unit) {
    const auto nanos = util::TimeUnit::NANOSECONDS.convert(duration, unit);
    if (nanos >= 0) { histogram_->update(nanos);meter_->mark(); }
}
std::unique_ptr<Timer::Context> Timer::time() {
    auto self = weak_from_this().lock();
    if (!self) throw std::logic_error("Timer.time requires shared ownership");
    return std::make_unique<TimingContext>(std::move(self), clock_);
}
int64_t Timer::get_count() const { return histogram_->get_count(); }
double Timer::get_fifteen_minute_rate() { return meter_->get_fifteen_minute_rate(); }
double Timer::get_five_minute_rate() { return meter_->get_five_minute_rate(); }
double Timer::get_mean_rate() { return meter_->get_mean_rate(); }
double Timer::get_one_minute_rate() { return meter_->get_one_minute_rate(); }
std::shared_ptr<Snapshot> Timer::get_snapshot() { return histogram_->get_snapshot(); }
}
