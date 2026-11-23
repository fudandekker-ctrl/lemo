/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/clock.hpp"
#include "cspark/rdd/ewma.hpp"
#include "cspark/rdd/moving_averages.hpp"
namespace cspark::metrics {
class ExponentialMovingAverages : public MovingAverages {
public:
    explicit ExponentialMovingAverages(std::shared_ptr<Clock> clock = Clock::default_clock());
    void update(int64_t n) override;
    void tick_if_necessary() override;
    double get_m1_rate() const override;
    double get_m5_rate() const override;
    double get_m15_rate() const override;
private:
    static int max_ticks();
    static constexpr int64_t tick_interval_ = 5000000000LL;
    EWMA m1_rate_ = EWMA::one_minute_ewma();
    EWMA m5_rate_ = EWMA::five_minute_ewma();
    EWMA m15_rate_ = EWMA::fifteen_minute_ewma();
    const std::shared_ptr<Clock> clock_;
    std::atomic<int64_t> last_tick_;
};
}
