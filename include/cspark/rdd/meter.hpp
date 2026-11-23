/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/metric.hpp"
#include "cspark/rdd/exponential_moving_averages.hpp"
namespace cspark::metrics {
class Meter : public Metered {
public:
    Meter();
    explicit Meter(std::shared_ptr<Clock> clock);
    explicit Meter(std::shared_ptr<MovingAverages> moving_averages);
    Meter(std::shared_ptr<MovingAverages> moving_averages, std::shared_ptr<Clock> clock);
    virtual void mark(int64_t n = 1);
    int64_t get_count() const override;
    double get_fifteen_minute_rate() override;
    double get_five_minute_rate() override;
    double get_mean_rate() override;
    double get_one_minute_rate() override;
private:
    const std::shared_ptr<MovingAverages> moving_averages_;
    std::atomic<uint64_t> count_{0};
    const std::shared_ptr<Clock> clock_;
    const int64_t start_time_;
};
}
