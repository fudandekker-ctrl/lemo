/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/configuration/time_unit.hpp"
#include <atomic>
namespace cspark::metrics {
class EWMA {
public:
    EWMA(double alpha, int64_t interval, util::TimeUnit interval_unit);
    static EWMA one_minute_ewma();
    static EWMA five_minute_ewma();
    static EWMA fifteen_minute_ewma();
    void update(int64_t n) { uncounted_.fetch_add(static_cast<uint64_t>(n)); }
    void reset();
    void tick();
    double get_rate(util::TimeUnit rate_unit) const;
private:
    std::atomic<bool> initialized_{false};
    std::atomic<double> rate_{0.0};
    std::atomic<uint64_t> uncounted_{0};
    const double alpha_, interval_;
};
}
