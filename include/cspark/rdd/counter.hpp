/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/metric.hpp"
#include <atomic>
namespace cspark::metrics {
class Counter : public Metric, public Counting {
public:
    void inc(int64_t n = 1) { count_.fetch_add(static_cast<uint64_t>(n)); }
    void dec(int64_t n = 1) { count_.fetch_add(uint64_t(0) - static_cast<uint64_t>(n)); }
    int64_t get_count() const override;
private:
    std::atomic<uint64_t> count_{0};
};
}
