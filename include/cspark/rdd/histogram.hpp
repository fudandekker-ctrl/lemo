/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/counter.hpp"
#include "cspark/rdd/sampling.hpp"
#include "cspark/rdd/reservoir.hpp"
namespace cspark::metrics {
class Histogram : public Metric, public Sampling, public Counting {
public:
    explicit Histogram(std::shared_ptr<Reservoir> reservoir);
    virtual void update(int64_t value);
    int64_t get_count() const override { return count_.get_count(); }
    std::shared_ptr<Snapshot> get_snapshot() override;
private:
    const std::shared_ptr<Reservoir> reservoir_;
    Counter count_;
};
}
