/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include <cstdint>
#include <ostream>
#include <vector>
namespace cspark::metrics {
class Snapshot {
public:
    virtual ~Snapshot() = default;
    virtual double get_value(double quantile) const = 0;
    virtual std::vector<int64_t> get_values() const = 0;
    virtual int32_t size() const = 0;
    double get_median() const { return get_value(0.5); }
    double get_75th_percentile() const { return get_value(0.75); }
    double get_95th_percentile() const { return get_value(0.95); }
    double get_98th_percentile() const { return get_value(0.98); }
    double get_99th_percentile() const { return get_value(0.99); }
    double get_999th_percentile() const { return get_value(0.999); }
    virtual int64_t get_max() const = 0;
    virtual int64_t get_min() const = 0;
    virtual double get_mean() const = 0;
    virtual double get_std_dev() const = 0;
    virtual void dump(std::ostream &output) const = 0;
};
}
