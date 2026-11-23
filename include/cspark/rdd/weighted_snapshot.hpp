/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/snapshot.hpp"
namespace cspark::metrics {
class WeightedSnapshot : public Snapshot {
public:
    struct WeightedSample {
        const int64_t value;
        const double weight;
    };
    explicit WeightedSnapshot(std::vector<WeightedSample> samples);
    double get_value(double quantile) const override;
    std::vector<int64_t> get_values() const override { return values_; }
    int32_t size() const override { return static_cast<int32_t>(values_.size()); }
    int64_t get_max() const override;
    int64_t get_min() const override;
    double get_mean() const override;
    double get_std_dev() const override;
    void dump(std::ostream &output) const override;
private:
    std::vector<int64_t> values_;
    std::vector<double> norm_weights_, quantiles_;
};
}
