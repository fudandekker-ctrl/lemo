/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#include "cspark/rdd/weighted_snapshot.hpp"
#include "metric_primitives.hpp"
#include <algorithm>
#include <cmath>
#include <stdexcept>
#include <string>
namespace cspark::metrics {
WeightedSnapshot::WeightedSnapshot(std::vector<WeightedSample> samples) {
    if (samples.size() > static_cast<size_t>(INT32_MAX)) throw std::length_error("WeightedSnapshot exceeds native int size");
    std::vector<const WeightedSample *> sorted;
    for (const auto &sample : samples) sorted.push_back(&sample);
    std::stable_sort(sorted.begin(), sorted.end(), [](auto left, auto right) { return left->value < right->value; });
    double sum_weight = 0;
    for (const auto *sample : sorted) sum_weight += sample->weight;
    values_.reserve(sorted.size());norm_weights_.reserve(sorted.size());quantiles_.resize(sorted.size(), 0);
    for (const auto *sample : sorted) {
        values_.push_back(sample->value);
        norm_weights_.push_back(sum_weight != 0 ? sample->weight / sum_weight : 0);
    }
    for (size_t i = 1; i < sorted.size(); ++i) quantiles_[i] = quantiles_[i - 1] + norm_weights_[i - 1];
}
double WeightedSnapshot::get_value(double quantile) const {
    if (quantile < 0 || quantile > 1 || std::isnan(quantile))
        throw std::invalid_argument(std::to_string(quantile) + " is not in [0..1]");
    if (values_.empty()) return 0;
    // Preserve the midpoint match of the source's double binary search, including
    // repeated cumulative quantiles and the -0/+0 ordering. This is not interpolation.
    int64_t first = 0, last = static_cast<int64_t>(quantiles_.size()) - 1, position = -1;
    while (first <= last) {
        const auto candidate = first + (last - first) / 2;
        const auto order = detail::compare_double(quantiles_[candidate], quantile);
        if (!order) { position = candidate;break; }
        if (order < 0) first = candidate + 1;
        else last = candidate - 1;
    }
    if (position < 0) position = first - 1;
    if (position < 1) return static_cast<double>(values_.front());
    if (position >= static_cast<int64_t>(values_.size())) return static_cast<double>(values_.back());
    return static_cast<double>(values_[position]);
}
int64_t WeightedSnapshot::get_max() const { return values_.empty() ? 0 : values_.back(); }
int64_t WeightedSnapshot::get_min() const { return values_.empty() ? 0 : values_.front(); }
double WeightedSnapshot::get_mean() const {
    double result = 0;
    for (size_t i = 0; i < values_.size(); ++i) result += static_cast<double>(values_[i]) * norm_weights_[i];
    return result;
}
double WeightedSnapshot::get_std_dev() const {
    if (values_.size() <= 1) return 0;
    const auto mean = get_mean();
    double variance = 0;
    for (size_t i = 0; i < values_.size(); ++i) {
        const auto delta = static_cast<double>(values_[i]) - mean;
        variance += norm_weights_[i] * delta * delta;
    }
    return std::sqrt(variance);
}
void WeightedSnapshot::dump(std::ostream &output) const {
    for (auto value : values_) { const auto line = std::to_string(value) + "\n";output.write(line.data(), line.size()); }
    output.flush();
}
}
