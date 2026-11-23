/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/catalyst/plans/logical/statistics.hpp"
#include <algorithm>
#include <cmath>
#include <cstddef>
#include <limits>
#include <stdexcept>
namespace cspark::catalyst {
namespace {
void histogram_assert(bool condition, const char *message) {
    // Scala asserts fail at runtime; do not compile them away or abort the
    // server process through the C++ assert macro.
    if (!condition) throw std::logic_error(std::string("assertion failed: ") + message);
}
std::ptrdiff_t find_first_bin(double value, const std::vector<HistogramBin> &bins) {
    std::ptrdiff_t index = 0;
    while (index < static_cast<std::ptrdiff_t>(bins.size()) && value > bins[static_cast<size_t>(index)].hi) ++index;
    return index;
}
std::ptrdiff_t find_last_bin(double value, const std::vector<HistogramBin> &bins) {
    auto index = static_cast<std::ptrdiff_t>(bins.size()) - 1;
    while (index >= 0 && value < bins[static_cast<size_t>(index)].lo) --index;
    return index;
}
double bin_holding_range_possibility(double upper, double lower, const HistogramBin &bin) {
    histogram_assert(bin.lo <= lower && lower <= upper && upper <= bin.hi, "Range does not fit inside histogram bin");
    if (bin.hi == bin.lo) return 1.0;
    if (upper == lower) return 1.0 / static_cast<double>(bin.ndv);
    return std::min((upper - lower) / (bin.hi - bin.lo), 1.0);
}
int64_t scala_double_to_long(double value) {
    // This is an internal planning count, not a SQL/native value cast.
    // JVM narrowing converts NaN to zero and saturates out-of-range values.
    if (std::isnan(value)) return 0;
    if (value >= static_cast<double>(std::numeric_limits<int64_t>::max())) return std::numeric_limits<int64_t>::max();
    if (value <= static_cast<double>(std::numeric_limits<int64_t>::min())) return std::numeric_limits<int64_t>::min();
    return static_cast<int64_t>(value);
}
}
double EstimationUtils::num_bins_holding_range(double upper, bool upper_inclusive, double lower, bool lower_inclusive,
        const std::vector<HistogramBin> &bins) {
    histogram_assert(bins.at(0).lo <= lower && lower <= upper && upper <= bins.at(bins.size() - 1).hi,
        "Given range does not fit in the given histogram.");
    histogram_assert(upper != lower || upper_inclusive || lower_inclusive, "Both-exclusive point is an invalid range.");
    const auto upper_index = upper_inclusive ? find_last_bin(upper, bins) : find_first_bin(upper, bins);
    const auto lower_index = lower_inclusive ? find_first_bin(lower, bins) : find_last_bin(lower, bins);
    histogram_assert(lower_index <= upper_index, "Invalid histogram data.");
    if (lower_index == upper_index) return bin_holding_range_possibility(upper, lower, bins.at(static_cast<size_t>(lower_index)));
    const auto &lower_bin = bins.at(static_cast<size_t>(lower_index));
    const double lower_part = bin_holding_range_possibility(lower_bin.hi, lower, lower_bin);
    const auto &higher_bin = bins.at(static_cast<size_t>(upper_index));
    const double higher_part = bin_holding_range_possibility(upper, higher_bin.lo, higher_bin);
    return lower_part + higher_part + static_cast<double>(upper_index) - static_cast<double>(lower_index) - 1;
}
std::pair<HistogramBin, double> EstimationUtils::trim_bin(const HistogramBin &bin, double height, double lower, double upper) {
    double lo, hi;
    if (bin.lo <= lower && bin.hi >= upper) { lo = lower; hi = upper; }
    else if (bin.lo <= lower && bin.hi >= lower) { lo = lower; hi = bin.hi; }
    else if (bin.lo <= upper && bin.hi >= upper) { lo = bin.lo; hi = upper; }
    else {
        histogram_assert(bin.lo >= lower && bin.hi <= upper, "Histogram bin is outside trim range");
        lo = bin.lo; hi = bin.hi;
    }
    if (hi == lo) return {{lo, hi, 1}, height / static_cast<double>(bin.ndv)};
    histogram_assert(bin.hi != bin.lo, "Non-point trim requires nondegenerate histogram bin");
    const double ratio = (hi - lo) / (bin.hi - bin.lo);
    const auto ndv = scala_double_to_long(std::ceil(static_cast<double>(bin.ndv) * ratio));
    return {{lo, hi, ndv}, height * ratio};
}
std::vector<EstimationUtils::OverlappedRange> EstimationUtils::get_overlapped_ranges(
        const Histogram &left_histogram, const Histogram &right_histogram, double lower, double upper) {
    std::vector<const HistogramBin *> left_bins, right_bins;
    for (const auto &bin : left_histogram.bins) if (bin.lo <= upper && bin.hi >= lower) left_bins.push_back(&bin);
    for (const auto &bin : right_histogram.bins) if (bin.lo <= upper && bin.hi >= lower) right_bins.push_back(&bin);
    std::vector<OverlappedRange> result;
    for (const auto *left_bin : left_bins) {
        for (const auto *right_bin : right_bins) {
            const auto trimmed_left = trim_bin(*left_bin, left_histogram.height, lower, upper);
            const auto trimmed_right = trim_bin(*right_bin, right_histogram.height, lower, upper);
            const auto &left = trimmed_left.first, &right = trimmed_right.first;
            const double left_height = trimmed_left.second, right_height = trimmed_right.second;
            if (!(left.lo <= right.hi && left.hi >= right.lo)) continue;
            OverlappedRange range;
            if (right.lo >= left.lo && right.hi >= left.hi) {
                if (left.hi == right.lo) {
                    range = {right.lo, right.lo, 1, 1, left_height / static_cast<double>(left.ndv), right_height / static_cast<double>(right.ndv)};
                } else {
                    const double left_ratio = (left.hi - right.lo) / (left.hi - left.lo);
                    const double right_ratio = (left.hi - right.lo) / (right.hi - right.lo);
                    range = {right.lo, left.hi, static_cast<double>(left.ndv) * left_ratio, static_cast<double>(right.ndv) * right_ratio,
                        left_height * left_ratio, right_height * right_ratio};
                }
            } else if (right.lo <= left.lo && right.hi <= left.hi) {
                if (right.hi == left.lo) {
                    range = {right.hi, right.hi, 1, 1, left_height / static_cast<double>(left.ndv), right_height / static_cast<double>(right.ndv)};
                } else {
                    const double left_ratio = (right.hi - left.lo) / (left.hi - left.lo);
                    const double right_ratio = (right.hi - left.lo) / (right.hi - right.lo);
                    range = {left.lo, right.hi, static_cast<double>(left.ndv) * left_ratio, static_cast<double>(right.ndv) * right_ratio,
                        left_height * left_ratio, right_height * right_ratio};
                }
            } else if (right.lo >= left.lo && right.hi <= left.hi) {
                const double left_ratio = (right.hi - right.lo) / (left.hi - left.lo);
                range = {right.lo, right.hi, static_cast<double>(left.ndv) * left_ratio, static_cast<double>(right.ndv), left_height * left_ratio, right_height};
            } else {
                histogram_assert(right.lo <= left.lo && right.hi >= left.hi, "Invalid histogram containment");
                const double right_ratio = (left.hi - left.lo) / (right.hi - right.lo);
                range = {left.lo, left.hi, static_cast<double>(left.ndv), static_cast<double>(right.ndv) * right_ratio, left_height, right_height * right_ratio};
            }
            result.push_back(range);
        }
    }
    return result;
}
} // namespace cspark::catalyst
