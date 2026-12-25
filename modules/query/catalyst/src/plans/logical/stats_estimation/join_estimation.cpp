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
#include "lemo/catalyst/plans/logical/stats_estimation/join_estimation.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/value_interval.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include <algorithm>
#include <cmath>
#include <limits>
#include <unordered_map>

namespace lemo::catalyst {
namespace {
using Entries = AttributeMap<ColumnStat>::Entries;
using Key = PlanningBorrow<const AttributeReference>;
using KeyPairs = std::vector<std::pair<Key, Key>>;
int64_t average_length(int64_t left, int64_t right) {
    // Scala Long addition wraps before /2; never invoke signed C++ overflow.
    const uint64_t sum = static_cast<uint64_t>(left) + static_cast<uint64_t>(right);
    const int64_t wrapped = sum <= static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ?
        static_cast<int64_t>(sum) : -1 - static_cast<int64_t>(std::numeric_limits<uint64_t>::max() - sum);
    return wrapped / 2;
}
ColumnStat intersected_stat(const ColumnStat &left, const ColumnStat &right, BigInt ndv,
        const ValueInterval::Bounds &bounds) {
    ColumnStat result;
    result.distinct_count = std::move(ndv); result.min = bounds.first; result.max = bounds.second; result.null_count = 0;
    if (left.max_len && right.max_len) result.max_len = std::min(*left.max_len, *right.max_len);
    if (left.avg_len && right.avg_len) result.avg_len = average_length(*left.avg_len, *right.avg_len);
    return result;
}
class Estimator {
public:
    Estimator(const Join &join, const StatisticsOptions &options)
        : join_(join), options_(options), left_(join.left()->stats(options)), right_(join.right()->stats(options)) {}
    bool has_key_evidence() const {
        const auto keys = ExtractEquiJoinKeys::unapply(join_, options_.distinct_keys.default_literal);
        return keys && (!keys_with_stats(*keys).empty() || unique(keys->left, keys->left_keys) ||
            unique(keys->right, keys->right_keys));
    }
    std::optional<Statistics> estimate() {
        const auto &type = join_.join_type();
        if (CurrentAccess::get().cast<const Inner>(type) || CurrentAccess::get().cast<const Cross>(type) ||
            CurrentAccess::get().cast<const LeftOuter>(type) || CurrentAccess::get().cast<const RightOuter>(type) || CurrentAccess::get().cast<const FullOuter>(type))
            return inner_outer();
        if (CurrentAccess::get().cast<const LeftSemi>(type) || CurrentAccess::get().cast<const LeftAnti>(type)) {
            if (!EstimationUtils::row_counts_exist({join_.left()}, options_)) return {};
            const auto stats = join_.left()->stats(options_);
            return Statistics(EstimationUtils::get_output_size(join_.output(), *stats.row_count, stats.attribute_stats),
                stats.row_count, stats.attribute_stats);
        }
        return {};
    }
private:
    bool unique(const LogicalPlan::Ptr &side, const Expression::Children &keys) const {
        // Source exists is lazy: don't canonicalize keys for an empty proof set.
        for (const auto &proof : side->distinct_keys(options_.distinct_keys)) {
            const ExpressionSet set(keys);
            if (proof.difference(set.iterator()).empty()) return true;
        }
        return false;
    }
    KeyPairs keys_with_stats(const ExtractEquiJoinKeys::Result &keys) const {
        KeyPairs result;
        for (size_t index = 0; index < std::min(keys.left_keys.size(), keys.right_keys.size()); ++index) {
            const auto left = CurrentAccess::get().cast<const AttributeReference>(keys.left_keys[index]);
            const auto right = CurrentAccess::get().cast<const AttributeReference>(keys.right_keys[index]);
            if (!left || !right) continue;
            const auto ls = left_.attribute_stats.get(*left);
            if (!ls || !ls->has_count_stats()) continue;
            const auto rs = right_.attribute_stats.get(*right);
            if (rs && rs->has_count_stats()) result.emplace_back(left, right);
        }
        return result;
    }
    std::pair<BigInt, ColumnStat> by_ndv(const Key &left, const Key &right, const ValueInterval::Bounds &bounds) const {
        const auto ls = left_.attribute_stats.get(*left).value(), rs = right_.attribute_stats.get(*right).value();
        const BigInt numerator = *left_.row_count * *right_.row_count;
        const BigInt denominator = std::max(*ls.distinct_count, *rs.distinct_count);
        const auto card = EstimationUtils::ceil_count_ratio(numerator, denominator);
        return {card, intersected_stat(ls, rs, std::min(*ls.distinct_count, *rs.distinct_count), bounds)};
    }
    std::pair<BigInt, ColumnStat> by_histogram(const Key &left, const Key &right, const ValueInterval::Bounds &bounds) const {
        const auto ls = left_.attribute_stats.get(*left).value(), rs = right_.attribute_stats.get(*right).value();
        // Source internal numeric values stringify as numbers. Native temporal
        // values instead need their type-defined epoch units (not ISO text).
        const auto ranges = EstimationUtils::get_overlapped_ranges(*ls.histogram, *rs.histogram,
            EstimationUtils::to_double(bounds.first.value(), left->data_type()),
            EstimationUtils::to_double(bounds.second.value(), left->data_type()));
        EstimationUtils::DecimalSum card;
        double ndv = 0;
        for (size_t index = 0; index < ranges.size(); ++index) {
            const auto &range = ranges[index];
            if (index == 0 || range.hi != ranges[index - 1].hi) ndv += std::min(range.left_ndv, range.right_ndv);
            card.add(range.left_num_rows * range.right_num_rows / std::max(range.left_ndv, range.right_ndv));
        }
        auto stat = intersected_stat(ls, rs, EstimationUtils::ceil_count_product(BigInt(1), ndv), bounds);
        return {card.ceil(), std::move(stat)};
    }
    std::pair<BigInt, AttributeMap<ColumnStat>> cardinality(const KeyPairs &keys, bool left_unique, bool right_unique) const {
        BigInt card;
        if (left_unique && right_unique) card = std::min(*left_.row_count, *right_.row_count);
        else if (left_unique) card = *right_.row_count;
        else if (right_unique) card = *left_.row_count;
        else card = *left_.row_count * *right_.row_count;
        // Source mutable.HashMap is structural Attribute-keyed. Convert to
        // ExprId-keyed AttributeMap only after all pair updates.
        std::unordered_map<Expression::Ptr, ColumnStat, ExpressionHash, StructuralExpressionEquals> updated;
        for (size_t index = 0; index < keys.size() && card != 0; ++index) {
            const auto &left = keys[index].first; const auto &right = keys[index].second;
            const auto ls = left_.attribute_stats.get(*left).value(), rs = right_.attribute_stats.get(*right).value();
            const auto li = ValueInterval::for_estimation(ls, left->data_type());
            const auto ri = ValueInterval::for_estimation(rs, right->data_type());
            if (!ValueInterval::is_intersected(*li, *ri)) { card = 0; continue; }
            const auto bounds = ValueInterval::intersect(*li, *ri, left->data_type());
            auto estimate = ls.histogram && rs.histogram && bounds.first && bounds.second ?
                by_histogram(left, right, bounds) : by_ndv(left, right, bounds);
            auto left_stat = estimate.second, right_stat = estimate.second;
            left_stat.histogram = ls.histogram; right_stat.histogram = rs.histogram;
            updated.insert_or_assign(left, std::move(left_stat));
            updated.insert_or_assign(right, std::move(right_stat));
            if (estimate.first < card) card = estimate.first;
        }
        Entries entries;
        for (const auto &entry : updated) entries.emplace_back(CurrentAccess::get().cast<const Attribute>(entry.first), entry.second);
        return {card, AttributeMap<ColumnStat>(std::move(entries))};
    }
    Entries update_output(const BigInt &rows, const std::vector<AttributePtr> &output,
            const AttributeMap<ColumnStat> &old, const AttributeMap<ColumnStat> &keys) const {
        Entries result;
        for (const auto &attribute : output) {
            if (const auto key = keys.get(*attribute)) result.emplace_back(attribute, *key);
            else {
                const BigInt old_rows = join_.left()->output_set().contains(*attribute) ? *left_.row_count : *right_.row_count;
                result.emplace_back(attribute, old.get(*attribute).value().update_count_stats(old_rows, rows));
            }
        }
        return result;
    }
    std::optional<Statistics> inner_outer() {
        if (!EstimationUtils::row_counts_exist({join_.left(), join_.right()}, options_)) return {};
        const auto keys = ExtractEquiJoinKeys::unapply(join_, options_.distinct_keys.default_literal);
        if (!keys) {
            const auto columns = left_.attribute_stats.concat(right_.attribute_stats);
            const BigInt rows = *left_.row_count * *right_.row_count;
            return Statistics(EstimationUtils::get_output_size(join_.output(), rows, columns), rows, columns);
        }
        const auto pairs = keys_with_stats(*keys);
        const bool left_unique = unique(keys->left, keys->left_keys);
        const bool right_unique = unique(keys->right, keys->right_keys);
        const auto computed = cardinality(pairs, left_unique, right_unique);
        const BigInt inner_rows = computed.first;
        const auto &key_stats = computed.second;
        const auto &type = join_.join_type();
        BigInt rows = inner_rows;
        if (CurrentAccess::get().cast<const LeftOuter>(type)) rows = std::max(*left_.row_count, inner_rows);
        else if (CurrentAccess::get().cast<const RightOuter>(type)) rows = std::max(*right_.row_count, inner_rows);
        else if (CurrentAccess::get().cast<const FullOuter>(type)) rows = std::max(*left_.row_count, inner_rows) + std::max(*right_.row_count, inner_rows) - inner_rows;
        const auto input_stats = left_.attribute_stats.concat(right_.attribute_stats);
        const auto output = join_.output();
        std::vector<AttributePtr> with_stats, from_left, from_right;
        for (const auto &attribute : output) {
            const auto stats = input_stats.get(*attribute);
            if (stats && stats->has_count_stats()) with_stats.push_back(attribute);
        }
        for (const auto &attribute : with_stats)
            (join_.left()->output_set().contains(*attribute) ? from_left : from_right).push_back(attribute);
        Entries result;
        const auto append = [&](Entries entries) { result.insert(result.end(), entries.begin(), entries.end()); };
        const auto originals = [&](const std::vector<AttributePtr> &attributes) {
            Entries entries; for (const auto &attribute : attributes) entries.emplace_back(attribute, input_stats.get(*attribute).value()); return entries;
        };
        const auto nulls = [&](const std::vector<AttributePtr> &attributes, const BigInt &count) {
            Entries entries; for (const auto &attribute : attributes) entries.emplace_back(attribute, EstimationUtils::null_column_stat(attribute->data_type(), count)); return entries;
        };
        if (rows == 0) {}
        else if (inner_rows == 0) {
            if (CurrentAccess::get().cast<const LeftOuter>(type)) { append(originals(from_left)); append(nulls(from_right, *left_.row_count)); }
            else if (CurrentAccess::get().cast<const RightOuter>(type)) { append(originals(from_right)); append(nulls(from_left, *right_.row_count)); }
            else if (CurrentAccess::get().cast<const FullOuter>(type)) {
                for (const auto &attribute : from_left) { auto stat = input_stats.get(*attribute).value(); *stat.null_count += *right_.row_count; result.emplace_back(attribute, std::move(stat)); }
                for (const auto &attribute : from_right) { auto stat = input_stats.get(*attribute).value(); *stat.null_count += *left_.row_count; result.emplace_back(attribute, std::move(stat)); }
            }
        } else if (inner_rows == *left_.row_count * *right_.row_count) result = input_stats.iterator();
        else if (CurrentAccess::get().cast<const LeftOuter>(type)) { append(originals(from_left)); append(update_output(rows, from_right, input_stats, key_stats)); }
        else if (CurrentAccess::get().cast<const RightOuter>(type)) { append(update_output(rows, from_left, input_stats, key_stats)); append(originals(from_right)); }
        else if (CurrentAccess::get().cast<const FullOuter>(type)) result = input_stats.iterator();
        else result = update_output(rows, with_stats, input_stats, key_stats);
        AttributeMap<ColumnStat> columns(std::move(result));
        return Statistics(EstimationUtils::get_output_size(output, rows, columns), rows, columns);
    }
    const Join &join_;
    const StatisticsOptions &options_;
    const Statistics left_, right_;
};
}
std::optional<Statistics> JoinEstimation::estimate(const Join &join, const StatisticsOptions &options) {
    return Estimator(join, options).estimate();
}
bool JoinEstimation::has_key_evidence(const Join &join, const StatisticsOptions &options) {
    return Estimator(join, options).has_key_evidence();
}
} // namespace lemo::catalyst
