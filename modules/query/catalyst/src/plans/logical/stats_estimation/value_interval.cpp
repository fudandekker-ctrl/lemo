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
#include "lemo/catalyst/plans/logical/stats_estimation/value_interval.hpp"
#include <cmath>
namespace lemo::catalyst {
namespace {
// The managed BIGINT cache reports counts without collecting either endpoint.
// A positive NDV permits matches but cannot prove an overlap or supply bounds.
class CountOnlyInterval final : public ValueInterval {
public:
    bool contains(const Literal &literal) const override { return !literal.value().IsNull(); }
};

// Scala Double.compareTo differs from raw <= for NaN and signed zero.
int compare_double(double left, double right) {
    if (left < right) return -1;
    if (left > right) return 1;
    if (std::isnan(left)) return std::isnan(right) ? 0 : 1;
    if (std::isnan(right)) return -1;
    if (left == 0 && right == 0 && std::signbit(left) != std::signbit(right)) return std::signbit(left) ? -1 : 1;
    return 0;
}
}
bool NumericValueInterval::contains(const Literal &literal) const {
    const double value = EstimationUtils::to_double(literal.value(), literal.data_type());
    return min_ <= value && max_ >= value;
}
ValueInterval::Ptr ValueInterval::create(const std::optional<duckdb::Value> &min,
        const std::optional<duckdb::Value> &max, const duckdb::LogicalType &type) {
    if (type.id() == duckdb::LogicalTypeId::VARCHAR || type.id() == duckdb::LogicalTypeId::BLOB)
        return std::make_shared<DefaultValueInterval>();
    if (!min || !max) return std::make_shared<NullValueInterval>();
    const double low = EstimationUtils::to_double(*min, type);
    const double high = EstimationUtils::to_double(*max, type);
    return std::make_shared<NumericValueInterval>(low, high);
}
ValueInterval::Ptr ValueInterval::for_estimation(const ColumnStat &column, const duckdb::LogicalType &type) {
    if (type.id() == duckdb::LogicalTypeId::BIGINT && !column.min && !column.max &&
        column.has_count_stats() && *column.distinct_count > 0)
        return std::make_shared<CountOnlyInterval>();
    return create(column.min, column.max, type);
}
bool ValueInterval::is_intersected(const ValueInterval &left, const ValueInterval &right) {
    if (dynamic_cast<const DefaultValueInterval *>(&left) || dynamic_cast<const DefaultValueInterval *>(&right)) return true;
    if (dynamic_cast<const NullValueInterval *>(&left) || dynamic_cast<const NullValueInterval *>(&right)) return false;
    if (dynamic_cast<const CountOnlyInterval *>(&left) || dynamic_cast<const CountOnlyInterval *>(&right)) return true;
    const auto *a = dynamic_cast<const NumericValueInterval *>(&left);
    const auto *b = dynamic_cast<const NumericValueInterval *>(&right);
    if (a && b) return compare_double(a->min(), b->max()) <= 0 && compare_double(a->max(), b->min()) >= 0;
    throw std::invalid_argument("ValueInterval pair is unsupported for isIntersected");
}
ValueInterval::Bounds ValueInterval::intersect(const ValueInterval &left, const ValueInterval &right,
        const duckdb::LogicalType &type) {
    if (dynamic_cast<const DefaultValueInterval *>(&left) || dynamic_cast<const DefaultValueInterval *>(&right)) return {};
    if (dynamic_cast<const CountOnlyInterval *>(&left) || dynamic_cast<const CountOnlyInterval *>(&right)) return {};
    const auto *a = dynamic_cast<const NumericValueInterval *>(&left);
    const auto *b = dynamic_cast<const NumericValueInterval *>(&right);
    if (a && b) {
        const double low = a->min() <= b->min() ? b->min() : a->min();
        const double high = a->max() <= b->max() ? a->max() : b->max();
        const auto min = EstimationUtils::from_double(low, type);
        const auto max = EstimationUtils::from_double(high, type);
        return {min, max};
    }
    throw std::invalid_argument("ValueInterval pair is unsupported for intersect");
}
} // namespace lemo::catalyst
