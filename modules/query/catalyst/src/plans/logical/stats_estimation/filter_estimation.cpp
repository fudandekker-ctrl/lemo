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
#include "lemo/catalyst/plans/logical/stats_estimation/filter_estimation.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/column_stats_map.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/value_interval.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/in_set.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <algorithm>
#include <cmath>

namespace lemo::catalyst {
namespace {
using Probability = std::optional<double>;
using Expr = Expression::Ptr;
enum class Comparison { Equal, NullSafe, Less, LessEqual, Greater, GreaterEqual };
std::optional<Comparison> comparison_kind(const Expression &expression) {
    if (dynamic_cast<const EqualTo *>(&expression)) return Comparison::Equal;
    if (dynamic_cast<const EqualNullSafe *>(&expression)) return Comparison::NullSafe;
    if (dynamic_cast<const LessThan *>(&expression)) return Comparison::Less;
    if (dynamic_cast<const LessThanOrEqual *>(&expression)) return Comparison::LessEqual;
    if (dynamic_cast<const GreaterThan *>(&expression)) return Comparison::Greater;
    if (dynamic_cast<const GreaterThanOrEqual *>(&expression)) return Comparison::GreaterEqual;
    return {};
}
bool numeric_type(const duckdb::LogicalType &type) {
    if (type.IsNumeric()) return true;
    switch (type.id()) {
    case duckdb::LogicalTypeId::BOOLEAN: case duckdb::LogicalTypeId::DATE:
    case duckdb::LogicalTypeId::TIMESTAMP: case duckdb::LogicalTypeId::TIMESTAMP_SEC:
    case duckdb::LogicalTypeId::TIMESTAMP_MS: case duckdb::LogicalTypeId::TIMESTAMP_NS:
    case duckdb::LogicalTypeId::TIMESTAMP_TZ: case duckdb::LogicalTypeId::TIMESTAMP_TZ_NS: return true;
    default: return false;
    }
}
bool string_type(const duckdb::LogicalType &type) {
    return type.id() == duckdb::LogicalTypeId::VARCHAR || type.id() == duckdb::LogicalTypeId::BLOB;
}
bool equality(Comparison op) { return op == Comparison::Equal || op == Comparison::NullSafe; }
Comparison reverse(Comparison op) {
    switch (op) {
    case Comparison::Less: return Comparison::Greater;
    case Comparison::LessEqual: return Comparison::GreaterEqual;
    case Comparison::Greater: return Comparison::Less;
    case Comparison::GreaterEqual: return Comparison::LessEqual;
    default: return op;
    }
}
double bound_probability(double probability) {
    // java.lang.Math propagates NaN; std::min/max alone would drop it.
    return std::isnan(probability) ? probability : std::max(0.0, std::min(1.0, probability));
}
class Estimator {
public:
    Estimator(const Filter &filter, const StatisticsOptions &options)
        : filter_(filter), child_(filter.child()->stats(options)), columns_(child_.attribute_stats) {}
    std::optional<Statistics> estimate() {
        if (!child_.row_count) return {};
        const double probability = selectivity(filter_.condition(), true).value_or(1.0);
        const auto rows = EstimationUtils::ceil_count_product(*child_.row_count, probability);
        const auto columns = rows == 0 ? AttributeMap<ColumnStat>{} : columns_.output_column_stats(*child_.row_count, rows);
        auto result = child_;
        result.size_in_bytes = EstimationUtils::get_output_size(filter_.output(), rows, columns);
        result.row_count = rows;
        result.attribute_stats = columns;
        return result;
    }
private:
    Probability selectivity(const Expr &condition, bool update) {
        if (const auto node = CurrentAccess::get().cast<const And>(condition)) {
            const auto left = selectivity(node->left(), update).value_or(1.0);
            const auto right = selectivity(node->right(), update).value_or(1.0);
            return left * right;
        }
        if (const auto node = CurrentAccess::get().cast<const Or>(condition)) {
            const auto left = selectivity(node->left(), false).value_or(1.0);
            const auto right = selectivity(node->right(), false).value_or(1.0);
            return left + right - left * right;
        }
        if (const auto node = CurrentAccess::get().cast<const Not>(condition)) {
            const auto &child = node->child();
            if (const auto conjunction = CurrentAccess::get().cast<const And>(child))
                return selectivity([&] { auto access = CurrentAccess::get(); return NodeFactory<Or>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, conjunction->left()); }(), [&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, conjunction->right()); }()); }(), false);
            if (const auto disjunction = CurrentAccess::get().cast<const Or>(child))
                return selectivity([&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, disjunction->left()); }(), [&] { auto access = CurrentAccess::get(); return NodeFactory<Not>::make(access, disjunction->right()); }()); }(), false);
            if (const auto negation = CurrentAccess::get().cast<const Not>(child)) return selectivity(negation->child(), false);
            if (const auto literal = CurrentAccess::get().cast<const Literal>(child); literal && literal->value().IsNull())
                return bound_probability(0.0);
            const auto probability = selectivity(child, false);
            return probability ? Probability(1.0 - *probability) : Probability{};
        }
        const auto probability = single(condition, update);
        return probability ? Probability(bound_probability(*probability)) : Probability{};
    }
    Probability single(const Expr &condition, bool update) {
        if (const auto literal = CurrentAccess::get().cast<const Literal>(condition)) {
            if (literal->value().IsNull()) return 0.0;
            if (literal->data_type().id() == duckdb::LogicalTypeId::BOOLEAN) return literal->value().GetValue<bool>() ? 1.0 : 0.0;
            return {};
        }
        if (const auto comparison = CurrentAccess::get().cast<const BinaryComparison>(condition)) {
            const auto kind = comparison_kind(*comparison);
            if (kind) {
                const auto left = CurrentAccess::get().cast<const Attribute>(comparison->left());
                const auto right = CurrentAccess::get().cast<const Attribute>(comparison->right());
                const auto left_literal = CurrentAccess::get().cast<const Literal>(comparison->left());
                const auto right_literal = CurrentAccess::get().cast<const Literal>(comparison->right());
                if (left && right_literal) return equality(*kind) ? equal(left, *right_literal, update) : binary(*kind, left, *right_literal, update);
                if (right && left_literal) return equality(*kind) ? equal(right, *left_literal, update) : binary(reverse(*kind), right, *left_literal, update);
                if (left && right) return two_columns(*kind, left, right, update);
            }
        }
        if (const auto in = CurrentAccess::get().cast<const In>(condition)) {
            auto attribute = CurrentAccess::get().cast<const Attribute>(in->value());
            if (attribute && in->in_set_convertible()) {
                std::vector<duckdb::Value> values;
                for (const auto &item : in->list()) values.push_back(static_cast<const Literal &>(*item).value());
                return in_set(attribute, LiteralValueSet(std::move(values)), update);
            }
        }
        if (const auto in = CurrentAccess::get().cast<const InSet>(condition)) {
            auto attribute = CurrentAccess::get().cast<const Attribute>(in->child());
            if (attribute) return in_set(attribute, in->hset(), update);
        }
        if (CurrentAccess::get().cast<const LeafNode>(filter_.child())) {
            if (const auto node = CurrentAccess::get().cast<const IsNull>(condition)) {
                auto attribute = CurrentAccess::get().cast<const Attribute>(node->child());
                if (attribute) return null_check(attribute, true, update);
            }
            if (const auto node = CurrentAccess::get().cast<const IsNotNull>(condition)) {
                auto attribute = CurrentAccess::get().cast<const Attribute>(node->child());
                if (attribute) return null_check(attribute, false, update);
            }
        }
        return {};
    }
    Probability null_check(const AttributePtr &attribute, bool is_null, bool update) {
        const auto column = columns_.get(*attribute);
        if (!column || !column->null_count) return {};
        const auto rows = child_.row_count.value();
        const double fraction = rows == 0 ? 0.0 : *column->null_count > rows ? 1.0 : EstimationUtils::decimal_ratio_to_double(*column->null_count, rows);
        if (update) {
            auto next = *column;
            if (is_null) {
                // String intervals always overlap. Turning two unknown NDVs
                // into zeros would give the join estimator a zero divisor.
                if (next.distinct_count || !string_type(attribute->data_type())) next.distinct_count = 0;
                next.min.reset();
                next.max.reset();
            } else next.null_count = 0;
            columns_.update(attribute, std::move(next));
        }
        return is_null ? fraction : 1.0 - fraction;
    }
    Probability equal(const AttributePtr &attribute, const Literal &literal, bool update) {
        if (!columns_.contains(*attribute)) return {};
        const auto column = columns_.at(*attribute);
        // Iceberg may report just a NULL count. Absent endpoints alone
        // cannot establish that the non-null domain is empty.
        if (column.null_count && !column.distinct_count && !column.min && !column.max) {
            if (!literal.value().IsNull() && *column.null_count == *child_.row_count) return 0.0;
            return {};
        }
        const auto interval = ValueInterval::for_estimation(column, attribute->data_type());
        if (!interval->contains(literal)) return 0.0;
        if (update) {
            auto next = column;
            next.distinct_count = 1; next.null_count = 0;
            if (!string_type(attribute->data_type())) next.min = next.max = literal.value();
            columns_.update(attribute, std::move(next));
        }
        if (!column.histogram || !column.has_min_max_stats())
            return column.distinct_count ? Probability(1.0 / column.distinct_count->convert_to<double>()) : Probability{};
        return histogram_equality(literal, column);
    }
    Probability in_set(const AttributePtr &attribute, const LiteralValueSet &values, bool update) {
        if (!columns_.has_distinct_count(*attribute)) return {};
        const auto column = columns_.at(*attribute);
        const auto ndv = *column.distinct_count;
        BigInt next_ndv = ndv;
        if (numeric_type(attribute->data_type())) {
            if (ndv == 0) return 0.0;
            const auto interval = ValueInterval::for_estimation(column, attribute->data_type());
            std::vector<const duckdb::Value *> valid;
            for (const auto &value : values) {
                if (value.IsNull()) continue;
                auto access = CurrentAccess::get();
                const auto literal = NodeFactory<Literal>::make(access, value);
                if (interval->contains(*literal)) valid.push_back(&value);
            }
            if (valid.empty()) return 0.0;
            auto minimum = valid.front(), maximum = valid.front();
            double maximum_key = EstimationUtils::to_double(*maximum, attribute->data_type());
            for (size_t index = 1; index < valid.size(); ++index) {
                const double datum = EstimationUtils::to_double(*valid[index], attribute->data_type());
                if (datum > maximum_key) { maximum = valid[index]; maximum_key = datum; }
            }
            double minimum_key = EstimationUtils::to_double(*minimum, attribute->data_type());
            for (size_t index = 1; index < valid.size(); ++index) {
                const double datum = EstimationUtils::to_double(*valid[index], attribute->data_type());
                if (datum < minimum_key) { minimum = valid[index]; minimum_key = datum; }
            }
            next_ndv = std::min(ndv, BigInt(valid.size()));
            if (update) {
                auto next = column; next.distinct_count = next_ndv; next.min = *minimum; next.max = *maximum; next.null_count = 0;
                columns_.update(attribute, std::move(next));
            }
        } else if (string_type(attribute->data_type())) {
            if (ndv.convert_to<double>() == 0) return 0.0;
            next_ndv = std::min(ndv, BigInt(values.size()));
            if (update) { auto next = column; next.distinct_count = next_ndv; next.null_count = 0; columns_.update(attribute, std::move(next)); }
        } else return {};
        const double probability = next_ndv.convert_to<double>() / ndv.convert_to<double>();
        return std::isnan(probability) ? probability : std::min(probability, 1.0);
    }
    // Unlike Spark's NDV-based interpolation, a DATE interval can be
    // weighted by its inclusive day count without inferring distinct keys.
    Probability date_range(Comparison op, const AttributePtr &attribute, const Literal &literal,
            ColumnStat column, bool update) {
        const auto finite_date = [](const duckdb::Value &value) {
            if (value.IsNull() || value.type().id() != duckdb::LogicalTypeId::DATE) return false;
            const auto day = duckdb::DateValue::Get(value).days;
            return day > -INT32_MAX && day < INT32_MAX;
        };
        if (!finite_date(*column.min) || !finite_date(*column.max) || !finite_date(literal.value())) return {};
        const int64_t lo = duckdb::DateValue::Get(*column.min).days;
        const int64_t hi = duckdb::DateValue::Get(*column.max).days;
        const int64_t day = duckdb::DateValue::Get(literal.value()).days;
        if (lo > hi) return {};
        auto first = lo, last = hi;
        switch (op) {
        case Comparison::Less: last = std::min(hi, day - 1); break;
        case Comparison::LessEqual: last = std::min(hi, day); break;
        case Comparison::Greater: first = std::max(lo, day + 1); break;
        case Comparison::GreaterEqual: first = std::max(lo, day); break;
        default: return {};
        }
        if (first > last) return 0.0;
        double probability = static_cast<double>(last - first + 1) / (hi - lo + 1);
        if (column.null_count && *column.null_count > 0) {
            const auto &rows = *child_.row_count;
            if (*column.null_count > rows) return {};
            probability *= EstimationUtils::decimal_ratio_to_double(rows - *column.null_count, rows);
        }
        if (update) {
            column.min = duckdb::Value::DATE(duckdb::date_t(static_cast<int32_t>(first)));
            column.max = duckdb::Value::DATE(duckdb::date_t(static_cast<int32_t>(last)));
            column.null_count = 0;
            columns_.update(attribute, std::move(column));
        }
        return probability;
    }
    Probability binary(Comparison op, const AttributePtr &attribute, const Literal &literal, bool update) {
        if (!columns_.contains(*attribute) || !numeric_type(attribute->data_type())) return {};
        if (!columns_.has_min_max_stats(*attribute)) return {};
        const auto column = columns_.at(*attribute);
        if (!column.distinct_count) {
            if (attribute->data_type().id() != duckdb::LogicalTypeId::DATE) return {};
            return date_range(op, attribute, literal, column, update);
        }
        const double minimum = EstimationUtils::to_double(*column.min, attribute->data_type());
        const double maximum = EstimationUtils::to_double(*column.max, attribute->data_type());
        const double ndv = column.distinct_count->convert_to<double>();
        const double datum = EstimationUtils::to_double(literal.value(), literal.data_type());
        bool none = false, complete = false;
        switch (op) {
        case Comparison::Less: none = datum <= minimum; complete = datum > maximum; break;
        case Comparison::LessEqual: none = datum < minimum; complete = datum >= maximum; break;
        case Comparison::Greater: none = datum >= maximum; complete = datum < minimum; break;
        case Comparison::GreaterEqual: none = datum > maximum; complete = datum <= minimum; break;
        default: throw std::logic_error("unsupported numeric filter comparison");
        }
        if (none) return 0.0;
        if (complete) return 1.0;
        double probability;
        if (column.histogram) probability = histogram_comparison(op, literal, column);
        else {
            if (!(maximum > minimum)) throw std::logic_error("assertion failed: FilterEstimation max > min");
            switch (op) {
            case Comparison::Less: probability = datum == maximum ? 1.0 - 1.0 / ndv : (datum - minimum) / (maximum - minimum); break;
            case Comparison::LessEqual: probability = datum == minimum ? 1.0 / ndv : (datum - minimum) / (maximum - minimum); break;
            case Comparison::Greater: probability = datum == minimum ? 1.0 - 1.0 / ndv : (maximum - datum) / (maximum - minimum); break;
            case Comparison::GreaterEqual: probability = datum == maximum ? 1.0 / ndv : (maximum - datum) / (maximum - minimum); break;
            default: throw std::logic_error("unsupported numeric filter comparison");
            }
        }
        if (update) {
            auto next = column;
            next.distinct_count = EstimationUtils::ceil_count_product(BigInt(1), ndv * probability);
            if (op == Comparison::Greater || op == Comparison::GreaterEqual) next.min = literal.value();
            else next.max = literal.value();
            next.null_count = 0;
            columns_.update(attribute, std::move(next));
        }
        return probability;
    }
    double histogram_equality(const Literal &literal, const ColumnStat &column) const {
        const auto type = literal.data_type();
        const double datum = EstimationUtils::to_double(literal.value(), type);
        const double minimum = EstimationUtils::to_double(column.min.value(), type), maximum = EstimationUtils::to_double(column.max.value(), type);
        const auto &bins = column.histogram.value().bins;
        const double all = EstimationUtils::num_bins_holding_range(maximum, true, minimum, true, bins);
        const double selected = EstimationUtils::num_bins_holding_range(datum, true, datum, true, bins);
        return selected / all;
    }
    double histogram_comparison(Comparison op, const Literal &literal, const ColumnStat &column) const {
        const auto type = literal.data_type();
        const double datum = EstimationUtils::to_double(literal.value(), type);
        const double minimum = EstimationUtils::to_double(column.min.value(), type), maximum = EstimationUtils::to_double(column.max.value(), type);
        const auto &bins = column.histogram.value().bins;
        const double all = EstimationUtils::num_bins_holding_range(maximum, true, minimum, true, bins);
        double selected;
        switch (op) {
        case Comparison::Less: selected = EstimationUtils::num_bins_holding_range(datum, false, minimum, true, bins); break;
        case Comparison::LessEqual: selected = EstimationUtils::num_bins_holding_range(datum, true, minimum, true, bins); break;
        case Comparison::Greater: selected = EstimationUtils::num_bins_holding_range(maximum, true, datum, false, bins); break;
        case Comparison::GreaterEqual: selected = EstimationUtils::num_bins_holding_range(maximum, true, datum, true, bins); break;
        default: throw std::logic_error("unsupported histogram comparison");
        }
        return selected / all;
    }
    Probability two_columns(Comparison op, const AttributePtr &left, const AttributePtr &right, bool update) {
        if (!columns_.has_count_stats(*left) || !columns_.has_count_stats(*right)) return {};
        if (string_type(left->data_type()) || !columns_.has_min_max_stats(*left) || !columns_.has_min_max_stats(*right)) return {};
        const auto lhs = columns_.at(*left), rhs = columns_.at(*right);
        const double lo_left = EstimationUtils::to_double(lhs.min.value(), left->data_type()), hi_left = EstimationUtils::to_double(lhs.max.value(), left->data_type());
        const double lo_right = EstimationUtils::to_double(rhs.min.value(), right->data_type()), hi_right = EstimationUtils::to_double(rhs.max.value(), right->data_type());
        const bool no_null = *lhs.null_count == 0 && *rhs.null_count == 0;
        bool none = false, complete = false;
        switch (op) {
        case Comparison::Less: none = lo_left >= hi_right; complete = hi_left < lo_right && no_null; break;
        case Comparison::LessEqual: none = lo_left > hi_right; complete = hi_left <= lo_right && no_null; break;
        case Comparison::Greater: none = hi_left <= lo_right; complete = lo_left > hi_right && no_null; break;
        case Comparison::GreaterEqual: none = hi_left < lo_right; complete = lo_left >= hi_right && no_null; break;
        case Comparison::Equal: none = hi_left < lo_right || hi_right < lo_left;
            complete = lo_left == lo_right && hi_left == hi_right && no_null && lhs.distinct_count == rhs.distinct_count; break;
        case Comparison::NullSafe: none = (hi_left < lo_right || hi_right < lo_left) && no_null;
            complete = lo_left == lo_right && hi_left == hi_right && no_null && lhs.distinct_count == rhs.distinct_count; break;
        }
        if (none) return 0.0;
        if (complete) return 1.0;
        const double probability = 1.0 / 3.0;
        if (update) {
            auto next_left = lhs, next_right = rhs;
            next_left.distinct_count = EstimationUtils::ceil_count_product(*lhs.distinct_count, probability);
            next_right.distinct_count = EstimationUtils::ceil_count_product(*rhs.distinct_count, probability);
            switch (op) {
            case Comparison::Less: case Comparison::LessEqual:
                if (lo_left > lo_right) next_right.min = lhs.min;
                if (hi_left > hi_right) next_left.max = rhs.max;
                break;
            case Comparison::Greater: case Comparison::GreaterEqual:
                if (lo_left < lo_right) next_left.min = rhs.min;
                if (hi_left < hi_right) next_right.max = lhs.max;
                break;
            case Comparison::Equal: case Comparison::NullSafe:
                if (lo_left < lo_right) next_left.min = rhs.min; else next_right.min = lhs.min;
                if (hi_left < hi_right) next_right.max = lhs.max; else next_left.max = rhs.max;
                break;
            }
            columns_.update(left, std::move(next_left));
            columns_.update(right, std::move(next_right));
        }
        return probability;
    }
    const Filter &filter_;
    const Statistics child_;
    ColumnStatsMap columns_;
};
}
std::optional<Statistics> FilterEstimation::estimate(const Filter &filter, const StatisticsOptions &options) {
    return Estimator(filter, options).estimate();
}
} // namespace lemo::catalyst
