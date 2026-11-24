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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <duckdb/common/types/row/tuple_data_layout.hpp>
#include <duckdb/common/types/date.hpp>
#include <duckdb/common/types/timestamp_base.hpp>
#include <boost/multiprecision/cpp_dec_float.hpp>
#include <iomanip>
#include <limits>
#include <locale>
#include <sstream>
#include <cmath>

namespace cspark::catalyst {
namespace {
size_t combine(size_t a, size_t b) { return a ^ (b + (a << 6) + (a >> 2)); }
bool same_value(const std::optional<duckdb::Value> &left, const std::optional<duckdb::Value> &right) {
    return left.has_value() == right.has_value() && (!left ||
        (left->type() == right->type() && duckdb::Value::NotDistinctFrom(*left, *right)));
}
// Scala 2.13.16 BigDecimal(BigInt) uses max(34, operand digits)
// precision with HALF_EVEN. Both multiplication and division round using
// the left operand context before Spark applies CEILING to the integer.
BigInt power_of_ten(size_t exponent) {
    BigInt result = 1, base = 10;
    while (exponent) {
        if (exponent & 1) result *= base;
        exponent >>= 1;
        if (exponent) base *= base;
    }
    return result;
}
size_t decimal_digits(const BigInt &value) { return value.str().size() - (value < 0 ? 1 : 0); }
BigInt half_even(const BigInt &numerator, const BigInt &denominator) {
    BigInt quotient = numerator / denominator;
    const BigInt remainder = numerator % denominator;
    if (2 * remainder > denominator || (2 * remainder == denominator && quotient % 2 != 0)) ++quotient;
    return quotient;
}
BigInt scaled_count(const BigInt &old_stat, const BigInt &new_rows, const BigInt &old_rows) {
    const size_t precision = std::max(size_t(34), decimal_digits(old_stat));
    BigInt numerator = old_stat * new_rows;
    const bool negative = (numerator < 0) != (old_rows < 0);
    if (numerator < 0) numerator = -numerator;
    BigInt denominator = old_rows;
    if (denominator < 0) denominator = -denominator;
    if (denominator == 0) throw std::domain_error("statistics scaling division by zero");
    if (numerator == 0) return 0;
    const size_t digits = decimal_digits(numerator);
    if (digits > precision) {
        const BigInt factor = power_of_ten(digits - precision);
        numerator = half_even(numerator, factor) * factor;
    }
    // Find the base-ten exponent of numerator / denominator exactly.
    const auto numerator_digits = decimal_digits(numerator), denominator_digits = decimal_digits(denominator);
    const bool ratio_at_least_one = numerator >= denominator;
    size_t exponent_magnitude;
    bool exponent_negative;
    if (ratio_at_least_one) {
        exponent_magnitude = numerator_digits - denominator_digits;
        if (numerator < denominator * power_of_ten(exponent_magnitude)) --exponent_magnitude;
        exponent_negative = false;
    } else {
        exponent_magnitude = denominator_digits - numerator_digits;
        if (numerator * power_of_ten(exponent_magnitude) < denominator) ++exponent_magnitude;
        exponent_negative = true;
    }
    const bool fractional_scale = exponent_negative || exponent_magnitude < precision;
    if (fractional_scale) {
        const size_t scale = exponent_negative ? precision - 1 + exponent_magnitude : precision - 1 - exponent_magnitude;
        const BigInt factor = power_of_ten(scale);
        const BigInt unscaled = half_even(numerator * factor, denominator);
        BigInt result = unscaled / factor;
        if (!negative && unscaled % factor != 0) ++result;
        if (negative) result = -result;
        return result;
    }
    const BigInt factor = power_of_ten(exponent_magnitude - precision + 1);
    BigInt result = half_even(numerator, denominator * factor) * factor;
    if (negative) result = -result;
    return result;
}
struct DecimalParts { BigInt coefficient; int scale; };
DecimalParts native_decimal_parts(double ratio) {
    if (!std::isfinite(ratio)) throw std::domain_error("non-finite statistics ratio has no decimal representation");
    // Scala's Double->BigDecimal entry is decimal text, not the exact binary
    // fraction. At the assigned native type boundary, DuckDB owns that text.
    const auto text = duckdb::Value::DOUBLE(ratio).ToString();
    BigInt coefficient = 0;
    int scale = 0;
    size_t position = 0;
    const bool ratio_negative = !text.empty() && text.front() == '-';
    if (ratio_negative || (!text.empty() && text.front() == '+')) ++position;
    bool fraction = false, have_digit = false;
    for (; position < text.size() && text[position] != 'e' && text[position] != 'E'; ++position) {
        const auto ch = text[position];
        if (ch == '.' && !fraction) { fraction = true; continue; }
        if (ch < '0' || ch > '9') throw std::logic_error("statistics ratio is not decimal text");
        have_digit = true;
        coefficient *= 10;
        coefficient += ch - '0';
        if (fraction) ++scale;
    }
    if (!have_digit) throw std::logic_error("statistics ratio has no decimal digits");
    if (position < text.size()) {
        const auto exponent = text.substr(position + 1);
        size_t used = 0;
        scale -= std::stoi(exponent, &used);
        if (used != exponent.size()) throw std::logic_error("statistics ratio has invalid exponent");
    }
    if (ratio_negative) coefficient = -coefficient;
    return {std::move(coefficient), scale};
}
// BigDecimal(BigInt, MathContext(3, HALF_UP)) diagnostic formatting.
std::string scientific_3(const BigInt &value) {
    auto digits = value.str();
    const bool negative = digits[0] == '-';
    if (negative) digits.erase(0, 1);
    if (digits.size() <= 3) return (negative ? "-" : "") + digits;
    size_t exponent = digits.size() - 1;
    auto rounded = digits.substr(0, 3);
    if (digits[3] >= '5') {
        int index = 2;
        while (index >= 0 && rounded[static_cast<size_t>(index)] == '9') rounded[static_cast<size_t>(index--)] = '0';
        if (index < 0) { rounded = "100"; ++exponent; }
        else ++rounded[static_cast<size_t>(index)];
    }
    return (negative ? "-" : "") + rounded.substr(0, 1) + '.' + rounded.substr(1) + "E+" + std::to_string(exponent);
}
std::string bytes_to_string(const BigInt &bytes) {
    std::ostringstream out;
    out.imbue(std::locale::classic());
    out << std::fixed << std::setprecision(1);
    const BigInt eib = BigInt(1) << 60;
    if (bytes >= std::numeric_limits<int64_t>::min() && bytes <= std::numeric_limits<int64_t>::max()) {
        const uint64_t units[] = {uint64_t(1) << 60, uint64_t(1) << 50, uint64_t(1) << 40,
            uint64_t(1) << 30, uint64_t(1) << 20, uint64_t(1) << 10, 1};
        const char *suffix[] = {"EiB", "PiB", "TiB", "GiB", "MiB", "KiB", "B"};
        size_t index = 0;
        while (index < 6 && bytes < 2 * BigInt(units[index])) ++index;
        out << bytes.convert_to<double>() / static_cast<double>(units[index]) << ' ' << suffix[index];
    } else if (bytes < 2048 * eib) {
        using Decimal = boost::multiprecision::cpp_dec_float_50;
        out << Decimal(bytes.str()) / Decimal(eib.str()) << " EiB";
    } else return scientific_3(bytes) + " B";
    return out.str();
}
}
size_t Histogram::hash_code() const {
    size_t hash = std::hash<double>{}(height);
    for (const auto &bin : bins) {
        hash = combine(hash, std::hash<double>{}(bin.lo));
        hash = combine(hash, std::hash<double>{}(bin.hi));
        hash = combine(hash, std::hash<int64_t>{}(bin.ndv));
    }
    return hash;
}
bool ColumnStat::operator==(const ColumnStat &other) const {
    return distinct_count == other.distinct_count && same_value(min, other.min) && same_value(max, other.max) &&
        null_count == other.null_count && avg_len == other.avg_len && max_len == other.max_len &&
        histogram == other.histogram && version == other.version;
}
ColumnStat ColumnStat::update_count_stats(const BigInt &old_num_rows, const BigInt &new_num_rows, const ColumnStat *updated) const {
    auto result = updated ? *updated : *this;
    result.distinct_count = EstimationUtils::update_stat(old_num_rows, new_num_rows, distinct_count, result.distinct_count);
    result.null_count = EstimationUtils::update_stat(old_num_rows, new_num_rows, null_count, result.null_count);
    return result;
}
Statistics Statistics::dummy() { return Statistics(std::numeric_limits<int64_t>::max()); }
std::string Statistics::simple_string() const {
    auto text = "sizeInBytes=" + bytes_to_string(size_in_bytes);
    if (row_count) text += ", rowCount=" + scientific_3(*row_count);
    return text;
}
bool Statistics::operator==(const Statistics &other) const {
    if (size_in_bytes != other.size_in_bytes || row_count != other.row_count || is_runtime != other.is_runtime ||
        attribute_stats.size() != other.attribute_stats.size()) return false;
    for (const auto &entry : attribute_stats.iterator()) {
        auto value = other.attribute_stats.get(*entry.first);
        if (!value || !(*value == entry.second)) return false;
    }
    return true;
}
std::optional<BigInt> EstimationUtils::update_stat(const BigInt &old_num_rows, const BigInt &new_num_rows,
        const std::optional<BigInt> &old_stat, const std::optional<BigInt> &updated_stat) {
    if (old_stat && updated_stat && *updated_stat > 1 && new_num_rows < old_num_rows) {
        return scaled_count(*old_stat, new_num_rows, old_num_rows);
    }
    return updated_stat;
}
AttributeMap<ColumnStat> EstimationUtils::get_output_map(const AttributeMap<ColumnStat> &input, const std::vector<AttributePtr> &output) {
    AttributeMap<ColumnStat>::Entries entries;
    for (const auto &attribute : output) if (auto statistics = input.get(*attribute)) entries.emplace_back(attribute, std::move(*statistics));
    return AttributeMap<ColumnStat>(std::move(entries));
}
} // namespace cspark::catalyst

// Native type sizing is a backend adaptation of EstimationUtils.getSizePerRow.
namespace cspark::catalyst {
double EstimationUtils::to_double(const duckdb::Value &value, const duckdb::LogicalType &type) {
    if (value.IsNull() || !value.type().EqualsIncludingCollation(type))
        throw std::invalid_argument("statistics numeric bound must be non-NULL and match its native type");
    if (type.IsNumeric() || type.id() == duckdb::LogicalTypeId::BOOLEAN)
        return value.DefaultCastAs(duckdb::LogicalType::DOUBLE).GetValue<double>();
    int64_t epoch;
    using Id = duckdb::LogicalTypeId;
    switch (type.id()) {
    case Id::DATE: epoch = duckdb::DateValue::Get(value).days; break;
    case Id::TIMESTAMP: epoch = duckdb::TimestampValue::Get(value).value; break;
    case Id::TIMESTAMP_SEC: epoch = duckdb::TimestampSValue::Get(value).value; break;
    case Id::TIMESTAMP_MS: epoch = duckdb::TimestampMSValue::Get(value).value; break;
    case Id::TIMESTAMP_NS: epoch = duckdb::TimestampNSValue::Get(value).value; break;
    case Id::TIMESTAMP_TZ: epoch = duckdb::TimestampTZValue::Get(value).value; break;
    case Id::TIMESTAMP_TZ_NS: epoch = duckdb::TimestampTZNSValue::Get(value).value; break;
    default: throw std::invalid_argument("unsupported native type in statistics toDouble");
    }
    return duckdb::Value::BIGINT(epoch).DefaultCastAs(duckdb::LogicalType::DOUBLE).GetValue<double>();
}
duckdb::Value EstimationUtils::from_double(double value, const duckdb::LogicalType &type) {
    const auto input = duckdb::Value::DOUBLE(value);
    if (type.IsNumeric() || type.id() == duckdb::LogicalTypeId::BOOLEAN) {
        // A legal integral/Decimal endpoint may round outside its own native
        // range when represented as Double (e.g. INT64_MAX -> 2^63). Restore
        // precisely these rounded endpoints via the engine's type limits;
        // unrelated out-of-range values still use the normal native cast.
        if ((type.IsIntegral() && type.id() != duckdb::LogicalTypeId::BIGNUM) || type.id() == duckdb::LogicalTypeId::DECIMAL) {
            const auto min = duckdb::Value::MinimumValue(type);
            const auto max = duckdb::Value::MaximumValue(type);
            if (value == min.DefaultCastAs(duckdb::LogicalType::DOUBLE).GetValue<double>()) return min.DefaultCastAs(type);
            if (value == max.DefaultCastAs(duckdb::LogicalType::DOUBLE).GetValue<double>()) return max.DefaultCastAs(type);
        }
        return input.DefaultCastAs(type);
    }
    using Id = duckdb::LogicalTypeId;
    switch (type.id()) {
    case Id::DATE: {
        const auto epoch = input.DefaultCastAs(duckdb::LogicalType::INTEGER).GetValue<int32_t>();
        return duckdb::Value::Numeric(type, int64_t(epoch)).DefaultCastAs(type);
    }
    case Id::TIMESTAMP: case Id::TIMESTAMP_SEC: case Id::TIMESTAMP_MS: case Id::TIMESTAMP_NS:
    case Id::TIMESTAMP_TZ: case Id::TIMESTAMP_TZ_NS: {
        const auto epoch = from_double(value, duckdb::LogicalType::BIGINT).GetValue<int64_t>();
        return duckdb::Value::Numeric(type, epoch).DefaultCastAs(type);
    }
    default: throw std::invalid_argument("unsupported native type in statistics fromDouble");
    }
}
bool EstimationUtils::row_counts_exist(const std::vector<std::shared_ptr<const LogicalPlan>> &plans,
        const StatisticsOptions &options) {
    for (const auto &plan : plans) {
        if (!plan) throw std::invalid_argument("rowCountsExist requires non-null plans");
        if (!plan->stats(options).row_count) return false;
    }
    return true;
}
AttributeMap<ColumnStat>::Entries EstimationUtils::get_alias_stats(const Expression::Children &expressions,
        const AttributeMap<ColumnStat> &attribute_stats, const BigInt &rows, const ConstantEvaluator &evaluator) {
    AttributeMap<ColumnStat>::Entries result;
    for (const auto &expression : expressions) {
        const auto alias = CurrentAccess::get().cast<const Alias>(expression);
        if (!alias) continue;
        const auto attribute = CurrentAccess::get().cast<const Attribute>(alias->child());
        if (attribute && attribute_stats.contains(*attribute)) {
            result.emplace_back(alias->to_attribute(), attribute_stats.get(*attribute).value());
            continue;
        }
        const auto &child = alias->child();
        if (!child->foldable() || !child->deterministic()) continue;
        auto evaluate = [&]() -> duckdb::Value {
            if (const auto literal = CurrentAccess::get().cast<const Literal>(child)) return literal->value();
            if (!evaluator) throw std::logic_error("native constant evaluator is required for alias statistics");
            const auto outcome = evaluator(child);
            if (outcome.error()) std::rethrow_exception(outcome.error());
            const auto value = outcome.value();
            if (!value) throw std::logic_error("alias statistics expression is not natively evaluable as a constant");
            return *value;
        };
        const auto value = evaluate();
        if (!value.type().EqualsIncludingCollation(child->data_type()))
            throw std::logic_error("alias statistics native result type differs from expression");
        duckdb::TupleDataLayout layout;
        layout.Initialize({child->data_type()}, duckdb::TupleDataValidityType::CAN_HAVE_NULL_VALUES);
        ColumnStat column;
        column.distinct_count = value.IsNull() ? 0 : 1;
        column.null_count = value.IsNull() ? rows : BigInt(0);
        if (!value.IsNull()) { column.min = value; column.max = value; }
        column.avg_len = layout.GetDataWidth();
        column.max_len = layout.GetDataWidth();
        column.version = 2;
        result.emplace_back(alias->to_attribute(), std::move(column));
    }
    return result;
}
double EstimationUtils::decimal_ratio_to_double(const BigInt &left, const BigInt &right) {
    if (right == 0) throw std::domain_error("statistics decimal division by zero");
    if (left == 0) return 0.0;
    BigInt numerator = left < 0 ? BigInt(-left) : left;
    BigInt denominator = right < 0 ? BigInt(-right) : right;
    const bool negative = (left < 0) != (right < 0);
    const size_t precision = std::max(size_t(34), decimal_digits(left));
    const auto n_digits = decimal_digits(numerator), d_digits = decimal_digits(denominator);
    const bool large = numerator >= denominator;
    size_t exponent;
    if (large) {
        exponent = n_digits - d_digits;
        if (numerator < denominator * power_of_ten(exponent)) --exponent;
    } else {
        exponent = d_digits - n_digits;
        if (numerator * power_of_ten(exponent) < denominator) ++exponent;
    }
    const bool fractional = !large || exponent < precision;
    BigInt rounded;
    std::string exponent_text;
    if (fractional) {
        const size_t scale = large ? precision - 1 - exponent : precision - 1 + exponent;
        rounded = half_even(numerator * power_of_ten(scale), denominator);
        exponent_text = "e-" + std::to_string(scale);
    } else {
        const size_t scale = exponent - precision + 1;
        rounded = half_even(numerator, denominator * power_of_ten(scale));
        exponent_text = "e" + std::to_string(scale);
    }
    const auto text = (negative ? "-" : "") + rounded.str() + exponent_text;
    return duckdb::Value(text).DefaultCastAs(duckdb::LogicalType::DOUBLE).GetValue<double>();
}
BigInt EstimationUtils::ceil_count_product(const BigInt &count, double ratio) {
    const auto decimal = native_decimal_parts(ratio);
    const auto &coefficient = decimal.coefficient;
    const int scale = decimal.scale;
    BigInt numerator = count * coefficient;
    const bool negative = numerator < 0;
    if (negative) numerator = -numerator;
    if (numerator == 0) return 0;
    // BigDecimal(BigInt) is exact, with max(34, count digits) precision.
    // Multiplication uses that LEFT context before CEILING to an integer.
    const size_t precision = std::max(size_t(34), decimal_digits(count));
    const size_t digits = decimal_digits(numerator);
    if (digits > precision) {
        const BigInt factor = power_of_ten(digits - precision);
        numerator = half_even(numerator, factor) * factor;
    }
    BigInt result;
    if (scale > 0) {
        const BigInt denominator = power_of_ten(static_cast<size_t>(scale));
        result = numerator / denominator;
        if (!negative && numerator % denominator != 0) ++result;
    } else result = numerator * power_of_ten(static_cast<size_t>(-scale));
    return negative ? BigInt(-result) : result;
}
BigInt EstimationUtils::ceil_count_ratio(const BigInt &numerator, const BigInt &denominator) {
    return scaled_count(numerator, BigInt(1), denominator);
}
void EstimationUtils::DecimalSum::add(double value) {
    auto term = native_decimal_parts(value);
    if (term.scale > scale_) {
        coefficient_ *= power_of_ten(static_cast<size_t>(term.scale - scale_));
        scale_ = term.scale;
    } else term.coefficient *= power_of_ten(static_cast<size_t>(scale_ - term.scale));
    coefficient_ += term.coefficient;
    const bool negative = coefficient_ < 0;
    BigInt magnitude = negative ? BigInt(-coefficient_) : coefficient_;
    const size_t digits = decimal_digits(magnitude);
    if (digits > 34) {
        const auto dropped = digits - 34;
        magnitude = half_even(magnitude, power_of_ten(dropped));
        scale_ -= static_cast<int>(dropped);
        coefficient_ = negative ? BigInt(-magnitude) : magnitude;
    }
}
BigInt EstimationUtils::DecimalSum::ceil() const {
    if (scale_ <= 0) return coefficient_ * power_of_ten(static_cast<size_t>(-scale_));
    const BigInt divisor = power_of_ten(static_cast<size_t>(scale_));
    BigInt value = coefficient_ / divisor;
    if (coefficient_ > 0 && coefficient_ % divisor != 0) ++value;
    return value;
}
ColumnStat EstimationUtils::null_column_stat(const duckdb::LogicalType &type, const BigInt &rows) {
    duckdb::TupleDataLayout layout;
    layout.Initialize({type}, duckdb::TupleDataValidityType::CAN_HAVE_NULL_VALUES);
    if (layout.GetDataWidth() > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()))
        throw std::overflow_error("native default column width exceeds statistics length domain");
    ColumnStat result;
    result.distinct_count = 0; result.null_count = rows;
    result.avg_len = result.max_len = static_cast<int64_t>(layout.GetDataWidth());
    return result;
}
BigInt EstimationUtils::get_output_size(const std::vector<AttributePtr> &attributes, const BigInt &rows,
        const AttributeMap<ColumnStat> &stats) {
    if (rows > 0) return rows * get_size_per_row(attributes, stats);
    return 1;
}
BigInt EstimationUtils::get_size_per_row(const std::vector<AttributePtr> &attributes,
    const AttributeMap<ColumnStat> &stats) {
    BigInt bytes = 8;
    for (const auto &attribute : attributes) {
        const auto stat = stats.get(*attribute);
        if (stat && stat->avg_len) {
            bytes += *stat->avg_len;
            if (attribute->data_type().InternalType() == duckdb::PhysicalType::VARCHAR)
                bytes += duckdb::GetTypeIdSize(duckdb::PhysicalType::VARCHAR);
        } else {
            // Read-only native type-layout metadata, not a service/data scan.
            duckdb::TupleDataLayout layout;
            layout.Initialize({attribute->data_type()}, duckdb::TupleDataValidityType::CAN_HAVE_NULL_VALUES);
            bytes += layout.GetDataWidth();
        }
    }
    return bytes;
}
} // namespace cspark::catalyst
