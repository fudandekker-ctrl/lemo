#include "cspark/plan/physical_types.hpp"
#include <algorithm>
#include <set>
#include <limits>
#include <numeric>
#include <cmath>

namespace cspark::physical {
namespace {
bool same_value(const PhysicalColumn &a, const PhysicalColumn &b) {
    return a.value == b.value && a.type.EqualsIncludingCollation(b.type) && a.nullable == b.nullable && a.role == b.role &&
        a.comparison.domain == b.comparison.domain && a.comparison.collation == b.comparison.collation &&
        a.comparison.nulls_equal == b.comparison.nulls_equal && a.comparison.nans_equal == b.comparison.nans_equal && a.comparison.decoded_type == b.comparison.decoded_type;
}
std::optional<uint64_t> model_row_width(const Columns &columns,
    const std::map<ValueId,double> &average_widths) {
    // Spark v4.0.1 DataType.defaultSize / EstimationUtils.getSizePerRow.
    // Variable-size defaults are planning heuristics, not payload measurements.
    auto add = [](uint64_t a, uint64_t b) -> std::optional<uint64_t> {
        if (b > std::numeric_limits<uint64_t>::max() - a) return {};
        return a + b;
    };
    auto type_width = [&](const auto &self, const duckdb::LogicalType &type) -> std::optional<uint64_t> {
        using T = duckdb::LogicalTypeId;
        switch (type.id()) {
        case T::SQLNULL: case T::BOOLEAN: case T::TINYINT: case T::UTINYINT: return 1;
        case T::SMALLINT: case T::USMALLINT: return 2;
        case T::INTEGER: case T::UINTEGER: case T::FLOAT: case T::DATE: return 4;
        case T::BIGINT: case T::UBIGINT: case T::DOUBLE: case T::TIMESTAMP:
        case T::TIMESTAMP_TZ: case T::TIMESTAMP_SEC: case T::TIMESTAMP_MS:
        case T::TIMESTAMP_NS: case T::TIME: case T::TIME_TZ: return 8;
        case T::DECIMAL: return duckdb::DecimalType::GetWidth(type) <= 18 ? 8 : 16;
        case T::UUID: case T::HUGEINT: case T::UHUGEINT: case T::INTERVAL: return 16;
        case T::VARCHAR: return 20;
        case T::BLOB: return 100;
        case T::LIST: return self(self, duckdb::ListType::GetChildType(type));
        case T::ARRAY: {
            const auto child = self(self, duckdb::ArrayType::GetChildType(type));
            const auto count = duckdb::ArrayType::GetSize(type);
            if (!child || (count && *child > std::numeric_limits<uint64_t>::max() / count)) return {};
            return *child * count;
        }
        case T::MAP: {
            const auto key = self(self, duckdb::MapType::KeyType(type));
            const auto value = self(self, duckdb::MapType::ValueType(type));
            return key && value ? add(*key, *value) : std::optional<uint64_t>{};
        }
        case T::STRUCT: {
            uint64_t total = 0;
            for (const auto &field : duckdb::StructType::GetChildTypes(type)) {
                const auto child = self(self, field.second);
                const auto sum = child ? add(total, *child) : std::optional<uint64_t>{};
                if (!sum) return {};
                total = *sum;
            }
            return total;
        }
        default: return {};
        }
    };

    uint64_t total = 8; // Generic row overhead, independent of DuckDB's physical layout.
    for (const auto &column : columns) {
        if (column.role == ValueRole::AggregateState || column.role == ValueRole::NativeValue) return {};
        auto size = type_width(type_width, column.type);
        const auto average = average_widths.find(column.value);
        if (average != average_widths.end() &&
            (column.type.id() == duckdb::LogicalTypeId::VARCHAR || column.type.id() == duckdb::LogicalTypeId::BLOB) &&
            std::isfinite(average->second) && average->second >= 0) {
            if (static_cast<long double>(average->second) >= static_cast<long double>(UINT64_MAX) - 12)
                return {};
            size = static_cast<uint64_t>(std::ceil(average->second));
            if (column.type.id() == duckdb::LogicalTypeId::VARCHAR) size = add(*size, 12);
        }
        const auto sum = size ? add(total, *size) : std::optional<uint64_t>{};
        if (!sum) return {};
        total = *sum;
    }
    return total;

}
} // namespace

PhysicalEstimate with_physical_cardinality(PhysicalEstimate estimate, uint64_t cardinality,
    const Columns &output, std::string origin) {
    std::set<ValueId> retained;
    for (const auto &column : output) retained.insert(column.value);
    for (auto it = estimate.average_widths.begin(); it != estimate.average_widths.end();) {
        if (!retained.count(it->first)) it = estimate.average_widths.erase(it);
        else ++it;
    }
    estimate.estimated_rows = cardinality;
    estimate.cardinality_origin = std::move(origin);
    estimate.bytes.reset();
    estimate.size_basis = PhysicalSizeBasis::EstimatedRows;
    estimate.origin = "native-cardinality/type-model";
    const auto width = model_row_width(output,estimate.average_widths);
    if (!width) { estimate.bytes_unavailable = "unsupported-width"; return estimate; }
    if (cardinality && *width > UINT64_MAX / cardinality) {
        estimate.bytes_unavailable = "overflow"; return estimate;
    }
    estimate.bytes = std::max<uint64_t>(1,cardinality * *width);
    estimate.bytes_unavailable.clear();
    return estimate;
}

std::optional<uint64_t> estimate_row_bytes(const PhysicalEstimate &estimate, const Columns &columns) {
    const auto rows = estimate.rows ? estimate.rows : estimate.estimated_rows;
    if (!rows) return {};
    if (!*rows) return 0;
    const auto width = model_row_width(columns, estimate.average_widths);
    if (!width || *width > UINT64_MAX / *rows) return {};
    return *rows * *width;
}

PhysicalEstimate project_physical_estimate(const PhysicalEstimate &input, const Columns &before,
                                           const Columns &after, bool filter) {
    auto result = input;
    result.origin = "spark-4.0.1-size-only";
    if (filter) {
        if (result.rows) result.row_upper = result.rows;
        result.rows.reset(); // A filter does not prove its output count.
        result.estimated_rows.reset();
        result.cardinality_origin.clear(); // A fresh filter estimate must come from its native node.
    }
    // Retain lengths only for identities actually carried by this output.
    result.average_widths.clear();
    for (const auto &column : after) {
        const auto average = input.average_widths.find(column.value);
        if (average != input.average_widths.end()) result.average_widths.emplace(*average);
    }
    const auto denominator = model_row_width(before,input.average_widths);
    const auto numerator = model_row_width(after,input.average_widths);
    if (!filter && input.estimated_rows)
        return with_physical_cardinality(std::move(result),*input.estimated_rows,after,input.cardinality_origin);
    result.bytes.reset();
    result.size_basis = PhysicalSizeBasis::Unknown;
    if (!input.bytes) {
        if (!input.rows) { result.bytes_unavailable = "missing-input"; return result; }
        if (!numerator) { result.bytes_unavailable = "unsupported-width"; return result; }
        if (*input.rows && *numerator > UINT64_MAX / *input.rows) {
            result.bytes_unavailable = "overflow"; return result;
        }
        result.bytes = std::max<uint64_t>(1, *input.rows * *numerator);
        result.origin = "spark-4.0.1-row-count/type-model";
        result.size_basis = PhysicalSizeBasis::KnownRows;
        result.bytes_unavailable.clear();
        return result;
    }
    if (!denominator || !numerator) {
        // A pure subset/reorder can retain the base size without inventing a
        // width for an unsupported type. New or duplicated expressions cannot.
        auto remaining = before;
        for (const auto &column : after) {
            const auto found = std::find_if(remaining.begin(), remaining.end(),
                [&](const PhysicalColumn &candidate) { return same_value(candidate, column); });
            if (found == remaining.end()) { result.bytes_unavailable = "unsupported-width"; return result; }
            remaining.erase(found);
        }
        result.bytes = std::max<uint64_t>(1, *input.bytes);
        result.origin = "size-only/unscaled-input";
        result.size_basis = PhysicalSizeBasis::ScaledInput;
        result.bytes_unavailable.clear();
        return result;
    }
    // Reduce before multiplying; never wrap a planning estimate into a small candidate.
    auto a = *input.bytes, b = *numerator, divisor = *denominator;
    auto common = std::gcd(a, divisor); a /= common; divisor /= common;
    common = std::gcd(b, divisor); b /= common; divisor /= common;
    if (b && a > std::numeric_limits<uint64_t>::max() / b) { result.bytes_unavailable = "overflow"; return result; }
    result.bytes = std::max<uint64_t>(1, a * b / divisor);
    result.size_basis = PhysicalSizeBasis::ScaledInput;
    result.bytes_unavailable.clear();
    return result;
}
} // namespace cspark::physical
