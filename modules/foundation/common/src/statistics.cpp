#include "lemo/common/ndv.hpp"
#include <algorithm>
#include <stdexcept>

namespace lemo {
const char *statistics_unavailable_name(StatisticsUnavailable value) noexcept {
    switch(value) {
    case StatisticsUnavailable::None: return "none";
    case StatisticsUnavailable::NotCollected: return "not-collected";
    case StatisticsUnavailable::NotInMetadata: return "not-in-metadata";
    case StatisticsUnavailable::RequiresScan: return "requires-scan";
    case StatisticsUnavailable::UnsupportedType: return "unsupported-type";
    case StatisticsUnavailable::UnsupportedSource: return "unsupported-source";
    case StatisticsUnavailable::UnsupportedValue: return "unsupported-value";
    case StatisticsUnavailable::IncompleteMetadata: return "incomplete-metadata";
    case StatisticsUnavailable::InvalidMetadata: return "invalid-metadata";
    case StatisticsUnavailable::BudgetExceeded: return "budget-exceeded";
    case StatisticsUnavailable::NoNonNullValues: return "no-non-null-values";
    case StatisticsUnavailable::NotApplicable: return "not-applicable";
    case StatisticsUnavailable::MissingInput: return "missing-input";
    case StatisticsUnavailable::Overflow: return "overflow";
    }
    return "unknown";
}
bool statistics_has_exact_range(const ColumnStatistics &column, LogicalType expected_type) {
    const auto &proof = column.range_evidence;
    return column.type == expected_type && column.range_exact && column.minimum && column.maximum &&
        proof.unavailable == StatisticsUnavailable::None &&
        (proof.origin == StatisticsOrigin::ParquetFooter || proof.origin == StatisticsOrigin::FullScan ||
         proof.origin == StatisticsOrigin::Derived) &&
        statistics_valid_range(expected_type, *column.minimum, *column.maximum);
}
bool statistics_has_exact_decimal_range(const ColumnStatistics &column, LogicalType expected_type) {
    const auto &proof = column.range_evidence;
    if (expected_type.kind != LogicalTypeId::Decimal || expected_type.precision == 0 || expected_type.precision > 38 ||
        expected_type.scale > expected_type.precision || column.type != expected_type ||
        !column.range_exact || !column.decimal_range || proof.unavailable != StatisticsUnavailable::None ||
        (proof.origin != StatisticsOrigin::ParquetFooter && proof.origin != StatisticsOrigin::FullScan &&
         proof.origin != StatisticsOrigin::Derived)) return false;
    __int128 limit = 1;
    for (uint8_t digit = 0; digit < expected_type.precision; ++digit) limit *= 10;
    const auto range = *column.decimal_range;
    return range.minimum > -limit && range.minimum <= range.maximum && range.maximum < limit;
}
namespace {
StatisticsEvidence evidence(StatisticsOrigin origin, StatisticsUnavailable why = StatisticsUnavailable::None) { return {origin,why}; }
} // namespace
Ndv Ndv::unknown(StatisticsOrigin origin, StatisticsUnavailable reason) {
    return {NdvKind::Unknown, {origin, reason}, std::nullopt};
}

Ndv Ndv::source(const TableStatistics &input, const LogicalField &field) {
    using Why = StatisticsUnavailable;
    const auto found = input.columns.find(field.id);
    if (found == input.columns.end()) {
        const auto evidence = input.column_evidence;
        return unknown(evidence.origin, evidence.unavailable == Why::None ? Why::MissingInput : evidence.unavailable);
    }
    const auto &column = found->second;
    const auto proof = column.ndv_evidence;
    if (column.type != field.type) return unknown(proof.origin, Why::UnsupportedType);
    if (proof.unavailable != Why::None) return unknown(proof.origin, proof.unavailable);
    if (!statistics_value_known(proof)) return unknown(proof.origin, Why::UnsupportedSource);
    if (!column.distinct_count) return unknown(proof.origin, Why::MissingInput);
    const auto value = *column.distinct_count;
    if (input.rows_known) {
        if (value > input.rows) return unknown(proof.origin, Why::InvalidMetadata);
        if (column.null_count && statistics_value_known(column.null_evidence)) {
            const auto nulls = *column.null_count;
            if (nulls > input.rows || value > input.rows - nulls || (!value && nulls < input.rows))
                return unknown(proof.origin, Why::InvalidMetadata);
        }
    }
    if (statistics_has_exact_range(column, field.type)) {
        const auto span = static_cast<__int128>(*column.maximum) - *column.minimum + 1;
        if (!value || value > span || (value == 1 && span > 1))
            return unknown(proof.origin, Why::InvalidMetadata);
    }
    return {NdvKind::Exact, proof, value};
}

Ndv Ndv::estimate(const NdvEstimate &candidate, const NdvIdentity &expected,
                  uint64_t rows, uint64_t nulls) {
    using Why = StatisticsUnavailable;
    constexpr auto origin = StatisticsOrigin::Derived;
    const auto &id = candidate.identity;
    if (!id.field_id || id.source.empty() || id.revision.empty() || id.coverage.empty() ||
        id.algorithm.empty() || id.version.empty()) return unknown(origin, Why::IncompleteMetadata);
    if (id.source != expected.source || id.revision != expected.revision ||
        id.coverage != expected.coverage || id.field_id != expected.field_id)
        return unknown(origin, Why::MissingInput);
    if (id.type != expected.type) return unknown(origin, Why::UnsupportedType);
    if (id.algorithm != expected.algorithm || id.version != expected.version)
        return unknown(origin, Why::UnsupportedSource);
    if (nulls > rows || candidate.value > rows - nulls || (!candidate.value && rows != nulls))
        return unknown(origin, Why::InvalidMetadata);
    return {NdvKind::Approximate, {origin, Why::None}, candidate.value};
}

void derive_trivial_ndv(ColumnStatistics &column, uint64_t rows) {
    const bool counted = column.null_count && statistics_value_known(column.null_evidence);
    if (!rows || (counted && *column.null_count == rows)) {
        column.distinct_count=0;column.ndv_evidence=evidence(StatisticsOrigin::Derived);
    } else if (counted && *column.null_count < rows && statistics_has_exact_range(column, column.type) &&
               column.minimum == column.maximum) {
        column.distinct_count=1;column.ndv_evidence=evidence(StatisticsOrigin::Derived);
    }
}
namespace {
ColumnStatistics combine_columns(const ColumnStatistics &left,const ColumnStatistics &right,uint64_t lrows,uint64_t rrows) {
    ColumnStatistics result;result.type=left.type;
    const auto incomplete=evidence(StatisticsOrigin::Derived,StatisticsUnavailable::IncompleteMetadata);
    result.ndv_evidence=evidence(StatisticsOrigin::Derived,StatisticsUnavailable::RequiresScan);
    result.null_evidence=result.range_evidence=incomplete;
    result.width_evidence=evidence(StatisticsOrigin::Derived,StatisticsUnavailable::RequiresScan);
    const auto missing=[](StatisticsEvidence a,StatisticsEvidence b) {
        for(auto why:{StatisticsUnavailable::BudgetExceeded,StatisticsUnavailable::InvalidMetadata,StatisticsUnavailable::UnsupportedType,
            StatisticsUnavailable::UnsupportedSource,StatisticsUnavailable::NotInMetadata,StatisticsUnavailable::NotCollected})
            if(a.unavailable==why || b.unavailable==why)return why;
        return StatisticsUnavailable::IncompleteMetadata;
    };
    result.null_evidence=evidence(StatisticsOrigin::Derived,missing(left.null_evidence,right.null_evidence));
    result.range_evidence=evidence(StatisticsOrigin::Derived,missing(left.range_evidence,right.range_evidence));
    if (left.type!=right.type) return result;
    if (statistics_value_known(left.null_evidence) && statistics_value_known(right.null_evidence) &&
        left.null_count && right.null_count && *left.null_count<=lrows && *right.null_count<=rrows) {
        result.null_count=*left.null_count+*right.null_count;result.null_evidence=evidence(StatisticsOrigin::Derived);
    }
    const bool ln=left.null_count==std::optional<uint64_t>{lrows},rn=right.null_count==std::optional<uint64_t>{rrows};
    if (((left.minimum && left.maximum) || (ln && !left.minimum)) &&
        ((right.minimum && right.maximum) || (rn && !right.minimum))) {
        if (left.minimum && right.minimum) {
            result.minimum=std::min(*left.minimum,*right.minimum);result.maximum=std::max(*left.maximum,*right.maximum);
        } else if (left.minimum) {result.minimum=left.minimum;result.maximum=left.maximum;}
        else if (right.minimum) {result.minimum=right.minimum;result.maximum=right.maximum;}
        result.range_exact = (left.minimum ? statistics_has_exact_range(left, left.type) : statistics_value_known(left.null_evidence)) &&
            (right.minimum ? statistics_has_exact_range(right, right.type) : statistics_value_known(right.null_evidence));
        result.range_evidence=evidence(StatisticsOrigin::Derived,result.minimum?StatisticsUnavailable::None:StatisticsUnavailable::NoNonNullValues);
    }
    if (left.type.kind == LogicalTypeId::Decimal) {
        const bool left_exact = statistics_has_exact_decimal_range(left, left.type);
        const bool right_exact = statistics_has_exact_decimal_range(right, right.type);
        const auto all_null = [](const ColumnStatistics &column, bool counted) {
            return counted && column.range_evidence.unavailable == StatisticsUnavailable::NoNonNullValues &&
                (column.range_evidence.origin == StatisticsOrigin::ParquetFooter ||
                 column.range_evidence.origin == StatisticsOrigin::Derived);
        };
        const bool left_empty = all_null(left, ln);
        const bool right_empty = all_null(right, rn);
        if (left_exact && right_exact) {
            result.decimal_range = DecimalStatisticsRange{
                std::min(left.decimal_range->minimum, right.decimal_range->minimum),
                std::max(left.decimal_range->maximum, right.decimal_range->maximum)};
        } else if (left_exact && right_empty) {
            result.decimal_range = left.decimal_range;
        } else if (right_exact && left_empty) {
            result.decimal_range = right.decimal_range;
        }
        if (result.decimal_range) result.range_evidence = evidence(StatisticsOrigin::Derived);
        else if (left_empty && right_empty)
            result.range_evidence = evidence(StatisticsOrigin::Derived, StatisticsUnavailable::NoNonNullValues);
    }
    // Do not add distinct counts or average compressed/uncompressed chunk bytes.
    // Exact whole-bag scans are deliberately separate from footer composition.
    derive_trivial_ndv(result,lrows+rrows);
    return result;
}
}
void add_statistics(TableStatistics &total, const TableStatistics &file) {
    if ((total.rows_known && file.rows_known && file.rows>UINT64_MAX-total.rows) ||
        (total.data_bytes_known && file.data_bytes_known && file.data_bytes>UINT64_MAX-total.data_bytes))
        throw std::runtime_error("table statistics overflow");
    if(!total.rows_known || !file.rows_known) {
        total.columns.clear();total.column_evidence=evidence(StatisticsOrigin::Derived,StatisticsUnavailable::MissingInput);
    } else if (!total.rows) {total.columns=file.columns;total.column_evidence=file.column_evidence;}
    else if (file.rows) {
        for(auto &[id,column]:total.columns) {
            const auto other=file.columns.find(id);
            if(other!=file.columns.end()) column=combine_columns(column,other->second,total.rows,file.rows);
            else {
                const auto type=column.type;column={};column.type=type;
                column.ndv_evidence=column.null_evidence=column.width_evidence=column.range_evidence=
                    evidence(StatisticsOrigin::Derived,file.column_evidence.unavailable==StatisticsUnavailable::None?
                        StatisticsUnavailable::IncompleteMetadata:file.column_evidence.unavailable);
            }
        }
        // A missing first-file column must not become a full-source fact.
        const auto why=file.column_evidence.unavailable!=StatisticsUnavailable::None?file.column_evidence.unavailable:total.column_evidence.unavailable;
        total.column_evidence=evidence(StatisticsOrigin::Derived,why);
    }
    total.rows_known &= file.rows_known;total.data_bytes_known &= file.data_bytes_known;
    total.rows=total.rows_known?total.rows+file.rows:0;
    total.data_bytes=total.data_bytes_known?total.data_bytes+file.data_bytes:0;
}
} // namespace lemo
