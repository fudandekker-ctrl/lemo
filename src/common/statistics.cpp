#include "cspark/common/statistics.hpp"
#include <algorithm>
#include <stdexcept>

namespace cspark {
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
bool statistics_has_exact_range(const ColumnStatistics &column, DataType expected_type) {
    const auto &proof = column.range_evidence;
    return column.type == expected_type && column.range_exact && column.minimum && column.maximum &&
        proof.unavailable == StatisticsUnavailable::None &&
        (proof.origin == StatisticsOrigin::ParquetFooter || proof.origin == StatisticsOrigin::FullScan ||
         proof.origin == StatisticsOrigin::Derived) &&
        statistics_valid_range(expected_type, *column.minimum, *column.maximum);
}
bool statistics_has_exact_decimal_range(const ColumnStatistics &column, DataType expected_type) {
    const auto &proof = column.range_evidence;
    if (expected_type.kind != TypeKind::Decimal || expected_type.precision == 0 || expected_type.precision > 38 ||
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
void derive_trivial_ndv(ColumnStatistics &column, uint64_t rows) {
    if (!rows || column.null_count==std::optional<uint64_t>{rows}) {
        column.distinct_count=0;column.ndv_evidence=evidence(StatisticsOrigin::Derived);
    } else if (column.null_count && *column.null_count<rows && column.minimum && column.minimum==column.maximum) {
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
    if (left.null_count && right.null_count && *left.null_count<=lrows && *right.null_count<=rrows) {
        result.null_count=*left.null_count+*right.null_count;result.null_evidence=evidence(StatisticsOrigin::Derived);
    }
    const bool ln=left.null_count==std::optional<uint64_t>{lrows},rn=right.null_count==std::optional<uint64_t>{rrows};
    if ((left.minimum || ln) && (right.minimum || rn)) {
        if (left.minimum && right.minimum) {
            result.minimum=std::min(*left.minimum,*right.minimum);result.maximum=std::max(*left.maximum,*right.maximum);
        } else if (left.minimum) {result.minimum=left.minimum;result.maximum=left.maximum;}
        else if (right.minimum) {result.minimum=right.minimum;result.maximum=right.maximum;}
        result.range_exact=(!left.minimum || left.range_exact) && (!right.minimum || right.range_exact);
        result.range_evidence=evidence(StatisticsOrigin::Derived,result.minimum?StatisticsUnavailable::None:StatisticsUnavailable::NoNonNullValues);
    }
    if (left.type.kind == TypeKind::Decimal) {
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
} // namespace cspark
