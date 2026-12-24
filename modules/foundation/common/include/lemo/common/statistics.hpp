#pragma once
#include "lemo/common/schema.hpp"
#include <map>
#include <optional>

// Format- and engine-independent facts. Provenance describes evidence, not a
// storage client or an optimization policy.
namespace lemo {
enum class StatisticsOrigin { Unknown, Provided, ParquetFooter, FullScan, Derived, TypeModel };
enum class StatisticsUnavailable { None, NotCollected, NotInMetadata, RequiresScan, UnsupportedType,
    UnsupportedSource, UnsupportedValue, IncompleteMetadata, InvalidMetadata, BudgetExceeded, NoNonNullValues, NotApplicable, MissingInput, Overflow };
const char *statistics_unavailable_name(StatisticsUnavailable) noexcept;
struct StatisticsEvidence {
    StatisticsOrigin origin = StatisticsOrigin::Unknown;
    StatisticsUnavailable unavailable = StatisticsUnavailable::NotCollected;
};
// Whole fixed-source bag statistics. Counts exclude NULL from distinct_count;
// average_width is non-NULL VARCHAR UTF-8 / BLOB payload bytes, not file or RAM size.
struct CommonValueFrequency {
    int64_t value = 0;
    uint64_t count = 0;
};

constexpr size_t max_common_values = 16, max_frequency_columns = 16;
struct DecimalStatisticsRange {
    __int128 minimum;
    __int128 maximum;
};
struct ColumnStatistics {
    LogicalType type;
    std::optional<uint64_t> distinct_count;
    std::optional<uint64_t> null_count;
    std::optional<double> average_width;
    // Non-NULL domain; DATE uses days since 1970-01-01. No floating conversion.
    std::optional<int64_t> minimum = {}, maximum = {};
    bool range_exact = true;
    StatisticsEvidence ndv_evidence = {}, null_evidence = {}, width_evidence = {}, range_evidence = {};
    // Exact counts over this fixed source bag; absent means not collected.
    std::optional<std::vector<CommonValueFrequency>> common_values = {};
    StatisticsEvidence frequency_evidence = {};
    // Exact unscaled endpoints, with width and scale supplied by type.
    std::optional<DecimalStatisticsRange> decimal_range = {};
};
inline bool statistics_range_type(LogicalType type) {
    switch (type.kind) {
    case LogicalTypeId::TinyInt: case LogicalTypeId::SmallInt: case LogicalTypeId::Integer: case LogicalTypeId::BigInt:
    case LogicalTypeId::UTinyInt: case LogicalTypeId::USmallInt: case LogicalTypeId::UInteger: case LogicalTypeId::Date: return true;
    default: return false;
    }
}
inline bool statistics_valid_range(LogicalType type,int64_t low,int64_t high) {
    if(!statistics_range_type(type) || low>high)return false;
    switch(type.kind) {
    case LogicalTypeId::TinyInt:return low>=INT8_MIN && high<=INT8_MAX;
    case LogicalTypeId::SmallInt:return low>=INT16_MIN && high<=INT16_MAX;
    case LogicalTypeId::Integer:return low>=INT32_MIN && high<=INT32_MAX;
    case LogicalTypeId::Date:return low> -INT32_MAX && high<INT32_MAX;
    case LogicalTypeId::UTinyInt:return low>=0 && high<=UINT8_MAX;
    case LogicalTypeId::USmallInt:return low>=0 && high<=UINT16_MAX;
    case LogicalTypeId::UInteger:return low>=0 && uint64_t(high)<=UINT32_MAX;
    default:return true;
    }
}
struct TableStatistics {
    uint64_t rows = 0;
    uint64_t data_bytes = 0; // Stored source bytes, not decoded or hash-table memory.
    std::map<uint32_t, ColumnStatistics> columns = {};
    StatisticsEvidence column_evidence = {};
    bool rows_known = true, data_bytes_known = true; // Zero remains a known value unless explicitly unavailable.
};
// Derive only the existing empty/all-NULL or nonempty single-value facts.
void derive_trivial_ndv(ColumnStatistics &, uint64_t rows);
// Shared evidence gate. Consumers do not interpret format-specific origins.
// Preserve the existing exact-range eligibility; this does not estimate cost.
bool statistics_has_exact_range(const ColumnStatistics &, LogicalType expected_type);
bool statistics_has_exact_decimal_range(const ColumnStatistics &, LogicalType expected_type);
// Merge fixed-source bag occurrences; never sum distinct counts.
void add_statistics(TableStatistics &total, const TableStatistics &file);
} // namespace lemo
