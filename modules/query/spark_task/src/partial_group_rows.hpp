#pragma once

#include "lemo/native_planning/fixed_scan.hpp"
#include <algorithm>
#include <limits>

namespace lemo::partial_group_detail {
// Diagnostic only. A point estimate must never be used as a cardinality cap.
struct Rows {
    std::optional<uint64_t> upper;
    std::optional<uint64_t> point;
    bool exact = false;
    const char *reason = "missing-input";
};

inline bool known(StatisticsEvidence evidence) {
    return evidence.unavailable == StatisticsUnavailable::None &&
        (evidence.origin == StatisticsOrigin::Provided || evidence.origin == StatisticsOrigin::ParquetFooter ||
         evidence.origin == StatisticsOrigin::FullScan || evidence.origin == StatisticsOrigin::Derived);
}

inline Rows file_rows(const TableStatistics &file, const ColumnField &key,
                      const std::optional<physical::ReadRange> &slice) {
    if (!file.rows_known) return {};
    if (slice && (slice->begin > slice->end || slice->end > file.rows)) return {};
    const auto count = slice ? slice->end - slice->begin : file.rows;
    if (count <= 1) return {count, count, true, "input-count"};
    const auto it = file.columns.find(key.id);
    if (it == file.columns.end() || it->second.type != key.type) return {count, {}, false, "rows-only"};
    const auto &column = it->second;
    const auto nulls = known(column.null_evidence) ? column.null_count : std::nullopt;
    if (nulls && *nulls > file.rows) return {count, {}, false, "invalid-count"};
    if (nulls && *nulls == file.rows) return {1, 1, true, "all-null"};

    // A slice inherits containment, not the file's NDV, extrema or NULL frequency.
    const bool whole = count == file.rows;
    const uint64_t null_group = !nulls || *nulls > 0;
    const auto nonnull = file.rows - nulls.value_or(0);
    uint64_t cap = nonnull;
    const bool bounded = statistics_has_exact_range(column, key.type);
    if (bounded) {
        const auto width = static_cast<__int128>(*column.maximum) - *column.minimum + 1;
        if (width < cap) cap = static_cast<uint64_t>(width);
    }
    // Never add one to UINT64_MAX, including for a full signed BIGINT range.
    const auto upper = cap >= count ? count : cap + null_group;
    if (upper == 1 || (whole && nulls && cap == 1))
        return {upper, upper, true, "single-value"};
    if (whole && nulls && column.distinct_count && known(column.ndv_evidence)) {
        const auto ndv = *column.distinct_count;
        if (ndv && ndv <= cap && !(bounded && ndv == 1 && column.minimum != column.maximum))
            return {upper, ndv + null_group, false, "ndv"};
        return {upper, {}, false, "invalid-ndv"};
    }
    return {upper, {}, false, whole ? "bound" : "slice"};
}

inline Rows task_rows(const TableDefinition &table, const std::vector<physical::SourceRange> &ranges,
                      const physical::PhysicalSourcePartition &partition, const ColumnField &key) {
    if (key.type.kind != TypeKind::Integer && key.type.kind != TypeKind::BigInt &&
        key.type.kind != TypeKind::SmallInt && key.type.kind != TypeKind::TinyInt)
        return {{}, {}, false, "unsupported-type"};
    Rows total{0, 0, true, "empty"};
    for (const auto &slice : partition.slices) {
        if (slice.range >= ranges.size()) return {};
        const auto &range = ranges[slice.range];
        if (range.rows) return {}; // Only task-owned offsets over whole fixed files.
        const auto it = table.file_statistics.find(range.location);
        if (it == table.file_statistics.end()) return {};
        const auto next = file_rows(it->second, key, slice.rows);
        if (!next.upper) return next;
        if (!*next.upper) continue;
        if (!*total.upper) {
            total = next;
            continue;
        }
        // The key domains may overlap within a packed task, even for different files.
        if (*next.upper > std::numeric_limits<uint64_t>::max() - *total.upper)
            return {{}, {}, false, "overflow"};
        total = {*total.upper + *next.upper, {}, false, "packed"};
    }
    return total;
}
} // namespace lemo::partial_group_detail
