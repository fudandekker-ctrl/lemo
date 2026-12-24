#pragma once

#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/common/ndv.hpp"
#include <algorithm>
#include <limits>
#include <duckdb.h>
#include <duckdb/common/types/hyperloglog.hpp>
#include <set>

namespace lemo::partial_group_detail {
// Diagnostic only. A point estimate must never be used as a cardinality cap.
struct Rows {
    std::optional<uint64_t> upper;
    std::optional<uint64_t> point;
    bool exact = false;
    const char *reason = "missing-input";
};

inline Rows file_rows(const TableStatistics &file, const LogicalField &key,
                      const std::optional<physical::ReadRange> &slice) {
    if (!file.rows_known) return {};
    if (slice && (slice->begin > slice->end || slice->end > file.rows)) return {};
    const auto count = slice ? slice->end - slice->begin : file.rows;
    if (count <= 1) return {count, count, true, "input-count"};
    const auto it = file.columns.find(key.id);
    if (it == file.columns.end() || it->second.type != key.type) return {count, {}, false, "rows-only"};
    const auto &column = it->second;
    const auto nulls = statistics_value_known(column.null_evidence) ? column.null_count : std::nullopt;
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
    if (whole && nulls) {
        const auto ndv = Ndv::source(file, key);
        if (const auto value = ndv.exact()) return {upper, *value + null_group, false, "ndv"};
        if (ndv.evidence().unavailable == StatisticsUnavailable::InvalidMetadata)
            return {upper, {}, false, "invalid-ndv"};
    }
    return {upper, {}, false, whole ? "bound" : "slice"};
}

inline const FileGroupObservation *matching_file(const TableDefinition &table, const std::string &location,
                               const LogicalField &key, const TableStatistics *stats) {
    if (!table.snapshot || key.type.kind != LogicalTypeId::BigInt) return nullptr;
    const auto found = table.observed_file_groups.find(location);
    if (found == table.observed_file_groups.end()) return nullptr;
    const auto &file = found->second;
    const auto &snapshot = *table.snapshot;
    const NdvIdentity expected{snapshot.table_id, snapshot.metadata_uri, location, key.id, key.type,
                               "approx_count_distinct", duckdb_library_version()};
    const auto value = Ndv::estimate(file.ndv, expected, file.rows, file.nulls).for_cost();
    if (!value || (stats && stats->rows_known && stats->rows != file.rows)) return nullptr;
    if (stats) {
        const auto column = stats->columns.find(key.id);
        if (column != stats->columns.end()) {
            const auto &facts = column->second;
            if (facts.type != key.type || (statistics_value_known(facts.null_evidence) && facts.null_count &&
                *facts.null_count != file.nulls)) return nullptr;
        }
    }
    return &file;
}

inline Rows observed_file_rows(const TableDefinition &table, const std::string &location,
                               const LogicalField &key, const TableStatistics *stats) {
    const auto baseline = stats ? file_rows(*stats, key, {}) : Rows{};
    if (baseline.point) return baseline;
    const auto *sample = matching_file(table, location, key, stats);
    if (!sample) return baseline;
    const auto &file = *sample;
    // Only the manifest count and pre-existing domain facts can cap cardinality.
    // The estimate is bounded by non-null rows, leaving room for the NULL group.
    const auto upper = baseline.upper.value_or(file.rows);
    return {upper, std::min(upper, file.ndv.value + uint64_t(file.nulls != 0)), false, "file-ndv"};
}

inline Rows packed_file_rows(const TableDefinition &table, const std::vector<physical::SourceRange> &ranges,
                             const physical::PhysicalSourcePartition &partition, const LogicalField &key) {
    duckdb::HyperLogLogP<10> merged;
    uint64_t upper = 0, non_null = 0;
    bool any_null = false;
    std::set<std::string> seen;
    for (const auto &slice : partition.slices) {
        if (slice.rows || slice.range >= ranges.size()) return {};
        const auto &range = ranges[slice.range];
        if (range.rows || !seen.insert(range.location).second) return {};
        const auto it = table.file_statistics.find(range.location);
        const auto *stats = it == table.file_statistics.end() ? nullptr : &it->second;
        const auto *file = matching_file(table, range.location, key, stats);
        if (!file || file->hll_p10.size() != merged.M) return {};
        duckdb::HyperLogLogP<10> sketch;
        for (size_t i = 0; i < sketch.M; ++i) {
            const auto rank = static_cast<uint8_t>(file->hll_p10[i]);
            if (rank > 55) return {};
            sketch.SetRegister(i, rank);
        }
        const auto count = file->rows - file->nulls;
        if (std::min<uint64_t>(count, sketch.Count()) != file->ndv.value ||
            (count == 0 && sketch.Count() != 0)) return {};
        const auto limit = stats ? file_rows(*stats, key, {}).upper.value_or(file->rows) : file->rows;
        if (limit > UINT64_MAX - upper || count > UINT64_MAX - non_null) return {};
        upper += limit;
        non_null += count;
        any_null |= file->nulls != 0;
        merged.Merge(sketch);
    }
    const auto groups = std::min<uint64_t>(non_null, merged.Count());
    return {upper, groups >= upper ? upper : groups + uint64_t(any_null), false, "packed-file-ndv"};
}

// The fixed-source owner has already validated the ordered row groups and
// their total. Only consume complete groups covered by this exact slice.
inline Rows slice_rows(const std::vector<ParquetRowGroup> &groups, const physical::ReadRange &slice,
                       const LogicalField &key, Rows baseline) {
    if (!baseline.upper || baseline.point || slice.begin >= slice.end) return baseline;
    auto current = std::lower_bound(groups.begin(), groups.end(), slice.begin,
        [](const auto &group, uint64_t offset) { return group.row_start < offset; });
    uint64_t position = slice.begin, distinct = 0;
    bool any_null = false;
    std::vector<const ParquetGroupDistinct *> domains;
    for (; current != groups.end() && position < slice.end; ++current) {
        if (current->row_start != position || current->rows > slice.end - position) return baseline;
        if (!current->rows) continue;
        position += current->rows;
        const auto &facts = current->distinct;
        const auto found = std::find_if(facts.begin(), facts.end(),
            [&](const auto &column) { return column.field_id == key.id; });
        if (found == facts.end() || found->type != key.type || found->nulls > current->rows ||
            found->distinct > current->rows - found->nulls ||
            (found->distinct == 0) != (found->nulls == current->rows)) return baseline;
        any_null |= found->nulls != 0;
        if (!found->distinct) continue;
        distinct += found->distinct;
        domains.push_back(&*found);
    }
    if (position != slice.end) return baseline;
    if (domains.size() > 1) {
        for (const auto *domain : domains)
            if (!domain->minimum || !domain->maximum) return baseline;
        std::sort(domains.begin(), domains.end(), [](const auto *a, const auto *b) {
            return *a->minimum < *b->minimum;
        });
        for (size_t n = 1; n < domains.size(); ++n) {
            const auto &a = *domains[n - 1], &b = *domains[n];
            if (*a.maximum < *b.minimum) continue;
            if (a.distinct != 1 || b.distinct != 1 || a.minimum != b.minimum) return baseline;
            --distinct;
        }
    }
    const auto point = distinct + uint64_t(any_null);
    if (point > *baseline.upper) return baseline;
    return {baseline.upper, point, false, "row-group-ndv"};
}

inline Rows task_rows(const TableDefinition &table, const std::vector<physical::SourceRange> &ranges,
                      const physical::PhysicalSourcePartition &partition, const LogicalField &key) {
    if (key.type.kind != LogicalTypeId::Integer && key.type.kind != LogicalTypeId::BigInt &&
        key.type.kind != LogicalTypeId::SmallInt && key.type.kind != LogicalTypeId::TinyInt)
        return {{}, {}, false, "unsupported-type"};
    if (partition.slices.size() > 1 && !table.observed_file_groups.empty()) {
        const auto packed = packed_file_rows(table, ranges, partition, key);
        if (packed.point) return packed;
    }
    Rows total{0, 0, true, "empty"};
    for (const auto &slice : partition.slices) {
        if (slice.range >= ranges.size()) return {};
        const auto &range = ranges[slice.range];
        if (range.rows) return {}; // Only task-owned offsets over whole fixed files.
        const auto it = table.file_statistics.find(range.location);
        if (partition.slices.size() == 1 && !slice.rows && !table.observed_file_groups.empty())
            return observed_file_rows(table, range.location, key,
                                      it == table.file_statistics.end() ? nullptr : &it->second);
        if (it == table.file_statistics.end()) return {};
        const auto next = file_rows(it->second, key, slice.rows);
        if (partition.slices.size() == 1 && slice.rows) {
            const auto groups = table.file_row_groups.find(range.location);
            if (groups != table.file_row_groups.end()) return slice_rows(groups->second, *slice.rows, key, next);
        }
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
