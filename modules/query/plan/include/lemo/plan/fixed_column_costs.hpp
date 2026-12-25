#pragma once
#include "lemo/common/ndv.hpp"
#include "lemo/plan/logical.hpp"
#include <algorithm>
#include <map>
#include <string>
#include <vector>

namespace lemo {
// Input-bound costs for Catalyst only. Never stored in
// TableStatistics, serialized to a worker, or used to prune a scan.
struct FixedColumnCosts {
    SourceSnapshot snapshot;
    uint64_t rows;
    std::vector<std::string> files;
    struct Counts {
        NdvEstimate ndv;
        uint64_t nulls;
    };
    std::map<uint32_t, Counts> columns;
    struct ManifestColumn {
        uint32_t field_id;
        LogicalType type;
        std::optional<uint64_t> nulls;
        std::optional<int64_t> minimum, maximum;
        bool operator==(const ManifestColumn &other) const {
            return field_id == other.field_id && type == other.type && nulls == other.nulls &&
                minimum == other.minimum && maximum == other.maximum;
        }
    };
    std::vector<ManifestColumn> manifest = {};
};
// Match the complete enumerated input. A subset with the same row count
// (e.g. after dropping an empty file) must not inherit whole-table costs.
inline bool matches_cost_input(const TableDefinition &source, const FixedColumnCosts &costs) {
    if (!source.snapshot) return false;
    const auto &s = *source.snapshot;
    const auto &p = costs.snapshot;
    if (s.table_id != p.table_id || s.catalog_revision != p.catalog_revision ||
        s.snapshot_id != p.snapshot_id || s.metadata_uri != p.metadata_uri ||
        source.selected_file_rows != costs.rows || costs.files.empty()) return false;
    if (source.files.empty()) return source.object_uris == costs.files;
    return source.object_uris.empty() && source.files.size() == costs.files.size() &&
        std::equal(source.files.begin(), source.files.end(), costs.files.begin(),
            [](const auto &path, const auto &location) { return path.native() == location; });
}

using FixedCostCatalog = std::map<std::string, FixedColumnCosts>;
} // namespace lemo
