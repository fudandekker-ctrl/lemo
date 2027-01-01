#pragma once
#include "lemo/common/table_types.hpp"
#include <cstddef>
#include <functional>
#include <optional>
#include <set>
#include <vector>

namespace duckdb { class Expression; class LogicalOperator; }

namespace lemo {
// Facts about an unoptimized projection, independent of catalog and routing.
// Positions refer to the original scan schema, not SELECT-list positions.
struct DuckDBProjection {
    enum class Predicate { Simple, ConstantCast, Other };
    // Direct output ordinals for a row projection. For a grouped read,
    // collect references in statistics order (key, projected keys, SUM inputs).
    std::vector<size_t> columns;
    enum class GroupOutput { Key, Count, Sum };
    std::vector<GroupOutput> group_outputs;
    bool grouped() const { return !group_outputs.empty(); }
    size_t width() const { return grouped() ? group_outputs.size() : columns.size(); }
    LogicalField group_field(size_t output, std::string name, const LogicalSchema &source) const;
    // Keep predicate references before optimization can remove a scan.
    std::vector<size_t> filter_columns;
    // Scan positions known to be non-null on every surviving row.
    std::set<size_t> non_null;
    bool proves_non_null(size_t output) const {
        if (grouped()) return group_outputs.at(output) == GroupOutput::Count;
        return non_null.count(columns.at(output)) != 0;
    }
    Predicate predicate = Predicate::Simple;
    // Typed NULLs can still carry a type outside the scalar encoding.
    bool scalar_literals = true;
};

// Called synchronously for each top-level conjunct. Only column references
// in this predicate can be passed to the resolver. Neither may escape.
using DuckDBColumnOrigin = std::function<size_t(const duckdb::Expression &)>;
using DuckDBFilterVisitor = std::function<void(const duckdb::Expression &, const DuckDBColumnOrigin &)>;
std::optional<DuckDBProjection> inspect_duckdb_projection(duckdb::LogicalOperator &, size_t source_width,
    const DuckDBFilterVisitor &visit = {});
} // namespace lemo
