#pragma once
#include <cstddef>
#include <optional>
#include <set>
#include <vector>

namespace duckdb { class LogicalOperator; }

namespace lemo {
// Facts about an unoptimized projection, independent of catalog and routing.
// Positions refer to the original scan schema, not SELECT-list positions.
struct DuckDBProjection {
    enum class Predicate { Simple, ConstantCast, Other };
    std::vector<size_t> columns;
    // Keep predicate references before optimization can remove a scan.
    std::vector<size_t> filter_columns;
    // Scan positions known to be non-null on every surviving row.
    std::set<size_t> non_null;
    bool proves_non_null(size_t output) const { return non_null.count(columns.at(output)) != 0; }
    Predicate predicate = Predicate::Simple;
    // Typed NULLs can still carry a type outside the scalar encoding.
    bool scalar_literals = true;
};

std::optional<DuckDBProjection> inspect_duckdb_projection(duckdb::LogicalOperator &, size_t source_width);
} // namespace lemo
