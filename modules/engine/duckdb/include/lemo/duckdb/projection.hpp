#pragma once
#include <cstddef>
#include <optional>
#include <vector>

namespace duckdb { class LogicalOperator; }

namespace lemo {
// Facts about an unoptimized projection, independent of catalog and routing.
// Positions refer to the original scan schema, not SELECT-list positions.
struct DuckDBProjection {
    enum class Predicate { Simple, ConstantCast, Other };
    std::vector<size_t> columns;
    Predicate predicate = Predicate::Simple;
    // Typed NULLs can still carry a type outside the scalar encoding.
    bool scalar_literals = true;
};

std::optional<DuckDBProjection> inspect_duckdb_projection(duckdb::LogicalOperator &, size_t source_width);
} // namespace lemo
