#pragma once
#include "lemo/common/table_types.hpp"
#include <cstddef>
#include <functional>
#include <optional>
#include <set>
#include <utility>
#include <vector>

namespace duckdb { class Expression; class LogicalOperator; }

namespace lemo {
// Facts about an unoptimized projection, independent of catalog and routing.
// Positions refer to the original scan schema, not SELECT-list positions.
struct DuckDBProjection {
    enum class Predicate { Simple, ConstantCast, Other };
    // Direct output ordinals for a row projection. For a grouped read,
    // collect references in statistics order (key, projected keys, aggregate inputs).
    std::vector<size_t> columns;
    // Join outputs use left then right scan positions. Keys remain relative
    // to each input so scan statistics never depend on the other schema.
    std::optional<std::pair<size_t, size_t>> join_keys;
    // Only the output contract matters here. MIN and MAX share one role.
    enum class GroupOutput { Key, Count, Sum, NullableBigInt };
    std::vector<GroupOutput> group_outputs;
    // One physical scan with two CTE readers. Joins still use left/right
    // positions, grouped UNION ALL records both branches in order.
    bool shared = false;
    bool shared_join() const { return shared && join_keys.has_value(); }
    bool grouped() const { return !group_outputs.empty(); }
    size_t width() const { return grouped() ? group_outputs.size() : columns.size(); }
    // Public type and nullability follow the bound output position.
    std::pair<LogicalType, bool> output_type(size_t output, const LogicalSchema &source,
        const LogicalSchema *right = nullptr) const;
    // Keep predicate references before optimization can remove a scan.
    std::vector<size_t> filter_columns;
    // Scan positions known to be non-null on every surviving row.
    std::set<size_t> non_null;
    bool proves_required_outputs(const LogicalSchema &output) const;
    Predicate predicate = Predicate::Simple;
    // Typed NULLs can still carry a type outside the scalar encoding.
    bool scalar_literals = true;
    bool filtered = false;
    bool supports_bound_filter() const { return scalar_literals && predicate == Predicate::Simple; }
};

// Prove that the bound conversion is the built-in lossless INTEGER to
// BIGINT conversion of a constant. Never unwrap a cast on a scan column.
bool is_duckdb_widened_bigint_literal(const duckdb::Expression &);

// Called synchronously for each top-level conjunct. Only column references
// in this predicate can be passed to the resolver. Neither may escape.
using DuckDBColumnOrigin = std::function<size_t(const duckdb::Expression &)>;
using DuckDBFilterVisitor = std::function<void(const duckdb::Expression &, const DuckDBColumnOrigin &)>;
std::optional<DuckDBProjection> inspect_duckdb_projection(duckdb::LogicalOperator &, size_t source_width,
    const DuckDBFilterVisitor &visit = {});
std::optional<DuckDBProjection> inspect_duckdb_join(duckdb::LogicalOperator &,
    size_t left_width, size_t right_width, const DuckDBFilterVisitor &visit = {});
} // namespace lemo
