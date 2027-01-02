#pragma once
#include "lemo/common/table_types.hpp"
#include <cstddef>
#include <optional>
#include <set>
#include <unordered_map>
#include <utility>
#include <vector>

namespace duckdb { class Expression; class LogicalOperator; }

namespace lemo {
// Synchronous view of a bound LP. Filter references belong to this tree
// only. Never store the view in a submission, a pinned catalog or a Job.
// Positions refer to the original scan schema, not SELECT-list positions.
struct DuckDBProjection {
    DuckDBProjection() = default;
    DuckDBProjection(DuckDBProjection &&) = default;
    DuckDBProjection &operator=(DuckDBProjection &&) = default;
    DuckDBProjection(const DuckDBProjection &) = delete;
    DuckDBProjection &operator=(const DuckDBProjection &) = delete;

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
    // Keep the original conjuncts for file selection. Multiple projections
    // can rename the same field, so bind each occurrence where it was seen.
    std::vector<const duckdb::Expression *> filters;
    size_t filter_ordinal(const duckdb::Expression &ref) const { return filter_origins_.at(&ref); }
    void add_filter_column(const duckdb::Expression &ref, size_t ordinal) {
        filter_columns.push_back(ordinal);
        filter_origins_.emplace(&ref, ordinal);
    }
    bool supports_bound_filter() const { return scalar_literals && predicate == Predicate::Simple; }
private:
    std::unordered_map<const duckdb::Expression *, size_t> filter_origins_;
};

// Prove that the bound conversion is the built-in lossless INTEGER to
// BIGINT conversion of a constant. Never unwrap a cast on a scan column.
bool is_duckdb_widened_bigint_literal(const duckdb::Expression &);

std::optional<DuckDBProjection> inspect_duckdb_projection(duckdb::LogicalOperator &, size_t source_width);
std::optional<DuckDBProjection> inspect_duckdb_join(duckdb::LogicalOperator &,
    size_t left_width, size_t right_width);
} // namespace lemo
