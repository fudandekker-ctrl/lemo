#pragma once
#include <duckdb/planner/logical_operator.hpp>
#include <cstdint>
#include <optional>
#include <vector>

namespace lemo {
// Requirements, not proof that any input has already been partitioned.
enum class NativeDistributionKind { Any, Single, Hash };
struct NativeDistribution {
    NativeDistributionKind kind = NativeDistributionKind::Any;
    uint32_t buckets = 1;
    std::optional<uint32_t> key_field;
    std::vector<uint32_t> key_fields; // Ordered tuple; populated for explicit composite Join/Window qualification.
};
struct NativeOperatorRequirements {
    // Child-index path in this exact, immutable native graph. Never a wire identity.
    std::vector<uint32_t> path;
    std::vector<NativeDistribution> children;
};
// Exact task-local hash/equality type eligibility shared by direct keys and
// safe hidden-key materialization; broad=false preserves old integral rules.
bool native_join_hash_type(const duckdb::LogicalType &type, bool broad);
// Legacy qualification selects one direct equality. Explicit composite qualification
// collects the ordered direct equality tuple; broad enables supported native key types.
// Ordinary grouping may hash a direct input group key; unsupported/global shapes require Single.
// No graph rewriting or dispatch.
std::vector<NativeOperatorRequirements> native_distribution_requirements(
    duckdb::LogicalOperator &root, uint32_t buckets, bool broad_join_keys = false, bool composite_join_keys = false, bool composite_window_keys = false, bool composite_distinct_keys = false, bool composite_set_keys = false, bool ordered_mark = false);
// Conditional proof for the native INNER hash-join lowering: a visible group column
// that retains its join bucket through direct projections, filters and complete grouping.
// Returns a root output position, never an aggregate-state column or a wire identity.
std::optional<uint32_t> native_partitioned_group_key(duckdb::LogicalOperator &root, uint32_t buckets);
} // namespace lemo
