#pragma once
#include <duckdb/planner/logical_operator.hpp>
#include <cstdint>
#include <optional>
#include <vector>

namespace cspark {
// Requirements, not proof that any input has already been partitioned.
enum class NativeDistributionKind { Any, Single, Hash };
struct NativeDistribution {
    NativeDistributionKind kind = NativeDistributionKind::Any;
    uint32_t buckets = 1;
    std::optional<uint32_t> key_field;
};
struct NativeOperatorRequirements {
    // Child-index path in this exact, immutable native graph. Never a wire identity.
    std::vector<uint32_t> path;
    std::vector<NativeDistribution> children;
};
// Conservative first pass: direct same-type integral equi keys on ordinary joins.
// Ordinary grouping may hash a direct input group key; unsupported/global shapes require Single.
// No graph rewriting or dispatch.
std::vector<NativeOperatorRequirements> native_distribution_requirements(
    duckdb::LogicalOperator &root, uint32_t buckets);
} // namespace cspark
