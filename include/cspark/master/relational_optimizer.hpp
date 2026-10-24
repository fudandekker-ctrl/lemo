#pragma once
#include "cspark/plan/bound_graph.hpp"

namespace cspark {
struct RelationalOptimizerOptions {
    bool enabled = true;
    uint32_t max_passes = 16, max_changes = 256;
};
struct RelationalRewrite {
    std::string rule;
    uint32_t node = 0, replacement = 0;
    size_t removed_fields = 0;
};
struct RelationalOptimization {
    BoundPlan plan;
    std::vector<RelationalRewrite> changes;
    // Only surviving, field-preserving identity aliases. Composed expressions
    // are not asserted to be equivalent producers of every retired field.
    std::map<uint32_t, uint32_t> aliases;
    uint32_t passes = 0;
    bool limit_reached = false;
};
// Owns an optimized copy; preserves the source contract and result Schema.
// This is a bounded master rule batch, not a second expression/type system.
RelationalOptimization optimize_bound_graph(const BoundPlan &plan,
    RelationalOptimizerOptions options = {});
} // namespace cspark
