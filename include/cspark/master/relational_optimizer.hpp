#pragma once
#include "cspark/plan/bound_graph.hpp"
#include "cspark/plan/dataset.hpp"

namespace cspark {
struct RelationalOptimizerOptions {
    bool enabled = true;
    uint32_t max_passes = 16, max_changes = 256;
    uint64_t top_k_threshold = 2147483632ULL; // Spark MAX_ROUNDED_ARRAY_LENGTH; 0 disables.
    bool projection_normalization = false; // Opt-in bounded batch of atom-only projection composition.
    bool remove_identity_project = true, collapse_project = true, push_filter = true;
    bool prune_project = true, reassociate_join = true, project_join_keys = true;
    bool top_k = true, range_sort = true;
    PhysicalOptimizationOptions physical;
    bool combine_filters = true, push_join_predicates = true;
    bool prune_columns = true, reorder_inner_joins = true;
    bool remove_redundant_sort = false; // Opt-in identical direct-column Sort cleanup.
    bool cost_based_reorder = false; // Opt-in at most eight relations, bounded left-deep DP.
    bool cost_based_join = false; // Opt-in bounded Hash/Broadcast candidate costs.
};
std::vector<std::pair<std::string, bool>> optimizer_rule_settings(const RelationalOptimizerOptions &options);
void set_optimizer_rule(RelationalOptimizerOptions &options, const std::string &name, bool enabled);
struct RelationalRewrite {
    std::string rule;
    uint32_t node = 0, replacement = 0;
    size_t removed_fields = 0;
    std::string detail = {};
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
    RelationalOptimizerOptions options = {}, const TableCatalog *sources = nullptr);
} // namespace cspark
