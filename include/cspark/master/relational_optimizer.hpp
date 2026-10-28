#pragma once
#include "cspark/plan/bound_graph.hpp"
#include "cspark/plan/dataset.hpp"
#include "cspark/master/cost_diagnostics.hpp"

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
    uint32_t max_diagnostic_events = 256; // 0 retains aggregates only; never limits optimization.
};
std::vector<std::pair<std::string, bool>> optimizer_rule_settings(const RelationalOptimizerOptions &options);
void set_optimizer_rule(RelationalOptimizerOptions &options, const std::string &name, bool enabled);
struct RelationalRewrite {
    std::string rule;
    uint32_t node = 0, replacement = 0;
    size_t removed_fields = 0;
    std::string detail = {};
};
enum class OptimizerStop { Disabled, MissingSources, Converged, PassBudget, ChangeBudget };
struct OptimizerRuleDiagnostic {
    std::string rule;
    bool enabled = false;
    uint32_t calls = 0, changed_calls = 0, changes = 0;
};
struct OptimizerPhaseDiagnostic {
    std::string phase;
    OptimizerStop stop = OptimizerStop::Disabled;
    uint32_t passes = 0, changes = 0;
    std::vector<OptimizerRuleDiagnostic> rules;
};
struct OptimizerEvent {
    std::string phase, rule;
    uint32_t pass = 0, change_begin = 0, change_end = 0;
    // NoChange means only that this invocation did not rewrite; it does not
    // pretend to distinguish missing preconditions inside existing rules.
    bool changed = false;
};
struct OptimizerDiagnostics {
    uint32_t input_root = 0, output_root = 0;
    std::vector<OptimizerPhaseDiagnostic> phases;
    std::vector<OptimizerEvent> events;
    uint32_t omitted_events = 0;
};
const char *optimizer_stop_name(OptimizerStop stop);
std::string describe_optimizer_diagnostics(const OptimizerDiagnostics &diagnostics);
// Mandatory contract, independent of policy switches. Also usable to check a
// prepared candidate: validates the graph, public output and fixed source identity.
void validate_relational_rewrite(const BoundPlan &before, const BoundPlan &after);
struct RelationalOptimization {
    BoundPlan plan;
    std::vector<RelationalRewrite> changes;
    // Only surviving, field-preserving identity aliases. Composed expressions
    // are not asserted to be equivalent producers of every retired field.
    std::map<uint32_t, uint32_t> aliases;
    uint32_t passes = 0;
    bool limit_reached = false;
    OptimizerDiagnostics diagnostics;
    CostDiagnostics cost_diagnostics;
};
// Owns an optimized copy; preserves the source contract and result Schema.
// This is a bounded master rule batch, not a second expression/type system.
RelationalOptimization optimize_bound_graph(const BoundPlan &plan,
    RelationalOptimizerOptions options = {}, const TableCatalog *sources = nullptr);
} // namespace cspark
