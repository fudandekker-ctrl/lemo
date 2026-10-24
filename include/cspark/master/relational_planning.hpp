#pragma once
#include "cspark/master/planning.hpp"
#include "cspark/plan/bound_graph.hpp"
#include "cspark/master/relational_optimizer.hpp"

namespace cspark {
enum class RelationalImplementation { Source, Partition, HashJoin, BroadcastRightJoin,
    PartialMergeAggregate, CompleteAggregate, GlobalSort, GlobalLimit };
enum class OutputPartitioning { Unknown, Single, Hash };
struct RelationalProperties {
    OutputPartitioning partitioning = OutputPartitioning::Unknown;
    uint32_t key_field = 0;
    std::vector<LocalSortKey> ordering;
};
struct RelationalInputRequirement {
    DataDistribution distribution = DataDistribution::Preserve;
    uint32_t key_field = 0;
};
// A pure planning value, not a second plan graph or a runtime authority.
struct RelationalDecision {
    RelationalImplementation implementation = RelationalImplementation::Partition;
    std::vector<RelationalInputRequirement> inputs;
    RelationalProperties output;
    std::string reason;
};
RelationalDecision select_relational_implementation(const BoundGraphView &graph, uint32_t node,
    const std::vector<RelationalProperties> &inputs, JoinStrategy strategy);
struct RelationalBinding {
    uint32_t node = 0, dataset = 0;
    std::map<uint32_t, uint32_t> fields;
    RelationalDecision decision;
};
struct RelationalPlanningResult {
    DatasetGraph graph;
    std::vector<RelationalBinding> bindings;
    std::vector<RelationalRewrite> rewrites;
    std::map<uint32_t, uint32_t> identity_aliases;
};
// Owns only this compilation's provenance. No Task/Attempt/location enters it.
RelationalPlanningResult plan_bound_graph(const BoundPlan &plan, const TableCatalog &sources,
    uint32_t partitions, JoinStrategy strategy, RelationalOptimizerOptions optimizer = {});
} // namespace cspark
