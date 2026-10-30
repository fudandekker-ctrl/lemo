#pragma once
#include <array>
#include "../../../../legacy_planning_api.hpp"
#include "cspark/plan/bound_graph.hpp"
#include "cspark/master/relational_optimizer.hpp"
#include "cspark/master/relational_statistics.hpp"

namespace cspark {
enum class RelationalImplementation { Source, Partition, HashJoin, BroadcastRightJoin,
    PartialMergeAggregate, CompleteAggregate, GlobalSort, GlobalLimit, BroadcastNestedLoopJoin, BroadcastLeftJoin, GatherOuterJoin, GatherSetOperation, GatherWindowAggregate, GlobalTopK, HashWindow, HashSetOperation, HashOuterJoin, RangeSort, BroadcastHashJoin };
enum class OutputPartitioning { Unknown, Single, Hash };
struct RelationalProperties {
    OutputPartitioning partitioning = OutputPartitioning::Unknown;
    uint32_t key_field = 0;
    std::vector<LocalSortKey> ordering;
};
struct JoinCostInput {
    const Schema &schema;
    const RelationalProperties &properties;
    const RelationalStatistics &statistics;
};
// Pure existing transfer model. No plan mutation, new strategy or RAM proof.
CostDecisionDiagnostic evaluate_join_candidates(uint32_t node, LocalNodeKind kind, const Expression &predicate,
    const std::array<JoinCostInput,2> &inputs, uint32_t partitions, bool hash_satisfaction);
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
    std::optional<uint32_t> fused_sort;
    std::optional<uint64_t> local_top_k;
};
RelationalDecision select_relational_implementation(const BoundGraphView &graph, uint32_t node,
    const std::vector<RelationalProperties> &inputs, JoinStrategy strategy);
struct RelationalField {
    uint32_t node = 0, field = 0;
    bool operator==(const RelationalField &other) const {
        return node == other.node && field == other.field;
    }
};
struct RelationalBinding {
    uint32_t node = 0, dataset = 0;
    std::map<uint32_t, uint32_t> fields;
    RelationalDecision decision;
    Schema schema;
    // Only direct column outputs. Computed expressions are not identity aliases.
    std::map<uint32_t, RelationalField> input_fields;
    RelationalStatistics statistics = {};
};
struct RelationalPlanningResult {
    DatasetGraph graph;
    std::vector<RelationalBinding> bindings;
    std::vector<RelationalRewrite> rewrites;
    std::map<uint32_t, uint32_t> identity_aliases;
    OptimizerDiagnostics optimizer_diagnostics;
    CostDiagnostics cost_diagnostics;
    uint32_t omitted_statistics_nodes = 0;
};
// A relation may occur at several fused/partition-local boundaries. A missing
// logical_node denotes an intermediate physical result, not a logical result.
// Each link describes a partition-local value/read, never whole-relation coverage.
struct RelationalFragmentLink {
    uint32_t dataset = 0, rdd = 0, stage = 0, task = 0, node = 0;
    std::optional<uint32_t> logical_node;
    std::map<uint32_t, uint32_t> fields;
    std::optional<uint32_t> input_port;
    std::vector<uint32_t> output_ports;
    std::optional<std::pair<uint32_t,uint32_t>> reused_exchange = {};
};
struct RelationalCompilation {
    ExecutionPlan plan;
    // Original logical identities, including boundaries retired by fusion/RBO.
    std::vector<uint32_t> original_logical_nodes;
    std::vector<RelationalBinding> bindings;
    std::vector<RelationalFragmentLink> links;
    std::map<uint32_t, uint32_t> rdd_datasets;
    std::vector<RelationalRewrite> rewrites;
    std::map<uint32_t, uint32_t> identity_aliases;
    OptimizerDiagnostics optimizer_diagnostics;
    CostDiagnostics cost_diagnostics;
    uint32_t omitted_statistics_nodes = 0;
    // Immutable compile-time proof input, only retained for aliased Exchange reads.
    std::shared_ptr<const RDDGraph> exchange_evidence;
};
// Master compilation evidence, analogous to physical logicalLink plus boundary
// attribute binding. No wire/recovery/Attempt contract or AQE reuse permission.
RelationalCompilation compile_bound_graph(const BoundPlan &plan, const TableCatalog &sources,
    uint32_t partitions, JoinStrategy strategy, ScanPlanningOptions scan = {},
    RelationalOptimizerOptions optimizer = {});
void validate_relational_compilation(const RelationalCompilation &compilation);
// Owns only this compilation's provenance. No Task/Attempt/location enters it.
RelationalPlanningResult plan_bound_graph(const BoundPlan &plan, const TableCatalog &sources,
    uint32_t partitions, JoinStrategy strategy, RelationalOptimizerOptions optimizer = {});
} // namespace cspark
