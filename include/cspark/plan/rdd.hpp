#pragma once
#include "cspark/plan/dataset.hpp"
#include "cspark/plan/plan.hpp"

namespace cspark {
enum class DependencyKind { Narrow, HashExchange, Gather, Broadcast, RangeExchange };
struct ParentPartitionMapping {
    uint32_t partition = 0;
    std::vector<uint32_t> parents;
};
struct RDDDependency {
    uint32_t rdd_id = 0;
    DependencyKind kind = DependencyKind::Narrow;
    uint32_t port = 0;
    std::vector<ParentPartitionMapping> partition_map = {};
    uint32_t exchange = 0;
};
struct SourcePartition { uint32_t id = 0; std::vector<PlanInput> inputs; };
struct RDD {
    uint32_t id = 0;
    Schema schema;
    std::vector<uint32_t> partitions;
    std::vector<SourcePartition> source_partitions;
    uint32_t dataset_id = 0;
    bool shared_materialization = false;
    std::string source_identity = {}; // Carried from Dataset for query-local Exchange equivalence.
};
struct RDDOutput { uint32_t port = 0, rdd_id = 0; };
struct RDDOperator {
    uint32_t id = 0;
    LocalPlan local_plan;
    std::vector<RDDDependency> inputs;
    std::vector<RDDOutput> outputs;
};
struct RDDExchange {
    uint32_t id = 0, rdd_id = 0;
    ExchangeKind kind = ExchangeKind::Hash;
    uint32_t buckets = 1, key_field = 0;
};
struct RDDGraph {
    std::vector<SourceSnapshot> snapshots;
    std::vector<RDD> rdds;
    uint32_t result_rdd = 0;
    std::vector<RDDOperator> operators;
    std::vector<RDDExchange> exchanges;
    std::string strategy_reason;
    PhysicalOptimizationOptions optimizations;
};
std::vector<uint32_t> rdd_parents(const RDDDependency &dependency,
    uint32_t child_partition, const std::vector<uint32_t> &parent_partitions);
// Pure identity tracing on a validated LocalPlan. No distribution is implied;
// callers must independently prove actual bucket ownership and input coverage.
using RDDFieldOrigin = std::pair<uint32_t,uint32_t>; // input port, stable field
std::vector<RDDFieldOrigin> rdd_field_origins(const LocalPlan &plan,
    uint32_t node, uint32_t field);
void validate_rdd_graph(const RDDGraph &graph);
} // namespace cspark
