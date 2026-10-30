#pragma once
#include "cspark/plan/dataset.hpp"
#include "cspark/plan/plan.hpp"
#include "cspark/plan/physical_plan.hpp"
#include <functional>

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

// Native physical-plan derivation. These records never reconstruct a LocalPlan.

namespace cspark::physical {
struct RddTag;
using RddId = Id<RddTag>;
// range is an occurrence index, not a filename: repeated inputs remain repeated.
struct SourceSlice {
    uint32_t range = 0;
    std::optional<ReadRange> rows;
};
struct PhysicalSourcePartition {
    uint32_t id = 0;
    std::vector<SourceSlice> slices;
};
using SourceSplitProvider = std::function<std::vector<PhysicalSourcePartition>(const FixedSource &)>;
// Default: one complete occurrence per partition; an empty source has one typed
// empty partition. No filesystem discovery or latest-snapshot lookup.
std::vector<PhysicalSourcePartition> fixed_source_partitions(const FixedSource &);
void validate_source_partitions(const FixedSource &, const std::vector<PhysicalSourcePartition> &);

struct PhysicalRDDDependency {
    uint32_t port = 0;
    RddId parent;
    OutputRef producer;
    DependencyKind kind = DependencyKind::Narrow;
    bool replicated_input = false; // BroadcastJoin build: read the complete logical parent partition 0.
    // Only Exchange nodes have a wide dependency. Join inputs are narrow reads
    // of the already exchanged datasets, not another implicit Shuffle.
    std::optional<NodeId> exchange;
};
struct PhysicalRDD {
    RddId id;
    OutputRef output;
    DatasetId dataset;
    std::vector<uint32_t> partitions;
    bool concatenated_inputs = false; // UnionAll: ordered branch domains, not same-ID narrow reads.
    std::optional<SourceId> source;
    std::vector<PhysicalSourcePartition> source_partitions;
    std::vector<PhysicalRDDDependency> inputs;
};
struct PhysicalRDDGraph {
    PlanIdentity identity;
    SessionId session;
    std::map<RddId, PhysicalRDD> rdds;
    std::map<OutputRef, RddId> outputs;
    RddId result;
};
struct PhysicalPartitionRead {
    uint32_t partition = 0; // producer partition (Shuffle map partition for Hash).
    std::optional<uint32_t> bucket; // absent means read that complete partition.
};
class PartitionedPhysicalPlan;
PartitionedPhysicalPlan lower_physical_partitions(
    const PreparedPhysicalPlan &, const SourceSplitProvider & = {});
// Checks lineage, source occurrence/range coverage, exact selected layouts and
// dependency domains. This does not validate encoding, execution or recovery.
void validate_physical_rdd_graph(const PreparedPhysicalPlan &, const PhysicalRDDGraph &);
// Resolve a dependency using the validated derived graph. Hash reads bucket i
// from every producer partition; Gather reads every complete parent partition.
std::vector<PhysicalPartitionRead> physical_partition_reads(
    const PhysicalRDDGraph &, RddId child, uint32_t input_port, uint32_t child_partition);
class PartitionedPhysicalPlan {
public:
    PartitionedPhysicalPlan(const PartitionedPhysicalPlan &) = delete;
    PartitionedPhysicalPlan &operator=(const PartitionedPhysicalPlan &) = delete;
    PartitionedPhysicalPlan(PartitionedPhysicalPlan &&) noexcept = default;
    PartitionedPhysicalPlan &operator=(PartitionedPhysicalPlan &&) noexcept = default;
    const PhysicalRDDGraph &graph() const noexcept { return graph_; }
    const PhysicalRDD &output(OutputRef ref) const { return graph_.rdds.at(graph_.outputs.at(ref)); }
    std::vector<PhysicalPartitionRead> reads(OutputRef child, uint32_t port, uint32_t partition) const {
        return physical_partition_reads(graph_, graph_.outputs.at(child), port, partition);
    }
private:
    friend PartitionedPhysicalPlan lower_physical_partitions(const PreparedPhysicalPlan &, const SourceSplitProvider &);
    explicit PartitionedPhysicalPlan(PhysicalRDDGraph graph) : graph_(std::move(graph)) {}
    PhysicalRDDGraph graph_;
};
} // namespace cspark::physical
