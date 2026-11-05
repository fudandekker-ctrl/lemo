#pragma once
#include "cspark/plan/plan.hpp"
#include "cspark/plan/physical_plan.hpp"
#include <functional>

namespace cspark {
enum class DependencyKind { Narrow, HashExchange, Gather, Broadcast, RangeExchange };
} // namespace cspark

// Native physical-plan derivation.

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
// Optional policy: combine consecutive whole row groups within each occurrence.
// Missing hints/budget exhaustion retain the complete occurrence; no file I/O.
std::vector<PhysicalSourcePartition> parquet_source_partitions(const FixedSource &,
    uint64_t target_bytes = 128ULL * 1024 * 1024);
// Spark next-fit decreasing for known-size complete occurrences only. Ranged/unknown
// inputs remain independent. Input/output multiplicities and coverage are validated.
std::vector<PhysicalSourcePartition> pack_source_partitions(const FixedSource &,
    std::vector<PhysicalSourcePartition>, uint64_t target_bytes = 128ULL * 1024 * 1024,
    uint64_t open_cost_bytes = 4ULL * 1024 * 1024, uint32_t minimum_partitions = 1);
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
    bool cartesian_inputs = false; // Ordinal quotient/remainder mapping to two parent domains.
    bool concatenated_inputs = false; // UnionAll: ordered branch domains, not same-ID narrow reads.
    bool partition_local_union = false; // Same-ID narrow Union; absent branch partitions are typed empty inputs.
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
// Shared narrow Union alignment retains parent IDs in a complete containing domain.
bool shared_union_partition_domain(const PreparedPhysicalPlan &, const PhysicalRDDGraph &, const PhysicalNode &);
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
