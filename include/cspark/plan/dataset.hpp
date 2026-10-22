#pragma once

#include "cspark/plan/plan.hpp"

namespace cspark {

// Immutable computation definition. IDs are query-local and survive task expansion.
enum class DependencyKind { Narrow, HashExchange, Gather, Broadcast };
struct ParentPartitionMapping {
    uint32_t partition = 0;
    std::vector<uint32_t> parents;
};
struct DatasetDependency {
    uint32_t dataset_id = 0;
    DependencyKind kind = DependencyKind::Narrow;
    uint32_t port = 0;
    std::vector<ParentPartitionMapping> partition_map = {};
    uint32_t exchange = 0;
};
struct SourcePartition {
    uint32_t id = 0;
    std::vector<PlanInput> inputs;
};
struct DatasetPartition {
    uint32_t id = 0;
    uint32_t output_partition = 0;
    // Source inputs, or exact parent physical blocks. Runtime locations/attempts
    // never occur here; the coordinator binds these references after selection.
    std::vector<PlanInput> inputs;
    std::vector<uint32_t> read_buckets = {};
};
struct PartitionedDataset {
    uint32_t id = 0;
    TaskOperation operation = TaskOperation::ScanProject;
    Schema input_schema;
    Schema output_schema;
    std::string local_sql;
    std::string hash_key;
    std::vector<DatasetDependency> dependencies;
    std::vector<DatasetPartition> partitions;
    bool explicit_read_sets = false;
    // v2 data definition: no operator, physical producer, Attempt or location
    // selection state. Source ranges are fixed input objects, never intermediates.
    Schema schema = {};
    std::vector<uint32_t> logical_partitions = {};
    std::vector<SourcePartition> source_partitions = {};
};
struct OperatorOutput {
    uint32_t port = 0;
    uint32_t dataset_id = 0;
};
struct DatasetOperator {
    uint32_t id = 0;
    LocalPlan local_plan;
    std::vector<DatasetDependency> inputs;
    std::vector<OperatorOutput> outputs;
};
struct DatasetExchange {
    uint32_t id = 0;
    uint32_t dataset_id = 0;
    ExchangeKind kind = ExchangeKind::Hash;
    uint32_t buckets = 1;
    uint32_t key_field = 0;
};
struct DatasetGraph {
    std::vector<SourceSnapshot> snapshots;
    uint32_t exchange_buckets = 1;
    PartitionRule hash_rule = PartitionRule::FileRoundRobin;
    std::vector<PartitionedDataset> datasets;
    uint32_t result_dataset = 0;
    uint32_t format_version = 1;
    std::vector<DatasetOperator> operators = {};
    std::vector<DatasetExchange> exchanges = {};
    std::string strategy_reason = {};
};

// Spark NarrowDependency.getParents(child): explicit mappings or identity.
// For HashExchange, mapping entries select fixed target buckets instead.
std::vector<uint32_t> dependency_parents(const DatasetDependency &dependency,
    uint32_t child_partition, const std::vector<uint32_t> &parent_partitions);
void validate_dataset_graph(const DatasetGraph &graph);

// Properties guaranteed by physical execution, not inferred from arbitrary SQL.
// Empty ordering means no ordering guarantee. A unary fragment may change its
// key, so consuming hash buckets alone does not promise hash output.
enum class DistributionKind { Unknown, Single, Hash };
struct DatasetProperties {
    DistributionKind output = DistributionKind::Unknown;
    uint32_t physical_blocks = 0;
    uint32_t buckets = 0;
    std::string hash_key;
    std::string hash_semantics;
    std::vector<std::string> ordering;
};
} // namespace cspark
