#pragma once

#include "cspark/plan/plan.hpp"

namespace cspark {

// Immutable computation definition. IDs are query-local and survive task expansion.
enum class DependencyKind { Narrow, HashExchange, Gather };
struct DatasetDependency {
    uint32_t dataset_id = 0;
    DependencyKind kind = DependencyKind::Narrow;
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
};
struct DatasetGraph {
    std::vector<SourceSnapshot> snapshots;
    uint32_t exchange_buckets = 1;
    PartitionRule hash_rule = PartitionRule::FileRoundRobin;
    std::vector<PartitionedDataset> datasets;
    uint32_t result_dataset = 0;
};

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
DatasetProperties dataset_properties(const DatasetGraph &graph, uint32_t dataset);

// One source partition per pinned file/object (including an explicit empty source).
PartitionedDataset source_dataset(uint32_t id, const Schema &input, const Schema &output,
    const std::string &sql, const std::vector<PlanInput> &sources, const std::string &hash_key = {});
// Hash: one consumer per bucket; Gather: one consumer reads all parent outputs;
// Narrow: each parent partition maps to exactly one child partition.
PartitionedDataset dependent_dataset(uint32_t id, const PartitionedDataset &parent,
    DependencyKind dependency, uint32_t buckets, const Schema &output, const std::string &sql,
    const std::vector<std::vector<uint32_t>> &read_sets = {});
// Validates dependency semantics before expanding to the existing recovery protocol.
ExecutionPlan compile_dataset_graph(const DatasetGraph &graph);

} // namespace cspark
