#pragma once
#include "cspark/plan/bound_plan.hpp"
#include "cspark/plan/dataset.hpp"

namespace cspark {
// Pack whole local files by stored bytes plus an estimated per-file open cost.
// Adapter metadata supports remote objects without master-side filesystem probes.
// Unknown sizes stay in dedicated partitions; this does not split files.
std::vector<std::vector<PlanInput>> group_source_inputs(const std::vector<PlanInput> &inputs,
    uint64_t target_bytes = 128ULL * 1024 * 1024, uint64_t open_cost_bytes = 4ULL * 1024 * 1024,
    const std::map<std::string, TableStatistics> &file_statistics = {});
// Physical planning belongs to compute-master; plan/ contains shared values and validation.
// Source resolution belongs to the caller. Exact snapshot/schema checks precede lowering.
DatasetGraph build_bound_graph(const BoundPlan &plan, const TableCatalog &pinned_sources, uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Shuffle);

ExecutionPlan lower_bound_plan(const BoundPlan &plan, const TableCatalog &pinned_sources, uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Shuffle);

ExecutionPlan lower_logical_plan(const LogicalPlan &plan, uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Shuffle);
DatasetGraph build_logical_graph(const LogicalPlan &plan, uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Shuffle);

ExecutionPlan scan_plan(const std::vector<std::filesystem::path> &inputs, uint32_t partitions = 2);
// A nonempty map_sql explicitly requests the legacy custom-SQL contract.
ExecutionPlan aggregate_plan(const std::vector<std::filesystem::path> &inputs,
                             uint32_t partitions = 2, const std::string &map_sql = {});
ExecutionPlan inner_join_plan(const std::vector<std::filesystem::path> &left,
                              const std::vector<std::filesystem::path> &right, uint32_t partitions = 2);

// Explicit old-format constructors for saved SQL contracts and compatibility
// fixtures. Ordinary entry points above construct typed graphs.
namespace legacy {
ExecutionPlan scan_plan(const std::vector<std::filesystem::path> &inputs, uint32_t partitions = 2);
ExecutionPlan aggregate_plan(const std::vector<std::filesystem::path> &inputs,
    uint32_t partitions = 2, const std::string &map_sql = {});
ExecutionPlan inner_join_plan(const std::vector<std::filesystem::path> &left,
    const std::vector<std::filesystem::path> &right, uint32_t partitions = 2);
}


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
ExecutionPlan compile_typed_dataset_graph(const DatasetGraph &graph);

} // namespace cspark
