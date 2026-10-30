#pragma once
#include "cspark/master/adaptive_diagnostics.hpp"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/plan/rdd.hpp"
#include "cspark/plan/native_scan.hpp"
#include "cspark/plan/native_join.hpp"
#include "cspark/plan/native_adaptive.hpp"
#include "cspark/master/materialization.hpp"
#include "cspark/master/relational_optimizer.hpp"
#include <set>
#include "cspark/master/adaptive_options.hpp"

namespace cspark {
// Fixed-source Auto policy; native bridge receives this via compile-only injection.
std::optional<NativeJoinDecision> select_native_join_build(const NativeJoinFacts &);
// Configure the existing result tasks to write table candidates. No new Stage,
// shuffle, or transaction commit is introduced. Target constraints are checked
// by the output writer, independently of the fragment's inferred nullability.
void plan_table_output(ExecutionPlan &plan, const Schema &target);

struct ScanPlanningOptions {
    uint64_t max_partition_bytes = 128ULL * 1024 * 1024;
    uint64_t open_cost_bytes = 4ULL * 1024 * 1024;
    uint32_t minimum_partitions = 0; // Hint; zero preserves fixed-size planning.
    void validate() const;
};
NativeScanPartitionPlan plan_source_partitions(const TableDefinition &source, const ScanPlanningOptions &options);
uint64_t scan_target_bytes(const std::vector<PlanInput> &inputs, const ScanPlanningOptions &options,
    const std::map<std::string, TableStatistics> &file_statistics = {});

struct AdaptiveSourceBinding {
    uint32_t stage = 0;
    uint64_t generation = 0;
    std::vector<TaskIdentity> selected;
};
struct CoalescedResultPlan {
    ExecutionPlan plan;
    uint32_t producer_stage = 0;
    uint64_t producer_generation = 0;
    std::string query_id, original_plan_sha256;
    std::vector<TaskIdentity> selected;
    // One entry per new consumer task, listing the original task IDs.
    std::vector<std::vector<uint32_t>> task_groups;
    uint64_t target_bytes = 64ULL * 1024 * 1024;
    uint32_t consumer_stage = 0;
    std::vector<uint32_t> revised_stages = {};
    std::optional<AdaptiveSourceBinding> secondary_source = {};
    bool broadcast_right = false;
    bool skew_left = false;
    bool skew_pair = false;
    bool skew_consumers = false;
};
// Pure planning from a complete selected materialization. Does not publish a
// new runtime plan or authorize reuse; the caller must fence/persist activation.
std::optional<CoalescedResultPlan> coalesce_result_partitions(const ExecutionPlan &plan,
    const Materialization &producer, uint64_t target_bytes = 64ULL * 1024 * 1024);
std::optional<CoalescedResultPlan> coalesce_stage_partitions(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &producer, uint64_t target_bytes = 64ULL * 1024 * 1024);
// Paired Hash Join candidate; activation requires supplying both source
// materializations to the journal for generation/Attempt validation.
std::optional<CoalescedResultPlan> coalesce_join_partitions(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization &right, uint64_t target_bytes = 64ULL * 1024 * 1024,
    const NativeAdaptiveInspector &inspector = {});
// Retains all task IDs, outputs and downstream topology. The Join must dominate
// the sole output through unary operators; aggregation/Exchange boundaries stay.
std::optional<CoalescedResultPlan> broadcast_join_partitions(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization &right, uint64_t max_bytes = 8ULL * 1024 * 1024,
    const NativeAdaptiveInspector &inspector = {});
std::optional<CoalescedResultPlan> split_skew_join_partitions(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization &right, uint64_t target_bytes = 64ULL * 1024 * 1024,
    const NativeAdaptiveInspector &inspector = {});
std::optional<CoalescedResultPlan> split_paired_skew_join_partitions(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization &right, uint64_t target_bytes = 64ULL * 1024 * 1024,
    const NativeAdaptiveInspector &inspector = {});
std::optional<CoalescedResultPlan> split_skew_join_with_consumers(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization &right, uint64_t target_bytes = 64ULL * 1024 * 1024,
    const NativeAdaptiveInspector &inspector = {});
// Pure ordered policy over existing validated transforms. A null right input
// denotes a unary consumer; the caller still fences unstarted tasks and persists.
std::optional<CoalescedResultPlan> select_adaptive_plan(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization *right, AdaptiveOptimizationOptions options = {},
    AdaptiveDecisionDiagnostic *diagnostic = nullptr, const NativeAdaptiveInspector &inspector = {});
// Pack whole local files by stored bytes plus an estimated per-file open cost.
// Adapter metadata supports remote objects without master-side filesystem probes.
// Unknown sizes stay in dedicated partitions; this does not split files.
std::vector<std::vector<PlanInput>> group_source_inputs(const std::vector<PlanInput> &inputs,
    uint64_t target_bytes = 128ULL * 1024 * 1024, uint64_t open_cost_bytes = 4ULL * 1024 * 1024,
    const std::map<std::string, TableStatistics> &file_statistics = {});
// Physical planning belongs to compute-master; plan/ contains shared values and validation.
// Source resolution belongs to the caller. Exact snapshot/schema checks precede lowering.
RDDGraph build_bound_rdds(const BoundPlan &plan, const TableCatalog &pinned_sources, uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Auto, ScanPlanningOptions scan = {});

ExecutionPlan lower_bound_plan(const BoundPlan &plan, const TableCatalog &pinned_sources, uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Auto, ScanPlanningOptions scan = {}, RelationalOptimizerOptions optimizer = {});

ExecutionPlan lower_logical_plan(const LogicalPlan &plan, uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Auto, ScanPlanningOptions scan = {});
RDDGraph build_logical_rdds(const LogicalPlan &plan, uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Auto, ScanPlanningOptions scan = {});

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


DatasetGraph build_bound_dataset(const BoundPlan &plan, const TableCatalog &pinned_sources,
    uint32_t partitions = 2, JoinStrategy strategy = JoinStrategy::Auto, ScanPlanningOptions scan = {});
DatasetGraph build_logical_dataset(const LogicalPlan &plan, uint32_t partitions = 2,
    JoinStrategy strategy = JoinStrategy::Auto, ScanPlanningOptions scan = {});
// Dataset physical preparation owns relation properties and satisfaction.
// RDD lowering checks these choices against the actual partition domains.
struct DatasetPhysicalProperties {
    uint32_t buckets = 0; // Zero means unknown; never inferred from source file count.
    std::set<uint32_t> hash_fields; // Alternative exact single-field keys, not a composite key.
    std::map<uint32_t, std::vector<uint32_t>> partition_hashes = {}; // Value descriptions, not guarantees.
};
struct DatasetInputChoice {
    bool satisfied = false;
    uint32_t buckets = 0;
};
struct DatasetPhysicalPreparation {
    std::string strategy_reason;
    std::map<uint32_t, DatasetPhysicalProperties> outputs;
    std::map<std::pair<uint32_t, uint32_t>, DatasetInputChoice> inputs;
};
DatasetPhysicalPreparation prepare_dataset_physical(const DatasetGraph &graph, uint32_t partitions);
RDDGraph plan_rdds(const DatasetGraph &graph, uint32_t partitions = 2, ScanPlanningOptions scan = {});
// Dataset physical preparation refined with concrete partition/source facts.
// Maps each existing Exchange to an equivalent compatible existing output.
std::map<uint32_t, uint32_t> prepare_exchange_reuse(const RDDGraph &graph);
ExecutionPlan compile_rdd_graph(const RDDGraph &graph);
} // namespace cspark
