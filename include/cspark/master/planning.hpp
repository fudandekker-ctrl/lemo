#pragma once
#include "cspark/master/adaptive_diagnostics.hpp"
#include "cspark/plan/logical.hpp"
#include "cspark/plan/native_adaptive.hpp"
#include "cspark/master/materialization.hpp"
#include <set>
#include "cspark/master/adaptive_options.hpp"

namespace cspark {
// Configure the existing result tasks to write table candidates. No new Stage,
// shuffle, or transaction commit is introduced. Target constraints are checked
// by the output writer, independently of the fragment's inferred nullability.
void plan_table_output(ExecutionPlan &plan, const Schema &target);

// Spark ShufflePartitionsUtil's contiguous, size-based read arrangement.
std::vector<uint32_t> coalesce_shuffle_boundaries(const std::vector<uint64_t> &sizes,
    uint64_t target_bytes, uint64_t minimum_bytes);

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
// new runtime plan or authorize reuse; the caller must fence installation in the live query.
std::optional<CoalescedResultPlan> coalesce_result_partitions(const ExecutionPlan &plan,
    const Materialization &producer, uint64_t target_bytes = 64ULL * 1024 * 1024);
std::optional<CoalescedResultPlan> coalesce_stage_partitions(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &producer, uint64_t target_bytes = 64ULL * 1024 * 1024);
// General Shuffle read groups. Independent groups are revised from their own
// selected source; compatible two-input groups use both complete snapshots.
std::optional<CoalescedResultPlan> coalesce_shuffle_reads(const ExecutionPlan &, uint32_t stage,
    const Materialization &, const Materialization *secondary = nullptr,
    uint64_t target_bytes = 64ULL * 1024 * 1024, std::string *reason = nullptr);
// Paired Hash Join candidate; activation requires supplying both source
// materializations to the live plan owner for generation/Attempt validation.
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
// denotes a unary consumer; the caller still fences unstarted tasks and installs in memory.
std::optional<CoalescedResultPlan> select_adaptive_plan(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization *right, AdaptiveOptimizationOptions options = {},
    AdaptiveDecisionDiagnostic *diagnostic = nullptr, const NativeAdaptiveInspector &inspector = {});
} // namespace cspark
