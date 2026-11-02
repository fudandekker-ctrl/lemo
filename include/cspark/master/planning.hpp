#pragma once
#include "cspark/master/adaptive_diagnostics.hpp"
#include "cspark/plan/logical.hpp"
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
};
// Pure planning from a complete selected materialization. Does not publish a
// new runtime plan or authorize reuse; the caller must fence installation in the live query.
std::optional<CoalescedResultPlan> coalesce_stage_partitions(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &producer, uint64_t target_bytes = 64ULL * 1024 * 1024);
// General Shuffle read groups. Independent groups are revised from their own
// selected source; compatible two-input groups use both complete snapshots.
std::optional<CoalescedResultPlan> coalesce_shuffle_reads(const ExecutionPlan &, uint32_t stage,
    const Materialization &, const Materialization *secondary = nullptr,
    uint64_t target_bytes = 64ULL * 1024 * 1024, std::string *reason = nullptr);
// Select current Shuffle read coalescing; the caller fences unstarted tasks
// and installs the validated revision in memory.
std::optional<CoalescedResultPlan> select_adaptive_plan(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization *right, AdaptiveOptimizationOptions options = {},
    AdaptiveDecisionDiagnostic *diagnostic = nullptr);
} // namespace cspark
