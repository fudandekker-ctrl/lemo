#pragma once
#include "cspark/master/adaptive_diagnostics.hpp"
#include "cspark/plan/logical.hpp"
#include "cspark/master/materialization.hpp"
#include <set>
#include "cspark/plan/physical_lowering.hpp"
#include "cspark/master/adaptive_options.hpp"

namespace cspark {
// Configure the existing result tasks to write table candidates. No new Stage,
// shuffle, or transaction commit is introduced. Target constraints are checked
// by the output writer, independently of the fragment's inferred nullability.
void plan_table_output(ExecutionPlan &plan, const Schema &target, bool count_matched_rows = false);

// Spark ShufflePartitionsUtil's contiguous, size-based read arrangement.
std::vector<uint32_t> coalesce_shuffle_boundaries(const std::vector<uint64_t> &sizes,
    uint64_t target_bytes, uint64_t minimum_bytes);

// Spark parallelism-first sizing, apportioned across independent read groups.
std::vector<uint32_t> coalesce_group_parallelism(const std::vector<uint64_t> &group_bytes, uint32_t parallelism);
std::vector<uint64_t> coalesce_shuffle_targets(const std::vector<uint64_t> &group_bytes,
    uint64_t advisory_bytes, uint64_t minimum_bytes, uint32_t parallelism);

struct AdaptiveSourceBinding {
    uint32_t stage = 0;
    uint64_t generation = 0;
    std::vector<TaskIdentity> selected;
};
struct AdaptiveResultPlan {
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
    AdaptiveRule rule = AdaptiveRule::Coalesce;
    // With a validated runtime input, generation moves plan into this snapshot.
    // Standalone planning keeps the public value plan for independent checking.
    std::shared_ptr<const ExecutionPlanSnapshot> snapshot;
};
// Live admission exposes no mutable computation graph. Copying a revision only
// shares the immutable version and copies its small declared-change metadata.
struct AdaptivePlanRevision {
    std::shared_ptr<const ExecutionPlanSnapshot> snapshot;
    std::vector<uint32_t> revised_stages;
    AdaptiveRule rule = AdaptiveRule::Coalesce;
    const ExecutionPlan &plan() const { return snapshot->plan(); }
};
// Pure planning from a complete selected materialization. Does not publish a
// new runtime plan or authorize reuse; the caller must fence installation in the live query.
std::optional<AdaptiveResultPlan> coalesce_stage_partitions(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &producer, uint64_t target_bytes = 64ULL * 1024 * 1024,
    const ValidatedAdaptivePlan *validated = nullptr, uint32_t parallelism = 1,
    uint64_t minimum_bytes = 1024 * 1024);
// General Shuffle read groups. Independent groups are revised from their own
// selected source; compatible two-input groups use both complete snapshots.
std::optional<AdaptiveResultPlan> coalesce_shuffle_reads(const ExecutionPlan &, uint32_t stage,
    const Materialization &, const Materialization *secondary = nullptr,
    uint64_t target_bytes = 64ULL * 1024 * 1024, std::string *reason = nullptr,
    const ValidatedAdaptivePlan *validated = nullptr, uint32_t parallelism = 1,
    uint64_t minimum_bytes = 1024 * 1024);
// Select current Shuffle read coalescing; the caller fences unstarted tasks
// and installs the validated revision in memory.
std::optional<AdaptiveResultPlan> select_adaptive_plan(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization *right, AdaptiveOptimizationOptions options = {},
    AdaptiveDecisionDiagnostic *diagnostic = nullptr, const ValidatedAdaptivePlan *validated = nullptr);
// Frozen physical contracts and native regions outlive lowering. There is no
// selected-output state here; every candidate consumes fresh live materializations.
struct AdaptivePhysicalRegion {
    std::optional<physical::FragmentRequest> request; // Cartesian splits reuse the frozen fragment.
    NativeTaskFragment original;
    std::vector<NativeHashKey> keys;
    bool ordinary_join = false;
    std::optional<std::array<uint32_t,2>> cartesian_ports = {};
};
struct AdaptivePhysicalPlan {
    std::shared_ptr<const physical::PreparedPhysicalPlan> prepared;
    std::map<uint32_t, AdaptivePhysicalRegion> regions;
    physical::NativeFragmentFactory encode;
    std::function<std::optional<uint32_t>(physical::JoinType,
        const std::array<uint32_t,2> &,const std::array<std::optional<uint64_t>,2> &,uint64_t)> select_broadcast;
};
std::optional<AdaptiveResultPlan> replan_physical_stage(const AdaptivePhysicalPlan &,
    const ExecutionPlan &, uint32_t, const Materialization &, const Materialization &,
    const AdaptiveOptimizationOptions &, const ValidatedAdaptivePlan *validated = nullptr,
    AdaptiveDecisionDiagnostic *diagnostic = nullptr);
} // namespace cspark
