#pragma once
#include "lemo/compilation/adaptive_plan.hpp"
#include "lemo/compilation/adaptive_observer.hpp"
#include "lemo/compilation/adaptive_options.hpp"
#include "lemo/master/materialization.hpp"

namespace lemo {
// Replay a source-selected ordinary reducer layout against the compiler's
// certified read groups. No statistics/policy selection or runtime installation.
// Empty boundaries mean zero Tasks; [0,0] means one empty read Task. Both need
// actual zero-map input domains. Other boundaries must cover every reducer.
// definition must certify the baseline and changes only after complete typed
// validation succeeds; a refused proposal leaves both input owners unchanged.
std::shared_ptr<const ExecutionPlanSnapshot> replay_source_shuffle_read_boundaries(
    std::shared_ptr<const ExecutionPlanSnapshot>, const std::vector<SourceShuffleReadBoundaries> &,
    std::shared_ptr<const ExecutionPlanValidation> &definition,
    std::string *reason = nullptr);

// Spark ShufflePartitionsUtil's contiguous, size-based read arrangement.
std::vector<uint32_t> coalesce_shuffle_boundaries(const std::vector<uint64_t> &sizes,
    uint64_t target_bytes, uint64_t minimum_bytes);

// Spark parallelism-first sizing, apportioned across independent read groups.
std::vector<uint32_t> coalesce_group_parallelism(const std::vector<uint64_t> &group_bytes, uint32_t parallelism);
std::vector<uint64_t> coalesce_shuffle_targets(const std::vector<uint64_t> &group_bytes,
    uint64_t advisory_bytes, uint64_t minimum_bytes, uint32_t parallelism);

// Pure planning from a complete selected materialization. Does not publish a
// new runtime plan or authorize reuse; the caller must fence installation in the live query.
// General Shuffle read groups. Independent groups are revised from their own
// selected source; compatible two-input groups use both complete snapshots.
std::optional<AdaptiveResultPlan> coalesce_shuffle_reads(const ExecutionPlan &, uint32_t stage,
    const Materialization &, const Materialization *secondary = nullptr,
    uint64_t target_bytes = 64ULL * 1024 * 1024, std::string *reason = nullptr,
    const ValidatedAdaptivePlan *validated = nullptr, uint32_t parallelism = 1,
    uint64_t minimum_bytes = 1024 * 1024, const AdaptiveShuffleStatistics *statistics = nullptr);
// Native lowering of source-decided full reducer intervals. Returns no candidate
// for unsupported/non-reducing domains; invalid boundaries/evidence throw.
// Original query identity is explicit after an earlier installed revision;
// omitted original means base is the original definition.
// An ordinary row-local, Partial or grouped Hash/Sort Final consumer repairs its next full-map
// input domain on a serial Hash chain. Each revision
// preserves downstream computation/Task count. Never selects boundaries or installs.
std::optional<AdaptiveResultPlan> coalesce_shuffle_reads_to_boundaries(
    std::shared_ptr<const ExecutionPlanSnapshot>, uint32_t stage,
    const Materialization &, const std::vector<uint32_t> &boundaries,
    std::shared_ptr<const ExecutionPlanSnapshot> original = {});
// Select current Shuffle read coalescing; the caller fences unstarted tasks
// and installs the validated revision in memory.
std::optional<AdaptiveResultPlan> select_adaptive_plan(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization *right, AdaptiveOptimizationOptions options = {},
    AdaptiveDecisionDiagnostic *diagnostic = nullptr, const ValidatedAdaptivePlan *validated = nullptr,
    const AdaptiveShuffleStatistics *statistics = nullptr);
std::optional<AdaptiveResultPlan> replan_physical_stage(const AdaptivePhysicalPlan &,
    const ExecutionPlan &, uint32_t, const Materialization &, const Materialization &,
    const AdaptiveOptimizationOptions &, const ValidatedAdaptivePlan *validated = nullptr,
    AdaptiveDecisionDiagnostic *diagnostic = nullptr);
} // namespace lemo
