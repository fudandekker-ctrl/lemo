#pragma once
#include "lemo/compilation/adaptive_diagnostics.hpp"
#include "lemo/plan/plan.hpp"
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace lemo {
struct Materialization;
struct NativeJobCompilation;
struct SourceShuffleReadBoundaries {
    uint32_t stage = 0, group = 0;
    std::vector<uint32_t> boundaries;
};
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
// Candidate produced by the source controller, with the exact EP base and
// selected materialization snapshots used to make the decision. Runtime owners
// authenticate these pointers again; they are not new output-selection proofs.
struct SourceAdaptiveRevision {
    std::shared_ptr<const ExecutionPlanSnapshot> base;
    AdaptiveResultPlan decision;
    std::vector<uint32_t> changed_computations;
    std::vector<std::shared_ptr<const Materialization>> sources;
    // SourceReplan only: exact old Stage IDs absent from the next version.
    // Retirement never authorizes changing an attempted or materialized Stage.
    std::vector<uint32_t> retired_stages = {};
    // SourceReplan only. Graph-free native Stage witnesses for this exact
    // candidate; the running action keeps its original callbacks and listener.
    std::shared_ptr<const NativeJobCompilation> native_job;
};
// Live admission exposes no mutable computation graph. Copying a revision only
// shares the immutable version and copies its small declared-change metadata.
struct AdaptivePlanRevision {
    std::shared_ptr<const ExecutionPlanSnapshot> snapshot;
    std::vector<uint32_t> revised_stages;
    AdaptiveRule rule = AdaptiveRule::Coalesce;
    std::vector<uint32_t> retired_stages = {};
    std::shared_ptr<const NativeJobCompilation> native_job;
    const ExecutionPlan &plan() const { return snapshot->plan(); }
};
} // namespace lemo
