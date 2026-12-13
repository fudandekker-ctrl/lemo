#pragma once
#include "lemo/plan/physical_lowering.hpp"
#include <array>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <vector>

namespace lemo {
class AdaptiveMaterializationObserver;
class AdaptiveControllerContext;
// Frozen physical contracts and native regions outlive lowering. There is no
// selected-output state here; every candidate consumes fresh live materializations.
struct AdaptivePhysicalRegion {
    std::optional<physical::FragmentRequest> request; // Cartesian splits reuse the frozen fragment.
    NativeTaskFragment original;
    std::vector<NativeHashKey> keys;
    bool ordinary_join = false;
    std::optional<std::array<uint32_t,2>> cartesian_ports = {};
};
// Query-local compile permissions for the existing contiguous read-coalesce
// rule. The compiler proves actual source-origin eligibility before declaring
// groups. No selected output, generation or mutable runtime plan lives here.
struct AdaptiveShuffleReadPolicy {
    bool enabled = false;
    bool coalesce = false;
    bool parallelism_first = false;
    uint64_t advisory_bytes = 0;
    uint64_t minimum_bytes = 0;
    std::map<uint32_t, std::vector<PhysicalShuffleReadGroup>> groups;
    // Source-owned intermediate domains and aligned dual-input Result domains.
    std::map<uint32_t, std::vector<PhysicalShuffleReadGroup>> source_groups;
    // Share the mandatory original-definition evidence, rather than retaining
    // a second graph or serializing it to manufacture another identity.
    std::shared_ptr<const ExecutionPlanValidation> definition;
};
// Initial admission only. A later validated revision legitimately changes the
// read domain; its generation/revision fences remain owned by runtime state.
void validate_adaptive_shuffle_read_policy(const ExecutionPlan &, const AdaptiveShuffleReadPolicy &);
struct AdaptivePhysicalPlan {
    std::map<uint32_t, AdaptivePhysicalRegion> regions;
    physical::NativeFragmentFactory encode;
    std::function<std::optional<uint32_t>(const physical::NodeDescription &,
        const physical::JoinSpec &, const physical::JoinInputEstimates &, uint64_t)> select_equi_join;
    // Absent for existing compiler paths. A present policy is closed to its
    // registered read domains and cannot enable other adaptive rule families.
    std::optional<AdaptiveShuffleReadPolicy> shuffle_read_policy;
    // Immutable factory only: compiled-query replay creates a fresh host/cells.
    std::function<std::unique_ptr<AdaptiveMaterializationObserver>(
        std::shared_ptr<const ExecutionPlanSnapshot>, std::shared_ptr<const AdaptiveControllerContext>)> materialization_observer;
};
} // namespace lemo
