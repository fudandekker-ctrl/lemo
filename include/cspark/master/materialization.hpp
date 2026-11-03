#pragma once
#include "cspark/master/plan_comparison.hpp"
#include "cspark/master/aqe_telemetry.hpp"

#include "cspark/master/stage_statistics.hpp"
#include <set>

namespace cspark {

struct MaterializedBlock {
    TaskIdentity producer;
    OutputFile output;
};
struct Materialization {
    uint64_t generation = 0;
    StageStatistics statistics;
    std::vector<MaterializedBlock> blocks;
    size_t retained_bytes = 0; // Snapshot budget, computed once while building.
};
// Private derived materialization cache; OutputTracker owns selection and invalidation.
class MaterializationState {
    friend class OutputTracker;
    MaterializationState(const ExecutionPlan &plan, std::string query, std::string plan_sha256);
    MaterializationState(std::shared_ptr<const ExecutionPlanSnapshot> plan, std::string query, std::string plan_sha256);
    // Immutable validated definition shared by output checks and statistics.
    // Borrow only within the serialized control turn; AQE replacement invalidates references.
    const ExecutionPlan &plan() const noexcept { return plan_->plan(); }
    const Materialization &build(uint32_t dataset, const std::vector<ResultManifest> &selected);
    void discard(uint32_t dataset);
    const Materialization *ready(uint32_t dataset) const;
    std::shared_ptr<const Materialization> snapshot(uint32_t dataset) const;
    void replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages, AqeTelemetry *telemetry = nullptr,
        const ValidatedAdaptivePlan *validated = nullptr);
    // Uses only this owner's fixed plan; never revalidates the whole query graph.
    StageStatistics summarize_selected(uint32_t dataset, const std::vector<ResultManifest> &selected) const;
    // Immutable definition shared with the active query revision. Output facts
    // and invalidation remain private to OutputTracker.
    std::shared_ptr<const ExecutionPlanSnapshot> plan_;
    std::string query_, digest_;
    std::map<uint32_t, uint64_t> generations_;
    std::map<uint32_t, std::shared_ptr<const Materialization>> ready_;
};

} // namespace cspark
