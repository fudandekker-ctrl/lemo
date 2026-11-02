#pragma once
#include "cspark/master/plan_comparison.hpp"
#include "cspark/master/aqe_telemetry.hpp"

#include "cspark/master/stage_statistics.hpp"
#include <set>
#include <tuple>

namespace cspark {

struct MaterializedBlock {
    TaskIdentity producer;
    OutputFile output;
};
struct Materialization {
    uint64_t generation = 0;
    StageStatistics statistics;
    std::vector<MaterializedBlock> blocks;
};
// Output-tracker runtime state, separate from the immutable compute graph.
// Caller supplies only checked selected manifests, never failed attempt output.
class MaterializationState {
public:
    MaterializationState(const ExecutionPlan &plan, std::string query, std::string plan_sha256);
    // Owned, codec-validated definition shared by output checks and statistics.
    // Borrow only within the serialized control turn; AQE replacement invalidates references.
    const ExecutionPlan &plan() const noexcept { return plan_; }
    const Materialization &commit(uint32_t dataset, const std::vector<ResultManifest> &selected);
    // Exact identity match prevents stale failures from invalidating a replacement.
    bool invalidate(const TaskIdentity &producer);
    const Materialization *ready(uint32_t dataset) const;
    void replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages, AqeTelemetry *telemetry = nullptr,
        const ValidatedAdaptivePlan *validated = nullptr);
private:
    // Uses only this owner's fixed plan; never revalidates the whole query graph.
    StageStatistics summarize_selected(uint32_t dataset, const std::vector<ResultManifest> &selected) const;
    // Independent decoded state (or the writer's private decoded revision).
    // No caller-owned mutable expression aliases enter this snapshot.
    ExecutionPlan plan_;
    std::string query_, digest_;
    std::map<uint32_t, uint64_t> generations_;
    std::map<uint32_t, Materialization> ready_;
    std::map<std::pair<uint32_t, uint32_t>, uint32_t> latest_attempts_;
    std::set<std::tuple<uint32_t, uint32_t, uint32_t>> invalidated_;
};

} // namespace cspark
