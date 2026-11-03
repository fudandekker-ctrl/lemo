#pragma once
#include "cspark/master/plan_comparison.hpp"
#include "cspark/master/aqe_telemetry.hpp"

#include "cspark/master/stage_statistics.hpp"
#include <set>
#include <memory>

namespace cspark {

// Read-only flattened view. One shared manifest per producer; block metadata is
// borrowed from OutputTracker's immutable selected record, never duplicated.
struct MaterializedBlock {
    const TaskIdentity &producer;
    const OutputFile &output;
};
class MaterializedBlocks {
public:
    using Producers = std::vector<std::shared_ptr<const ResultManifest>>;
    Producers producers;
    class Iterator {
    public:
        Iterator(const Producers *values, size_t producer, size_t output = 0)
            : values_(values), producer_(producer), output_(output) { skip_empty(); }
        MaterializedBlock operator*() const {
            const auto &manifest = *values_->at(producer_);
            return {manifest.identity, manifest.outputs.at(output_)};
        }
        Iterator &operator++() { ++output_; skip_empty(); return *this; }
        bool operator!=(const Iterator &other) const {
            return values_ != other.values_ || producer_ != other.producer_ || output_ != other.output_;
        }
    private:
        void skip_empty() {
            while (producer_ < values_->size() && output_ == values_->at(producer_)->outputs.size()) {
                ++producer_; output_ = 0;
            }
        }
        const Producers *values_;
        size_t producer_, output_;
    };
    Iterator begin() const { return {&producers, 0}; }
    Iterator end() const { return {&producers, producers.size()}; }
    size_t size() const {
        size_t count = 0;
        for (const auto &producer : producers) count += producer->outputs.size();
        return count;
    }
};
struct Materialization {
    uint64_t generation = 0;
    StageStatistics statistics;
    MaterializedBlocks blocks;
    size_t retained_bytes = 0; // Shared diagnostic snapshot budget.
};
// Private derived materialization cache; OutputTracker owns selection and invalidation.
class MaterializationState {
    friend class OutputTracker;
    MaterializationState(const ExecutionPlan &plan, std::string query, std::string plan_sha256);
    MaterializationState(std::shared_ptr<const ExecutionPlanSnapshot> plan, std::string query, std::string plan_sha256);
    // Immutable validated definition shared by output checks and statistics.
    // Borrow only within the serialized control turn; AQE replacement invalidates references.
    const ExecutionPlan &plan() const noexcept { return plan_->plan(); }
    const Materialization &build(uint32_t dataset, const MaterializedBlocks::Producers &selected);
    void discard(uint32_t dataset);
    const Materialization *ready(uint32_t dataset) const;
    std::shared_ptr<const Materialization> snapshot(uint32_t dataset) const;
    void replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages, AqeTelemetry *telemetry = nullptr,
        const ValidatedAdaptivePlan *validated = nullptr);
    // Uses only this owner's fixed plan; never revalidates the whole query graph.
    StageStatistics summarize_selected(uint32_t dataset, const MaterializedBlocks::Producers &selected) const;
    // Immutable definition shared with the active query revision. Output facts
    // and invalidation remain private to OutputTracker.
    std::shared_ptr<const ExecutionPlanSnapshot> plan_;
    std::string query_, digest_;
    std::map<uint32_t, uint64_t> generations_;
    std::map<uint32_t, std::shared_ptr<const Materialization>> ready_;
};

} // namespace cspark
