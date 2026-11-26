#pragma once
#include "lemo/master/plan_comparison.hpp"

#include "lemo/master/stage_statistics.hpp"
#include <set>
#include <memory>

namespace lemo {

// Accepted, payload-free Shuffle outputs, indexed by port and bucket.
class EmptyShuffleBuckets {
public:
    struct Port {
        uint32_t buckets = 0, count = 0;
        std::vector<uint64_t> words;
    };
    bool contains(uint32_t port, uint32_t bucket) const;
    const auto &ports() const { return ports_; }
    void validate_layout(const TaskSpec &spec, const ResultManifest &materialized) const;
private:
    friend class OutputTracker;
    std::map<uint32_t, Port> ports_;
};

// Read-only flattened view of outputs with payload metadata. One shared manifest per producer; block metadata is
// borrowed from OutputTracker's immutable selected record, never duplicated.
struct MaterializedBlock {
    const TaskIdentity &producer;
    const OutputFile &output;
};
class MaterializedBlocks {
public:
    using Producers = std::vector<std::shared_ptr<const ResultManifest>>;
    Producers producers;
    const EmptyShuffleBuckets *empty_buckets(uint32_t task) const;
    bool is_empty(uint32_t task, uint32_t port, uint32_t bucket) const;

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
private:
    friend class MaterializationState;
    friend class OutputTracker;
    std::map<uint32_t, std::shared_ptr<const EmptyShuffleBuckets>> empty_;
};
struct Materialization {
    uint64_t generation = 0;
    StageStatistics statistics;
    MaterializedBlocks blocks;
    size_t retained_bytes = 0; // Shared diagnostic snapshot budget.
};
// Recheck complete compact or dense selected layouts and statistics for AQE.
StageStatistics summarize_materialized_stage(const ExecutionPlan &plan, const Materialization &materialization,
    const ValidatedAdaptivePlan *validated = nullptr);

// Private derived materialization cache; OutputTracker owns selection and invalidation.
class MaterializationState {
    friend class OutputTracker;
    MaterializationState(const ExecutionPlan &plan, std::string query, std::string plan_sha256);
    MaterializationState(std::shared_ptr<const ExecutionPlanSnapshot> plan, std::string query, std::string plan_sha256);
    // Immutable validated definition shared by output checks and statistics.
    // Borrow only within the serialized control turn; AQE replacement invalidates references.
    const ExecutionPlan &plan() const noexcept { return plan_->plan(); }
    const Materialization &build(uint32_t dataset, const MaterializedBlocks &selected);
    void discard(uint32_t dataset);
    const Materialization *ready(uint32_t dataset) const;
    std::shared_ptr<const Materialization> snapshot(uint32_t dataset) const;
    void replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages,
        const ValidatedAdaptivePlan *validated = nullptr);
    void replace_unstarted_graph(const ValidatedAdaptivePlan &, const std::vector<uint32_t> &revised);
    // Uses only this owner's fixed plan; never revalidates the whole query graph.
    StageStatistics summarize_selected(uint32_t dataset, const MaterializedBlocks &selected) const;
    // Immutable definition shared with the active query revision. Output facts
    // and invalidation remain private to OutputTracker.
    std::shared_ptr<const ExecutionPlanSnapshot> plan_;
    std::string query_, digest_;
    std::map<uint32_t, uint64_t> generations_;
    std::map<uint32_t, std::shared_ptr<const Materialization>> ready_;
};

} // namespace lemo
