#pragma once
#include "lemo/adaptive/validated_plan.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/adaptive/native_planning.hpp"
#include <set>

namespace lemo {
struct Materialization;
struct AdaptivePhysicalPlan;
struct AdaptiveOptimizationOptions;
// Live query authority: validates adaptive revisions without recovery records.
class AdaptivePlanState {
public:
    class PreparedRevision {
    public:
        PreparedRevision(PreparedRevision &&) noexcept = default;
        const AdaptivePlanRevision &revision() const noexcept { return revision_; }
        const ValidatedAdaptivePlan &proof() const noexcept { return proof_; }
        // Count distinct selected writers, not logical read occurrences.
        std::size_t fragment_source_count() const noexcept {
            return fragment_read_ ? source_fences_.size() : 0;
        }
        const Materialization *fragment_source(uint32_t stage) const noexcept {
            if (fragment_read_) for (const auto &fence : source_fences_)
                if (fence.stage == stage) return fence.source.get();
            return nullptr;
        }
    private:
        friend class AdaptivePlanState;
        PreparedRevision(const AdaptivePlanState *owner, AdaptivePlanRevision revision,
            ValidatedAdaptivePlan proof, uint64_t bytes, uint32_t base_revision)
            : owner_(owner), revision_(std::move(revision)), proof_(std::move(proof)),
              bytes_(bytes), base_revision_(base_revision), retired_stage_ids_(owner->retired_stage_ids_) {}
        const AdaptivePlanState *owner_;
        AdaptivePlanRevision revision_;
        ValidatedAdaptivePlan proof_;
        uint64_t bytes_;
        uint32_t base_revision_;
        struct SourceFence {
            std::shared_ptr<const Materialization> source;
            uint32_t stage;
            uint64_t generation;
            std::vector<TaskIdentity> selected;
        };
        std::vector<SourceFence> source_fences_;
        bool fragment_read_ = false;
        // Prepared before installation so publication never allocates.
        std::set<uint32_t> retired_stage_ids_;
    };

    AdaptivePlanState(const ExecutionPlan &original, std::string query);
    explicit AdaptivePlanState(std::shared_ptr<const ExecutionPlanSnapshot> original);
    ValidatedAdaptivePlan validated_plan() const {
        return {current_state_, previous_state_ ? previous_state_ : current_state_, computations_,
            graph_replacement_, retired_stages_};
    }
    // Build and admit a candidate without changing the installed revision or budget.
    std::optional<PreparedRevision> prepare_revision(const ExecutionPlan &current,
        uint32_t stage, const Materialization &source, const Materialization *secondary,
        const AdaptiveOptimizationOptions &options, AdaptiveDecisionDiagnostic *diagnostic,
        const AdaptivePhysicalPlan *physical, const std::function<bool(AdaptivePlanRevision)> &admit,
        const AdaptiveShuffleStatistics *statistics = nullptr) const;
    std::optional<PreparedRevision> prepare_fragment_coalesce(uint32_t stage,
        std::shared_ptr<const Materialization> source, std::shared_ptr<const Materialization> secondary,
        const AdaptiveOptimizationOptions &options, AdaptiveDecisionDiagnostic *diagnostic,
        const std::function<bool(AdaptivePlanRevision)> &admit) const;
    using CurrentMaterialization = std::function<std::shared_ptr<const Materialization>(uint32_t)>;
    std::optional<PreparedRevision> prepare_source_revision(SourceAdaptiveRevision,
        const CurrentMaterialization &, const std::function<bool(AdaptivePlanRevision)> &admit,
        AdaptiveDecisionDiagnostic * = nullptr) const;
    // Install on the same serialized control turn. The callback must not
    // prepare or commit another revision. Publication after it returns cannot throw.
    void commit_revision(PreparedRevision prepared,
        const std::function<void(const PreparedRevision &)> &install,
        const CurrentMaterialization &current_source = {});
private:
    std::string query_, original_sha256_;
    std::shared_ptr<const ExecutionPlanSnapshot> current_state_, previous_state_;
    std::vector<uint32_t> computations_;
    bool graph_replacement_ = false;
    std::vector<uint32_t> retired_stages_;
    std::set<uint32_t> retired_stage_ids_;
    uint64_t bytes_ = 0;
    uint32_t revisions_ = 0;
};
} // namespace lemo
