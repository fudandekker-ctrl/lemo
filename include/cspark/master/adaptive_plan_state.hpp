#pragma once
#include "cspark/master/plan_comparison.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/master/planning.hpp"

namespace cspark {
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
    private:
        friend class AdaptivePlanState;
        PreparedRevision(const AdaptivePlanState *owner, AdaptivePlanRevision revision,
            ValidatedAdaptivePlan proof, uint64_t bytes, uint32_t base_revision)
            : owner_(owner), revision_(std::move(revision)), proof_(std::move(proof)),
              bytes_(bytes), base_revision_(base_revision) {}
        const AdaptivePlanState *owner_;
        AdaptivePlanRevision revision_;
        ValidatedAdaptivePlan proof_;
        uint64_t bytes_;
        uint32_t base_revision_;
    };

    AdaptivePlanState(const ExecutionPlan &original, std::string query);
    explicit AdaptivePlanState(std::shared_ptr<const ExecutionPlanSnapshot> original);
    ValidatedAdaptivePlan validated_plan() const { return {current_state_, previous_state_ ? previous_state_ : current_state_, computations_}; }
    // Build and admit a candidate without changing the installed revision or budget.
    std::optional<PreparedRevision> prepare_revision(const ExecutionPlan &current,
        uint32_t stage, const Materialization &source, const Materialization *secondary,
        const AdaptiveOptimizationOptions &options, AdaptiveDecisionDiagnostic *diagnostic,
        const AdaptivePhysicalPlan *physical, const std::function<bool(AdaptivePlanRevision)> &admit,
        const AdaptiveShuffleStatistics *statistics = nullptr) const;
    // Install on the same serialized control turn. The callback must not
    // prepare or commit another revision. Publication after it returns cannot throw.
    void commit_revision(PreparedRevision prepared,
        const std::function<void(const PreparedRevision &)> &install);
private:
    std::string query_, original_sha256_;
    std::shared_ptr<const ExecutionPlanSnapshot> current_state_, previous_state_;
    std::vector<uint32_t> computations_;
    uint64_t bytes_ = 0;
    uint32_t revisions_ = 0;
};
} // namespace cspark
