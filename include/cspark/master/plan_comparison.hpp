#pragma once
#include "cspark/plan/comparison.hpp"

namespace cspark {
// Only runtime owners can issue evidence. A proof retains its immutable version
// and computation-change domain even after the issuing writer advances/exits.
class ValidatedAdaptivePlan {
    friend class AdaptivePlanState;
    friend class MaterializationState;
    ValidatedAdaptivePlan(std::shared_ptr<const ExecutionPlanSnapshot> snapshot,
        std::shared_ptr<const ExecutionPlanSnapshot> base, const std::vector<uint32_t> &computations)
        : snapshot_(std::move(snapshot)), base_(std::move(base)), computations_(computations) {}
public:
    bool matches(const ExecutionPlan &plan, const std::string &query) const;
    const std::shared_ptr<const ExecutionPlanSnapshot> &snapshot() const { return snapshot_; }
private:
    std::shared_ptr<const ExecutionPlanSnapshot> snapshot_, base_;
    std::vector<uint32_t> computations_;
};
namespace adaptive_comparison_detail = plan_comparison_detail;
inline bool same_adaptive_plan(const ExecutionPlan &a, const ExecutionPlan &b) {
    return adaptive_comparison_detail::Comparison::same(a, b);
}
inline bool ValidatedAdaptivePlan::matches(const ExecutionPlan &plan, const std::string &query) const {
    return query == snapshot_->query() &&
        (&plan == &snapshot_->plan() || same_adaptive_plan(plan,snapshot_->plan()));
}
} // namespace cspark
