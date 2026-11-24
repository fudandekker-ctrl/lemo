// Owner-local stage cache. The initializer is borrowed for get(), never stored.
#pragma once
#include "cspark/catalyst/analysis/planning_failure.hpp"
#include "cspark/common/cancelled.hpp"
#include <new>

namespace cspark::catalyst {
template<class T> class PlanningStageState final {
public:
    PlanningStageState() = default;
    PlanningStageState(const PlanningStageState &) = delete;
    PlanningStageState &operator=(const PlanningStageState &) = delete;
    template<class F> execution::PlanningBorrow<const T> get(F &&initialize) const {
        auto access = execution::CurrentAccess::get();
        if (!ready_) {
            // Publish only after all fallible initialization/member validation.
            // bad_alloc and cancellation preserve the uninitialized state.
            try {
                auto value = std::forward<F>(initialize)();
                auto stored = access.member(value);
                value_ = stored;
                ready_ = true;
            } catch (const std::bad_alloc &) { throw; }
            catch (const cspark::Cancelled &) { throw; }
            catch (...) {
                auto failure = PlanningFailure::capture_current(access);
                failure_ = access.member(failure);
                ready_ = true;
            }
        }
        if (failure_) PlanningFailure::rethrow(access, access.local(failure_));
        return access.local(value_);
    }
    void Trace(cppgc::Visitor *visitor) const {
        visitor->Trace(value_);
        visitor->Trace(failure_);
    }
private:
    mutable cppgc::Member<const T> value_;
    mutable cppgc::Member<const PlanningFailure> failure_;
    mutable bool ready_ = false;
};
} // namespace cspark::catalyst
