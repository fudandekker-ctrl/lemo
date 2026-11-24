// Typed external facade over the same tracked PlanningFailure record.
#include "cspark/catalyst/extended_analysis_exception.hpp"
#include "cspark/catalyst/analysis/planning_failure_value.hpp"
#include "cspark/catalyst/analysis/planning_native_error.hpp"
#include "cspark/common/cancelled.hpp"
#include <typeinfo>
namespace cspark::catalyst {
namespace {
PlanningFailureHandle export_annotated_failure(const AnalysisException &error, LogicalPlan::Ptr plan) {
    auto access = execution::CurrentAccess::get();
    auto original = PlanningFailure::capture(access, std::make_exception_ptr(error));
    return PlanningFailure::export_handle(access, ExtendedAnalysisException::annotate(access, original, std::move(plan)));
}
}
execution::PlanningRoot<const LogicalPlan> PlanningFailureHandle::plan() const {
    if (!*this) return {};
    return owner().export_root([this](execution::PlanningOwnerAccess &access) {
        auto actual = local(access)->actual();
        return access.cast<const LogicalPlan>(actual);
    });
}
namespace {
[[noreturn]] void rethrow_extended(PlanningFailureHandle handle) { throw ExtendedAnalysisException(std::move(handle)); }
[[noreturn]] void rethrow_unsupported(PlanningFailureHandle handle) { throw ExplicitlyUnsupportedResolverFeature(std::move(handle)); }
}
bool ExtendedAnalysisException::is_exact_failure_source() const noexcept { return typeid(*this) == typeid(ExtendedAnalysisException); }
PlanningFailure::Ptr ExtendedAnalysisException::capture_into(execution::PlanningOwnerAccess &access) const {
    if (!is_exact_failure_source()) throw std::logic_error("unregistered typed planning failure source");
    return PlanningFailure::import_handle(access, failure());
}
PlanningFailure::Ptr ExtendedAnalysisException::annotate(execution::PlanningOwnerAccess &access,
        PlanningFailure::Ptr failure, LogicalPlan::Ptr plan) {
    return PlanningFailure::with_plan(access, failure, std::move(plan), {PlanningFailureKind::ExtendedAnalysis, &rethrow_extended});
}
bool ExplicitlyUnsupportedResolverFeature::is_exact_failure_source() const noexcept {
    return typeid(*this) == typeid(ExplicitlyUnsupportedResolverFeature);
}
PlanningFailure::Ptr ExplicitlyUnsupportedResolverFeature::capture_into(execution::PlanningOwnerAccess &access) const {
    if (!is_exact_failure_source()) throw std::logic_error("unregistered typed planning failure source");
    if (failure()) return PlanningFailure::import_handle(access, failure());
    auto fields = PlanningFailureValue::from_exception(*this);
    if (!fields) throw std::logic_error("unregistered resolver failure source");
    return PlanningFailure::from_fields(access, std::move(*fields), {}, {}, {PlanningFailureKind::UnsupportedResolver, &rethrow_unsupported});
}
ExtendedAnalysisException::ExtendedAnalysisException(const AnalysisException &error, LogicalPlan::Ptr plan)
    : AnalysisException(export_annotated_failure(error, std::move(plan))) {}
ExtendedAnalysisException::ExtendedAnalysisException(PlanningFailureHandle handle) : AnalysisException(std::move(handle)) {}
std::string ExtendedAnalysisException::get_message() const { return failure().formatted_message(); }
} // namespace cspark::catalyst
