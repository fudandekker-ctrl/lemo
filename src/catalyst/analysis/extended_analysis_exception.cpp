// Typed external facade over the same tracked PlanningFailure record.
#include "cspark/catalyst/extended_analysis_exception.hpp"
#include "cspark/catalyst/analysis/planning_failure_value.hpp"
#include "cspark/catalyst/analysis/planning_native_error.hpp"
#include "cspark/common/cancelled.hpp"
#include <typeinfo>
namespace cspark::catalyst {
namespace {
Origin restore_origin(const PlanningFailureOriginValue &value) {
    Origin origin;
    origin.line = value.line; origin.start_position = value.start_position;
    origin.start_index = value.start_index; origin.stop_index = value.stop_index;
    if (value.sql_text) origin.sql_text = std::make_shared<const std::u16string>(*value.sql_text);
    origin.object_type = value.object_type; origin.object_name = value.object_name;
    if (value.stack_trace) origin.stack_trace = std::make_shared<const std::vector<StackTraceElement>>(*value.stack_trace);
    origin.foreign_error_context = value.foreign_error_context;
    return origin;
}
PlanningFailureHandle capture_cause(std::exception_ptr cause) {
    if (!cause) return {};
    auto access = execution::CurrentAccess::get();
    return PlanningFailure::export_handle(access, PlanningFailure::capture(access, std::move(cause)));
}
const PlanningFailureValue require_value(const PlanningFailureHandle &handle) {
    auto value = handle.snapshot();
    if (!value) throw std::logic_error("structured planning failure facade requires structured fields");
    return std::move(*value);
}
PlanningFailureHandle annotate(const AnalysisException &error, LogicalPlan::Ptr plan) {
    auto access = execution::CurrentAccess::get();
    auto original = PlanningFailure::capture(access, std::make_exception_ptr(error));
    return PlanningFailure::export_handle(access, ExtendedAnalysisException::annotate(access, original, std::move(plan)));
}
}
execution::PlanningRoot<const LogicalPlan> PlanningFailureHandle::plan() const {
    if (!*this) return {};
    return owner().export_root<const LogicalPlan>([this](execution::PlanningOwnerAccess &access) {
        auto actual = local(access)->actual();
        return access.export_root(access.cast<const LogicalPlan>(actual));
    });
}
namespace {
[[noreturn]] void rethrow_analysis(PlanningFailureHandle handle) { throw AnalysisException(std::move(handle)); }
[[noreturn]] void rethrow_extended(PlanningFailureHandle handle) { throw ExtendedAnalysisException(std::move(handle)); }
[[noreturn]] void rethrow_internal(PlanningFailureHandle handle) { throw CatalystInternalError(std::move(handle)); }
[[noreturn]] void rethrow_unsupported(PlanningFailureHandle handle) { throw ExplicitlyUnsupportedResolverFeature(std::move(handle)); }
}
bool AnalysisException::is_exact_failure_source() const noexcept { return typeid(*this) == typeid(AnalysisException); }
PlanningFailure::Ptr AnalysisException::capture_into(execution::PlanningOwnerAccess &access) const {
    if (!is_exact_failure_source()) throw std::logic_error("unregistered typed planning failure source");
    if (failure()) return PlanningFailure::import_handle(access, failure());
    auto fields = PlanningFailureValue::from_exception(*this);
    if (!fields) throw std::logic_error("unregistered analysis failure source");
    return PlanningFailure::from_fields(access, std::move(*fields), {}, PlanningFailure::import_handle(access, cause),
        {PlanningFailureKind::Analysis, &rethrow_analysis});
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
bool CatalystInternalError::is_exact_failure_source() const noexcept { return typeid(*this) == typeid(CatalystInternalError); }
PlanningFailure::Ptr CatalystInternalError::capture_into(execution::PlanningOwnerAccess &access) const {
    if (!is_exact_failure_source()) throw std::logic_error("unregistered typed planning failure source");
    if (failure()) return PlanningFailure::import_handle(access, failure());
    auto fields = PlanningFailureValue::from_exception(*this);
    if (!fields) throw std::logic_error("unregistered internal failure source");
    return PlanningFailure::from_fields(access, std::move(*fields), {}, {}, {PlanningFailureKind::Internal, &rethrow_internal});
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
AnalysisException::AnalysisException(std::string condition, std::string state, std::map<std::string, std::string> parameters,
        Origin origin, std::string message, std::exception_ptr cause)
    : AnalysisException(std::move(condition), std::move(state), std::move(parameters), std::move(origin), std::move(message),
        capture_cause(std::move(cause))) {}
AnalysisException::AnalysisException(PlanningFailureHandle handle)
    : std::runtime_error(handle.simple_message()), condition(require_value(handle).condition()), sql_state(require_value(handle).sql_state()),
      parameters(require_value(handle).parameters()), origin(restore_origin(require_value(handle).origin())), cause(handle.cause()),
      failure_(std::move(handle)) {}
CatalystInternalError::CatalystInternalError(PlanningFailureHandle handle)
    : std::logic_error(handle.simple_message()), origin(restore_origin(require_value(handle).origin())), failure_(std::move(handle)) {}
ExtendedAnalysisException::ExtendedAnalysisException(const AnalysisException &error, LogicalPlan::Ptr plan)
    : AnalysisException(annotate(error, std::move(plan))) {}
ExtendedAnalysisException::ExtendedAnalysisException(PlanningFailureHandle handle) : AnalysisException(std::move(handle)) {}
std::string ExtendedAnalysisException::get_message() const { return failure().formatted_message(); }
} // namespace cspark::catalyst
