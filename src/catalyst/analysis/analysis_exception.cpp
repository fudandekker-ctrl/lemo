// Foundation analysis error adapters belong to the expressions owner. They
// depend only on the common failure record, never on extended LP annotation.
#include "cspark/catalyst/analysis/analysis_exception.hpp"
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
[[noreturn]] void rethrow_internal(PlanningFailureHandle handle) { throw CatalystInternalError(std::move(handle)); }
}
bool AnalysisException::is_exact_failure_source() const noexcept { return typeid(*this) == typeid(AnalysisException); }
PlanningFailure::Ptr AnalysisException::capture_into(execution::PlanningOwnerAccess &access) const {
    return capture_exact<AnalysisException>(access);
}
PlanningFailure::Ptr AnalysisException::capture_with_adapter(execution::PlanningOwnerAccess &access,
        PlanningFailureAdapter adapter) const {
    if (failure()) return PlanningFailure::import_handle(access, failure());
    auto fields = PlanningFailureValue(PlanningFailureKind::Analysis, condition, sql_state, parameters, PlanningFailureOriginValue::capture(origin), get_simple_message());
    return PlanningFailure::from_fields(access, std::move(fields), {}, PlanningFailure::import_handle(access, cause), adapter);
}
bool CatalystInternalError::is_exact_failure_source() const noexcept { return typeid(*this) == typeid(CatalystInternalError); }
PlanningFailure::Ptr CatalystInternalError::capture_into(execution::PlanningOwnerAccess &access) const {
    if (!is_exact_failure_source()) throw std::logic_error("unregistered typed planning failure source");
    if (failure()) return PlanningFailure::import_handle(access, failure());
    auto fields = PlanningFailureValue(PlanningFailureKind::Internal, condition, sql_state, {}, PlanningFailureOriginValue::capture(origin), what());
    return PlanningFailure::from_fields(access, std::move(fields), {}, {}, {PlanningFailureKind::Internal, &rethrow_internal});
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
} // namespace cspark::catalyst
