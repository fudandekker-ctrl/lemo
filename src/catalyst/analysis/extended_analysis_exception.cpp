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
    return PlanningFailure::export_handle(access, PlanningFailure::with_plan(access, original, std::move(plan)));
}
}
execution::PlanningRoot<const LogicalPlan> PlanningFailureHandle::plan() const {
    if (!*this) return {};
    return owner().export_root<const LogicalPlan>([this](execution::PlanningOwnerAccess &access) {
        auto actual = local(access)->actual();
        return access.export_root(access.cast<const LogicalPlan>(actual));
    });
}
[[noreturn]] void PlanningFailureHandle::rethrow() const {
    if (!*this) throw std::logic_error("empty planning failure handle");
    owner().invoke([this](execution::PlanningOwnerAccess &access) {
        PlanningFailure::rethrow(access, local(access));
    });
    std::terminate();
}
PlanningFailure::Ptr PlanningFailure::capture_current(execution::PlanningOwnerAccess &access) {
    return capture(access, std::current_exception());
}
PlanningFailure::Ptr PlanningFailure::capture(execution::PlanningOwnerAccess &access, std::exception_ptr error) {
    if (!error) throw std::invalid_argument("planning failure capture requires an actual exception");
    try { std::rethrow_exception(error); }
    catch (const std::bad_alloc &) { throw; }
    catch (const cspark::Cancelled &) { throw; }
    catch (const AnalysisException &analysis) {
        if (typeid(analysis) != typeid(AnalysisException) && typeid(analysis) != typeid(ExtendedAnalysisException)) throw;
        if (analysis.failure()) return analysis.failure().local(access);
        auto cause = analysis.cause ? analysis.cause.local(access) : Ptr();
        auto value = PlanningFailureValue::from_exception(analysis);
        return NodeFactory<PlanningFailure>::make(access, std::move(value), analysis.get_simple_message(), ActualPtr(), cause,
            std::optional<QualifiedNative<NativePlanningError>>());
    }
    catch (const CatalystInternalError &internal) {
        if (typeid(internal) != typeid(CatalystInternalError)) throw;
        if (internal.failure()) return internal.failure().local(access);
        return NodeFactory<PlanningFailure>::make(access, PlanningFailureValue::from_exception(internal), std::string(internal.what()),
            ActualPtr(), Ptr(), std::optional<QualifiedNative<NativePlanningError>>());
    }
    catch (const ExplicitlyUnsupportedResolverFeature &unsupported) {
        if (typeid(unsupported) != typeid(ExplicitlyUnsupportedResolverFeature)) throw;
        if (unsupported.failure()) return unsupported.failure().local(access);
        return NodeFactory<PlanningFailure>::make(access, PlanningFailureValue::from_exception(unsupported), std::string(unsupported.what()),
            ActualPtr(), Ptr(), std::optional<QualifiedNative<NativePlanningError>>());
    }
    catch (const std::exception &native) {
        // qualification rethrows the original exception for an unknown domain.
        auto leaf = qualify_native(NativePlanningError(error));
        return NodeFactory<PlanningFailure>::make(access, std::optional<PlanningFailureValue>(), std::string(native.what()),
            ActualPtr(), Ptr(), std::optional<QualifiedNative<NativePlanningError>>(std::move(leaf)));
    }
}
[[noreturn]] void PlanningFailure::rethrow(execution::PlanningOwnerAccess &access, Ptr failure) {
    if (!failure) throw std::invalid_argument("cannot rethrow empty planning failure");
    if (failure->kind() == PlanningFailureKind::Native) std::rethrow_exception(failure->fields_.get<5>()->get().exception());
    auto handle = export_handle(access, failure);
    switch (failure->kind()) {
    case PlanningFailureKind::Analysis: throw AnalysisException(std::move(handle));
    case PlanningFailureKind::ExtendedAnalysis: throw ExtendedAnalysisException(std::move(handle));
    case PlanningFailureKind::Internal: throw CatalystInternalError(std::move(handle));
    case PlanningFailureKind::UnsupportedResolver: throw ExplicitlyUnsupportedResolverFeature(std::move(handle));
    case PlanningFailureKind::Native: break;
    }
    std::terminate();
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
