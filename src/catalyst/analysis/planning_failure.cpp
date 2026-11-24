#include "cspark/catalyst/analysis/planning_failure.hpp"
#include "cspark/catalyst/analysis/planning_native_error.hpp"
#include "cspark/catalyst/trees/tree_node.hpp"
#include <atomic>
#include <limits>
#include <system_error>
#include <typeinfo>

namespace cspark::catalyst {
namespace {
std::atomic<uint64_t> next_failure_identity{1};
uint64_t allocate_identity() {
    auto current = next_failure_identity.load();
    do {
        if (current == std::numeric_limits<uint64_t>::max())
            throw std::overflow_error("planning failure identity exhausted");
    } while (!next_failure_identity.compare_exchange_weak(current, current + 1));
    return current;
}
bool builtin_native_error(const std::exception &error) {
    const auto &type = typeid(error);
    return type == typeid(std::runtime_error) || type == typeid(std::logic_error) ||
        type == typeid(std::invalid_argument) || type == typeid(std::domain_error) ||
        type == typeid(std::length_error) || type == typeid(std::out_of_range) ||
        type == typeid(std::range_error) || type == typeid(std::overflow_error) ||
        type == typeid(std::underflow_error) || type == typeid(std::bad_cast) ||
        type == typeid(std::bad_typeid) || type == typeid(std::system_error);
}

}

struct PlanningFailureHandle::Envelope {
    execution::PlanningDispatcher owner;
    execution::PlanningRoot<const PlanningFailure> record;
    uint64_t identity;
    std::optional<PlanningFailureValue> value;
    std::string message;
    Envelope(execution::PlanningDispatcher dispatcher, execution::PlanningRoot<const PlanningFailure> root,
            uint64_t id, std::optional<PlanningFailureValue> fields, std::string text)
        : owner(std::move(dispatcher)), record(std::move(root)), identity(id),
          value(std::move(fields)), message(std::move(text)) {}
};
uint64_t PlanningFailureHandle::identity() const {
    if (!envelope_) throw std::logic_error("empty planning failure handle");
    return envelope_->identity;
}
PlanningFailureKind PlanningFailureHandle::kind() const {
    if (!envelope_) throw std::logic_error("empty planning failure handle");
    return envelope_->value ? envelope_->value->kind() : PlanningFailureKind::Native;
}
std::optional<PlanningFailureValue> PlanningFailureHandle::snapshot() const {
    if (!envelope_) throw std::logic_error("empty planning failure handle");
    return envelope_->value;
}
std::string PlanningFailureHandle::simple_message() const {
    if (!envelope_) throw std::logic_error("empty planning failure handle");
    return envelope_->message;
}
std::string PlanningFailureHandle::formatted_message() const {
    if (!envelope_) throw std::logic_error("empty planning failure handle");
    return envelope_->owner.invoke([this](execution::PlanningOwnerAccess &access) {
        const auto failure = local(access);
        const auto actual = failure->actual();
        return failure->simple_message() + (actual ? ";\n" + actual->tree_string() : "");
    });
}
execution::PlanningDispatcher PlanningFailureHandle::owner() const {
    if (!envelope_) throw std::logic_error("empty planning failure handle");
    return envelope_->owner;
}
PlanningFailure::Ptr PlanningFailureHandle::local(execution::PlanningOwnerAccess &access) const {
    if (!envelope_) return {};
    return access.borrow(envelope_->record);
}
PlanningFailureHandle PlanningFailureHandle::cause() const {
    if (!envelope_) return {};
    PlanningFailureHandle result;
    envelope_->owner.invoke([&](execution::PlanningOwnerAccess &access) {
        const auto parent = local(access)->cause();
        if (parent) result = PlanningFailure::export_handle(access, parent);
    });
    return result;
}
void NativeQualification<NativePlanningError>::validate(const NativePlanningError &value) {
    if (!value.exception()) throw std::invalid_argument("empty native planning error");
    try { std::rethrow_exception(value.exception()); }
    catch (const std::exception &error) {
        if (builtin_native_error(error)) return;
        const auto *reviewed = dynamic_cast<const PlanningNativeErrorSource *>(&error);
        if (reviewed && reviewed->is_exact_native_type()) {
            try { reviewed->validate_native_error(); return; }
            catch (...) { std::rethrow_exception(value.exception()); }
        }
        throw; // Never turn an unknown payload into a native leaf or new error.
    }
}
PlanningFailure::Prepared PlanningFailure::prepare(execution::PlanningOwnerAccess &access,
        std::optional<PlanningFailureValue> value, std::string message, ActualPtr plan, Ptr cause,
        std::optional<QualifiedNative<NativePlanningError>> native) {
    auto plan_member = access.member(plan);
    auto cause_member = access.member(cause);
    return {{allocate_identity(), std::move(value), std::move(message), plan_member, cause_member, std::move(native)}};
}
PlanningFailureKind PlanningFailure::kind() const {
    return fields_.get<1>() ? fields_.get<1>()->kind() : PlanningFailureKind::Native;
}
PlanningFailure::ActualPtr PlanningFailure::actual() const {
    auto access = execution::CurrentAccess::get();
    return access.local(fields_.get<3>());
}
PlanningFailure::Ptr PlanningFailure::cause() const {
    auto access = execution::CurrentAccess::get();
    return access.local(fields_.get<4>());
}
void PlanningFailure::Trace(cppgc::Visitor *visitor) const {
    fields_.Trace(visitor);
    PlanningHeapObject::Trace(visitor);
}
PlanningFailure::Ptr PlanningFailure::with_plan(execution::PlanningOwnerAccess &access, Ptr failure, ActualPtr plan) {
    if (!failure || !plan || !failure->value()) throw std::invalid_argument("planning annotation requires structured error and actual plan");
    if (failure->kind() == PlanningFailureKind::ExtendedAnalysis && access.same_identity(failure->actual(), plan)) return failure;
    const auto &source = *failure->value();
    PlanningFailureValue value(PlanningFailureKind::ExtendedAnalysis, source.condition(), source.sql_state(),
        source.parameters(), source.origin(), source.get_simple_message());
    return NodeFactory<PlanningFailure>::make(access, std::optional<PlanningFailureValue>(std::move(value)), failure->simple_message(),
        plan, failure->cause(), std::optional<QualifiedNative<NativePlanningError>>());
}
PlanningFailureHandle PlanningFailure::export_handle(execution::PlanningOwnerAccess &access, Ptr failure) {
    if (!failure) return {};
    // Snapshot first; every allocation and Root publication precedes throwing.
    auto value = failure->value();
    auto message = failure->simple_message();
    auto id = failure->identity();
    auto root = access.export_root(failure);
    return PlanningFailureHandle(std::make_shared<PlanningFailureHandle::Envelope>(access.dispatcher(), std::move(root), id,
        std::move(value), std::move(message)));
}
} // namespace cspark::catalyst
