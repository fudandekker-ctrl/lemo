#include "lemo/catalyst/analysis/planning_failure.hpp"
#include "lemo/catalyst/analysis/planning_native_error.hpp"
#include "lemo/catalyst/trees/tree_node.hpp"
#include "lemo/common/cancelled.hpp"
#include <atomic>
#include <limits>
#include <system_error>
#include <typeinfo>

namespace lemo::catalyst {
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
    if (type == typeid(std::system_error)) {
        const auto &category = static_cast<const std::system_error &>(error).code().category();
        return &category == &std::generic_category() || &category == &std::system_category();
    }
    return type == typeid(std::runtime_error) || type == typeid(std::logic_error) ||
        type == typeid(std::invalid_argument) || type == typeid(std::domain_error) ||
        type == typeid(std::length_error) || type == typeid(std::out_of_range) ||
        type == typeid(std::range_error) || type == typeid(std::overflow_error) ||
        type == typeid(std::underflow_error) || type == typeid(std::bad_cast) ||
        type == typeid(std::bad_typeid);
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
[[noreturn]] void PlanningFailureHandle::rethrow() const {
    if (!*this) throw std::logic_error("empty planning failure handle");
    std::exception_ptr native;
    std::optional<PlanningFailureAdapter> adapter;
    owner().invoke([&](execution::PlanningOwnerAccess &access) {
        const auto failure = local(access);
        if (failure->fields_.get<5>()) native = failure->fields_.get<5>()->get().exception();
        else adapter = failure->fields_.get<6>();
    });
    // No managed Borrow crosses this boundary and the owner's packaged future
    // never temporarily stores a thrown typed facade with its external Root.
    if (native) std::rethrow_exception(native);
    if (!adapter || !adapter->rethrow) throw std::logic_error("planning failure lost its typed adapter");
    adapter->rethrow(*this);
    std::terminate();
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
void PlanningNativeErrorWitness::validate(const std::exception_ptr &error) const {
    if (!error) throw std::invalid_argument("native error witness requires an actual exception");
    if (error != error_) std::rethrow_exception(error);
    try { std::rethrow_exception(error); }
    catch (const std::exception &original) {
        if (!type_ || typeid(original) != *type_ || dynamic_cast<const void *>(&original) != object_ ||
            !revalidate_ || !revalidate_(original)) throw;
    }
}
NativePlanningError NativeQualification<NativePlanningError>::prepare(NativePlanningError value) {
    validate(value);
    // exception_ptr uses the language runtime's exception allocation; the
    // exact reviewed exception has no user-owned graph/control-block payload.
    return value;
}
void NativeQualification<NativePlanningError>::validate(const NativePlanningError &value) {
    if (!value.exception()) throw std::invalid_argument("empty native planning error");
    if (value.witness_) { value.witness_->validate(value.exception()); return; }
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
        std::optional<QualifiedNative<NativePlanningError>> native, std::optional<PlanningFailureAdapter> adapter, std::vector<Ptr> suppressed) {
    if (bool(value) == bool(native) || (value && value->kind() == PlanningFailureKind::Native))
        throw std::invalid_argument("planning failure must have one structured or reviewed native payload");
    if (native && (plan || cause || adapter || !suppressed.empty()))
        throw std::invalid_argument("native planning failure leaf cannot contain graph fields or typed adapters");
    if (value && (!adapter || !adapter->rethrow || adapter->kind != value->kind()))
        throw std::invalid_argument("structured planning failure requires its exact typed adapter");
    auto plan_member = access.member(plan);
    auto cause_member = access.member(cause);
    std::vector<cppgc::Member<const PlanningFailure>> stored_suppressed;
    for (auto error : suppressed) {
        if (!error) throw std::invalid_argument("suppressed planning failure must be actual failure record");
        stored_suppressed.push_back(access.member(error));
    }
    return {{allocate_identity(), std::move(value), std::move(message), plan_member, cause_member, std::move(native), std::move(adapter),std::move(stored_suppressed)}};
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
std::vector<PlanningFailure::Ptr> PlanningFailure::suppressed() const {
    auto access=execution::CurrentAccess::get(); std::vector<Ptr> result;
    for (auto error : fields_.get<7>()) result.push_back(access.local(error));
    return result;
}
std::vector<PlanningFailureHandle> PlanningFailureHandle::suppressed() const {
    if (!envelope_) return {};
    std::vector<PlanningFailureHandle> result;
    owner().invoke([&](execution::PlanningOwnerAccess &access) {
        for (auto error : local(access)->suppressed()) result.push_back(PlanningFailure::export_handle(access,error));
    });
    return result;
}
PlanningFailure::Ptr PlanningFailure::capture_current(execution::PlanningOwnerAccess &access) {
    return capture(access, std::current_exception());
}
PlanningFailure::Ptr PlanningFailure::capture(execution::PlanningOwnerAccess &access, std::exception_ptr error) {
    if (!error) throw std::invalid_argument("planning failure capture requires an actual exception");
    try { std::rethrow_exception(error); }
    catch (const std::bad_alloc &) { throw; }
    catch (const lemo::Cancelled &) { throw; }
    catch (const PlanningFailureSource &source) {
        if (!source.is_exact_failure_source()) throw;
        return source.capture_into(access);
    }
    catch (const std::exception &native) {
        auto leaf = qualify_native(NativePlanningError(error));
        return NodeFactory<PlanningFailure>::make(access, std::optional<PlanningFailureValue>(), std::string(native.what()),
            ActualPtr(), Ptr(), std::optional<QualifiedNative<NativePlanningError>>(std::move(leaf)),
            std::optional<PlanningFailureAdapter>());
    }
}
PlanningFailure::Ptr PlanningFailure::capture_native(execution::PlanningOwnerAccess &access,
        std::exception_ptr error, const PlanningNativeErrorWitness &witness) {
    if (!error) throw std::invalid_argument("native planning failure capture requires an actual exception");
    try { std::rethrow_exception(error); }
    catch (const std::bad_alloc &) { throw; }
    catch (const std::exception &native) {
        witness.validate(error);
        auto leaf = qualify_native(NativePlanningError(error, witness));
        return NodeFactory<PlanningFailure>::make(access, std::optional<PlanningFailureValue>(), std::string(native.what()),
            ActualPtr(), Ptr(), std::optional<QualifiedNative<NativePlanningError>>(std::move(leaf)),
            std::optional<PlanningFailureAdapter>());
    }
}
bool PlanningFailure::matches_native_exception(const std::exception_ptr &error) const noexcept {
    const auto &native = fields_.get<5>();
    return native && native->get().exception() == error;
}
PlanningFailure::Ptr PlanningFailure::import_handle(execution::PlanningOwnerAccess &access,
        const PlanningFailureHandle &handle) { return handle.local(access); }
PlanningFailure::Ptr PlanningFailure::from_fields(execution::PlanningOwnerAccess &access,
        PlanningFailureValue value, ActualPtr actual, Ptr cause, PlanningFailureAdapter adapter, std::vector<Ptr> suppressed) {
    auto message = value.get_simple_message();
    return NodeFactory<PlanningFailure>::make(access, std::optional<PlanningFailureValue>(std::move(value)), std::move(message),
        actual, cause, std::optional<QualifiedNative<NativePlanningError>>(), std::optional<PlanningFailureAdapter>(adapter),std::move(suppressed));
}
[[noreturn]] void PlanningFailure::rethrow(execution::PlanningOwnerAccess &access, Ptr failure) {
    if (!failure) throw std::invalid_argument("cannot rethrow empty planning failure");
    if (failure->kind() == PlanningFailureKind::Native) std::rethrow_exception(failure->fields_.get<5>()->get().exception());
    const auto adapter = failure->fields_.get<6>();
    if (!adapter || !adapter->rethrow) throw std::logic_error("planning failure lost its typed adapter");
    adapter->rethrow(export_handle(access, failure));
    std::terminate();
}
PlanningFailure::Ptr PlanningFailure::with_plan(execution::PlanningOwnerAccess &access, Ptr failure, ActualPtr plan, PlanningFailureAdapter adapter) {
    if (!failure || !plan || !failure->value()) throw std::invalid_argument("planning annotation requires structured error and actual plan");
    if (failure->kind() == PlanningFailureKind::ExtendedAnalysis && access.same_identity(failure->actual(), plan)) return failure;
    const auto &source = *failure->value();
    PlanningFailureValue value(PlanningFailureKind::ExtendedAnalysis, source.condition(), source.sql_state(),
        source.parameters(), source.origin(), source.get_simple_message());
    return NodeFactory<PlanningFailure>::make(access, std::optional<PlanningFailureValue>(std::move(value)), failure->simple_message(),
        plan, failure->cause(), std::optional<QualifiedNative<NativePlanningError>>(), std::optional<PlanningFailureAdapter>(adapter),failure->suppressed());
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
} // namespace lemo::catalyst
