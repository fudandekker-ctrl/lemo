#include "lemo/execution/adaptive/materialization_future.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include <stdexcept>
#include <thread>

namespace lemo::execution::adaptive {
struct NativeMaterializationSignal::State final {
    State() : future(promise.get_future().share()) {}
    std::promise<void> promise;
    std::shared_future<void> future;
};
NativeMaterializationSignal NativeMaterializationSignal::create() {
    return NativeMaterializationSignal(std::make_shared<State>());
}
bool NativeMaterializationSignal::ready() const {
    return wait_for(std::chrono::nanoseconds::zero()) == std::future_status::ready;
}
std::future_status NativeMaterializationSignal::wait_for(std::chrono::nanoseconds duration) const {
    if (!state_) throw std::logic_error("empty native materialization signal");
    return state_->future.wait_for(duration);
}
void NativeMaterializationSignal::wait() const {
    if (!state_) throw std::logic_error("empty native materialization signal");
    state_->future.wait();
}
void NativeMaterializationSignal::notify() const {
    if (!state_) throw std::logic_error("empty native materialization signal");
    // Only the owner outcome publishes, once its managed record is complete.
    state_->promise.set_value();
}

MaterializationOutcome::Prepared MaterializationOutcome::prepare(PlanningOwnerAccess &access,
        NativeMaterializationSignal signal, catalyst::PlanningFailure::Ptr closed_failure) {
    if (!closed_failure) throw std::invalid_argument("materialization source requires its prepared close failure");
    return {{catalyst::qualify_native(std::move(signal)), access.member(closed_failure)}};
}
MaterializationOutcome::Ptr MaterializationOutcome::from_signal(PlanningOwnerAccess &access,
        NativeMaterializationSignal signal, catalyst::PlanningFailure::Ptr closed_failure) {
    return catalyst::NodeFactory<MaterializationOutcome>::make(access, std::move(signal), std::move(closed_failure));
}
catalyst::PlanningFailure::Ptr MaterializationOutcome::failure() const {
    return CurrentAccess::get().local(failure_);
}
NativeMaterializationResult MaterializationOutcome::get_ready() const {
    if (!ready_) throw std::logic_error("materialization outcome is pending");
    auto access = CurrentAccess::get();
    if (failure_) catalyst::PlanningFailure::rethrow(access, access.local(failure_));
    if (!result_) throw std::logic_error("ready materialization outcome has no result");
    return result_->get();
}
void MaterializationOutcome::success(PlanningOwnerAccess &, NativeMaterializationResult result) const {
    if (ready_) {
        if (failure_ || !result_ || !result_->get().same_instance(result))
            throw std::logic_error("materialization success conflicts with its settled outcome");
        return;
    }
    auto stored = catalyst::qualify_native(std::move(result));
    result_.emplace(std::move(stored));
    ready_ = true;
    signal().notify();
}
void MaterializationOutcome::fail(PlanningOwnerAccess &access, catalyst::PlanningFailure::Ptr failure) const {
    if (!failure) throw std::invalid_argument("materialization failure requires its actual record");
    auto stored = access.member(failure);
    if (ready_) {
        if (!failure_ || access.local(failure_) != failure)
            throw std::logic_error("materialization failure conflicts with its settled outcome");
        return;
    }
    failure_ = stored;
    ready_ = true;
    signal().notify();
}
void MaterializationOutcome::close(PlanningOwnerAccess &access) const {
    if (!ready_) fail(access, access.local(fields_.get<1>()));
}
void MaterializationOutcome::Trace(cppgc::Visitor *visitor) const {
    PlanningHeapObject::Trace(visitor);
    fields_.Trace(visitor);
    visitor->Trace(failure_);
}
MaterializationPublication::Ptr MaterializationPublication::create(PlanningOwnerAccess &access) {
    return catalyst::NodeFactory<MaterializationPublication>::make(access);
}
NativeMaterializationResult MaterializationPublication::result() const {
    if (!result_) throw std::logic_error("materialization result has not been published");
    return result_->get();
}
NativeMaterializationResult MaterializationPublication::take_result() const {
    auto value = result();
    result_.reset();
    return value;
}
catalyst::PlanningFailure::Ptr MaterializationPublication::failure() const { return CurrentAccess::get().local(failure_); }
void MaterializationPublication::publish_result(NativeMaterializationResult value) const {
    result_ = catalyst::qualify_native(std::move(value));
}
void MaterializationPublication::publish_failure(PlanningOwnerAccess &access, catalyst::PlanningFailure::Ptr value) const {
    if (!value) throw std::invalid_argument("stage publication requires its actual failure record");
    failure_ = access.member(value);
}
void MaterializationPublication::Trace(cppgc::Visitor *visitor) const {
    PlanningHeapObject::Trace(visitor);
    visitor->Trace(failure_);
}
bool MaterializationFuture::ready() const {
    if (!outcome_) throw std::logic_error("empty materialization future");
    return outcome_->ready();
}
std::future_status MaterializationFuture::wait_for(std::chrono::nanoseconds duration) const {
    if (duration != std::chrono::nanoseconds::zero())
        throw std::logic_error("owner-local materialization future cannot wait for pending work");
    return ready() ? std::future_status::ready : std::future_status::timeout;
}
NativeMaterializationResult MaterializationFuture::get_ready() const {
    if (!outcome_) throw std::logic_error("empty materialization future");
    return outcome_->get_ready();
}

struct MaterializationHandle::Envelope final {
    Envelope(PlanningRoot<const MaterializationOutcome> root, PlanningDispatcher owner, NativeMaterializationSignal signal)
        : root(std::move(root)), owner(std::move(owner)), signal(std::move(signal)), owner_thread(std::this_thread::get_id()) {}
    PlanningRoot<const MaterializationOutcome> root;
    PlanningDispatcher owner;
    NativeMaterializationSignal signal;
    std::thread::id owner_thread;
};
MaterializationHandle MaterializationHandle::export_handle(PlanningOwnerAccess &access, MaterializationOutcome::Ptr outcome) {
    if (!outcome) throw std::invalid_argument("cannot export an empty materialization outcome");
    return MaterializationHandle(std::make_shared<Envelope>(access.export_root(outcome), access.dispatcher(), outcome->signal()));
}
bool MaterializationHandle::ready() const {
    if (!envelope_) throw std::logic_error("empty external materialization handle");
    return envelope_->signal.ready();
}
void MaterializationHandle::wait() const {
    if (!envelope_) throw std::logic_error("empty external materialization handle");
    if (std::this_thread::get_id() == envelope_->owner_thread && !envelope_->signal.ready())
        throw std::logic_error("planning owner cannot wait for pending materialization");
    envelope_->signal.wait();
}
std::future_status MaterializationHandle::wait_for(std::chrono::nanoseconds duration) const {
    if (!envelope_) throw std::logic_error("empty external materialization handle");
    if (duration != std::chrono::nanoseconds::zero() && std::this_thread::get_id() == envelope_->owner_thread && !envelope_->signal.ready())
        throw std::logic_error("planning owner cannot wait for pending materialization");
    return envelope_->signal.wait_for(duration);
}
MaterializationFuture MaterializationHandle::owner_future(PlanningOwnerAccess &access) const {
    if (!envelope_) throw std::logic_error("empty external materialization handle");
    return MaterializationFuture(access.borrow(envelope_->root));
}
NativeMaterializationResult MaterializationHandle::get_ready() const {
    if (!envelope_) throw std::logic_error("empty external materialization handle");
    const auto envelope = envelope_;
    std::optional<NativeMaterializationResult> result;
    catalyst::PlanningFailureHandle failure;
    envelope->owner.invoke([envelope, &result, &failure](PlanningOwnerAccess &access) {
        const auto outcome = access.borrow(envelope->root);
        if (!outcome->ready()) throw std::logic_error("materialization outcome is pending");
        if (const auto error = outcome->failure()) failure = catalyst::PlanningFailure::export_handle(access, error);
        else result.emplace(outcome->get_ready());
    });
    // The external caller constructs/rethrows its typed facade after the owner
    // request completes, rather than retaining it in the executor error state.
    if (failure) failure.rethrow();
    return std::move(*result);
}
NativeMaterializationResult MaterializationHandle::get() const {
    wait();
    return get_ready();
}

struct MaterializationProducerGuard::Envelope final {
    Envelope(PlanningRoot<const MaterializationOutcome> root, PlanningDispatcher owner)
        : root(std::move(root)), owner(std::move(owner)) {}
    PlanningRoot<const MaterializationOutcome> root;
    PlanningDispatcher owner;
};
MaterializationProducerGuard::MaterializationProducerGuard() = default;
MaterializationProducerGuard::MaterializationProducerGuard(std::shared_ptr<Envelope> value) : envelope_(std::move(value)) {}
MaterializationProducerGuard MaterializationProducerGuard::create(PlanningOwnerAccess &access, MaterializationOutcome::Ptr outcome) {
    if (!outcome) throw std::invalid_argument("materialization producer requires its actual outcome");
    return MaterializationProducerGuard(std::make_shared<Envelope>(access.export_root(outcome), access.dispatcher()));
}
MaterializationProducerGuard MaterializationProducerGuard::create(PlanningOwnerAccess &access,
        const MaterializationHandle &handle, NativeMaterializationSignal expected_source) {
    const auto outcome = handle.owner_future(access).outcome();
    if (!expected_source.same_source(outcome->signal()))
        throw std::invalid_argument("materialization producer handle differs from its actual source request");
    return create(access, outcome);
}
MaterializationProducerGuard::MaterializationProducerGuard(MaterializationProducerGuard &&other) noexcept
    : envelope_(std::atomic_exchange(&other.envelope_, std::shared_ptr<Envelope>{})) {}
MaterializationProducerGuard &MaterializationProducerGuard::operator=(MaterializationProducerGuard &&other) noexcept {
    if (this != &other) {
        try { close(); } catch (...) { std::terminate(); }
        std::atomic_store(&envelope_, std::atomic_exchange(&other.envelope_, std::shared_ptr<Envelope>{}));
    }
    return *this;
}
MaterializationProducerGuard::~MaterializationProducerGuard() {
    try { close(); } catch (...) { std::terminate(); }
}
void MaterializationProducerGuard::success(NativeMaterializationResult value) const {
    const auto envelope = std::atomic_load(&envelope_);
    if (!envelope) throw std::logic_error("closed materialization producer");
    envelope->owner.invoke([envelope, value = std::move(value)](PlanningOwnerAccess &access) mutable {
        access.borrow(envelope->root)->success(access, std::move(value));
    });
}
void MaterializationProducerGuard::failure(catalyst::PlanningFailureHandle value) const {
    const auto envelope = std::atomic_load(&envelope_);
    if (!envelope) throw std::logic_error("closed materialization producer");
    envelope->owner.invoke([envelope, value = std::move(value)](PlanningOwnerAccess &access) {
        access.borrow(envelope->root)->fail(access, catalyst::PlanningFailure::import_handle(access, value));
    });
}
void MaterializationProducerGuard::close() {
    auto envelope = std::atomic_load(&envelope_);
    if (!envelope) return;
    envelope->owner.invoke([envelope](PlanningOwnerAccess &access) { access.borrow(envelope->root)->close(access); });
    // Concurrent admitted settlement keeps the same external envelope alive;
    // its actual owner action is ordered against close by the sole dispatcher.
    std::atomic_compare_exchange_strong(&envelope_, &envelope, std::shared_ptr<Envelope>{});
}
}

namespace lemo::catalyst {
void NativeQualification<execution::adaptive::NativeMaterializationSignal>::validate(
        const execution::adaptive::NativeMaterializationSignal &signal) {
    if (!signal.valid()) throw std::invalid_argument("invalid native materialization signal");
}
}
