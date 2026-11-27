#include "lemo/master/coordinator.hpp"
#include "lemo/cli/native_result_action.hpp"
#include "lemo/cli/native_materialization_failure.hpp"
#include <stdexcept>
#include <thread>

namespace lemo {
NativeResultActionReceipt::NativeResultActionReceipt(const NativeResultActionPublication &source)
    : query_(source.definition->query()), plan_sha256_(source.definition->sha256()),
      execution_stage_(source.definition->plan().result_stage), output_port_(source.definition->plan().result_port),
      stage_round_(source.stage_round), publication_(source.publication), remote_(source.remote) {}
namespace native_result_detail {
namespace e = execution;
namespace aq = execution::adaptive;
namespace c = catalyst;
class Observer final : public NativeResultActionObserver {
public:
    Observer(e::PlanningDispatcher owner, std::shared_ptr<const ExecutionPlanSnapshot> expected,
            aq::MaterializationProducerGuard producer)
        : owner_(std::move(owner)), expected_(std::move(expected)), producer_(std::move(producer)) {}
    ~Observer() override {
        // Do not replace an unrepresentable source error with a close marker.
        // This matches the existing native Shuffle observer failure policy.
        if (settlement_failed_) std::terminate();
    }
    void finished(std::optional<NativeResultActionPublication> source, std::exception_ptr error) override {
        if (settled_) throw std::logic_error("native Result action already observed");
        try {
            if (error) {
                c::PlanningFailureHandle failure;
                owner_.invoke([&](e::PlanningOwnerAccess &access) {
                    failure = c::PlanningFailure::export_handle(access,
                        capture_native_materialization_failure(access, error));
                });
                producer_.failure(std::move(failure));
            } else {
                if (!source || !source->definition || source->definition->query() != expected_->query() ||
                    source->definition->plan().result_stage != expected_->plan().result_stage ||
                    source->definition->plan().result_port != expected_->plan().result_port || !source->stage_round ||
                    source->publication.sha256.size() != 64 ||
                    source->publication.sha256.find_first_not_of("0123456789abcdef") != std::string::npos)
                    throw std::invalid_argument("foreign or incomplete native Result action publication");
                auto value = aq::NativeMaterializationResult::from(c::qualify_native(NativeResultActionReceipt(*source)));
                producer_.success(std::move(value));
            }
            settled_ = true;
        } catch (...) {
            const auto original = std::current_exception();
            try {
                // A representable adapter/receipt error also settles the
                // actual Outcome; never leave it waiting for observer release.
                c::PlanningFailureHandle failure;
                owner_.invoke([&](e::PlanningOwnerAccess &access) {
                    failure = c::PlanningFailure::export_handle(access,
                        capture_native_materialization_failure(access, original));
                });
                producer_.failure(std::move(failure));
                settled_ = true;
            } catch (...) { settlement_failed_ = true; }
            std::rethrow_exception(original);
        }
    }
private:
    e::PlanningDispatcher owner_;
    std::shared_ptr<const ExecutionPlanSnapshot> expected_; // External attachment only.
    aq::MaterializationProducerGuard producer_;
    bool settled_ = false, settlement_failed_ = false;
};
// Preserve an optional pre-existing action observer. Both callbacks are
// attempted; a failure in the original observer becomes the bridge's action
// error and is then reported back through NativeJobExecution::action_failed.
class ObserverGroup final : public NativeResultActionObserver {
public:
    ObserverGroup(std::unique_ptr<NativeResultActionObserver> original,
            std::unique_ptr<NativeResultActionObserver> bridge)
        : original_(std::move(original)), bridge_(std::move(bridge)) {}
    void finished(std::optional<NativeResultActionPublication> source, std::exception_ptr error) override {
        std::exception_ptr failure;
        if (original_) {
            try { original_->finished(source, error); }
            catch (...) { failure = std::current_exception(); }
        }
        try { bridge_->finished(std::move(source), error ? error : failure); }
        catch (...) { if (!failure) failure = std::current_exception(); }
        if (failure) std::rethrow_exception(failure);
    }
private:
    std::unique_ptr<NativeResultActionObserver> original_, bridge_;
};
} // namespace native_result_detail
NativeResultActionObservation make_native_result_action_observation(
        execution::PlanningOwnerAccess &access, std::shared_ptr<const ExecutionPlanSnapshot> definition) {
    if (!definition) throw std::invalid_argument("native Result action requires its actual execution definition");
    namespace aq = execution::adaptive;
    catalyst::PlanningFailure::Ptr closed;
    try { throw std::runtime_error("native Result action source closed before terminal observation"); }
    catch (...) { closed = catalyst::PlanningFailure::capture_current(access); }
    auto outcome = aq::MaterializationOutcome::from_signal(access, aq::NativeMaterializationSignal::create(), closed);
    auto handle = aq::MaterializationHandle::export_handle(access, outcome);
    auto producer = aq::MaterializationProducerGuard::create(access, outcome);
    auto observer = std::make_unique<native_result_detail::Observer>(access.dispatcher(), std::move(definition), std::move(producer));
    return {outcome, std::move(handle), std::move(observer)};
}
execution::adaptive::NativeMaterializationResult execute_native_result_handler(
        NetworkCoordinator &coordinator, QueryExecutionDefinition definition,
        QueryResultDelivery delivery, execution::PlanningDispatcher owner) {
    namespace aq = execution::adaptive;
    if (!owner || !definition.plan || !definition.native_job ||
        definition.plan->query() != coordinator.query_id())
        throw std::invalid_argument("native resultHandler requires its actual query execution owners");
    std::thread::id planning_thread;
    owner.invoke([&](execution::PlanningOwnerAccess &) { planning_thread = std::this_thread::get_id(); });
    if (planning_thread == std::this_thread::get_id())
        throw std::logic_error("native resultHandler cannot block the planning owner");

    // This is an external query attachment, not a qualified native/GC field.
    struct Observation {
        execution::PlanningDispatcher owner;
        aq::MaterializationHandle handle;
    };
    auto observed = std::make_shared<Observation>();
    observed->owner = std::move(owner);
    const std::weak_ptr<Observation> pending = observed;
    auto compilation = std::make_shared<NativeJobCompilation>(*definition.native_job);
    auto original_factory = compilation->make_result_observer;
    compilation->make_result_observer = [pending, original_factory](auto snapshot) {
        auto observed = pending.lock();
        if (!observed) throw std::logic_error("native resultHandler execution owner has expired");
        std::unique_ptr<NativeResultActionObserver> original;
        if (original_factory) {
            original = original_factory(snapshot);
            if (!original) throw std::invalid_argument("native Result action observer factory returned null");
        }
        std::unique_ptr<NativeResultActionObserver> bridge;
        observed->owner.invoke([&](execution::PlanningOwnerAccess &access) {
            auto observation = make_native_result_action_observation(access, std::move(snapshot));
            observed->handle = std::move(observation.handle);
            bridge = std::move(observation.observer);
        });
        return std::make_unique<native_result_detail::ObserverGroup>(std::move(original), std::move(bridge));
    };
    definition.native_job = std::move(compilation);
    auto delivered = coordinator.execute_result(std::move(definition), delivery);
    // Do not block waiting for a missing source callback after execution. The
    // normal source path must already have notified and detached at this point.
    if (!observed->handle.valid() || !observed->handle.ready())
        throw std::logic_error("native resultHandler returned without its Result action terminal fact");
    auto terminal = observed->handle.get_ready();
    const auto &receipt = terminal.get<NativeResultActionReceipt>();
    if (receipt.query() != coordinator.query_id() || receipt.publication().bytes != delivered.bytes ||
        receipt.publication().sha256 != delivered.sha256 ||
        receipt.remote() != (delivery == QueryResultDelivery::RemotePartitions))
        throw std::logic_error("native resultHandler result differs from its actual action publication");
    return aq::NativeMaterializationResult::from(catalyst::qualify_native(NativeResultHandlerValue(std::move(delivered))));
}
} // namespace lemo
