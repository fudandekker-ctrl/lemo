#include "cspark/cli/native_result_action.hpp"
#include "cspark/cli/native_materialization_failure.hpp"
#include <stdexcept>

namespace cspark {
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
} // namespace cspark
