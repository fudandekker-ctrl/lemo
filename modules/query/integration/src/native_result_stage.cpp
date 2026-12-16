#include "lemo/cli/native_result_stage.hpp"
#include "lemo/cli/native_aqe_observer.hpp"
#include "lemo/cli/native_materialization_failure.hpp"
#include "lemo/execution/adaptive/result_query_stage_exec.hpp"
#include <mutex>
#include <thread>
#include <vector>

namespace lemo::native_result_stage_detail {
namespace e = execution;
namespace aq = execution::adaptive;
// Reviewed source-issued native outbox. Only weak plan identity and wake signals
// survive here; no plan, producer, Root, dispatcher or execution callback does.
// Its operations run exclusively on the original planning owner.
class Dispatch final {
public:
    static std::shared_ptr<Dispatch> create(e::PlanningObjectIdentity plan) {
        auto value = std::shared_ptr<Dispatch>(new Dispatch(std::move(plan)));
        value->issued_ = value;
        return value;
    }
    static bool is_issued(const std::shared_ptr<Dispatch> &value) {
        if (!value) return false;
        const auto issued = value->issued_.lock();
        return issued.get() == value.get() && !issued.owner_before(value) && !value.owner_before(issued);
    }
    void submit(e::SparkPlan::Ptr actual, aq::NativeMaterializationSignal signal) {
        if (!e::CurrentAccess::get().matches_identity(plan_, actual))
            throw std::invalid_argument("native Result handler received a foreign physical plan");
        pending_.push_back(std::move(signal));
    }
    aq::NativeMaterializationSignal take() {
        if (pending_.size() != 1) throw std::logic_error("native Result stage requires its exact one submitted request");
        auto value = std::move(pending_.front()); pending_.clear(); return value;
    }
    bool empty() const noexcept { return pending_.empty(); }
    void clear_unstarted() { pending_.clear(); }
private:
    explicit Dispatch(e::PlanningObjectIdentity plan) : plan_(std::move(plan)) {}
    e::PlanningObjectIdentity plan_;
    std::weak_ptr<Dispatch> issued_;
    std::vector<aq::NativeMaterializationSignal> pending_;
};
} // namespace lemo::native_result_stage_detail
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<native_result_stage_detail::Dispatch>> {
    static std::shared_ptr<native_result_stage_detail::Dispatch> prepare(std::shared_ptr<native_result_stage_detail::Dispatch> value) { return value; }
    static void validate(const std::shared_ptr<native_result_stage_detail::Dispatch> &value) {
        if (!native_result_stage_detail::Dispatch::is_issued(value))
            throw std::invalid_argument("foreign native Result dispatch source");
    }
};
}
namespace lemo {
namespace e = execution;
namespace aq = execution::adaptive;
namespace c = catalyst;
// Authenticated once from the complete lowering product. No execution-plan
// Stage/Task containers, lineage maps or unrelated callbacks are copied.
struct NativeResultStageExecution::Binding {
    e::PlanningObjectIdentity plan;
    std::shared_ptr<const NativeJobCompilation> compilation;
    std::shared_ptr<const ExecutionPlanValidation> validation;
};
struct NativeResultStageExecution::Impl {
    Impl(e::PlanningDispatcher owner, e::PlanningRoot<const aq::ResultQueryStageExec> stage,
            e::PlanningRoot<const e::QueryExecutionSession> session,
            std::shared_ptr<native_result_stage_detail::Dispatch> dispatch, PlanningRequestContext request,
            std::shared_ptr<const NativeJobCompilation> compilation,
            std::shared_ptr<const ExecutionPlanValidation> validation)
        : owner(std::move(owner)), stage(std::move(stage)), session(std::move(session)),
          dispatch(std::move(dispatch)), request(std::move(request)), compilation(std::move(compilation)),
          validation(std::move(validation)) {}
    e::PlanningDispatcher owner;
    e::PlanningRoot<const aq::ResultQueryStageExec> stage;
    e::PlanningRoot<const e::QueryExecutionSession> session;
    std::shared_ptr<native_result_stage_detail::Dispatch> dispatch;
    PlanningRequestContext request;
    std::shared_ptr<const NativeJobCompilation> compilation;
    std::shared_ptr<const ExecutionPlanValidation> validation;
    std::mutex execution_mutex;
};
NativeResultStageExecution NativeResultStageExecution::create(e::PlanningOwnerAccess &access, int32_t stage_id,
        const NativeRDDExecution &execution, e::PlanningRDD::Ptr source,
        e::PlanningBorrow<const e::QueryExecutionSession> session, PlanningRequestContext request) {
    return create_bound(access, stage_id, prepare_binding(access, execution, source), source, session, std::move(request));
}
NativeResultStageExecution::Binding NativeResultStageExecution::prepare_binding(e::PlanningOwnerAccess &access,
        const NativeRDDExecution &execution, e::PlanningRDD::Ptr source) {
    if (!source || !execution.query.native_job ||
            execution.query.native_job->definition != execution.query.validation)
        throw std::invalid_argument("native Result stage requires its actual lowered source and Job definition");
    const auto plan = source->region();
    if (!execution.result_plan.matches(access, plan, execution.query))
        throw std::invalid_argument("native Result stage plan differs from its actual lowering binding");
    // Keep the lowering-issued proof's actual owner, rather than relying on
    // a caller's shared_ptr alias to the same validation object.
    return {access.identity_key(plan), execution.query.native_job, execution.result_plan.validation_};
}
NativeResultStageExecution NativeResultStageExecution::create_bound(e::PlanningOwnerAccess &access, int32_t stage_id,
        const Binding &binding, e::PlanningRDD::Ptr source,
        e::PlanningBorrow<const e::QueryExecutionSession> session, PlanningRequestContext request) {
    if (!source || !session || binding.compilation->definition != binding.validation ||
            !access.matches_identity(binding.plan, source->region()))
        throw std::invalid_argument("native Result stage requires its bound source and Session");
    const auto plan = source->region();
    (void)access.member(plan); (void)access.member(session);
    auto dispatch = native_result_stage_detail::Dispatch::create(access.identity_key(plan));
    using Capture = std::tuple<c::QualifiedNative<std::shared_ptr<native_result_stage_detail::Dispatch>>>;
    auto handler = aq::ResultQueryStageExec::Handler::make(access, Capture{c::qualify_native(dispatch)},
        [](e::PlanningOwnerAccess &access, const Capture &source,
                e::SparkPlan::Ptr actual) {
            c::PlanningFailure::Ptr closed;
            try { throw std::runtime_error("native Result stage source closed before handler completion"); }
            catch (...) { closed = c::PlanningFailure::capture_current(access); }
            auto signal = aq::NativeMaterializationSignal::create();
            auto outcome = aq::MaterializationOutcome::from_signal(access, signal, closed);
            std::get<0>(source).get()->submit(actual, signal);
            return aq::MaterializationFuture(outcome);
        });
    auto stage = c::NodeFactory<aq::ResultQueryStageExec>::make(access, stage_id, plan, handler);
    return NativeResultStageExecution(std::make_shared<Impl>(access.dispatcher(), access.export_root(stage),
        access.export_root(session), std::move(dispatch), std::move(request), binding.compilation, binding.validation));
}
aq::NativeMaterializationResult NativeResultStageExecution::execute(NetworkCoordinator &coordinator,
        QueryExecutionDefinition definition, QueryResultDelivery delivery) const {
    const auto state = impl_;
    if (!state) throw std::logic_error("empty native Result stage execution owner");
    std::thread::id planning_thread;
    state->owner.invoke([&](e::PlanningOwnerAccess &) { planning_thread = std::this_thread::get_id(); });
    if (planning_thread == std::this_thread::get_id())
        throw std::logic_error("native Result stage cannot block its planning owner");
    if (!definition.plan || definition.native_job != state->compilation ||
        definition.native_job.owner_before(state->compilation) || state->compilation.owner_before(definition.native_job) ||
        definition.native_job->definition != state->validation ||
        !execution_plan_matches_validation(definition.plan->plan(), state->validation))
        throw std::invalid_argument("native Result execution differs from its bound lowering artifact");
    std::lock_guard<std::mutex> running(state->execution_mutex);
    aq::ResultQueryStageSubmission submission;
    aq::MaterializationProducerGuard producer;
    state->owner.invoke([&](e::PlanningOwnerAccess &access) {
        auto captured = state->request.activate_captured();
        auto active = access.borrow(state->session)->activate_query();
        const auto stage = access.borrow(state->stage);
        if (stage->is_materialized() || stage->has_failed() || !state->dispatch->empty())
            throw std::logic_error("native Result action already consumed or has an unclaimed request");
        try {
            submission = aq::ResultQueryStageSubmission::start(access, stage);
            producer = aq::MaterializationProducerGuard::create(access, submission.future(), state->dispatch->take());
        } catch (...) {
            state->dispatch->clear_unstarted(); // No native execution has started.
            throw;
        }
    });
    bool settled = false;
    try {
        auto captured = state->request.activate_captured();
        auto value = execute_native_result_handler(coordinator, std::move(definition), delivery, state->owner);
        producer.success(value); settled = true;
        submission.publish();
        return value;
    } catch (...) {
        const auto original = std::current_exception();
        if (!settled) {
            c::PlanningFailureHandle failure;
            try {
                state->owner.invoke([&](e::PlanningOwnerAccess &access) {
                    auto captured = state->request.activate_captured();
                    auto active = access.borrow(state->session)->activate_query();
                    failure = c::PlanningFailure::export_handle(access,
                        capture_native_materialization_failure(access, original));
                });
                producer.failure(std::move(failure));
            } catch (...) { std::terminate(); } // Never substitute a prepared close error.
            try { submission.publish(); } catch (...) { /* Preserve the original execution failure. */ }
        }
        std::rethrow_exception(original);
    }
}
bool NativeResultStageExecution::is_materialized() const {
    const auto state = impl_;
    if (!state) throw std::logic_error("empty native Result stage execution owner");
    bool result = false;
    state->owner.invoke([&](e::PlanningOwnerAccess &access) { result = access.borrow(state->stage)->is_materialized(); });
    return result;
}
bool NativeResultStageExecution::has_failed() const {
    const auto state = impl_;
    if (!state) throw std::logic_error("empty native Result stage execution owner");
    bool result = false;
    state->owner.invoke([&](e::PlanningOwnerAccess &access) { result = access.borrow(state->stage)->has_failed(); });
    return result;
}
c::PlanningFailureHandle NativeResultStageExecution::failure() const {
    const auto state = impl_;
    if (!state) throw std::logic_error("empty native Result stage execution owner");
    c::PlanningFailureHandle result;
    state->owner.invoke([&](e::PlanningOwnerAccess &access) {
        if (const auto failure = access.borrow(state->stage)->error())
            result = c::PlanningFailure::export_handle(access, failure);
    });
    return result;
}
namespace {
class NativeResultAction final : public ResultAction {
public:
    NativeResultAction(NativeResultStageExecution stage, std::shared_ptr<const NativeAQEControllerContext> controller)
        : stage_(std::move(stage)), controller_(std::move(controller)) {}
    DeliveredQueryResult execute(NetworkCoordinator &coordinator, QueryExecutionDefinition definition,
            QueryResultDelivery delivery) override {
        if (definition.result_action_factory)
            throw std::invalid_argument("Result action factory must be extracted before execution");
        if (definition.adaptive_controller && definition.adaptive_controller != controller_)
            throw std::invalid_argument("Result action received a foreign controller");
        definition.adaptive_controller = controller_;
        auto value = stage_.execute(coordinator, std::move(definition), delivery);
        return value.get<NativeResultHandlerValue>().result();
    }
private:
    NativeResultStageExecution stage_;
    std::shared_ptr<const NativeAQEControllerContext> controller_;
};
} // namespace
namespace native_result_stage_detail {
class Factory final : public ResultActionFactory {
public:
    Factory(e::PlanningOwnerAccess &access, const NativeRDDExecution &execution,
            e::PlanningRDD::Ptr source, e::PlanningBorrow<const e::QueryExecutionSession> session,
            PlanningRequestContext request)
        : owner_(access.dispatcher()), binding_(NativeResultStageExecution::prepare_binding(access, execution, source)),
          source_(access.export_root(source)),
          session_(access.export_root(session)), request_(std::move(request)),
          controller_(NativeAQEControllerContext::create(access, binding_.validation)) {
        if (!session || execution.query.result_action_factory)
            throw std::invalid_argument("Result factory requires its original lowered source and Session");
    }
    std::unique_ptr<ResultAction> create() const override {
        std::unique_ptr<ResultAction> result;
        owner_.invoke([&](e::PlanningOwnerAccess &access) {
            auto captured = request_.activate_captured();
            auto active = access.borrow(session_)->activate_query();
            auto stage = NativeResultStageExecution::create_bound(access, controller_->next_id(access), binding_,
                access.borrow(source_), access.borrow(session_), request_);
            result = std::make_unique<NativeResultAction>(std::move(stage), controller_);
        });
        return result;
    }
private:
    e::PlanningDispatcher owner_;
    const NativeResultStageExecution::Binding binding_;
    e::PlanningRoot<const e::PlanningRDD> source_;
    e::PlanningRoot<const e::QueryExecutionSession> session_;
    PlanningRequestContext request_;
    std::shared_ptr<const NativeAQEControllerContext> controller_;
};
} // namespace native_result_stage_detail
std::shared_ptr<const ResultActionFactory> make_native_result_action_factory(
        e::PlanningOwnerAccess &access, const NativeRDDExecution &execution, e::PlanningRDD::Ptr source,
        e::PlanningBorrow<const e::QueryExecutionSession> session, PlanningRequestContext request) {
    return std::make_shared<native_result_stage_detail::Factory>(access, execution, source, session, std::move(request));
}
} // namespace lemo
