#include "lemo/adaptive/output_statistics.hpp"
#include "lemo/master/coordinator.hpp"
#include "lemo/cli/native_adaptive_result_action.hpp"
#include "lemo/cli/native_materialization_failure.hpp"
#include "lemo/cli/native_result_action.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/common/rpc_trace.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include <mutex>
#include <climits>
#include <thread>

namespace lemo::native_adaptive_result_detail {
namespace e = execution;
namespace a = execution::adaptive;
namespace c = catalyst;
// Source-issued native outbox. Weak identity and a wake signal only: no graph,
// Root, producer, dispatcher, callback, cancellation authority or result value.
class ResultDispatch final {
public:
    static std::shared_ptr<ResultDispatch> create() {
        auto value = std::shared_ptr<ResultDispatch>(new ResultDispatch()); value->issued_ = value; return value;
    }
    static bool is_issued(const std::shared_ptr<ResultDispatch> &value) {
        if (!value) return false;
        auto issued = value->issued_.lock();
        return issued.get() == value.get() && !issued.owner_before(value) && !value.owner_before(issued);
    }
    void submit(e::SparkPlan::Ptr plan, a::NativeMaterializationSignal signal) {
        if (submitted_) throw std::logic_error("source Result handler already submitted for this action");
        plan_ = e::CurrentAccess::get().identity_key(plan); signal_ = std::move(signal); submitted_ = true;
    }
    a::NativeMaterializationSignal authenticate(e::SparkPlan::Ptr plan) const {
        if (!submitted_ || !e::CurrentAccess::get().matches_identity(plan_, plan))
            throw std::invalid_argument("source Result submission differs from its actual handler request");
        return signal_;
    }
private:
    ResultDispatch() = default;
    std::weak_ptr<ResultDispatch> issued_;
    e::PlanningObjectIdentity plan_;
    a::NativeMaterializationSignal signal_;
    bool submitted_ = false;
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<native_adaptive_result_detail::ResultDispatch>> {
    static std::shared_ptr<native_adaptive_result_detail::ResultDispatch> prepare(std::shared_ptr<native_adaptive_result_detail::ResultDispatch> value) { return value; }
    static void validate(const std::shared_ptr<native_adaptive_result_detail::ResultDispatch> &value) {
        if (!native_adaptive_result_detail::ResultDispatch::is_issued(value)) throw std::invalid_argument("foreign adaptive Result outbox");
    }
};
}
namespace lemo::native_adaptive_result_detail {
// The actual source handler is owned here, so its Submission is routed to the
// external driver rather than an unrelated upstream Result provider.
class DriverServices final : public NativeAdaptivePlanServices {
    using Outbox = c::QualifiedNative<std::shared_ptr<ResultDispatch>>;
    using GCArgs = std::tuple<cppgc::Member<const NativeAdaptivePlanServices>, Outbox>;
    friend struct c::NodeFactory<DriverServices>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, NativeAdaptivePlanServices::Ptr services, std::shared_ptr<ResultDispatch> outbox) {
        if (!services) throw std::invalid_argument("adaptive Result action requires actual plan services");
        return {access.member(services), c::qualify_native(std::move(outbox))};
    }
public:
    DriverServices(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : NativeAdaptivePlanServices(access), fields_(std::move(args)) {}
    void set_parallelism(uint32_t value) const {
        if (!value || value > uint32_t(INT_MAX)) throw e::UnsupportedQueryExecutionPath("source scheduler parallelism exceeds Int domain");
        parallelism_ = int32_t(value);
    }
    int32_t runtime_default_parallelism() const override {
        if (!parallelism_) throw std::logic_error("source decision has no actual scheduler capacity snapshot");
        return parallelism_;
    }
    Rules preprocessing_rules(a::AdaptiveExecutionContext::Ptr context) const override { return services()->preprocessing_rules(context); }
    e::SparkPlan::Ptr post_stage_creation(e::SparkPlan::Ptr plan, bool columnar) const override { return services()->post_stage_creation(plan, columnar); }
    BroadcastRuntime broadcast_runtime(e::PlanningBorrow<const e::exchange::BroadcastExchangeLike> exchange) const override { return services()->broadcast_runtime(exchange); }
    a::TableCacheQueryStageExec::Handler table_cache_materialization_handler() const override { return services()->table_cache_materialization_handler(); }
    void register_non_shuffle_submission(a::StageMaterializationSubmission::Ptr submission) const override {
        if (e::CurrentAccess::get().cast<const a::ResultQueryStageExec>(submission->stage()))
            (void)fields_.get<1>().get()->authenticate(submission->stage()->plan());
        else services()->register_non_shuffle_submission(submission);
    }
    void Trace(cppgc::Visitor *v) const override { NativeAdaptivePlanServices::Trace(v); fields_.Trace(v); }
private:
    NativeAdaptivePlanServices::Ptr services() const { return e::CurrentAccess::get().local(fields_.get<0>()); }
    mutable int32_t parallelism_ = 0;
    c::PlanningFields<cppgc::Member<const NativeAdaptivePlanServices>, Outbox> fields_;
};
struct BindingRoot {
    e::PlanningRoot<const e::exchange::ShuffleExchangeLike> exchange;
    int32_t shuffle;
    uint32_t id, producer, port, buckets;
    e::PlanningRoot<const NativeShuffledPlanningRDD> reader;
};
struct Inputs {
    Inputs(e::PlanningOwnerAccess &access, const NativeRDDExecution &value, e::PlanningRDD::Ptr source,
            e::QueryExecution::Ptr qe, NativeAdaptivePlanServices::Ptr services,
            const std::vector<NativeShuffleQueryStageBinding> &bindings, NativeAdaptiveRevisionDriverFactory revisions,
            PlanningRequestContext request)
        : owner(access.dispatcher()), proof(value.result_plan), compilation(value.query.native_job), source(access.export_root(source)), qe(access.export_root(qe)),
          services(access.export_root(services)), revisions(std::move(revisions)), request(std::move(request)),
          ids(NativeAQEControllerContext::create(access, proof.validation())) {
        for (const auto &binding : bindings) {
            e::PlanningRoot<const NativeShuffledPlanningRDD> reader;
            if (binding.reader) reader = access.export_root(binding.reader);
            roots.push_back({access.export_root(binding.exchange), binding.shuffle_id,
                binding.exchange_id, binding.producer_stage, binding.output_port, binding.buckets, std::move(reader)});
        }
    }
    std::vector<NativeShuffleQueryStageBinding> bindings(e::PlanningOwnerAccess &access) const {
        std::vector<NativeShuffleQueryStageBinding> values;
        for (const auto &root : roots) values.push_back({access.borrow(root.exchange), root.shuffle, root.id, root.producer, root.port, root.buckets,
            root.reader ? access.borrow(root.reader) : e::PlanningBorrow<const NativeShuffledPlanningRDD>{}});
        return values;
    }
    e::PlanningDispatcher owner;
    NativeResultPlanBinding proof;
    std::shared_ptr<const NativeJobCompilation> compilation;
    e::PlanningRoot<const e::PlanningRDD> source;
    e::PlanningRoot<const e::QueryExecution> qe;
    e::PlanningRoot<const NativeAdaptivePlanServices> services;
    std::vector<BindingRoot> roots;
    NativeAdaptiveRevisionDriverFactory revisions;
    PlanningRequestContext request;
    std::shared_ptr<const NativeAQEControllerContext> ids;
};
struct State {
    explicit State(std::shared_ptr<const Inputs> input, NetworkCoordinator &runtime)
        : input(std::move(input)), dispatch(ResultDispatch::create()), runtime(runtime) {
        // A factory can be replayed under a different request. Capture only
        // this execution's parent, including an explicit off decision.
        trace_parent = current_rpc_trace_parent();
        if (trace_parent.empty()) capture_log([&] { trace_parent = new_rpc_trace_parent(); });
    }
    const std::shared_ptr<const Inputs> input;
    const std::shared_ptr<ResultDispatch> dispatch;
    NetworkCoordinator &runtime; // Observer callbacks are closed before execute returns.
    std::string trace_parent;
    e::PlanningRoot<const DriverServices> services;
    e::PlanningRoot<const NativeAdaptiveSparkPlanExec> controller;
    e::PlanningRoot<const a::StageMaterializationSubmission> result_submission;
    a::MaterializationProducerGuard result_producer;
    std::unique_ptr<NativeAdaptiveRevisionDriver> revisions;
    std::exception_ptr error;
    bool claimed = false, detached = false, revisions_closed = false, active = false, result_settled = false;
    bool native_result_read_recovery = false;
    std::optional<a::NativeMaterializationResult> result;
    std::shared_ptr<const ExecutionPlanSnapshot> initial_definition;
    bool replanning_enabled = true;
    bool resolve_admission(e::PlanningOwnerAccess &access) {
        if (auto receipt = revisions->take_result_admission()) {
            auto plan = access.borrow(controller);
            accept(access,plan->provisional_replan_plan() ? plan->resolve_replan_admission(*receipt) :
                plan->provisional_shuffle_plan() ? plan->resolve_shuffle_admission(*receipt) :
                plan->resolve_result_admission(*receipt,revisions->result_fallback(access)));
            // Native completions may have queued while this admission was
            // suspended. Resume them in this owner turn; do not require a
            // later completion to wake an otherwise finished source prefix.
            // A subsequent admission gate keeps them queued until its receipt.
            if (active) accept(access,plan->advance_final_plan_update());
            return true;
        }
        return false;
    }
    std::unique_ptr<SourceAdaptiveRevision> prepare_source_revision(e::PlanningOwnerAccess &access,
            std::shared_ptr<const ExecutionPlanSnapshot> base, uint32_t stage, uint32_t parallelism) {
        auto plan = access.borrow(controller);
        // The native submission fence can visit ready siblings in another
        // order. Settle the source prefix conservatively, through real driver
        // receipts, before exposing the requested sibling. Never hand a
        // foreign consumer revision to this Coordinator fence or let a native
        // producer run before its source Stage/submission is registered.
        while (!plan->provisional_replan_plan() && plan->has_pending_shuffle_admission(stage)) {
            const auto before = plan->conservative_shuffle_plan();
            auto exchange = access.cast<const e::exchange::ShuffleExchangeLike>(before);
            const auto front = plan->registry()->binding_for(exchange).producer_stage;
            if (front == stage) break;
            auto candidate = revisions->prepare(access,plan,base,front,parallelism);
            if (candidate) revisions->finish(access,plan,base,candidate->decision.snapshot,false);
            resolve_admission(access);
            if (before == plan->conservative_shuffle_plan())
                throw std::logic_error("source sibling admission did not settle its actual prefix");
        }
        return revisions->prepare(access,plan,std::move(base),stage,parallelism);
    }
    void resolve_disabled_admission(e::PlanningOwnerAccess &access) {
        auto plan = access.borrow(controller);
        if (replanning_enabled || !revisions->needs_result_admission()) return;
        while(plan->provisional_replan_plan() || plan->provisional_result_plan() || plan->provisional_shuffle_plan()) {
            const auto before=plan->provisional_shuffle_plan()?plan->conservative_shuffle_plan():plan->conservative_result_plan();
            auto stage=initial_definition->plan().result_stage;
            if(auto shuffle=plan->provisional_shuffle_plan())
                stage=plan->registry()->binding_for(access.cast<const e::exchange::ShuffleExchangeLike>(shuffle)).producer_stage;
            auto candidate=revisions->prepare(access,plan,initial_definition,stage,1);
            if(candidate)throw std::logic_error("disabled source adapter proposed an EP revision");
            resolve_admission(access);
            const auto after=plan->provisional_shuffle_plan()?plan->conservative_shuffle_plan():plan->conservative_result_plan();
            if(before && before==after)throw std::logic_error("disabled source admission did not settle its actual front candidate");
        }
    }
    template<class F> void owner_turn(F &&f) {
        input->owner.invoke([&](e::PlanningOwnerAccess &access) {
            // Failure to copy diagnostic metadata must not prevent abort or
            // cleanup. An empty parent suppresses the process default.
            std::string parent;
            capture_log([&] { parent = trace_parent; });
            RpcTraceContext trace(std::move(parent));
            auto captured = input->request.activate_captured();
            auto session = access.borrow(input->qe)->session()->activate_query();
            if (controller) access.borrow(controller)->with_source_plan_scope([&] { f(access); });
            else f(access);
        });
    }
    void accept(e::PlanningOwnerAccess &access, const a::AdaptiveSparkPlanExec::ActionProgress &progress) {
        for (auto submission : progress.submissions) if (access.cast<const a::ResultQueryStageExec>(submission->stage())) {
            if (result_submission) throw std::logic_error("source action produced a second Result submission");
            auto signal = dispatch->authenticate(submission->stage()->plan());
            result_producer = a::MaterializationProducerGuard::create(access, submission->future(), signal);
            result_submission = access.export_root(submission);
            revisions->validate_result_plan(access, submission->stage()->plan());
            if (revisions->result_submitted(access,access.borrow(controller),submission)) {
                access.borrow(controller)->handoff_result_read_recovery(submission);
                native_result_read_recovery = true;
            }
        }
        if (progress.result) { result = progress.result; active = false; }
    }
    void begin(e::PlanningOwnerAccess &access, std::shared_ptr<const ExecutionPlanSnapshot> definition, bool enabled, uint32_t parallelism) {
        initial_definition = definition; replanning_enabled = enabled;
        auto context = c::NodeFactory<a::AdaptiveExecutionContext>::make(access, access.borrow(input->qe)->session(), access.borrow(input->qe));
        auto actual_services = c::NodeFactory<DriverServices>::make(access, access.borrow(input->services), dispatch);
        actual_services->set_parallelism(parallelism);
        services = access.export_root(actual_services);
        auto plan = make_native_adaptive_spark_plan(access, input->proof, access.borrow(input->source)->region(), context,
            definition, *input->ids, input->bindings(access), actual_services, access.borrow(input->source));
        controller = access.export_root(plan);
        revisions = input->revisions(access, plan, definition);
        if (!revisions) throw std::invalid_argument("native source revision factory returned no actual adapter");
        revisions->set_replanning_enabled(enabled);
        if (revisions->needs_result_admission()) plan->enable_result_admission();
        using Capture = std::tuple<c::QualifiedNative<std::shared_ptr<ResultDispatch>>>;
        auto handler = a::ResultQueryStageExec::Handler::make(access, Capture{c::qualify_native(dispatch)},
            +[](e::PlanningOwnerAccess &access, const Capture &capture, e::SparkPlan::Ptr actual) {
                c::PlanningFailure::Ptr closed;
                try { throw std::runtime_error("native adaptive Result handler closed before execution completion"); }
                catch (...) { closed = c::PlanningFailure::capture_current(access); }
                auto signal = a::NativeMaterializationSignal::create();
                auto outcome = a::MaterializationOutcome::from_signal(access, signal, closed);
                std::get<0>(capture).get()->submit(actual, signal);
                return a::MaterializationFuture(outcome);
            });
        auto progress = plan->begin_final_plan_update(handler);
        active = true;
        accept(access, progress);
        resolve_disabled_admission(access);
    }
    void advance(e::PlanningOwnerAccess &access) {
        if (!active) return;
        a::AdaptiveSparkPlanExec::ActionProgress progress;
        try { progress = access.borrow(controller)->advance_final_plan_update(); }
        catch (...) { active = false; throw; }
        accept(access, progress);
        resolve_disabled_admission(access);
    }
    void fail(e::PlanningOwnerAccess &access, std::exception_ptr failure) {
        if (!error) error = failure;
        if (result_submission && !result_settled) {
            auto actual = c::PlanningFailure::export_handle(access, capture_native_materialization_failure(access, error));
            result_producer.failure(std::move(actual)); result_settled = true;
            try { access.borrow(result_submission)->deliver_ready(); } catch (...) { /* Event precedes cleanup. */ }
        }
        try { advance(access); } catch (...) { /* Preserve the original native/source error. */ }
    }
    void detach(e::PlanningOwnerAccess &access, std::exception_ptr failure) {
        if (detached) return;
        detached = true;
        if (failure) fail(access, failure);
        else if (!result_submission) fail(access, std::make_exception_ptr(std::logic_error("native execution ended before source Result submission")));
        // A normal detach precedes the native handler return. Its pending
        // Result Future must survive until the execution owner supplies value.
    }
    void close_revisions(std::exception_ptr failure) {
        if (controller) e::CurrentAccess::get().borrow(controller)->close_stage_reuse_selection();
        if (revisions && !revisions_closed) { revisions_closed = true; revisions->close(failure); }
    }
    void abort(std::exception_ptr failure) {
        if (!controller) return; // No source work or revision adapter was created.
        owner_turn([&](e::PlanningOwnerAccess &access) {
            if (controller && !claimed) {
                try { access.borrow(controller)->registry()->abort_before_observer(failure); } catch (...) {}
            }
            fail(access, failure);
            try { close_revisions(error); } catch (...) { /* Do not replace the original action failure. */ }
        });
    }
};
class Observer final : public AdaptiveMaterializationObserver {
public:
    explicit Observer(std::weak_ptr<State> state) : state_(std::move(state)) {}
    bool source_controls_replanning() const noexcept override { return true; }
    bool source_revision_pending(uint32_t stage) override {
        auto state = get(); bool pending = false;
        state->owner_turn([&](e::PlanningOwnerAccess &access) {
            if (state->detached) return;
            auto plan = access.borrow(state->controller);
            pending = bool(plan->provisional_replan_plan()) || plan->has_pending_shuffle_admission(stage) ||
                (stage == state->initial_definition->plan().result_stage && bool(plan->provisional_result_plan()));
        });
        return pending;
    }
    bool validate_source_revision(std::shared_ptr<const ExecutionPlanSnapshot> base,
            std::shared_ptr<const ExecutionPlanSnapshot> proposed,
            SourceProposalReview *summary) override {
        auto state=get(); bool valid=false;
        state->owner_turn([&](e::PlanningOwnerAccess &access) {
            if (!state->detached) valid=state->revisions->validate_prepared(access,access.borrow(state->controller),base,proposed,summary);
        });
        return valid;
    }
    void completed(uint32_t stage, std::shared_ptr<const Materialization> source) override {
        auto state = get();
        // Read scheduler state on the execution callback thread, before owner
        // dispatch. Never wait for its lock from a planning-owner callback.
        const auto parallelism = state->runtime.adaptive_default_parallelism();
        state->owner_turn([&](e::PlanningOwnerAccess &access) {
            if (!state->detached) {
                access.borrow(state->services)->set_parallelism(parallelism);
                const auto controller=access.borrow(state->controller);
                if (const auto port=controller->broadcast_output_port(stage)) {
                    const auto &stats=source->statistics;
                    const auto output = read_output_port<uint64_t>(stats, *port, {}, ExchangeStatisticsDomain{stats.selected.size(), 1});
                    if (!output) throw std::logic_error("incomplete Broadcast output statistics");
                    std::vector<uint32_t> tasks;
                    for (const auto &identity : stats.selected) tasks.push_back(identity.task_id);
                    controller->complete_broadcast(stage,stats.query_id,stats.plan_sha256,source->generation,
                        std::move(tasks), output->summary.stored_bytes.value(), output->summary.rows.value());
                }
                state->revisions->completed(stage,std::move(source)); state->advance(access);
            }
        });
    }
    void invalidated(const TaskIdentity &identity, const std::string &) override {
        auto state = get(); const auto parallelism = state->runtime.adaptive_default_parallelism();
        state->owner_turn([&](e::PlanningOwnerAccess &access) {
            if (!state->detached) {
                access.borrow(state->services)->set_parallelism(parallelism);
                state->revisions->invalidated(identity);
                if (state->native_result_read_recovery) access.borrow(state->controller)->invalidate_result_reads();
                else {
                    state->accept(access, access.borrow(state->controller)->recover_invalidated_shuffles());
                    state->resolve_disabled_admission(access);
                }
            }
        });
    }
    std::optional<AdaptiveShuffleStatistics> shuffle_statistics(std::shared_ptr<const Materialization>, uint32_t) override {
        throw std::logic_error("numeric Shuffle views belong to the registry observer");
    }
    std::unique_ptr<SourceAdaptiveRevision> prepare_source_revision(std::shared_ptr<const ExecutionPlanSnapshot> base, uint32_t stage, uint32_t parallelism) override {
        auto state = get(); std::unique_ptr<SourceAdaptiveRevision> result;
        state->owner_turn([&](e::PlanningOwnerAccess &access) {
            for (size_t turn=0;turn<64;++turn) {
                result = state->prepare_source_revision(access,base,stage,parallelism);
                if (result || !state->resolve_admission(access)) return;
                auto plan=access.borrow(state->controller);
                if (!plan->provisional_replan_plan() && !plan->has_pending_shuffle_admission(stage) &&
                    !(stage==base->plan().result_stage && plan->provisional_result_plan())) return;
            }
            throw std::logic_error("source admission did not settle its bounded preparation turn");
        }); return result;
    }
    void finish_source_revision(std::shared_ptr<const ExecutionPlanSnapshot> base, std::shared_ptr<const ExecutionPlanSnapshot> proposed, bool installed) override {
        auto state = get(); state->owner_turn([&](e::PlanningOwnerAccess &access) {
            state->revisions->finish(access, access.borrow(state->controller), base, std::move(proposed), installed);
            state->resolve_admission(access);
            if (!installed) {
                // A rejected graph may immediately reach the original Result
                // barrier. Settle that barrier conservatively before returning
                // to a Coordinator fence that will execute the unchanged EP.
                auto plan=access.borrow(state->controller);
                for(size_t turn=0;(plan->provisional_result_plan() || plan->provisional_shuffle_plan()) && turn<64;++turn) {
                    auto stage=base->plan().result_stage;
                    if(auto shuffle=plan->provisional_shuffle_plan())stage=plan->registry()->binding_for(
                        access.cast<const e::exchange::ShuffleExchangeLike>(shuffle)).producer_stage;
                    auto candidate=state->revisions->prepare(access,plan,base,stage,1);
                    if(candidate)state->revisions->finish(access,plan,base,candidate->decision.snapshot,false);
                    if(!state->resolve_admission(access))break;
                }
                if(plan->provisional_result_plan() || plan->provisional_shuffle_plan())
                    throw std::logic_error("rejected graph did not settle its conservative source barriers");
            }
        });
    }
    void close(std::exception_ptr error) override {
        auto state = get(); state->owner_turn([&](e::PlanningOwnerAccess &access) { state->detach(access, error); });
    }
private:
    std::shared_ptr<State> get() const { auto state = state_.lock(); if (!state) throw std::logic_error("source Result execution owner expired"); return state; }
    const std::weak_ptr<State> state_;
};
class Action final : public ResultAction {
public:
    explicit Action(std::shared_ptr<const Inputs> input) : input_(std::move(input)) {}
    DeliveredQueryResult execute(NetworkCoordinator &coordinator, QueryExecutionDefinition definition, QueryResultDelivery delivery) override {
        std::thread::id owner;
        input_->owner.invoke([&](e::PlanningOwnerAccess &) { owner = std::this_thread::get_id(); });
        if (owner == std::this_thread::get_id()) throw std::logic_error("native adaptive Result action cannot block its planning owner");
        std::lock_guard<std::mutex> lock(mutex_);
        if (used_) throw std::logic_error("native adaptive Result action already consumed");
        used_ = true;
        if (definition.result_action_factory || !definition.plan || definition.plan->query() != coordinator.query_id() ||
                definition.native_job != input_->compilation ||
                definition.native_job.owner_before(input_->compilation) ||
                input_->compilation.owner_before(definition.native_job) ||
                (definition.adaptive_controller && definition.adaptive_controller != input_->ids) ||
                input_->compilation->definition != input_->proof.validation() ||
                !execution_plan_matches_validation(definition.plan->plan(), input_->proof.validation()))
            throw std::invalid_argument("native adaptive Result action received another lowering/query/controller");
        auto state = std::make_shared<State>(input_,coordinator);
        try {
            const auto parallelism = coordinator.adaptive_default_parallelism();
            state->owner_turn([&](e::PlanningOwnerAccess &access) { state->begin(access, definition.plan, coordinator.adaptive_replanning_enabled(),parallelism); });
            NativeMaterializationObserverFactory factory;
            const std::weak_ptr<State> weak = state;
            state->owner_turn([&](e::PlanningOwnerAccess &access) {
                factory = make_native_source_shuffle_query_stage_observer(access, access.borrow(state->controller)->registry(),
                    [weak](auto, auto) { return std::make_unique<Observer>(weak); });
            });
            auto adaptive = std::make_shared<AdaptivePhysicalPlan>(definition.adaptive ? *definition.adaptive : AdaptivePhysicalPlan{});
            adaptive->materialization_observer = [factory, weak](auto plan, auto controller) {
                auto state = weak.lock(); if (!state) throw std::logic_error("adaptive Result owner expired before observer claim");
                auto observer = factory(std::move(plan), std::move(controller));
                state->input->owner.invoke([&](e::PlanningOwnerAccess &) { state->claimed = true; });
                return observer;
            };
            definition.adaptive = std::move(adaptive); definition.adaptive_controller = input_->ids;
            auto captured = input_->request.activate_captured();
            auto value = execute_native_result_handler(coordinator, std::move(definition), delivery, input_->owner);
            state->owner_turn([&](e::PlanningOwnerAccess &access) {
                if (state->error) std::rethrow_exception(state->error);
                if (!state->detached || !state->result_submission || state->result_settled)
                    throw std::logic_error("native Result return lacks its exact detached source submission");
                state->result_producer.success(value); state->result_settled = true;
                access.borrow(state->result_submission)->deliver_ready();
                state->advance(access);
                if (!state->result || !state->result->same_instance(value)) throw std::logic_error("source Result did not consume its actual native handler value");
                try { state->close_revisions({}); } catch (...) { /* Published success is not replaced by cleanup failure. */ }
            });
            return state->result->get<NativeResultHandlerValue>().result();
        } catch (...) {
            auto original = std::current_exception();
            try { state->abort(original); } catch (...) { std::terminate(); } // Never substitute a prepared close failure.
            std::rethrow_exception(original);
        }
    }
private:
    const std::shared_ptr<const Inputs> input_;
    std::mutex mutex_;
    bool used_ = false;
};
class Factory final : public ResultActionFactory {
public:
    explicit Factory(std::shared_ptr<const Inputs> input) : input_(std::move(input)) {}
    std::unique_ptr<ResultAction> create() const override { return std::make_unique<Action>(input_); }
private:
    const std::shared_ptr<const Inputs> input_;
};
} // namespace lemo::native_adaptive_result_detail
namespace lemo {
std::shared_ptr<const ResultActionFactory> make_native_adaptive_result_action_factory(execution::PlanningOwnerAccess &access,
        const NativeRDDExecution &execution, execution::PlanningRDD::Ptr source, execution::QueryExecution::Ptr qe,
        NativeAdaptivePlanServices::Ptr services, std::vector<NativeShuffleQueryStageBinding> bindings,
        NativeAdaptiveRevisionDriverFactory revisions, PlanningRequestContext request) {
    if (!source || !qe || !services || !revisions || !execution.query.native_job || execution.query.result_action_factory ||
            execution.query.native_job->definition != execution.query.validation ||
            !execution.result_plan.matches(access, source->region(), execution.query) ||
            !request.matches_sql_conf(qe->session()->sql_conf()) || qe->to_rdd() != source)
        throw std::invalid_argument("adaptive Result factory requires actual lowering, QueryExecution, services and revision driver");
    return std::make_shared<native_adaptive_result_detail::Factory>(std::make_shared<native_adaptive_result_detail::Inputs>(
        access, execution, source, qe, services, bindings, std::move(revisions), std::move(request)));
}
} // namespace lemo
