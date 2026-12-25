#include "lemo/cli/native_read_result.hpp"
#include "native_result_budget.hpp"
#include "native_result_recipe.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/compilation/adaptive_plan.hpp"
#include "lemo/cli/native_result_stage.hpp"
#include "lemo/cli/native_aqe_observer.hpp"
#include "lemo/cli/native_materialization_failure.hpp"
#include "lemo/execution/adaptive/result_query_stage_exec.hpp"
#include <algorithm>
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
    const auto binding = prepare_binding(access, execution, source);
    return create_bound(access, stage_id, binding, source->region(), session, std::move(request));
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
        const Binding &binding, e::SparkPlan::Ptr plan,
        e::PlanningBorrow<const e::QueryExecutionSession> session, PlanningRequestContext request) {
    if (!plan || !session || binding.compilation->definition != binding.validation ||
            !access.matches_identity(binding.plan, plan))
        throw std::invalid_argument("native Result stage requires its bound source and Session");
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
class NativeResultRecipe final {
public:
    ExecutionPlan plan;
    std::shared_ptr<const ExecutionPlanValidation> validation;
    AdaptiveShuffleReadPolicy policy;
    std::shared_ptr<const NativeJobShape> shape;
    c::PlanSchema schema;
    physical::ResultContract contract;
    // Preserve repeated output identities without keeping the old ExprIds.
    std::vector<size_t> first_slots;
    std::string environment;
    std::string udf_bindings;
};
bool result_recipe_matches_environment(const NativeResultRecipe &recipe, const std::string &environment) {
    return recipe.environment == environment;
}
namespace native_result_stage_detail {
// This owner-local leaf represents the sealed terminal definition, never an
// input scan. It has no standalone execute path. Its exact identity is checked
// both when creating the Result action and when the handler submits it.
class BoundResult final : public e::LeafExecNode {
    using Stored = typename c::FieldCodec<Attributes>::Stored;
    struct GCArgs { GCBase base; std::tuple<Stored> fields; };
    friend struct lemo::catalyst::NodeFactory<BoundResult>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, const NativeResultRecipe &recipe) {
        Attributes attrs;
        for (const auto &field : recipe.schema.fields) {
            const auto first = recipe.first_slots.at(attrs.size());
            const auto id = first == attrs.size() ? c::ExprId::new_expr_id() : attrs.at(first)->expr_id();
            attrs.push_back(c::NodeFactory<c::AttributeReference>::make(access, field.name,
                field.data_type, field.nullable, field.metadata, id,
                std::vector<std::string>{}, std::optional<c::TypeAnnotationsPtr>{field.type_annotations}));
        }
        return {prepare_base(access), {c::FieldCodec<Attributes>::store(access, attrs)}};
    }
public:
    BoundResult(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override {
        auto access = c::CurrentAccess::get();
        return c::FieldRead<Stored>::read(access, fields_.get<0>());
    }
    std::string node_name() const override { return "BoundNativeResult"; }
    std::string arg_string(int32_t) const override { return "sealed terminal result"; }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {{"columns", std::to_string(fields_.get<0>().size())}}; }
    Expressions expression_arguments() const override {
        auto values = output();
        return {values.begin(), values.end()};
    }
    Ptr copy_with_expressions(Expressions) const override {
        throw std::logic_error("bound Result cannot change its expressions");
    }
    void Trace(cppgc::Visitor *v) const override { LeafExecNode::Trace(v); fields_.Trace(v); }
protected:
    e::PlanningRDD::Ptr do_execute() const override {
        throw std::logic_error("bound Result requires its native action");
    }
    Ptr copy_with_children(Children) const override {
        throw std::logic_error("bound Result cannot change its source identity");
    }
    bool same_parameters(const e::SparkPlan &other) const override { return this == &other; }
    size_t parameter_hash() const override { return std::hash<const void *>{}(this); }
private:
    c::PlanningFields<Stored> fields_;
};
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
    Factory(e::PlanningOwnerAccess &access, e::SparkPlan::Ptr result,
            e::PlanningBorrow<const e::QueryExecutionSession> session, PlanningRequestContext request,
            const CompiledQuery &query)
        : owner_(access.dispatcher()), binding_({access.identity_key(result), query.native_job, query.validation}),
          restored_(access.export_root(result)), session_(access.export_root(session)), request_(std::move(request)),
          controller_(NativeAQEControllerContext::create(access, binding_.validation)) {}
    std::shared_ptr<const NativeResultRecipe> capture(const NativeReadCompilationResult &result,
            const std::shared_ptr<sql::internal::SQLConf> &conf, Budget budget) const {
        const auto &plan = result.query;
        if (!source_ || !request_.matches_sql_conf(conf) || plan.native_job != binding_.compilation ||
                plan.validation != binding_.validation || !execution_plan_matches_validation(plan, binding_.validation))
            return {};
        auto shape = capture_result_shape(*binding_.compilation);
        if (!shape) return {};
        std::string environment;
        owner_.invoke([&](e::PlanningOwnerAccess &access) {
            auto captured = request_.activate_captured();
            auto session = access.borrow(session_);
            auto active = session->activate_query();
            const auto region = access.borrow(source_)->region();
            if (session->sql_conf() == conf && access.matches_identity(binding_.plan, region) &&
                    region->deterministic()) environment = result_binding_environment(access, session);
        });
        const auto &ids = result.output_expr_ids;
        if (environment.empty() || ids.size() != result.public_schema.fields.size() ||
                !budget.charge(environment.size())) return {};
        std::vector<size_t> first_slots;
        for (const auto &id : ids)
            first_slots.push_back(std::find(ids.begin(), ids.end(), id) - ids.begin());
        return std::make_shared<const NativeResultRecipe>(NativeResultRecipe{plan, binding_.validation,
            *plan.adaptive->shuffle_read_policy, std::move(shape), result.public_schema, result.result,
            std::move(first_slots), std::move(environment), plan.udf_bindings});
    }
    std::unique_ptr<ResultAction> create() const override {
        std::unique_ptr<ResultAction> result;
        owner_.invoke([&](e::PlanningOwnerAccess &access) {
            auto captured = request_.activate_captured();
            auto active = access.borrow(session_)->activate_query();
            auto stage = NativeResultStageExecution::create_bound(access, controller_->next_id(access), binding_,
                restored_ ? access.borrow(restored_) : access.borrow(source_)->region(),
                access.borrow(session_), request_);
            result = std::make_unique<NativeResultAction>(std::move(stage), controller_);
        });
        return result;
    }
private:
    e::PlanningDispatcher owner_;
    const NativeResultStageExecution::Binding binding_;
    e::PlanningRoot<const e::PlanningRDD> source_;
    e::PlanningRoot<const e::SparkPlan> restored_;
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
namespace {
using native_result_stage_detail::Budget;

bool charge_computation(Budget &budget, const TaskComputationBase &base) {
    // Encoded bytes include the source and output contracts. Allow for the
    // decoded region, fragment copies and the retained checked subtree.
    if (base.range_sample() || base.range_map() || !base.metrics().empty() ||
            !base.metric_expectations().empty() || !budget.charge(sizeof(base)) ||
            !budget.charge(base.encoded_fragment().size(), 8) || !budget.array(base.children())) return false;
    for (const auto &child : base.children())
        if (!child || !charge_computation(budget, *child)) return false;
    return true;
}

bool within_result_budget(const NativeReadCompilationResult &result, Budget &budget) {
    const auto &plan = result.query;
    const auto &stage = plan.stages.front();
    if (!budget.charge(plan.strategy_reason.size()) || !budget.charge(plan.udf_bindings.size()) ||
            !budget.array(plan.snapshots) ||
            !budget.array(stage.tasks) || stage.checked_computations.size() > 1) return false;
    for (const auto &snapshot : plan.snapshots)
        if (!budget.charge(snapshot.table_id.size()) || !budget.charge(snapshot.metadata_uri.size())) return false;
    for (const auto &task : stage.tasks) {
        if (!budget.array(task.inputs) || !budget.array(task.input_ports) ||
                !budget.array(task.output_ports)) return false;
        for (const auto &input : task.inputs)
            if (input.producer || input.range || input.cache || input.shuffle ||
                    !budget.charge(input.uri.size()) || !budget.schema(input.parquet_read_schema)) return false;
        for (const auto &port : task.input_ports)
            if (!budget.array(port.inputs)) return false;
        for (const auto &port : task.output_ports)
            if (!budget.array(port.key_fields)) return false;
    }
    const auto &contract = result.result;
    if (!budget.array(result.public_schema.fields) || !budget.array(contract.columns) ||
            !budget.array(contract.bindings) || !budget.array(contract.ordering)) return false;
    for (const auto &field : result.public_schema.fields)
        if (!field.metadata.empty() || !budget.charge(field.name.size()) ||
                (field.type_annotations && (!field.type_annotations->fields().empty() ||
                    !field.type_annotations->children().empty()))) return false;
    const auto comparison = [&](const physical::ComparisonSemantics &semantics) {
        return budget.charge(semantics.domain.size()) && budget.charge(semantics.collation.size());
    };
    for (const auto &column : contract.columns)
        if (!budget.charge(column.name.size()) || !comparison(column.comparison)) return false;
    for (const auto &key : contract.ordering)
        if (!comparison(key.comparison)) return false;
    const auto base = checked_stage_computation(stage, 0);
    // The immutable checked tree is shared with validation. Account for
    // it once, separately from the two expanded task definitions.
    Budget checked(1024 * 1024);
    return base && charge_computation(checked, *base);
}
} // namespace
std::shared_ptr<const NativeResultRecipe> capture_result_recipe(
        const NativeReadCompilationResult &result, const std::shared_ptr<sql::internal::SQLConf> &conf) {
    const auto &plan = result.query;
    const auto *factory = dynamic_cast<const native_result_stage_detail::Factory *>(plan.result_action_factory.get());
    if (!factory || !plan.native_job || !plan.validation || plan.lifecycle || plan.preparation ||
            plan.cache_read_fallback || !plan.cache_generations.empty() || plan.cache_preparation ||
            plan.subquery_preparation || plan.stages.size() != 1 || !plan.historical_stages.empty()) return {};
    const auto &job = *plan.native_job;
    if (job.action != NativeJobCompilation::Action::Result || job.source_plan_selected ||
            !job.preparation_stages.empty() || job.stages.size() != 1 || job.make_listener ||
            job.registered || job.action_failed || job.make_result_observer) return {};
    const auto &stage = plan.stages.front();
    if (!stage.native_fragment || stage.table_output || !stage.exchanges.empty() ||
            !stage.native_variants.empty() || !stage.shuffle_reads.empty() || stage.tasks.size() > 256 ||
            job.stages.front().execution_stage != plan.result_stage ||
            job.stages.front().output_port != plan.result_port) return {};
    if (!plan.adaptive || plan.adaptive->materialization_observer || !plan.adaptive->regions.empty() ||
            plan.adaptive->encode || plan.adaptive->select_equi_join || !plan.adaptive->shuffle_read_policy ||
            plan.adaptive->shuffle_read_policy->definition != plan.validation ||
            !plan.adaptive->shuffle_read_policy->groups.empty() ||
            !plan.adaptive->shuffle_read_policy->source_groups.empty()) return {};
    // Charge each expanded definition, including the binding environment.
    Budget budget(256 * 1024);
    if (stage.native_fragment->payload.size() > 32 * 1024 || result.public_schema.fields.size() > 256 ||
            !result.partition_pruning.empty() || !within_result_budget(result, budget)) return {};
    return factory->capture(result, conf, budget);
}
std::optional<NativeReadCompilationResult> bind_result_recipe(const NativeResultRecipe &recipe,
        e::PlanningOwnerAccess &access, e::PlanningBorrow<const e::QueryExecutionSession> session,
        const std::shared_ptr<NativeSparkContext> &context, PlanningRequestContext request) {
    if (!recipe.shape || !session || !request.matches_sql_conf(session->sql_conf()) ||
            !execution_plan_matches_validation(recipe.plan, recipe.validation)) return {};
    auto active = session->activate_query();
    // A ReadKey matches the frontend request, not the live DuckDB defaults.
    // A valid but different environment is a miss. A broken freeze must fail.
    if (!result_recipe_matches_environment(recipe, result_binding_environment(access, session))) return {};
    CompiledQuery query(recipe.plan);
    query.udf_bindings = recipe.udf_bindings;
    query.validation = recipe.validation;
    auto adaptive = std::make_shared<AdaptivePhysicalPlan>();
    adaptive->shuffle_read_policy = recipe.policy;
    query.adaptive = std::move(adaptive);
    query.native_job = bind_result_shape(*recipe.shape, context, query);
    if (!query.native_job) return {};
    const auto bound = c::NodeFactory<native_result_stage_detail::BoundResult>::make(access, recipe);
    query.result_action_factory = std::make_shared<native_result_stage_detail::Factory>(access,
        bound, session, std::move(request), query);
    std::vector<c::ExprId> ids;
    for (const auto &column : bound->output()) ids.push_back(column->expr_id());
    return NativeReadCompilationResult{std::move(query), recipe.contract, recipe.schema, std::move(ids), {}};
}
} // namespace lemo
