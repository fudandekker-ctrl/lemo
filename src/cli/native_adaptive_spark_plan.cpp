#include "lemo/cli/native_adaptive_spark_plan.hpp"
#include <algorithm>

namespace lemo {
namespace e = execution;
namespace a = execution::adaptive;
namespace c = catalyst;
NativeAdaptiveSparkPlanExec::GCArgs NativeAdaptiveSparkPlanExec::prepare(e::PlanningOwnerAccess &access,
        e::SparkPlan::Ptr input, a::AdaptiveExecutionContext::Ptr context, a::QueryStageIdGenerator::Ptr ids,
        NativeSourceShuffleStageRegistry::Ptr registry, NativeAdaptivePlanServices::Ptr services, bool columnar, bool subquery) {
    if (!registry || !services)
        throw std::invalid_argument("native adaptive controller requires its actual registry and complete execution services");
    return {prepare_base(access, input, context, ids, columnar, subquery), {access.member(registry), access.member(services)}};
}
NativeAdaptiveSparkPlanExec::NativePtr NativeAdaptiveSparkPlanExec::create(e::PlanningOwnerAccess &access,
        e::SparkPlan::Ptr input, a::AdaptiveExecutionContext::Ptr context, a::QueryStageIdGenerator::Ptr ids,
        NativeSourceShuffleStageRegistry::Ptr registry, NativeAdaptivePlanServices::Ptr services, bool columnar, bool subquery) {
    return c::NodeFactory<NativeAdaptiveSparkPlanExec>::make(access, input, context, ids, registry, services, columnar, subquery);
}
NativeSourceShuffleStageRegistry::Ptr NativeAdaptiveSparkPlanExec::registry() const {
    return e::CurrentAccess::get().local(native_fields_.get<0>());
}
NativeAdaptivePlanServices::Ptr NativeAdaptiveSparkPlanExec::services() const {
    return e::CurrentAccess::get().local(native_fields_.get<1>());
}
void NativeAdaptiveSparkPlanExec::Trace(cppgc::Visitor *v) const {
    AdaptiveSparkPlanExec::Trace(v); native_fields_.Trace(v);
}
NativeAdaptiveSparkPlanExec::PhysicalRules NativeAdaptiveSparkPlanExec::preprocessing_rules() const {
    return services()->preprocessing_rules(context());
}
e::SparkPlan::Ptr NativeAdaptiveSparkPlanExec::apply_post_stage_creation_rules(e::SparkPlan::Ptr plan, bool columnar) const {
    auto result = services()->post_stage_creation(plan, columnar);
    if (!result) throw std::logic_error("native AQE post-stage services returned no plan");
    return result;
}
NativeAdaptiveSparkPlanExec::ShuffleStageRuntime NativeAdaptiveSparkPlanExec::shuffle_stage_runtime(
        e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange) const {
    // Exact lowering identity is required. An optimizer-created Exchange needs
    // new native lowering proof, not a canonical-name alias to old EP output.
    auto runtime = registry()->runtime_for(exchange);
    return {std::move(runtime.runtime), runtime.outcome, runtime.read_source};
}
NativeAdaptiveSparkPlanExec::BroadcastStageRuntime NativeAdaptiveSparkPlanExec::broadcast_stage_runtime(
        e::PlanningBorrow<const e::exchange::BroadcastExchangeLike> exchange) const {
    auto runtime = services()->broadcast_runtime(exchange);
    return {std::move(runtime.runtime), runtime.outcome};
}
void NativeAdaptiveSparkPlanExec::on_stage_submitted(a::StageMaterializationSubmission::Ptr submission) const {
    if (e::CurrentAccess::get().cast<const a::ShuffleQueryStageExec>(submission->stage())) registry()->attach(submission);
    else services()->register_non_shuffle_submission(submission);
}
NativeAdaptiveSparkPlanExec::ActionProgress NativeAdaptiveSparkPlanExec::recover_invalidated_shuffles() const {
    auto stages = registry()->invalidated_stages();
    stages.erase(std::remove_if(stages.begin(), stages.end(), [&](const auto &stage) { return shuffle_stage_retired(stage); }), stages.end());
    if (stages.empty()) return {};
    if (!source_action_suspended()) throw std::logic_error("native Shuffle recovery requires an active suspended source action");
    retire_shuffle_stages(stages);
    return resume_after_shuffle_invalidation();
}
e::PlanningBorrow<const a::AdaptiveSparkPlanExec> NativeAdaptiveSparkPlanExec::copy_with_input_plan(e::SparkPlan::Ptr input) const {
    auto access = e::CurrentAccess::get();
    // Source copies share query context and IDs, but never the old action's
    // handler, queue, publications or current-plan state.
    return create(access, input, context(), source_stage_ids(), registry(), services(), supports_columnar(), is_subquery());
}
NativeAdaptiveSparkPlanExec::Ptr NativeAdaptiveSparkPlanExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("native AdaptiveSparkPlan is a source leaf");
    return copy_with_input_plan(input_plan());
}
NativeAdaptiveSparkPlanExec::Ptr NativeAdaptiveSparkPlanExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("native AdaptiveSparkPlan has no expression arguments");
    return copy_with_input_plan(input_plan());
}
e::PlanningRDD::Ptr NativeAdaptiveSparkPlanExec::do_execute() const {
    throw e::UnsupportedQueryExecutionPath("native adaptive controller must run through its nonblocking Result action driver");
}
NativeAdaptiveSparkPlanExec::NativePtr make_native_adaptive_spark_plan(e::PlanningOwnerAccess &access,
        const NativeRDDExecution &execution, e::SparkPlan::Ptr input, a::AdaptiveExecutionContext::Ptr context,
        std::shared_ptr<const ExecutionPlanSnapshot> definition, const NativeAQEControllerContext &controller,
        std::vector<NativeShuffleQueryStageBinding> bindings, NativeAdaptivePlanServices::Ptr services) {
    if (!definition || !services || !execution.query.native_job ||
            !execution.result_plan.matches(access, input, execution.query) ||
            !execution_plan_matches_validation(definition->plan(), execution.query.validation))
        throw std::invalid_argument("native adaptive factory requires its exact original lowered physical plan and execution definition");
    auto ids = controller.ids(access, *definition);
    auto registry = NativeSourceShuffleStageRegistry::create(access, std::move(definition), std::move(bindings));
    return NativeAdaptiveSparkPlanExec::create(access, input, context, ids, registry, services);
}
} // namespace lemo
