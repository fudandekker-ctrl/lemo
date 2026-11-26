#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/cli/native_adaptive_spark_plan.hpp"
#include "lemo/cli/native_adaptive_result_action.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "lemo/cli/native_result_stage.hpp"
#include "lemo/execution/adaptive/plan_adaptive_subqueries.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include <algorithm>
#include <set>
#include <functional>

namespace lemo {
namespace e = execution;
namespace a = execution::adaptive;
namespace c = catalyst;
namespace {
void require(bool value, const char *message) {
    if (!value) throw e::UnsupportedQueryExecutionPath(message);
}
e::PlanningBorrow<const NativeShuffledPlanningRDD> source_final_reader(e::PlanningOwnerAccess &access,e::PlanningRDD::Ptr source) {
    auto sql = access.cast<const e::SQLPlanningRDD>(source);
    require(bool(sql),"source AQE entry requires the actual SQLPlanningRDD");
    auto root = access.cast<const NativeBatchPlanningRDD>(sql->sql_rdd());
    while (auto narrow = access.cast<const NativeNarrowPlanningRDD>(root)) {
        require(::lemo::is_native_projection(narrow->region()) || access.cast<const e::FilterExec>(narrow->region()),
            "source AQE terminal prefix supports Project/Filter only");
        for (const auto &expression : narrow->region()->expressions())
            require(expression && expression->deterministic(),"source AQE terminal prefix must be deterministic");
        root = narrow->parent();
    }
    auto final = access.cast<const NativeAggregatePlanningRDD>(root);
    require(final && final->phase_binding()->phase() == c::AggregateMode::Final &&
        !final->phase_binding()->group_input_ordinals().empty(),"source AQE entry requires a grouped Final aggregate");
    root = final->parent();
    while (auto sort = access.cast<const NativeNarrowPlanningRDD>(root)) {
        require(bool(access.cast<const e::SortExec>(sort->region())),"source AQE Final input supports ordering-only Shuffle wrappers");
        root = sort->parent();
    }
    auto reader = access.cast<const NativeShuffledPlanningRDD>(root);
    require(reader && reader->hash_binding(),"source AQE entry requires its actual Hash reader");
    return reader;
}
// Certify actual lowering-issued Hash cuts across the real RDD graph. Local
// source subtrees without a Shuffle retain their existing backend qualification.
size_t source_hash_graph(e::PlanningOwnerAccess &access,e::PlanningRDD::Ptr source,
        const NativeRDDExecution &lowered,std::set<uint32_t> &producers,std::set<uint32_t> &exchanges,bool exchange_reuse) {
    std::set<const NativeBatchPlanningRDD *> visited,active;
    std::vector<e::SparkPlan::Ptr> canonical_cuts;
    const std::function<size_t(e::PlanningRDD::Ptr)> visit = [&](e::PlanningRDD::Ptr current) -> size_t {
        if (auto sql=access.cast<const e::SQLPlanningRDD>(current)) return visit(sql->sql_rdd());
        const auto native=access.cast<const NativeBatchPlanningRDD>(current);
        require(bool(native),"source Hash DAG requires actual native RDD lineage");
        const auto identity=&*native;
        if(visited.count(identity))return 0;
        require(active.insert(identity).second,"source Hash DAG contains a cycle");
        size_t cuts=0;
        if(auto reader=access.cast<const NativeShuffledPlanningRDD>(native)) {
            const auto exchange=access.cast<const e::exchange::ShuffleExchangeExec>(reader->region());
            require(reader->hash_binding() && exchange && !exchange->advisory_partition_size() &&
                exchange->child()->fast_equals(*reader->parent()->region()),
                "source Hash DAG requires its original ordinary Hash child");
            const auto binding=lowered.result_plan.source_shuffle(access,reader,lowered.query);
            if (exchange_reuse) {
                const auto canonical=exchange->canonicalized();
                require(std::none_of(canonical_cuts.begin(),canonical_cuts.end(),[&](const auto &prior) {
                    return prior->fast_equals(*canonical);
                }),"equivalent independent Hash cuts require a lowering-issued shared producer before source cache reuse");
                canonical_cuts.push_back(canonical);
            }
            require(producers.insert(binding.producer_stage).second && exchanges.insert(binding.exchange_id).second,
                "source Hash DAG has an ambiguous lowered Shuffle domain");
            cuts=1+visit(reader->parent());
        } else {
            require(!access.cast<const e::exchange::Exchange>(native->region()),"source Hash DAG has an unsigned or non-Hash Exchange");
            const auto inputs=native->inputs();const auto children=native->region()->children();
            require(inputs.size()==children.size(),"source Hash DAG requires exact physical/RDD child positions");
            for(size_t i=0;i<inputs.size();++i) {
                require(children[i]->fast_equals(*inputs[i]->region()),"source Hash DAG has a foreign native child");
                cuts+=visit(inputs[i]);
            }
        }
        active.erase(identity);visited.insert(identity);return cuts;
    };
    return visit(source);
}
void qualify_source_hash_graph(e::PlanningOwnerAccess &access,e::PlanningRDD::Ptr source,
        const NativeRDDExecution &lowered,bool exchange_reuse,size_t minimum_cuts) {
    require(bool(access.cast<const e::SQLPlanningRDD>(source)),
        "source Hash DAG requires the actual SQLPlanningRDD");
    std::set<uint32_t> producers,exchanges;
    const auto cuts=source_hash_graph(access,source,lowered,producers,exchanges,exchange_reuse);
    require(cuts>=minimum_cuts && lowered.query.stages.size()==cuts+1,
        "source Hash DAG requires one EP producer per actual Hash cut");
    for (const auto &stage:lowered.query.stages) {
        require(!stage.table_output,"source Hash DAG does not execute table actions");
        if (stage.id==lowered.query.result_stage)
            require(stage.exchanges.empty(),"source Hash DAG Result cannot produce another Exchange");
        else require(producers.count(stage.id) && stage.exchanges.size()==1 &&
            exchanges.count(stage.exchanges[0].id) && stage.exchanges[0].kind==ExchangeKind::Hash,
            "source Hash DAG has an unbound or non-Hash producer Stage");
    }
}
// The original Task compiler consumes native columnar batches. These are real
// capability/physical checks replacing JVM-local transitions/codegen, rather
// than Rule subclasses impersonating those JVM mechanisms.
class NativeRowAdaptivePlanServices final : public NativeAdaptivePlanServices {
    using GCArgs = std::tuple<cppgc::Member<const e::QueryExecution>,
        cppgc::Member<const a::PlanAdaptiveSubqueries>>;
    friend struct c::NodeFactory<NativeRowAdaptivePlanServices>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::QueryExecution::Ptr query) {
        require(query && access.cast<const NativeReadSession>(query->session()) &&
            access.cast<const NativeSparkPlanRDDBackend>(query->session()->native_rdd_backend()),
            "row AQE services require the actual native Session/backend");
        const auto options = query->session()->native_batch_preparation_options();
        require(bool(options),"row AQE services require the actual native preparation profile");
        auto active = query->session()->activate();
        const auto input = query->to_rdd()->region();
        // This preflight traverses expressions and inner subplans: an empty
        // source subquery map is justified only for this checked query domain.
        e::validate_native_batch_preparation_output(input,*options);
        auto rule = c::NodeFactory<a::PlanAdaptiveSubqueries>::make(access,
            a::PlanAdaptiveSubqueries::SubqueryMap{},query->session());
        require(rule->apply(input) == input,"closed native AQE preprocessing changed its original lowered input");
        return {access.member(query),access.member(rule)};
    }
public:
    NativeRowAdaptivePlanServices(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeAdaptivePlanServices(access), fields_(std::move(args)) {}
    Rules preprocessing_rules(a::AdaptiveExecutionContext::Ptr context) const override {
        auto access = e::CurrentAccess::get();
        const auto query = access.local(fields_.get<0>());
        require(context && context->query_execution() == query && context->session() == query->session(),
            "native AQE preprocessing belongs to another query context");
        return {access.local(fields_.get<1>())};
    }
    e::SparkPlan::Ptr post_stage_creation(e::SparkPlan::Ptr plan, bool columnar) const override {
        require(plan && !columnar,"native AQE services support the row-mode source contract only");
        auto access = e::CurrentAccess::get();
        const auto session = access.local(fields_.get<0>())->session();
        auto active = session->activate();
        const auto options = session->native_batch_preparation_options();
        require(bool(options),"native AQE preparation profile disappeared");
        const auto native = native_adaptive_task_plan(access,plan);
        e::validate_native_batch_preparation_output(native,*options);
        require(e::exchange::ValidateRequirements::validate(*plan),
            "source AQE post-stage plan violates distribution or ordering");
        // No local JVM wrapper is inserted. Source PP identity and exact
        // Exchange/Stage edges survive; fixed Task computations are separately
        // authenticated by the candidate driver and existing Worker admission.
        return plan;
    }
    BroadcastRuntime broadcast_runtime(e::PlanningBorrow<const e::exchange::BroadcastExchangeLike>) const override {
        throw e::UnsupportedQueryExecutionPath("single Hash source AQE has no broadcast runtime");
    }
    void register_non_shuffle_submission(a::StageMaterializationSubmission::Ptr) const override {
        throw e::UnsupportedQueryExecutionPath("source Result submissions require their actual Result action driver");
    }
    void Trace(cppgc::Visitor *visitor) const override {
        NativeAdaptivePlanServices::Trace(visitor); fields_.Trace(visitor);
    }
private:
    c::PlanningFields<cppgc::Member<const e::QueryExecution>,cppgc::Member<const a::PlanAdaptiveSubqueries>> fields_;
};
}
e::SparkPlan::Ptr native_adaptive_task_plan(e::PlanningOwnerAccess &access, e::SparkPlan::Ptr plan) {
    require(bool(plan),"native AQE Task validation requires a physical plan");
    if (auto read = access.cast<const a::AQEShuffleReadExec>(plan)) {
        auto stage = access.cast<const a::ShuffleQueryStageExec>(read->child());
        require(bool(stage),"native AQE reader must reference its actual Shuffle Stage");
        return native_adaptive_task_plan(access,stage->plan());
    }
    if (auto stage = access.cast<const a::ShuffleQueryStageExec>(plan))
        return native_adaptive_task_plan(access,stage->plan());
    if (auto reused = access.cast<const e::exchange::ReusedExchangeExec>(plan)) {
        const auto output = reused->output(), original = reused->child()->output();
        if (output.size() == original.size() && std::equal(output.begin(), output.end(), original.begin(),
                [](const auto &left, const auto &right) { return left->fast_equals(*right); }))
            return native_adaptive_task_plan(access,reused->child());
    }
    e::SparkPlan::Children children;
    bool changed = false;
    for (auto child : plan->children()) {
        auto native = native_adaptive_task_plan(access,child);
        changed |= native != child; children.push_back(native);
    }
    // Do not copy Stage tags back into their original Exchange, or let
    // structural equality discard the exact child replacement.
    return changed ? plan->make_copy(std::move(children)) : plan;
}
NativeAdaptivePlanServices::Ptr make_native_row_adaptive_plan_services(e::PlanningOwnerAccess &access, e::QueryExecution::Ptr query) {
    return c::NodeFactory<NativeRowAdaptivePlanServices>::make(access,query);
}
std::shared_ptr<const ResultActionFactory> NativeReadSession::make_source_hash_result_action(
        const NativeRDDExecution &lowered, e::QueryExecution::Ptr query, PlanningRequestContext request) const {
    auto access = e::CurrentAccess::get();
    require(query && query->session() == local_self<NativeReadSession>(),"source Hash entry requires this Session's exact QueryExecution");
    auto active = activate_query();
    const auto source = query->to_rdd();
    require(lowered.query.native_job && lowered.result_plan.matches(access,source->region(),lowered.query),
        "source Hash entry requires its actual native lowering");
    if (!sql_conf()->adaptive_execution_enabled())
        return make_native_result_action_factory(access,lowered,source,local_self<NativeReadSession>(),std::move(request));
    // Result Stage creation is independent of the terminal operator. Authenticate
    // the already-qualified native graph rather than imposing the specialized
    // grouped Final profile on Join and other existing native result consumers.
    qualify_source_hash_graph(access,source,lowered,sql_conf()->exchange_reuse_enabled(),1);
    return make_native_adaptive_result_action_factory(access,lowered,source,query,
        make_native_row_adaptive_plan_services(access,query),{},make_native_replanning_revision_driver_factory(lowered.query.native_job),std::move(request));
}
std::shared_ptr<const ResultActionFactory> NativeReadSession::make_source_coalesced_result_action(
        const NativeRDDExecution &lowered, e::QueryExecution::Ptr query, PlanningRequestContext request) const {
    auto access = e::CurrentAccess::get();
    require(query && query->session() == local_self<NativeReadSession>(),"source AQE entry requires this Session's exact QueryExecution");
    auto active = activate();
    const auto source = query->to_rdd();
    require(lowered.query.native_job && lowered.result_plan.matches(access,source->region(),lowered.query),
        "source AQE entry requires its actual native lowering");
    // As in InsertAdaptiveSparkPlan, disabling AQE skips source wrapping.
    // This is the explicit configuration path, never a fallback after a
    // candidate or an unsupported source shape has been rejected.
    if (!sql_conf()->adaptive_execution_enabled())
        return make_native_result_action_factory(access,lowered,source,local_self<NativeReadSession>(),std::move(request));
    const auto &definition = lowered.query;
    require(definition.stages.size() == 2,"source AQE entry supports one terminal Hash consumer only");
    for (const auto &stage : definition.stages)
        require(!stage.table_output,"source AQE entry does not execute table actions");
    auto reader = source_final_reader(access,source);
    auto exchange = access.cast<const e::exchange::ShuffleExchangeExec>(reader->region());
    require(exchange && exchange->shuffle_origin() == e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS &&
        !exchange->advisory_partition_size(),"source AQE entry requires an ordinary requirements Hash Exchange");
    const auto binding = lowered.result_plan.source_shuffle(access,reader,lowered.query);
    size_t exchanges = 0;
    source->region()->foreach([&](const auto &node) {
        exchanges += bool(access.cast<const e::exchange::Exchange>(node));
    });
    require(exchanges == 1,"source AQE entry requires a single exact Exchange cut");
    return make_native_adaptive_result_action_factory(access,lowered,source,query,
        make_native_row_adaptive_plan_services(access,query),{binding},make_native_replanning_revision_driver_factory(lowered.query.native_job),std::move(request));
}
std::shared_ptr<const ResultActionFactory> NativeReadSession::make_source_chained_hash_result_action(
        const NativeRDDExecution &lowered,e::QueryExecution::Ptr query,PlanningRequestContext request) const {
    auto access = e::CurrentAccess::get();
    require(query && query->session() == local_self<NativeReadSession>(),"chained source entry requires this Session's exact QueryExecution");
    auto active = activate_query();
    const auto source = query->to_rdd();
    require(lowered.query.native_job && lowered.result_plan.matches(access,source->region(),lowered.query),
        "chained source entry requires its actual native lowering");
    if (!sql_conf()->adaptive_execution_enabled())
        return make_native_result_action_factory(access,lowered,source,local_self<NativeReadSession>(),std::move(request));
    const auto outer = source_final_reader(access,source);
    const auto exchange = access.cast<const e::exchange::ShuffleExchangeExec>(outer->region());
    require(exchange && exchange->shuffle_origin() == e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS &&
        !exchange->advisory_partition_size(),"chained source Final requires its ordinary requirements Hash Exchange");
    const auto partial = access.cast<const NativeAggregatePlanningRDD>(outer->parent());
    require(partial && partial->phase_binding()->phase() == c::AggregateMode::Partial,
        "chained source Final requires its actual Partial producer");
    qualify_source_hash_graph(access,source,lowered,sql_conf()->exchange_reuse_enabled(),2);
    return make_native_adaptive_result_action_factory(access,lowered,source,query,
        make_native_row_adaptive_plan_services(access,query),{},make_native_coalesced_revision_driver_factory(),std::move(request));
}
} // namespace lemo
