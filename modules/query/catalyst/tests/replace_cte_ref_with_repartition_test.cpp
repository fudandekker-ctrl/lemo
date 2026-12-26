#include "gtest_runner.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/replace_cte_ref_with_repartition.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "lemo/execution/spark_optimizer.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/reuse/reuse_exchange_and_subquery.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
using LP = c::LogicalPlan::Ptr;
template<class T,class... Args>auto make(Args&&... args){auto access=c::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const e::PlanningBorrow<U> &value){auto access=c::CurrentAccess::get();return access.template cast<T>(value);}
using Def = e::PlanningBorrow<const c::CTERelationDef>;
void check(bool value,const char *text) { if(!value) throw std::runtime_error(text); }
auto leaf() { return make<c::LocalRelation>(c::LogicalPlan::Attributes{make<c::AttributeReference>("a",duckdb::LogicalType::INTEGER)}); }
auto cte_ref(const Def &d) { return make<c::CTERelationRef>(d->id(),true,d->output(),d->is_streaming()); }
auto with(LP plan,c::WithCTE::Definitions defs) { return make<c::WithCTE>(std::move(plan),std::move(defs)); }
auto fresh_ref(const Def &d) { return cast<const c::CTERelationRef>(cte_ref(d)->new_instance()); }
class Optimizer final : public e::SparkOptimizer {
    struct GCArgs{GCBase base;std::tuple<bool>fields;};friend struct c::NodeFactory<Optimizer>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,int32_t partitions,bool include_inline=false,c::OptimizerSettings settings={}){
        c::OptimizerServices::Arguments services;services.partition_expression_options.num_shuffle_partitions=partitions;
        settings.services=make<c::OptimizerServices>(std::move(services));
        return {prepare_optimizer(access,{},{},make<lemo::sql::ExperimentalMethods>(),std::move(settings)),{include_inline}};
    }
public:
    Optimizer(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkOptimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SparkOptimizer::Trace(v);fields_.Trace(v);}
    std::vector<Batch>default_batches()const override{
        if(fields_.get<0>())return {inline_cte_batch(),replace_cte_with_repartition_batch()};
        return {replace_cte_with_repartition_batch()};
    }
    using c::Optimizer::batches;
private:c::PlanningFields<bool>fields_;
};
class Planner final : public e::SparkPlanner {
    struct GCArgs{std::tuple<>fields;};friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &){return {{}};}
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SparkPlanner::Trace(v);fields_.Trace(v);}
    std::vector<StrategyPtr>strategies()const override{return {make<e::BasicOperators>()};}
private:c::PlanningFields<>fields_;
};
void lowering_and_scope() {
    auto data=leaf();auto d=make<c::CTERelationDef>(data);auto r=cte_ref(d);
    auto rule=make<c::ReplaceCTERefWithRepartition>(c::PartitionExpressionOptions{16});auto original=with(make<c::Union>(c::LogicalPlan::Children{r,r}),{d});
    auto result=cast<const c::Union>(rule->apply(original));check(bool(result),"WithCTE removed and main operator retained");
    auto repart=cast<const c::RepartitionByExpression>(result->children()[0]);
    check(repart && result->children()[0]==result->children()[1] && repart->child()==data,"same output-set references share exactly one definition plan");
    check(repart->partition_expressions().empty() && !repart->opt_num_partitions() && !repart->opt_advisory_partition_size() &&
        repart->num_partitions()==16 && cast<const c::RoundRobinPartitioning>(repart->partitioning()),"source empty-key unspecified-count repartition uses query parallelism, no forced Gather");
    check(rule->apply(result)==result,"lowered plan is idempotent");
    auto boundary=make<c::Subquery>(original,false);check(rule->apply(boundary)==boundary,"apply root Subquery is an optimization boundary");
    auto ordinary=make<c::Union>(c::LogicalPlan::Children{data,data});check(rule->apply(ordinary)==ordinary,"no CTE pattern keeps original plan identity");
    auto in_expression=make<c::Project>(c::Project::ProjectList{make<c::Alias>(make<c::Exists>(r),"found")},make<c::OneRowRelation>());
    auto expression_result=cast<const c::Project>(rule->apply(with(in_expression,{d})));
    auto exists=cast<const c::Exists>(cast<const c::Alias>(expression_result->project_list()[0])->child());
    check(exists && cast<const c::RepartitionByExpression>(exists->plan()),"held SubqueryExpression plan uses same CTE map");
    auto dependent=make<c::CTERelationDef>(r);auto nested=rule->apply(with(cte_ref(dependent),{d,dependent}));check(cast<const c::RepartitionByExpression>(nested) && nested->children()[0]==data,"definition dependencies lower in source order and avoid extra repartition");
    bool missing=false;try {rule->apply(r);}catch(const std::out_of_range&){missing=true;}check(missing,"CTE map is fresh per apply; missing definition never falls back");
    auto out_of_order=with(cte_ref(dependent),{dependent,d});missing=false;try{rule->apply(out_of_order);}catch(const std::out_of_range&){missing=true;}check(missing,"invalid forward dependency is not silently reordered or dropped");
}
void skip_existing_and_restore_identity() {
    auto data=leaf();auto rule=make<c::ReplaceCTERefWithRepartition>(c::PartitionExpressionOptions{12});
    const std::vector<LP> existing{
        make<c::Repartition>(3,false,data),
        make<c::RepartitionByExpression>(c::LogicalPlan::Expressions{},data,5),
        make<c::RebalancePartitions>(c::LogicalPlan::Expressions{},data,7)};
    for(const auto &plan:existing){auto d=make<c::CTERelationDef>(plan);check(rule->apply(with(cte_ref(d),{d}))==plan,"source RepartitionOperation/Rebalance root skips added repartition");}
    auto merged=make<c::CTERelationDef>(data,c::CTERelationDef::new_id(),std::nullopt,true);
    check(rule->apply(with(cte_ref(merged),{merged}))==data,"underSubquery definition does not add repartition");
    auto d=make<c::CTERelationDef>(data);auto target=fresh_ref(d);auto rewritten=cast<const c::Project>(rule->apply(with(target,{d})));
    check(rewritten && rewritten->same_output(*target),"different output set restores reference identity");
    auto alias=cast<const c::Alias>(rewritten->project_list()[0]);check(alias && alias->expr_id()==target->output()[0]->expr_id() && alias->name()==target->output()[0]->name(),"source always uses Alias with target name/ExprId");
    check(rewritten->child()->output()[0]->expr_id()!=d->output()[0]->expr_id(),"real DeduplicateRelations self-join renews source identity before projection");
    auto attrs=data->output();auto duplicate=make<c::Project>(c::Project::ProjectList{attrs[0],attrs[0]},data);auto dd=make<c::CTERelationDef>(duplicate);auto dr=fresh_ref(dd);auto duplicate_result=rule->apply(with(dr,{dd}));
    check(duplicate_result->same_output(*dr) && duplicate_result->output().size()==2,"duplicate output positions survive identity repair");
    check(duplicate_result->output()[0]->expr_id()==duplicate_result->output()[1]->expr_id(),"repeated target identity remains repeated");
}
void native_materialized_sharing() {
    auto data=leaf();
    auto definition=make<c::CTERelationDef>(data,c::CTERelationDef::new_id(),std::nullopt,false,true);
    auto refs=with(make<c::Union>(c::LogicalPlan::Children{cte_ref(definition),fresh_ref(definition)}),{definition});
    auto rule=make<c::ReplaceCTERefWithRepartition>(c::PartitionExpressionOptions{8},true);
    auto logical=rule->apply(refs);
    auto first=cast<const c::Repartition>(logical->children()[0]);
    check(first && first->num_partitions()==1 && first->shuffle() &&
        first->get_tag_value(c::ReplaceCTERefWithRepartition::NATIVE_CTE_ID)==definition->id(),
        "native CTE uses the existing Gather with lexical definition identity");
    for(bool optional_reuse:{false,true}) {
        auto physical=make<Planner>()->plan(logical).next();
        e::NativeBatchPreparationOptions options; options.exchange_reuse=optional_reuse;
        auto reused=e::prepare_native_batch_plan(physical,options);
        std::vector<e::SparkPlan::Ptr> producers;
        reused->foreach([&](const e::SparkPlan::Ptr &node){
            if(cast<const e::exchange::ShuffleExchangeExec>(node))producers.push_back(node);
        });
        check(producers.size()==2 && producers[0]==producers[1],
            "both CTE references consume one physical producer even when optional reuse is off");
        check(reused->output().size()==physical->output().size(),"CTE occurrence mapping preserves public output");
    }
    auto original_physical=make<Planner>()->plan(logical).next();
    const auto union_source=make<c::Union>(c::LogicalPlan::Children{data,leaf()});
    const auto union_definition=make<c::CTERelationDef>(union_source,c::CTERelationDef::new_id(),std::nullopt,false,true);
    const auto union_refs=with(make<c::Union>(c::LogicalPlan::Children{cte_ref(union_definition),fresh_ref(union_definition)}),
        {union_definition});
    const auto partitioned=rule->apply(union_refs);
    const auto partitioned_producer=cast<const c::RepartitionByExpression>(partitioned->children()[0]);
    check(partitioned_producer && partitioned_producer->num_partitions()==8 && partitioned_producer->shuffle(),
        "native Union CTE materializes over the requested partitions");
    const auto partitioned_physical=make<Planner>()->plan(partitioned).next();
    e::NativeBatchPreparationOptions disabled_reuse; disabled_reuse.exchange_reuse=false;
    const auto shared_partitioned=e::prepare_native_batch_plan(partitioned_physical,disabled_reuse);
    const auto producer=cast<const e::exchange::ShuffleExchangeExec>(shared_partitioned->children()[0]);
    check(producer && cast<const c::RoundRobinPartitioning>(producer->output_partitioning()) &&
        producer->output_partitioning()->num_partitions()==8, "materialized Union uses an existing RoundRobin Shuffle");
    check(producer->shuffle_origin() == e::exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE,
        "eligible materialized Union must expose the unkeyed Rebalance origin to adaptive read rules");
    const auto reader=cast<const e::ProjectExec>(shared_partitioned->children()[1]);
    check(reader && reader->exists([&](const auto &node){return node==producer;}),
        "partitioned CTE references share the same physical producer with optional reuse disabled");
    const auto double_leaf = [] {
        return make<c::LocalRelation>(c::LogicalPlan::Attributes{make<c::AttributeReference>("d",duckdb::LogicalType::DOUBLE)});
    };
    const auto double_union = make<c::Union>(c::LogicalPlan::Children{double_leaf(),double_leaf()});
    const auto double_definition = make<c::CTERelationDef>(double_union,c::CTERelationDef::new_id(),std::nullopt,false,true);
    const auto unsortable = cast<const c::Repartition>(rule->apply(with(cte_ref(double_definition),{double_definition})));
    check(unsortable && unsortable->num_partitions()==1,
        "materialized CTE falls back to Gather for unsupported RoundRobin field types");
    auto original_gather=cast<const e::exchange::ShuffleExchangeExec>(original_physical->children()[0]);
    auto reuse=make<e::reuse::ReuseExchangeAndSubquery>(false,false,true);
    auto outer_logical=make<c::Repartition>(1,true,data);
    outer_logical->set_tag_value(c::ReplaceCTERefWithRepartition::NATIVE_CTE_ID,c::CTERelationDef::new_id());
    auto first_outer=make<e::exchange::ShuffleExchangeExec>(make<c::SinglePartition>(),original_gather,e::exchange::ShuffleOrigin::REPARTITION_BY_NUM);
    auto second_outer=make<e::exchange::ShuffleExchangeExec>(make<c::SinglePartition>(),original_gather->clone(),e::exchange::ShuffleOrigin::REPARTITION_BY_NUM);
    first_outer->set_logical_link(outer_logical);
    second_outer->set_logical_link(outer_logical);
    auto nested=make<e::UnionExec>(e::SparkPlan::Children{first_outer,second_outer});
    auto shared=reuse->apply(nested);
    auto outer_view=cast<const e::ProjectExec>(shared->children()[1]);
    check(outer_view && outer_view->child()==shared->children()[0] && shared->output().size()==nested->output().size(),
        "nested producer shares the outer Gather after adding an inner positional occurrence view");
    auto filtered=make<e::FilterExec>(c::Literal::false_literal(),original_gather->clone());
    auto different_outer=make<e::exchange::ShuffleExchangeExec>(make<c::SinglePartition>(),filtered,e::exchange::ShuffleOrigin::REPARTITION_BY_NUM);
    different_outer->set_logical_link(outer_logical);
    auto different_nested=make<e::UnionExec>(e::SparkPlan::Children{first_outer,different_outer});
    bool rejected_nested=false;
    try { reuse->apply(different_nested); }
    catch(const std::invalid_argument &error) {
        rejected_nested=std::string(error.what())=="native CTE definition changed between references";
    }
    check(rejected_nested,"a real filter remains part of the nested CTE producer identity");

    // A reused join input may rename columns, but a swap of same-typed
    // columns inside the definition must still be visible to the comparison.
    auto pair = make<c::LocalRelation>(c::LogicalPlan::Attributes{
        make<c::AttributeReference>("x", duckdb::LogicalType::INTEGER),
        make<c::AttributeReference>("y", duckdb::LogicalType::INTEGER)});
    auto hash = make<e::exchange::ShuffleExchangeExec>(
        make<c::HashPartitioning>(c::Expression::Children{pair->output()[0]}, 3), make<Planner>()->plan(pair).next());
    hash->set_logical_link(pair);
    auto materialized = make<c::Repartition>(1, true, pair);
    materialized->set_tag_value(c::ReplaceCTERefWithRepartition::NATIVE_CTE_ID, c::CTERelationDef::new_id());
    const auto gather = [&](e::SparkPlan::Ptr input) {
        auto result = make<e::exchange::ShuffleExchangeExec>(make<c::SinglePartition>(), input,
            e::exchange::ShuffleOrigin::REPARTITION_BY_NUM);
        result->set_logical_link(materialized);
        return result;
    };
    for (bool swap : {false, true}) {
        auto view = make<e::ProjectExec>(e::ProjectExec::NamedList{
            make<c::Alias>(hash->output()[swap ? 1 : 0], "a"),
            make<c::Alias>(hash->output()[swap ? 0 : 1], "b")}, hash);
        view->set_logical_link(pair);
        view->set_tag_value(e::reuse::ReuseExchangeAndSubquery::NATIVE_SHUFFLE_OCCURRENCE, true);
        // Parent exchanges use canonical plans as AQE cache keys before
        // and after their children have been materialized.
        auto direct = gather(hash), nested = gather(view);
        check(direct->same_result(*nested) == !swap,
            "only a positional shuffle view preserves the enclosing exchange key");
        check(view->output()[0]->expr_id() != hash->output()[0]->expr_id() &&
            nested->child() == view, "comparison must preserve the executable occurrence");
        if (!swap) {
            auto plain = make<e::ProjectExec>(view->project_list(), hash);
            check(!direct->same_result(*gather(plain)), "ordinary projects remain part of the key");
            auto repeated = make<e::ProjectExec>(e::ProjectExec::NamedList{
                make<c::Alias>(hash->output()[0], "a"), make<c::Alias>(hash->output()[0], "b")}, hash);
            repeated->set_tag_value(e::reuse::ReuseExchangeAndSubquery::NATIVE_SHUFFLE_OCCURRENCE, true);
            check(!direct->same_result(*gather(repeated)), "duplicating a column changes the exchange key");
        }
        auto branches = make<e::UnionExec>(e::SparkPlan::Children{gather(hash), gather(view)});
        bool rejected = false;
        try { reuse->apply(branches); }
        catch (const std::invalid_argument &error) {
            if (std::string(error.what()) != "native CTE definition changed between references") throw;
            rejected = true;
        }
        check(rejected == swap, "only positional aliases preserve the materialized CTE definition");
    }

    // A corrupt definition identity must fail the whole preparation, and the
    // next apply starts from an empty per-query producer map.
    auto changed_logical=make<c::Repartition>(1,true,make<c::OneRowRelation>());
    changed_logical->set_tag_value(c::ReplaceCTERefWithRepartition::NATIVE_CTE_ID,definition->id());
    auto changed=make<e::exchange::ShuffleExchangeExec>(make<c::SinglePartition>(),make<e::RDDScanExec>());
    changed->set_logical_link(changed_logical);
    auto conflict=make<e::UnionExec>(e::SparkPlan::Children{original_gather,changed});
    bool refused=false;
    try { reuse->apply(conflict); } catch(const std::invalid_argument &) {refused=true;}
    check(refused,"one CTE identity cannot silently share conflicting producer plans");
    auto recovered = reuse->apply(original_physical);
    std::vector<e::SparkPlan::Ptr> recovered_producers;
    recovered->foreach([&](const e::SparkPlan::Ptr &node) {
        if (cast<const e::exchange::ShuffleExchangeExec>(node)) recovered_producers.push_back(node);
    });
    check(recovered_producers.size() == 2 && recovered_producers[0] == recovered_producers[1],
        "after failed preparation both references again share one valid producer");
    auto independent=make<c::CTERelationDef>(data,c::CTERelationDef::new_id(),std::nullopt,false,true);
    auto independent_plan=rule->apply(with(make<c::Union>(c::LogicalPlan::Children{cte_ref(definition),cte_ref(independent)}),{definition,independent}));
    auto physical=make<Planner>()->plan(independent_plan).next();
    auto separated=make<e::reuse::ReuseExchangeAndSubquery>(true,false,true)->apply(physical);
    check(separated->children()[0]!=separated->children()[1],"different definitions never share a required producer by equivalence");
}
void original_batch_and_real_planning() {
    auto data=leaf();auto d=make<c::CTERelationDef>(data);auto r1=cte_ref(d);auto r2=fresh_ref(d);
    auto original=with(make<c::Union>(c::LogicalPlan::Children{r1,r2}),{d});c::OptimizerSettings settings;settings.rule_executor.testing=true;

    {
        using Conf = lemo::sql::internal::SQLConf;
        auto excluded_conf = Conf::get()->clone();
        excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.InlineCTE,org.apache.spark.sql.catalyst.optimizer.ReplaceCTERefWithRepartition");
        Conf::with_existing_conf(excluded_conf, [&] {
            auto optimizer=make<Optimizer>(8,true,settings);auto effective=optimizer->batches();check(effective.size()==1 && effective[0].name=="Replace CTE with Repartition" && effective[0].strategy.kind==Optimizer::Strategy::Kind::Once && effective[0].rules.size()==1,"optional InlineCTE excluded but required final Once lowering cannot be excluded");
            auto lowered=optimizer->execute(original);check(!lowered->tree_pattern_bits().contains_pattern(c::TreePattern::CTE),"actual RuleExecutor removes remaining CTE refs when optional inline is disabled");
            auto planner=make<Planner>();auto physical=planner->plan(lowered).next();int shuffles=0;
            physical->foreach([&](const e::SparkPlan::Ptr &p){if(auto exchange=cast<const e::exchange::ShuffleExchangeExec>(p)){++shuffles;check(exchange->output_partitioning()->num_partitions()==8,"physical shuffle keeps query parallelism");check(exchange->shuffle_origin()==e::exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE,"source empty-key unspecified-count origin retained for dynamic adjustment");check(!cast<const c::SinglePartition>(exchange->output_partitioning()),"no SinglePartition downgrade");}});
            check(shuffles==2,"real BasicOperators plans both CTE references as shuffle boundaries");
            auto reused=make<e::reuse::ReuseExchangeAndSubquery>()->apply(physical);int originals=0,references=0;
            reused->foreach([&](const e::SparkPlan::Ptr &p){originals+=bool(cast<const e::exchange::ShuffleExchangeExec>(p));references+=bool(cast<const e::exchange::ReusedExchangeExec>(p));});
            check(originals==1 && references==1,"formal canonicalization/reuse shares the repeated CTE exchange");
            auto disabled=make<e::reuse::ReuseExchangeAndSubquery>(false,false)->apply(physical);check(disabled==physical,"disabling optional reuse preserves legal multiple-exchange plan");
        });
    }
    auto enabled=make<Optimizer>(8,true);auto inlined=enabled->execute(original);check(!inlined->tree_pattern_bits().contains_pattern(c::TreePattern::CTE) && !inlined->tree_pattern_bits().contains_pattern(c::TreePattern::REPARTITION_OPERATION),"deterministic inline path remains legal with no forced shared shuffle");
}
}

TEST(CatalystReplaceCteRepartition, LoweringAndScope) {
    e::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) { lowering_and_scope(); });
}

TEST(CatalystReplaceCteRepartition, SkipExistingAndRestoreIdentity) {
    e::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) { skip_existing_and_restore_identity(); });
}

TEST(CatalystReplaceCteRepartition, OriginalBatchAndRealPlanning) {
    e::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) { original_batch_and_real_planning(); });
}

TEST(CatalystReplaceCteRepartition, NativeMaterializedSharing) {
    e::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) { native_materialized_sharing(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
