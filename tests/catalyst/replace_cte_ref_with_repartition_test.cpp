#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/optimizer/replace_cte_ref_with_repartition.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/subquery.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/optimizer/optimizer_services.hpp"
#include "cspark/execution/spark_optimizer.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/shuffle_exchange_exec.hpp"
#include "cspark/execution/reuse/reuse_exchange_and_subquery.hpp"
#include "cspark/execution/planning_heap.hpp"
#include <iostream>
namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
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
        return {prepare_optimizer(access,{},{},make<cspark::sql::ExperimentalMethods>(),std::move(settings)),{include_inline}};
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
void original_batch_and_real_planning() {
    auto data=leaf();auto d=make<c::CTERelationDef>(data);auto r1=cte_ref(d);auto r2=fresh_ref(d);
    auto original=with(make<c::Union>(c::LogicalPlan::Children{r1,r2}),{d});c::OptimizerSettings settings;settings.rule_executor.testing=true;

    {
        using Conf = cspark::sql::internal::SQLConf;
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
int main(){ cspark::test::initialize_planner_conf();try{e::PlanningHeapHost heap;heap.invoke([&](e::PlanningOwnerAccess &){lowering_and_scope();skip_existing_and_restore_identity();original_batch_and_real_planning();});}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}return 0;}
