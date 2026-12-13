#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/optimizer/collapse_repartition.hpp"
#include "lemo/catalyst/optimizer/optimize_repartition.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace d=duckdb;using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool v,const char *s) {if (!v) throw std::runtime_error(s);}
template<class F>void rejects(F f,const std::string &s) {try {f();}catch (const std::exception &e) {if (std::string(e.what()).find(s)!=std::string::npos) return;throw;}throw std::runtime_error("expected: "+s);}
template<class T,class... Args>auto make(Args &&...args){auto access=c::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const c::PlanningBorrow<U> &value){auto access=c::CurrentAccess::get();return access.template cast<T>(value);}
class Source final:public c::LeafNode {
    using Stored=typename c::FieldCodec<Attrs>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Stored>fields;};friend struct c::NodeFactory<Source>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Attrs attrs){return {capture_origin(),prepare_children(access,{}),{c::FieldCodec<Attrs>::store(access,std::move(attrs))}};}
    Attrs attrs()const{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
public:
    Source(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::LeafNode::Trace(v);fields_.Trace(v);}
    Attrs output()const override{return attrs();}Attrs metadata_output()const override{return attrs();}
    std::optional<int64_t>max_rows()const override{return 31;}
    std::optional<int64_t>max_rows_per_partition()const override{return 6;}
    c::Statistics compute_stats(const c::StatisticsOptions&)const override{const auto output=attrs();c::ColumnStat column;column.null_count=c::BigInt(2);return c::Statistics(200,17,c::AttributeMap<c::ColumnStat>({{output[0],column}}),true);}
    std::string node_name()const override{return "RepartitionSourceFixture";}
    std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    Ptr copy_with_children(Children)const override{return make<Source>(attrs());}
    bool same_parameters(const c::LogicalPlan&other)const override{const auto left=attrs(),right=static_cast<const Source&>(other).attrs();if(left.size()!=right.size())return false;for(size_t i=0;i<left.size();++i)if(!left[i]->fast_equals(*right[i]))return false;return true;}
    size_t parameter_hash()const override{return attrs().size();}
private:c::PlanningFields<Stored>fields_;
};
class Executor final:public c::RuleExecutor<c::LogicalPlan> {
    struct GCArgs{std::tuple<bool>fields;};friend struct c::NodeFactory<Executor>;
    static GCArgs prepare(c::PlanningOwnerAccess &,bool enabled=true){return {{enabled}};}
public:
    Executor(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::RuleExecutor<c::LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::RuleExecutor<c::LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "CollapseRepartitionFixture";}
    std::vector<Batch>batches()const override{std::vector<c::PlanningBorrow<const c::Rule<c::LogicalPlan>>>rules;if(fields_.get<0>())rules.push_back(make<c::CollapseRepartition>());return {{"CollapseRepartition",fixed_point(10),std::move(rules)}};}
private:c::PlanningFields<bool>fields_;
};
auto repart(int32_t count,bool shuffle,Ptr child){return make<c::Repartition>(count,shuffle,child);}
auto distribute(c::Expression::Children keys,Ptr child,std::optional<int32_t>count,std::optional<int64_t>advisory={},c::PartitionExpressionOptions options={}){return make<c::RepartitionByExpression>(std::move(keys),child,count,advisory,options);}
auto rebalance_node(c::Expression::Children keys,Ptr child,std::optional<int32_t>count={},std::optional<int64_t>advisory={},c::PartitionExpressionOptions options={}){return make<c::RebalancePartitions>(std::move(keys),child,count,advisory,options);}
auto asc(Expr e) {return make<c::SortOrder>(std::move(e),c::SortDirection::ascending());}
void descriptors() {
    auto a=make<c::AttributeReference>("a",d::LogicalType::INTEGER),b=make<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto source=make<Source>(Attrs{a,b});auto coalesce=make<c::Repartition>(1,false,source),shuffle=make<c::Repartition>(8,true,source);
    check(!coalesce->shuffle() && shuffle->shuffle() && shuffle->num_partitions()==8,"explicit shuffle/coalesce fields");
    check(dynamic_cast<const c::RoundRobinPartitioning *>(shuffle->partitioning().operator->()) && dynamic_cast<const c::SinglePartition *>(repart(1,true,source)->partitioning().operator->()),"shuffle Repartition selects RoundRobin except explicit one");
    rejects([&] {coalesce->partitioning();},"only be used in shuffle");rejects([&] {repart(0,true,source);},"positive");
    auto default_hash=make<c::RepartitionByExpression>(c::Expression::Children{a},source,std::nullopt);
    check(default_hash->num_partitions()==200 && default_hash->shuffle() && dynamic_cast<const c::HashPartitioning *>(default_hash->partitioning().operator->()),"source default shuffle count and hash selection");
    c::PartitionExpressionOptions options{37};auto configured=make<c::RepartitionByExpression>(c::Expression::Children{a},source,std::nullopt,4096,options);options.num_shuffle_partitions=99;
    check(configured->num_partitions()==37 && configured->opt_advisory_partition_size()==4096 && !configured->opt_num_partitions(),"query effective-count snapshot and advisory are independent from explicit partition count");
    auto copied=cast<const c::RepartitionByExpression>(configured->clone());
    check(copied && copied->num_partitions()==37 && copied->partition_expression_options().num_shuffle_partitions==37 && copied->fast_equals(*configured) && copied->hash_code()==configured->hash_code(),"clone retains config, optional fields and structural identity");
    auto empty=distribute({},source,8);check(dynamic_cast<const c::RoundRobinPartitioning *>(empty->partitioning().operator->()),"no partition expressions means RoundRobin");
    auto order=asc(a);auto range=distribute({order},source,8);check(dynamic_cast<const c::RangePartitioning *>(range->partitioning().operator->()),"all actual SortOrder expressions select Range");
    rejects([&] {distribute({order,b},source,8);},"all SortOrder");
    check(dynamic_cast<const c::SinglePartition *>(distribute({order,b},source,1)->partitioning().operator->()),"source one-partition branch bypasses expression-kind selection, not an error fallback");
    check(dynamic_cast<const c::SinglePartition *>(distribute({},source,std::nullopt,std::nullopt,{1})->partitioning().operator->()),"configured effective count one follows the explicit source branch");
    rejects([&] {distribute({a},source,4,4096);},"mutually exclusive");
    rejects([&] {distribute({a},source,std::nullopt,std::nullopt,{0});},"positive");
    check(distribute({a},source,7,std::nullopt,{0})->num_partitions()==7,"explicit count overrides unused default count");
    auto rebalance_hash=rebalance_node({a},source,1),rebalance_range=rebalance_node({order},source,1),rebalance_round=rebalance_node({},source,1);
    check(dynamic_cast<const c::HashPartitioning *>(rebalance_hash->partitioning().operator->()) && dynamic_cast<const c::RangePartitioning *>(rebalance_range->partitioning().operator->()) && dynamic_cast<const c::RoundRobinPartitioning *>(rebalance_round->partitioning().operator->()),"Rebalance count one retains Hash/Range/RoundRobin kind, unlike RepartitionByExpression");
    check(!dynamic_cast<const c::RepartitionOperation *>(rebalance_hash.operator->()) && rebalance_hash->has_own_pattern(c::TreePattern::REBALANCE_PARTITIONS) && shuffle->has_own_pattern(c::TreePattern::REPARTITION_OPERATION),"source family and distinct pattern identities");
    rejects([&] {rebalance_node({order,b},source,1);},"all SortOrder");
    rejects([&] {rebalance_node({a},source,1,32);},"mutually exclusive");
    auto advisory=rebalance_node({a},source,std::nullopt,-1,{11});check(advisory->num_partitions()==11 && advisory->opt_advisory_partition_size()==-1,"node preserves advisory field; hint/input validation is separate");
    auto rebalance=make<c::RebalancePartitions>(c::Expression::Children{a},source,std::nullopt,512,c::PartitionExpressionOptions{23});
    auto rewritten=cast<const c::RebalancePartitions>(rebalance->map_expressions([&](const Expr &e)->Expr {return e->fast_equals(*a)?b:e;}));
    check(rewritten && rewritten->partition_expressions()==c::Expression::Children{b} && rewritten->num_partitions()==23 && rewritten->opt_advisory_partition_size()==512,"expression rewrite rebuilds partitioning and retains query/optional fields");
    check(cast<const c::HashPartitioning>(rewritten->partitioning())->expressions()==c::Expression::Children{b},"partitioning val reflects new expressions");
    auto distinct=make<c::Distinct>(source);auto filter=make<c::Filter>(make<c::IsNotNull>(b),source);
    const std::vector<Ptr> plans{shuffle,default_hash,rebalance};
    for (const auto &plan:plans) {
        check(plan->output()[0]==a && plan->metadata_output()[1]==b && plan->max_rows()==31 && plan->max_rows_per_partition()==31 && plan->output_ordering().empty(),"outputs/metadata/maxRows preserved; source default per-partition bound and no ordering guarantee");
        check(plan->stats({})==source->stats({}),"all visitor fields including rows/columns/runtime are forwarded");
        auto fresh=plan->clone();check(fresh->stats({true})==source->stats({true}),"CBO fallback preserves full child statistics");
        auto keyed=plan->with_new_children({distinct});check(keyed->distinct_keys({})==distinct->distinct_keys({}),"DistinctKeyVisitor propagates child keys through each repartition case");
        auto constrained=plan->with_new_children({filter});check(constrained->constraints({}).contains(make<c::IsNotNull>(b)),"Unary constraints pass through repartition");
    }
    check(default_hash->references()==c::AttributeSet(a) && default_hash->missing_input().empty(),"partition expressions are regular scoped query expressions");
}
void collapse_rule() {
    auto a=make<c::AttributeReference>("a",d::LogicalType::INTEGER),b=make<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto source=make<Source>(Attrs{a,b});auto executor=make<Executor>();auto rule=make<c::CollapseRepartition>();
    for (bool upper_shuffle:{false,true}) for (bool lower_shuffle:{false,true}) for (int lower_count:{10,30}) {
        auto child=make<c::Repartition>(lower_count,lower_shuffle,source);auto top=make<c::Repartition>(20,upper_shuffle,child);auto result=executor->execute(top);
        if (!upper_shuffle && lower_shuffle) check(result==(lower_count<=20?Ptr(child):Ptr(top)),"coalesce cannot increase a shuffled partition count; lower requested count preserves the original pair");
        else {auto repart=cast<const c::Repartition>(result);check(repart && repart->num_partitions()==20 && repart->shuffle()==upper_shuffle && repart->child()==source,"all other adjacent Repartition cases preserve upper intent");}
    }
    for (int count:{10,30}) for (bool shuffle:{false,true}) {
        auto inner=make<c::Repartition>(count,shuffle,source);
        auto distribute=make<c::RepartitionByExpression>(c::Expression::Children{a},inner,20);
        auto result=cast<const c::RepartitionByExpression>(executor->execute(distribute));check(result && result->child()==source && result->num_partitions()==20,"distribute above repartition/coalesce removes overwritten child");
        auto hash_inner=make<c::RepartitionByExpression>(c::Expression::Children{b},source,count);
        auto repart_top=make<c::Repartition>(20,shuffle,hash_inner);auto result_top=executor->execute(repart_top);
        if (!shuffle) check(result_top==(count<=20?Ptr(hash_inner):Ptr(repart_top)),"coalesce above distribute keeps source count boundary");
        else check(cast<const c::Repartition>(result_top)->child()==source,"repartition above distribute removes child operation");
    }
    auto inner_hash=make<c::RepartitionByExpression>(c::Expression::Children{b},source,10);
    auto outer_hash=make<c::RepartitionByExpression>(c::Expression::Children{a},inner_hash,std::nullopt,4096,c::PartitionExpressionOptions{29});
    auto collapsed=cast<const c::RepartitionByExpression>(executor->execute(outer_hash));check(collapsed && collapsed->child()==source && collapsed->partition_expressions()==c::Expression::Children{a} && collapsed->opt_advisory_partition_size()==4096 && collapsed->num_partitions()==29,"adjacent distributes keep outer expressions, advisory and query snapshot");
    for (bool global:{false,true}) {
        auto sort=make<c::Sort>(c::SortOrder::Ordering{asc(a)},global,inner_hash);
        auto top=make<c::RepartitionByExpression>(c::Expression::Children{a},sort,20);auto result=executor->execute(top);
        check(global?cast<const c::RepartitionByExpression>(result)->child()==source:result==top,"SPARK-36703: distribute removes global Sort only and respects local Sort barrier");
    }
    const std::vector<Ptr> prefixes{make<c::Sort>(c::SortOrder::Ordering{asc(a)},false,source),make<c::Sort>(c::SortOrder::Ordering{asc(a)},true,source),make<c::Repartition>(1,false,source),make<c::Repartition>(1,true,source),make<c::RepartitionByExpression>(c::Expression::Children{b},source,1),make<c::RebalancePartitions>(c::Expression::Children{b},source)};
    for (const auto &prefix:prefixes) {
        auto top=make<c::RebalancePartitions>(c::Expression::Children{a},prefix,std::nullopt,2048,c::PartitionExpressionOptions{41});
        auto result=cast<const c::RebalancePartitions>(executor->execute(top));check(result && result->child()==source && result->partition_expressions()==c::Expression::Children{a} && result->num_partitions()==41 && result->opt_advisory_partition_size()==2048,"SPARK-37904: rebalance replaces sort/repartition/rebalance while retaining outer fields");
        check(rule->apply(result)==result && make<Executor>(false)->execute(top)==top,"rule idempotence and optional exclusion");
    }
    auto not_overwritten=make<c::Repartition>(5,true,make<c::RebalancePartitions>(c::Expression::Children{a},source));check(rule->apply(not_overwritten)==not_overwritten,"ordinary Repartition does not invent a Rebalance collapse branch");
    c::AnalysisHelperContext::TestingScope testing(true);c::AnalysisHelperContext::mark_in_analyzer([&] {rejects([&] {rule->apply(outer_hash);},"transform method called in Analyzer");});
}
// The fixed original rule is Optimizer.scala1346-1354, with no direct named
// upstream suite. RepartitionByExpression.scala constructor fields are checked
// against basicLogicalOperators.scala1867-1887; no row evaluation fixture.
class OptimizeExecutor final:public c::Optimizer {
    struct GCArgs{BaseGCArgs base;std::tuple<>fields;};friend struct c::NodeFactory<OptimizeExecutor>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,c::OptimizerSettings settings={}){return {prepare_base(access,{},std::move(settings)),{}};}
public:
    OptimizeExecutor(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::Optimizer::Trace(v);fields_.Trace(v);}
    std::vector<Batch> default_batches() const override {
        return {{"repartition rules",fixed_point(10),{make<c::CollapseRepartition>(),make<c::OptimizeRepartition>()}}};
    }
private:c::PlanningFields<>fields_;
};
auto optimize_rule() {
    auto a=make<c::AttributeReference>("a",d::LogicalType::INTEGER);
    auto text=make<c::AttributeReference>("text",d::LogicalType::VARCHAR);
    auto map=make<c::AttributeReference>("map",d::LogicalType::MAP(d::LogicalType::INTEGER,d::LogicalType::INTEGER));
    auto source=make<Source>(Attrs{a,text,map});
    auto one=make<c::Literal>(d::Value::INTEGER(1));
    auto null=make<c::Literal>(d::Value(d::LogicalType::INTEGER));
    auto is_null=make<c::IsNull>(null);
    check(is_null->foldable(),"real nonliteral foldable key description");
    auto rule=make<c::OptimizeRepartition>();
    c::TreeNodeTag<std::string> tag{"optimize-repartition-test"};
    for (int32_t configured : {1,7,23}) {
        auto input=make<c::RepartitionByExpression>(c::Expression::Children{one,is_null,null},source,std::nullopt,std::nullopt,c::PartitionExpressionOptions{configured});
        input->set_tag_value(tag,std::string("original"));
        auto output=cast<const c::RepartitionByExpression>(rule->apply(input));
        check(output && output->opt_num_partitions()==1 && output->num_partitions()==1 &&
            dynamic_cast<const c::SinglePartition *>(output->partitioning().operator->()),"all foldable nonempty keys with unspecified count become explicit one/SinglePartition");
        check(output->partition_expressions()==input->partition_expressions() && output->child()==source && output->output()==input->output() &&
            output->partition_expression_options().num_shuffle_partitions==configured && !output->opt_advisory_partition_size(),"keys/child/output/query snapshot preserved");
        check(output->get_tag_value(tag)==input->get_tag_value(tag) && !input->opt_num_partitions() && input->num_partitions()==configured,
            "original tags copied and input remains unchanged even configured count already one");
        check(rule->apply(output)==output,"explicit rewritten count prevents repeated rewrite");
        for (int32_t specified : {1,3,11}) {
            auto explicit_count=make<c::RepartitionByExpression>(c::Expression::Children{one},source,specified,std::nullopt,c::PartitionExpressionOptions{configured});
            check(rule->apply(explicit_count)==explicit_count,"explicit count always respected for constant keys");
        }
    }
    for (const auto &keys : std::vector<c::Expression::Children>{{},{a},{text},{map},{one,a},{one,text},{one,map},{asc(one)}}) {
        auto input=make<c::RepartitionByExpression>(keys,source,std::nullopt,std::nullopt,c::PartitionExpressionOptions{13});
        check(rule->apply(input)==input && !input->opt_num_partitions() && input->num_partitions()==13,
            "empty/nonfoldable/mixed types/SortOrder retain distributed description; no type-based SinglePartition fallback");
    }
    for (bool shuffle : {true,false}) {
        auto input=make<c::Repartition>(5,shuffle,source);
        check(rule->apply(input)==input,"ordinary Repartition/coalesce have no matching case");
    }
    auto rebalance=make<c::RebalancePartitions>(c::Expression::Children{one},source,std::nullopt,std::nullopt,c::PartitionExpressionOptions{19});
    check(rule->apply(rebalance)==rebalance,"Rebalance is not a RepartitionOperation match");
    auto folded=make<c::RepartitionByExpression>(c::Expression::Children{one},source,std::nullopt,std::nullopt,c::PartitionExpressionOptions{17});
    auto outer=make<c::Project>(c::Project::ProjectList{a,text,map},folded);
    auto projected=cast<const c::Project>(rule->apply(outer));
    check(projected && projected->project_list().to_vector()==outer->project_list().to_vector() && cast<const c::RepartitionByExpression>(projected->child())->opt_num_partitions()==1,
        "preorder/pruning traverses parents without changing their expressions");
    auto lower=make<c::RepartitionByExpression>(c::Expression::Children{a},source,std::nullopt);
    auto upper=make<c::RepartitionByExpression>(c::Expression::Children{one},lower,std::nullopt,std::nullopt,c::PartitionExpressionOptions{29});
    auto combined=cast<const c::RepartitionByExpression>(make<OptimizeExecutor>()->execute(upper));
    check(combined && combined->child()==source && combined->opt_num_partitions()==1 && combined->partition_expression_options().num_shuffle_partitions==29,
        "real original-order collapse/optimize FixedPoint combination");
    {
        auto exclusion_conf = lemo::sql::internal::SQLConf::get()->clone();
        exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.OptimizeRepartition");
        lemo::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
            auto unchanged=cast<const c::RepartitionByExpression>(make<OptimizeExecutor>()->execute(upper));
            check(unchanged && unchanged->child()==source && !unchanged->opt_num_partitions() && unchanged->num_partitions()==29,
                "real optional exclusion keeps default parallelism while collapse still executes");
        });
    }
    auto advisory=make<c::RepartitionByExpression>(c::Expression::Children{one},source,std::nullopt,4096,c::PartitionExpressionOptions{31});
    rejects([&] {rule->apply(advisory);},"mutually exclusive");
    check(!advisory->opt_num_partitions() && advisory->opt_advisory_partition_size()==4096 && advisory->num_partitions()==31,
        "source count/advisory conflict throws and never clears advisory or mutates original");
    rejects([&] {rule->apply({});},"null");
    check(rule->apply(source)==source,"irrelevant source unchanged");
    return advisory;
}

}

TEST(Repartition, Descriptors) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &) { descriptors(); });
}

TEST(Repartition, CollapseRule) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &) { collapse_rule(); });
}

TEST(Repartition, OptimizeRuleAcrossCollection) {
    lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([](c::PlanningOwnerAccess &){return optimize_rule();});heap.collect();heap.invoke([&](c::PlanningOwnerAccess &access){auto advisory=access.borrow(root);check(advisory->num_partitions()==31 && advisory->opt_advisory_partition_size()==4096 && advisory->child()->stats({}).row_count==c::BigInt(17),"Root retains repartition keys, advisory and actual source statistics across frames");rejects([&]{make<c::OptimizeRepartition>()->apply(advisory);},"mutually exclusive");});
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
