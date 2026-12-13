#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/remove_noop_union.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include <iostream>
#include "lemo/catalyst/optimizer/combine_unions.hpp"
#include "lemo/catalyst/optimizer/column_pruning.hpp"
#include "lemo/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "lemo/catalyst/plans/logical/event_time_watermark.hpp"
#include "lemo/catalyst/plans/logical/python_logical_operators.hpp"
namespace {
namespace c=lemo::catalyst;namespace d=duckdb;
using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool value,const char *message) {if (!value) throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text) {try {action();}catch (const std::exception &e) {if (std::string(e.what()).find(text)!=std::string::npos) return;throw;}throw std::runtime_error("expected: "+text);}
template<class T,class... Args>auto make(Args &&...args){auto access=c::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const c::PlanningBorrow<U> &value){auto access=c::CurrentAccess::get();return access.template cast<T>(value);}
class Source final:public c::LeafNode {
    using Stored=typename c::FieldCodec<Attrs>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Stored,int>fields;};friend struct c::NodeFactory<Source>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Attrs attrs,int identity=0){return {capture_origin(),prepare_children(access,{}),{c::FieldCodec<Attrs>::store(access,std::move(attrs)),identity}};}
    Attrs attrs()const{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    int identity()const{return fields_.get<1>();}
public:
    Source(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::LeafNode::Trace(v);fields_.Trace(v);}
    Attrs output()const override{return attrs();}Attrs metadata_output()const override{return attrs();}
    std::optional<int64_t>max_rows()const override{return 42;}std::optional<int64_t>max_rows_per_partition()const override{return 5;}
    c::Statistics compute_stats(const c::StatisticsOptions&)const override{return c::Statistics(100,7,{},true);}
    std::string node_name()const override{return "NoopUnionSourceFixture";}
    std::string arg_string(int32_t)const override{return std::to_string(identity());}std::string code_arguments()const override{return arg_string(0);}
    JsonFields json_fields()const override{return {{"identity",std::to_string(identity())}};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    Ptr copy_with_children(Children)const override{return make<Source>(attrs(),identity());}
    bool same_parameters(const c::LogicalPlan&p)const override{const auto &s=static_cast<const Source&>(p);const auto a=attrs(),b=s.attrs();if(identity()!=s.identity()||a.size()!=b.size())return false;for(size_t i=0;i<a.size();++i)if(!a[i]->fast_equals(*b[i]))return false;return true;}
    // Deliberately collide so the rule must compare canonical plans, not hashes.
    size_t parameter_hash()const override{return 0;}
private:c::PlanningFields<Stored,int>fields_;
};
class Executor final:public c::RuleExecutor<c::LogicalPlan> {
    struct GCArgs{std::tuple<bool>fields;};friend struct c::NodeFactory<Executor>;
    static GCArgs prepare(c::PlanningOwnerAccess &,bool enabled=true){return {{enabled}};}
public:
    Executor(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::RuleExecutor<c::LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::RuleExecutor<c::LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "RemoveNoopUnionFixture";}
    std::vector<Batch>batches()const override{std::vector<c::PlanningBorrow<const c::Rule<c::LogicalPlan>>>rules;if(fields_.get<0>())rules.push_back(make<c::RemoveNoopUnion>());return {{"RemoveNoopUnion",once,std::move(rules)}};}
private:c::PlanningFields<bool>fields_;
};
void deduplicate_contracts() {
    auto a=make<c::AttributeReference>("a",d::LogicalType::INTEGER),b=make<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto source=make<Source>(Attrs{a,b});auto node=make<c::Deduplicate>(Attrs{a},source);
    check(node->output()[1]==b && node->metadata_output()[0]==a && node->max_rows()==42 && node->max_rows_per_partition()==42,"source output/metadata and total-row default per-partition bound");
    check(node->keys()==Attrs{a} && node->expressions().size()==1 && node->references()==c::AttributeSet(a),"keys are ordinary Attribute expression fields and references");
    check(node->resolved() && node->output_ordering().empty() && node->has_own_pattern(c::TreePattern::DISTINCT_LIKE),"source resolution, pattern and absent ordering guarantee");
    check(node->distinct_keys({}).empty(),"source visitor default does not claim Deduplicate keys are already unique");
    check(node->stats({})==c::Statistics(100) && make<c::Deduplicate>(Attrs{a},source)->stats({true})==c::Statistics(100,7),"source generic statistics dispatch, not Distinct/Aggregate special estimation");
    auto filtered=make<c::Filter>(make<c::IsNotNull>(b),source);
    check(make<c::Deduplicate>(Attrs{a},filtered)->constraints({}).contains(make<c::IsNotNull>(b)),"Unary constraints preserve predicates on non-key output columns");
    check(node->clone()->fast_equals(*node) && node->clone()->hash_code()==node->hash_code(),"key fields survive clone/hash");
    auto all=make<c::Deduplicate>(Attrs{a,b},source),reversed=make<c::Deduplicate>(Attrs{b,a},source);
    check(!all->fast_equals(*reversed) && !all->fast_equals(*node),"ordered key sequence belongs to node identity");
    auto empty=make<c::Deduplicate>(Attrs{},source);check(empty->resolved() && empty->references().empty() && empty->output().size()==2,"empty keys preserve full source output and remain a descriptor");
    auto changed=cast<const c::Deduplicate>(node->map_expressions([&](const Expr &e)->Expr {return e->fast_equals(*a)?b:e;}));
    check(changed && changed->keys()==Attrs{b} && changed->child()==source,"ordinary expression rewrite retains Attribute family");
    rejects([&] {node->map_expressions([](const Expr &)->Expr {return make<c::Literal>(d::Value::INTEGER(1));});},"keys require Attribute");
    auto foreign=make<c::AttributeReference>("foreign",d::LogicalType::INTEGER);
    auto invalid=make<c::Deduplicate>(Attrs{foreign},source);
    check(invalid->resolved() && invalid->missing_input().contains(*foreign),"missing key scope remains an integrity/CheckAnalysis responsibility");
    rejects([&] {make<c::Deduplicate>(Attrs{c::AttributePtr{}},source);},"key is missing");
}
// Source-only descriptor/rewriting checks, not streaming or Python execution.
void optimizer_source_branches() {
    auto a=make<c::AttributeReference>("a",d::LogicalType::INTEGER);
    auto event=make<c::AttributeReference>("time",d::LogicalType::TIMESTAMP);
    auto source=make<Source>(Attrs{a,event});
    auto unused=make<c::AttributeReference>("unused",d::LogicalType::INTEGER);
    auto wide_source=make<Source>(Attrs{a,event,unused});
    auto leaf_filter=make<c::Filter>(make<c::IsNotNull>(event),wide_source);
    auto filtered_project=make<c::Project>(c::Project::ProjectList{a},leaf_filter);
    auto pruned_filter=make<c::ColumnPruning>()->apply(filtered_project);
    check(c::CurrentAccess::get().same_identity(pruned_filter,filtered_project),
        "ColumnPruning preserves an attribute-only filter over a leaf without rebuilding a temporary Project");
    auto watermark=make<c::EventTimeWatermark>(c::EventTimeWatermark::NodeId{},event,d::interval_t{0,0,1000},source);
    auto marked=watermark->output()[1];
    auto dedup=make<c::DeduplicateWithinWatermark>(Attrs{a},watermark);
    check(dedup->references().contains(*a) && dedup->references().contains(*marked),
        "watermark dedup references retain event time even outside the keys");
    check(dedup->clone()->fast_equals(*dedup) && !cast<const c::Deduplicate>(dedup),
        "watermark dedup has its own structural identity and GC fields");
    auto united=make<c::Union>(watermark,watermark);
    auto wrapper=make<c::DeduplicateWithinWatermark>(Attrs{a},united);
    auto simplified=cast<const c::DeduplicateWithinWatermark>(make<c::RemoveNoopUnion>()->apply(wrapper));
    check(simplified && simplified->keys()==Attrs{a} && simplified->child()==watermark,
        "RemoveNoopUnion preserves the watermark wrapper and subset keys");
    auto nested=make<c::Union>(watermark,make<c::Union>(watermark,watermark));
    auto all_keys=make<c::DeduplicateWithinWatermark>(nested->output(),nested);
    auto combined=cast<const c::DeduplicateWithinWatermark>(make<c::CombineUnions>()->apply(all_keys));
    check(combined && combined->child()->children().size()==3,
        "CombineUnions includes the source top-level watermark distinct-like branch");
    auto update=make<c::UpdateEventTimeWatermarkColumn>(event,std::optional<d::interval_t>{},source);
    auto projection=make<c::Project>(c::Project::ProjectList{a},update);
    check(make<c::ColumnPruning>()->apply(projection)==projection,
        "Project cannot prune the input of UpdateEventTimeWatermarkColumn");
    auto produced=make<c::AttributeReference>("result",d::LogicalType::BOOLEAN);
    auto pandas=make<c::FlatMapGroupsInPandas>(Attrs{a},make<c::IsNotNull>(a),Attrs{produced},source);
    check(pandas->produced_attributes().contains(*produced) && !pandas->references().contains(*produced) && pandas->missing_input().empty(),
        "Pandas output attributes are produced, not child input references");
    auto pruned=cast<const c::FlatMapGroupsInPandas>(make<c::ColumnPruning>()->apply(pandas));
    check(pruned && pruned->child()->output()==Attrs{a} && pruned->output()==Attrs{produced} && pruned->clone()->fast_equals(*pruned),
        "Pandas child pruning preserves grouping/function/result fields through copies");
    auto other_function=make<c::FlatMapGroupsInPandas>(Attrs{a},make<c::IsNull>(a),Attrs{produced},source);
    auto other_group=make<c::FlatMapGroupsInPandas>(Attrs{event},pandas->function_expr(),Attrs{produced},source);
    auto other_output=make<c::FlatMapGroupsInPandas>(Attrs{a},pandas->function_expr(),Attrs{a},source);
    check(!pandas->fast_equals(*other_function) && !pandas->fast_equals(*other_group) && !pandas->fast_equals(*other_output),
        "Pandas identity compares actual grouping/function/output fields, not their counts");
    auto replaced=cast<const c::FlatMapGroupsInPandas>(pandas->map_expressions([&](const Expr &e)->Expr {
        return e==pandas->function_expr()?other_function->function_expr():e;
    }));
    check(replaced && replaced->function_expr()==other_function->function_expr(),
        "Pandas expression copy retains a same-arity function replacement");
    auto distinct_pandas=make<c::Distinct>(make<c::Union>(pandas,other_function));
    check(make<c::RemoveNoopUnion>()->apply(distinct_pandas)->fast_equals(*distinct_pandas),
        "Union canonical deduplication must preserve distinct Pandas functions");
    auto rule=make<c::PushPredicateThroughNonJoin>();
    auto independent=make<c::IsNotNull>(a),touching=make<c::IsNotNull>(marked);
    auto filter=make<c::Filter>(make<c::And>(independent,touching),watermark);
    auto partial=cast<const c::Filter>(rule->apply(filter));
    auto lower_watermark=partial?cast<const c::EventTimeWatermark>(partial->child()):c::PlanningBorrow<const c::EventTimeWatermark>{};
    auto lower_filter=lower_watermark?cast<const c::Filter>(lower_watermark->child()):c::PlanningBorrow<const c::Filter>{};
    check(partial && partial->condition()==touching && lower_filter && lower_filter->condition()==independent,
        "watermark filter partitions predicates and keeps event-time predicates above");
    check(cast<const c::EventTimeWatermark>(rule->apply(make<c::Filter>(independent,watermark))) &&
        rule->apply(make<c::Filter>(touching,watermark))->fast_equals(*make<c::Filter>(touching,watermark)),
        "watermark predicate branch covers full pushdown and no eligible predicate");
}
auto source_rule_cases() {
    auto a=make<c::AttributeReference>("a",d::LogicalType::INTEGER),b=make<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto first=make<Source>(Attrs{a,b}),second=make<Source>(Attrs{a,b},1),third=make<Source>(Attrs{a,b},2);
    check(first->hash_code()==second->hash_code() && !first->fast_equals(*second),"canonical-key collision fixture");
    auto u=make<c::Union>(first,first);auto distinct=make<c::Distinct>(u);
    auto executor=make<Executor>();auto rule=make<c::RemoveNoopUnion>();
    auto optimized=cast<const c::Distinct>(executor->execute(distinct));
    check(optimized && optimized->child()==first,"SPARK-34474: duplicate Union collapses under Distinct");
    for (Attrs keys:{Attrs{a,b},Attrs{a},Attrs{}}) {
        auto dedup=make<c::Deduplicate>(keys,u);auto result=cast<const c::Deduplicate>(executor->execute(dedup));
        check(result && result->keys()==keys && result->child()==first,"batch Deduplicate keeps original full/subset/empty keys while replacing child");
    }
    auto many=make<c::Union>(c::LogicalPlan::Children{first,first,second,first,third,second},false,false,c::SetOperationOptions{false});
    auto many_result=cast<const c::Distinct>(executor->execute(make<c::Distinct>(many)));
    auto remaining=cast<const c::Union>(many_result->child());
    check(remaining && remaining->children().to_vector()==c::LogicalPlan::Children({first,second,third}) && !remaining->options().lazy_output,"SPARK-34548: preserve first representatives/order, compare collisions, retain Union configuration");
    check(rule->apply(many)==many && make<Executor>(false)->execute(distinct)==distinct,"ordinary UNION ALL and excluded optional rule preserve multiplicities");
    check(rule->apply(many_result)==many_result,"idempotent source rule");
    auto first_alias=make<c::Alias>(a,"renamed",c::ExprId::new_expr_id(),std::vector<std::string>{"q"},c::MetadataBuilder().put("tag",std::string("first")).build());
    auto first_project=make<c::Project>(c::Project::ProjectList{first_alias,b},first);
    auto alias_only_union=make<c::Union>(first_project,first);
    auto alias_result=cast<const c::Distinct>(executor->execute(make<c::Distinct>(alias_only_union)));
    check(alias_result->child()==first_project && alias_result->output()[0]->expr_id()==first_alias->expr_id(),"strip aliases for canonical key only; retain first original projection including identity and metadata");
    auto keyed=make<c::Deduplicate>(Attrs{first_project->output()[0]},alias_only_union);
    auto keyed_result=cast<const c::Deduplicate>(executor->execute(keyed));
    check(keyed_result->child()==first_project && keyed_result->missing_input().empty(),"retained representative preserves Deduplicate key scope");
    auto swapped=make<c::Project>(c::Project::ProjectList{b,a},first);
    auto reorder=make<c::Distinct>(make<c::Union>(first,swapped));
    check(rule->apply(reorder)==reorder,"SPARK-34474: column reorder is a necessary projection");
    auto computed1=make<c::Project>(c::Project::ProjectList{a,b,make<c::Alias>(make<c::Literal>(d::Value::INTEGER(1)),"expr")},first);
    auto computed2=make<c::Project>(c::Project::ProjectList{a,b,make<c::Alias>(make<c::Literal>(d::Value::INTEGER(2)),"expr")},first);
    auto computations=make<c::Distinct>(make<c::Union>(computed1,computed2));
    check(rule->apply(computations)==computations,"SPARK-34474: distinct computed projections are not stripped");
    auto dropped=make<c::Project>(c::Project::ProjectList{a},first);
    auto dropped_other=make<c::Project>(c::Project::ProjectList{b},first);
    auto pruned=make<c::Distinct>(make<c::Union>(dropped,dropped_other));
    check(rule->apply(pruned)==pruned,"dropping different columns does not create equivalent canonical keys");
    auto inner=make<c::Distinct>(make<c::Union>(first,first));
    auto outer=make<c::Distinct>(make<c::Union>(inner,inner));
    auto nested=rule->apply(outer);check(!nested->exists([](const Ptr &p) {return dynamic_cast<const c::Union *>(p.operator->())!=nullptr;}),"bottom-up traversal simplifies nested distinct Union subtrees");
    auto empty=make<c::Distinct>(make<c::Union>(c::LogicalPlan::Children{}));check(rule->apply(empty)==empty,"empty Union descriptor has no representative to access");
    auto single=make<c::Distinct>(make<c::Union>(c::LogicalPlan::Children{first}));check(cast<const c::Distinct>(rule->apply(single))->child()==first,"single-branch Union is eliminated under its existing distinct wrapper");
    c::AnalysisHelperContext::TestingScope testing(true);c::AnalysisHelperContext::mark_in_analyzer([&] {rejects([&] {rule->apply(distinct);},"transform method called in Analyzer");});
    return optimized;
}
}

TEST(NoopUnion, DeduplicateContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &) { deduplicate_contracts(); });
}

TEST(NoopUnion, OptimizerSourceBranches) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &) { optimizer_source_branches(); });
}

TEST(NoopUnion, SourceRuleCasesAcrossCollection) {
    lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([](c::PlanningOwnerAccess &){return source_rule_cases();});heap.collect();heap.invoke([&](c::PlanningOwnerAccess &access){auto distinct=access.borrow(root);check(distinct->output().size()==2 && distinct->child()->max_rows()==42 && !distinct->exists([](const Ptr&p){return bool(cast<const c::Union>(p));}) && distinct->clone()->fast_equals(*distinct),"Root retains first representative and distinct wrapper across frames");});
}

int main(int argc, char **argv) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
