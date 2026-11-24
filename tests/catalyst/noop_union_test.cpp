#include "cspark/catalyst/optimizer/remove_noop_union.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace d=duckdb;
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
    std::string arg_string(size_t)const override{return std::to_string(identity());}std::string code_arguments()const override{return arg_string(0);}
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
int main() {try {cspark::execution::PlanningHeapHost heap;auto root=heap.export_root([](c::PlanningOwnerAccess &){deduplicate_contracts();return source_rule_cases();});heap.collect();heap.invoke([&](c::PlanningOwnerAccess &access){auto distinct=access.borrow(root);check(distinct->output().size()==2 && distinct->child()->max_rows()==42 && !distinct->exists([](const Ptr&p){return bool(cast<const c::Union>(p));}) && distinct->clone()->fast_equals(*distinct),"Root retains first representative and distinct wrapper across frames");});std::cout<<"Deduplicate descriptors and batch RemoveNoopUnion passed\n";return 0;}
catch (const std::exception &e) {std::cerr<<e.what()<<'\n';return 1;}}
