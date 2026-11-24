#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <iostream>

namespace {
namespace c=cspark::catalyst;namespace d=duckdb;
using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool v,const char *m){if(!v)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string &s){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("expected: "+s);}
class Source final : public c::LeafNode {
public:
    Source(Attrs output,c::SortOrder::Ordering order={},c::DistinctKeys keys={},Expressions expressions={})
        :output_(std::move(output)),order_(std::move(order)),keys_(std::move(keys)),expressions_(std::move(expressions)){}
    Attrs output()const override{return output_;}
    Attrs metadata_output()const override{return output_;}
    c::SortOrder::Ordering output_ordering()const override{return order_;}
    std::optional<int64_t>max_rows()const override{return 10;}
    std::optional<int64_t>max_rows_per_partition()const override{return 4;}
    c::Statistics compute_stats(const c::StatisticsOptions&)const override{return c::Statistics(40,10);}
    c::DistinctKeys distinct_keys(const c::DistinctKeyOptions &o)const override{return o.propagate_distinct_keys_enabled?keys_:c::DistinctKeys{};}
    std::string node_name()const override{return "ProjectSourceFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return expressions_;}
    Ptr copy_with_expressions(Expressions e)const override{return std::make_shared<Source>(output_,order_,keys_,std::move(e));}
    Ptr copy_with_children(Children)const override{return std::make_shared<Source>(output_,order_,keys_,expressions_);}
    bool same_parameters(const c::LogicalPlan &p)const override{
        const auto&r=static_cast<const Source&>(p);
        if(output_.size()!=r.output_.size()||order_.size()!=r.order_.size()||expressions_.size()!=r.expressions_.size()||keys_!=r.keys_)return false;
        for(size_t i=0;i<output_.size();++i)if(!output_[i]->fast_equals(*r.output_[i]))return false;
        for(size_t i=0;i<order_.size();++i)if(!order_[i]->fast_equals(*r.order_[i]))return false;
        for(size_t i=0;i<expressions_.size();++i)if(!expressions_[i]->fast_equals(*r.expressions_[i]))return false;
        return true;
    }
    size_t parameter_hash()const override{return output_.size();}
private:
    const Attrs output_;const c::SortOrder::Ordering order_;const c::DistinctKeys keys_;const Expressions expressions_;
};
class Probe final : public c::AliasAwareOutputExpression<c::LeafNode> {
public:
    Probe(std::vector<Named> expressions,c::AliasProjectionOptions options={})
        :AliasAwareOutputExpression(options),expressions_(std::move(expressions)){}
    c::LazySequence<Expr> project(const Expr&e)const{return project_expression(e);}
    Attrs output()const override{Attrs out;for(auto&e:expressions_)out.push_back(e->to_attribute());return out;}
    std::string node_name()const override{return "AliasProbeFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    std::vector<Named> output_expressions()const override{return expressions_;}
    Expressions expression_arguments()const override{return {expressions_.begin(),expressions_.end()};}
    Ptr copy_with_expressions(Expressions)const override{return std::make_shared<Probe>(expressions_,alias_projection_options());}
    Ptr copy_with_children(Children)const override{return std::make_shared<Probe>(expressions_,alias_projection_options());}
    bool same_parameters(const c::LogicalPlan&p)const override{
        const auto&r=static_cast<const Probe&>(p);if(expressions_.size()!=r.expressions_.size())return false;
        for(size_t i=0;i<expressions_.size();++i)if(!expressions_[i]->fast_equals(*r.expressions_[i]))return false;
        return true;
    }
    size_t parameter_hash()const override{return 0;}
private:const std::vector<Named>expressions_;
};
class GeneratorFixture final:public c::Generator {
public:
    const Children&children()const override{return empty_;}
    d::LogicalType element_schema()const override{return d::LogicalType::STRUCT({{"n",d::LogicalType::INTEGER}});}
    std::string node_name()const override{return "GeneratorFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const c::Expression&)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    Expr copy_with_children(Children)const override{return std::make_shared<GeneratorFixture>();}
private:const Children empty_;
};
class PlanExpr final:public c::PlanExpression<c::LogicalPlan>{
public:
    explicit PlanExpr(PlanPtr p):plan_(std::move(p)){}
    const PlanPtr&plan()const override{return plan_;}
    c::ExprId expr_id()const override{return c::ExprId(1);}
    std::shared_ptr<const PlanExpression>with_new_plan(PlanPtr p)const override{return std::make_shared<PlanExpr>(std::move(p));}
    const Children&children()const override{return empty_;}
    bool nullable()const override{return true;}
    d::LogicalType data_type()const override{return d::LogicalType::INTEGER;}
    std::string node_name()const override{return "ProjectSubqueryFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const c::Expression&p)const override{return plan_->fast_equals(*static_cast<const PlanExpr&>(p).plan_);}
    size_t parameter_hash()const override{return plan_->hash_code();}
    Expr copy_with_children(Children)const override{return std::make_shared<PlanExpr>(plan_);}
private:const PlanPtr plan_;const Children empty_;
};
void project_contracts(){
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER,false),b=std::make_shared<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto source=std::make_shared<Source>(Attrs{a,b},c::SortOrder::Ordering{},c::DistinctKeys{c::ExpressionSet({a})});
    auto alias=std::make_shared<c::Alias>(a,"renamed");
    auto p=std::make_shared<c::Project>(c::Project::ProjectList{alias,b},source);
    check(p->resolved()&&p->output()[0]->expr_id()==alias->expr_id()&&p->max_rows()==10&&p->max_rows_per_partition()==4,"Project output identity/resolution and both bounds");
    check(p->canonicalized()->fast_equals(*source->canonicalized()),"name-only projection canonicalizes to its child");
    auto explicit_metadata=std::make_shared<c::Alias>(a,"renamed",c::ExprId::new_expr_id(),std::vector<std::string>{},c::Metadata{});
    check(std::dynamic_pointer_cast<const c::Project>(std::make_shared<c::Project>(c::Project::ProjectList{explicit_metadata,b},source)->canonicalized())!=nullptr,"explicit empty metadata prevents name-only stripping");
    check(std::dynamic_pointer_cast<const c::Project>(std::make_shared<c::Project>(c::Project::ProjectList{b,a},source)->canonicalized())!=nullptr,"column reorder is not stripped");
    check(p->metadata_output().size()==2,"metadata propagates by default");p->set_tag_value(c::Project::hidden_output_tag,Attrs{});
    check(p->metadata_output().empty()&&p->clone()->get_tag_value(c::Project::hidden_output_tag)->empty(),"hidden-output empty override and clone tags");
    check(p->distinct_keys({})==c::DistinctKeys{c::ExpressionSet({alias->to_attribute()})},"typed Project distinct-key visitor remaps actual output aliases");
    check(p->stats({true})==c::Statistics(160,10),"CBO Project recomputes bytes from child row count even without column stats");
    auto generator=std::make_shared<GeneratorFixture>();
    auto invalid=std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(generator,"g")},source);
    check(!invalid->resolved(),"generator must be extracted before Project is resolved");
    auto subplan=std::make_shared<Source>(Attrs{a},c::SortOrder::Ordering{},c::DistinctKeys{},c::LogicalPlan::Expressions{generator});
    auto subquery=std::make_shared<PlanExpr>(subplan);
    check(subquery->tree_pattern_bits().contains_pattern(c::TreePattern::GENERATOR)&&!subquery->has_own_pattern(c::TreePattern::GENERATOR),"subquery aggregate/generator bits are not intrinsic current-expression identity");
    check(std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(subquery,"q")},source)->resolved(),"special expressions in an inner plan do not invalidate the outer Project");
    d::DuckDB db(nullptr);d::Connection connection(db);cspark::CatalystExpressionCompiler binder(connection,c::AttributeSeq(Attrs{}));
    c::ConstraintOptions options;options.null_safe_equality=[&](auto&l,auto&r){return std::dynamic_pointer_cast<const c::EqualNullSafe>(binder.bind_equality(std::make_shared<c::EqualNullSafe>(l,r)));};
    check(p->constraints(options).contains(std::make_shared<c::IsNotNull>(alias->to_attribute())),"Project obtains alias constraints through query-scoped native binding");
    auto unbound=std::make_shared<c::Project>(c::Project::ProjectList{alias,b},source);
    rejects([&]{unbound->constraints({});},"require native NULL-safe equality");
    check(!unbound->constraints(options).empty(),"failed binding inference can retry with a valid query semantic service");
    auto disabled=std::make_shared<c::Project>(c::Project::ProjectList{alias,b},source);
    check(disabled->constraints({false}).empty(),"disabled constraint propagation needs no binding callback");
    rejects([&]{p->map_expressions([](const Expr&){return c::Literal::true_literal();});},"requires NamedExpression");
}
void prepared_project_and_relation_alias_contracts(){
    auto a=std::make_shared<c::AttributeReference>("prepared_a",d::LogicalType::INTEGER,false);
    auto b=std::make_shared<c::AttributeReference>("prepared_b",d::LogicalType::INTEGER,true);
    auto source=std::make_shared<Source>(Attrs{a,b});
    rejects([&]{std::make_shared<c::Project>(c::Project::ProjectList{c::LogicalPlan::Named{}},Ptr{});},"null Catalyst child");
    rejects([&]{std::make_shared<c::Project>(c::Project::ProjectList{c::LogicalPlan::Named{}},source);},"null Project named expression");
    rejects([&]{std::make_shared<c::SubqueryAlias>(std::vector<std::string>{},Ptr{});},"nonempty multipart identifier");
    rejects([&]{std::make_shared<c::SubqueryAlias>("prepared",Ptr{});},"null Catalyst child");
    c::Origin origin;origin.line=121;origin.object_name=std::u16string(2048,u'R');
    std::shared_ptr<c::Project> project;
    std::shared_ptr<c::SubqueryAlias> qualified;
    c::CurrentOrigin::with_origin(origin,[&]{
        qualified=std::make_shared<c::SubqueryAlias>(std::vector<std::string>{"catalog","schema","prepared"},source,c::AliasProjectionOptions{8,true});
        auto output=qualified->output();
        project=std::make_shared<c::Project>(c::Project::ProjectList{
            std::make_shared<c::Alias>(output[1],"renamed"),std::make_shared<c::Alias>(output[0],"again")},qualified,c::AliasProjectionOptions{6,true});
    });
    check(qualified->child()==source && qualified->origin().line==121 && qualified->identifier().qualifier==std::vector<std::string>({"catalog","schema"}) &&
        qualified->output()[0]->qualifier()==std::vector<std::string>({"catalog","schema","prepared"}) &&
        qualified->output()[0]->expr_id()==a->expr_id(),"prepared SubqueryAlias keeps multipart qualifier and source identity");
    check(project->child()==qualified && project->origin().object_name==origin.object_name && project->output()[0]->name()=="renamed" &&
        project->output()[0]->nullable() && !project->output()[1]->nullable(),"prepared Project retains actual typed output and captured Origin");
    const c::TreeNodeTag<int> tag{"prepared_project"};project->set_tag_value(tag,5);qualified->set_tag_value(tag,7);
    auto cloned=std::dynamic_pointer_cast<const c::Project>(project->clone());
    auto cloned_alias=cloned?std::dynamic_pointer_cast<const c::SubqueryAlias>(cloned->child()):nullptr;
    check(cloned && cloned_alias && cloned_alias->identifier()==qualified->identifier() && cloned_alias->child()!=source &&
        cloned->project_list()==project->project_list() && cloned->get_tag_value(tag)==5 && cloned_alias->get_tag_value(tag)==7 &&
        cloned->origin().line==121 && !cloned->projection_options().empty_to_null_ordering_compatible,
        "Project/SubqueryAlias clone preserves aliases/tags/Origin while clearing only changed-child ordering proof");
    check(&cloned->expressions()!=&project->expressions() && &cloned->schema()!=&project->schema(),"prepared Project clone still starts independent QueryPlan caches");
    check(project->canonicalized()==project->canonicalized() && project->canonicalized()->is_canonicalized_plan() &&
        !project->is_canonicalized_plan(),"prepared Project publishes stable independent canonical result");
    check(std::make_shared<c::Project>(c::Project::ProjectList{},source)->project_list().empty(),
        "preparation does not invent a nonempty Project guard or widen its lowerer");
}
void alias_ordering(){
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER),b=std::make_shared<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto x1=std::make_shared<c::Alias>(a,"x1"),x2=std::make_shared<c::Alias>(a,"x2"),y=std::make_shared<c::Alias>(b,"y");
    auto sa=std::make_shared<c::SortOrder>(a,c::SortDirection::descending(),c::NullOrdering::nulls_first(),c::Expression::Children{a});
    auto sb=std::make_shared<c::SortOrder>(b,c::SortDirection::ascending());
    auto source=std::make_shared<Source>(Attrs{a,b},c::SortOrder::Ordering{sa,sb});
    auto p=std::make_shared<c::Project>(c::Project::ProjectList{x1,x2,y},source,c::AliasProjectionOptions{2});auto order=p->output_ordering();
    check(order.size()==2&&order[0]->child()->semantic_equals(*x2->to_attribute())&&order[0]->same_order_expressions().size()==1&&order[0]->same_order_expressions()[0]->semantic_equals(*x1->to_attribute()),"last alias has priority, duplicate source equivalents are deduplicated and candidate cap is per key");
    auto x3=std::make_shared<c::Alias>(a,"x3");
    for(int limit:{0,1,2,5}) {
        auto projected=std::make_shared<c::Project>(c::Project::ProjectList{x1,x2,x3},source,c::AliasProjectionOptions{limit})->output_ordering();
        const auto expected=std::min(limit,3);
        check(expected?projected.size()==1&&projected[0]->same_order_expressions().size()==static_cast<size_t>(expected-1):projected.empty(),"SPARK-42049 candidate limits 0/1/2/5 retain source counts");
    }
    check(!order[0]->is_ascending()&&order[0]->null_ordering().is_nulls_first(),"direction and explicit NULL policy survive alias replacement");
    check(std::make_shared<c::Project>(c::Project::ProjectList{y},source)->output_ordering().empty(),"a missing leading key prevents preserving a later key");
    check(std::make_shared<c::Project>(c::Project::ProjectList{x1},source)->output_ordering().size()==1,"preserved ordering is a prefix");
    check(std::make_shared<c::Project>(c::Project::ProjectList{x1,x2,y},source,c::AliasProjectionOptions{-1})->output_ordering().empty(),"negative source limit disables alias projection");
    check(std::make_shared<c::Project>(c::Project::ProjectList{a,b},source,c::AliasProjectionOptions{-1})->output_ordering().size()==2,"disabled aliases do not discard valid direct attributes");
    auto equivalent=std::make_shared<Source>(Attrs{a,b},c::SortOrder::Ordering{std::make_shared<c::SortOrder>(a,c::SortDirection::ascending(),c::Expression::Children{b})});
    auto direct=std::make_shared<c::Project>(c::Project::ProjectList{b},equivalent)->output_ordering();
    check(direct.size()==1&&direct[0]->child()->semantic_equals(*b),"no-alias path can select a valid equivalence expression");
    std::weak_ptr<Probe> weak;
    auto lazy=[&]{auto probe=std::make_shared<Probe>(std::vector<c::LogicalPlan::Named>{x1,x2});weak=probe;return probe->project(a);}();
    check(weak.expired()&&lazy.take(2).size()==2,"lazy alias projection owns immutable snapshots after plan destruction");
    auto coalesce=std::make_shared<c::Coalesce>(c::Expression::Children{a,a});
    auto probe=std::make_shared<Probe>(std::vector<c::LogicalPlan::Named>{x1,x2});
    check(probe->project(coalesce).take(5).size()==4,"nested alternatives retain the source lazy Cartesian product");
    auto whole=std::make_shared<c::Alias>(coalesce,"whole");
    check(std::make_shared<Probe>(std::vector<c::LogicalPlan::Named>{whole,a})->project(coalesce).take(3).size()==2,"a compound alias keeps the original expression alternative when its children remain output");
    auto s=std::make_shared<c::AttributeReference>("s",d::LogicalType::VARCHAR);
    auto empty=std::make_shared<c::Empty2Null>(s);auto name=std::make_shared<c::Alias>(empty,"normalized");
    auto strings=std::make_shared<Source>(Attrs{s},c::SortOrder::Ordering{std::make_shared<c::SortOrder>(s,c::SortDirection::ascending(),c::NullOrdering::nulls_last())});
    check(std::make_shared<c::Project>(c::Project::ProjectList{name},strings)->output_ordering().empty(),"unknown Empty2Null ordering compatibility does not publish a false guarantee");
    auto compatible=std::make_shared<Source>(Attrs{s},c::SortOrder::Ordering{std::make_shared<c::SortOrder>(s,c::SortDirection::ascending(),c::NullOrdering::nulls_first())});
    auto proved=std::make_shared<c::Project>(c::Project::ProjectList{name},compatible,c::AliasProjectionOptions{100,true});
    check(proved->output_ordering().size()==1,"the fixed strip mechanism remains available when a compatible-domain proof is supplied");
    check(proved->with_new_children({strings})->output_ordering().empty(),"changed child invalidates the old context-specific Empty2Null proof");
}
void empty_to_null_native(){
    d::DuckDB db(nullptr);d::Connection connection(db);cspark::CatalystExpressionCompiler constants(connection,c::AttributeSeq(Attrs{}));
    for(const auto &text:std::vector<d::Value>{d::Value(""),d::Value("abc"),d::Value("中文"),d::Value(d::LogicalType::VARCHAR)}){
        auto e=std::make_shared<c::Empty2Null>(std::make_shared<c::Literal>(text));
        auto actual=constants.evaluate_constant(e);
        check((text.IsNull()||text.ToString().empty())?actual.IsNull():d::Value::NotDistinctFrom(actual,text),"Empty2Null native byte emptiness/NULL/value result");
        check(e->nullable()&&!e->null_intolerant(),"source string trait metadata is not strengthened");
    }
    rejects([&]{constants.compile(std::make_shared<c::Empty2Null>(std::make_shared<c::Literal>(d::Value::INTEGER(1))));},"resolved expression");
    auto fixture=connection.Query("SELECT list(s ORDER BY s ASC NULLS LAST),list(CASE WHEN strlen(s)=0 THEN NULL ELSE s END ORDER BY s ASC NULLS LAST),list(CASE WHEN strlen(s)=0 THEN NULL ELSE s END ORDER BY CASE WHEN strlen(s)=0 THEN NULL ELSE s END ASC NULLS LAST) FROM (VALUES (''),('a'),(NULL::VARCHAR)) t(s)");
    check(!fixture->HasError(),"ordering counterexample fixture");auto batch=fixture->Fetch();
    check(!d::Value::NotDistinctFrom(batch->GetValue(1,0),batch->GetValue(2,0)),"Empty2Null can change explicit NULLS LAST ordering in DuckDB");
    auto native=constants.compile(std::make_shared<c::Empty2Null>(std::make_shared<c::Literal>(d::Value("placeholder"))));int64_t calls=0;
    d::ScalarFunction function("empty_probe",d::vector<d::LogicalType>{},d::LogicalType::VARCHAR,[&](d::DataChunk&input,d::ExpressionState&,d::Vector&output){for(d::idx_t i=0;i<input.size();++i)output.SetValue(i,d::Value(++calls%2?"":"value"));});function.SetVolatile();
    native->Cast<d::BoundFunctionExpression>().GetChildrenMutable()[1]=d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function),d::vector<d::unique_ptr<d::Expression>>{},nullptr);
    d::DataChunk rows;rows.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::INTEGER});rows.SetChildCardinality(7);
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*native);d::Vector out(d::LogicalType::VARCHAR);executor.ExecuteExpression(rows,out);check(out.GetValue(0).IsNull()&&out.GetValue(1).GetValue<std::string>()=="value","volatile native values preserve selected result");});
    check(calls==7,"Empty2Null evaluates its input exactly once per row");
}
}
int main(){try{project_contracts();prepared_project_and_relation_alias_contracts();alias_ordering();empty_to_null_native();std::cout<<"Project and alias-aware ordering passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
