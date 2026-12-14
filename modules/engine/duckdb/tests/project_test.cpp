#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <iostream>

namespace {
namespace c=lemo::catalyst;namespace d=duckdb;
using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool v,const char *m){if(!v)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string &s){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("expected: "+s);}
template<class T, class... Args> auto make(Args &&...args) {
    auto access=c::CurrentAccess::get();
    return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}
template<class T, class U> auto cast(const c::PlanningBorrow<U> &value) {
    auto access=c::CurrentAccess::get();return access.template cast<T>(value);
}
class Source final : public c::LeafNode {
    using Local=std::tuple<Attrs,c::SortOrder::Ordering,std::vector<c::ExpressionSet>,Expressions>;
    using Stored=typename c::FieldCodec<Local>::Stored;
    struct GCArgs { PreparedOrigin origin;PreparedChildren children;std::tuple<Stored> fields; };
    friend struct c::NodeFactory<Source>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Attrs output,c::SortOrder::Ordering order={},c::DistinctKeys keys={},Expressions expressions={}) {
        return {capture_origin(),prepare_children(access,{}),std::tuple<Stored>(c::FieldCodec<Local>::store(access,
            Local(std::move(output),std::move(order),std::vector<c::ExpressionSet>(keys.begin(),keys.end()),std::move(expressions))))};
    }
    Local values()const {auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
public:
    Source(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept
        :c::LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::LeafNode::Trace(v);fields_.Trace(v);}
    Attrs output()const override{return std::get<0>(values());}
    Attrs metadata_output()const override{return output();}
    c::SortOrder::Ordering output_ordering()const override{return std::get<1>(values());}
    std::optional<int64_t>max_rows()const override{return 10;}
    std::optional<int64_t>max_rows_per_partition()const override{return 4;}
    c::Statistics compute_stats(const c::StatisticsOptions&)const override{return c::Statistics(40,10);}
    c::DistinctKeys distinct_keys(const c::DistinctKeyOptions &o)const override{
        auto keys=std::get<2>(values());return o.propagate_distinct_keys_enabled?c::DistinctKeys(keys.begin(),keys.end()):c::DistinctKeys{};
    }
    std::string node_name()const override{return "ProjectSourceFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return std::get<3>(values());}
    Ptr copy_with_expressions(Expressions e)const override{return make<Source>(output(),output_ordering(),distinct_keys({}),std::move(e));}
    Ptr copy_with_children(Children)const override{return make<Source>(output(),output_ordering(),distinct_keys({}),expression_arguments());}
    bool same_parameters(const c::LogicalPlan &p)const override{
        const auto&r=static_cast<const Source&>(p);
        const auto output_=output(),other_output=r.output();const auto order_=output_ordering(),other_order=r.output_ordering();
        const auto expressions_=expression_arguments(),other_expressions=r.expression_arguments();
        if(output_.size()!=other_output.size()||order_.size()!=other_order.size()||expressions_.size()!=other_expressions.size()||distinct_keys({})!=r.distinct_keys({}))return false;
        for(size_t i=0;i<output_.size();++i)if(!output_[i]->fast_equals(*other_output[i]))return false;
        for(size_t i=0;i<order_.size();++i)if(!order_[i]->fast_equals(*other_order[i]))return false;
        for(size_t i=0;i<expressions_.size();++i)if(!expressions_[i]->fast_equals(*other_expressions[i]))return false;
        return true;
    }
    size_t parameter_hash()const override{return output().size();}
private:c::PlanningFields<Stored> fields_;
};
class Probe final : public c::AliasAwareOutputExpression<c::LeafNode> {
    using Base=c::AliasAwareOutputExpression<c::LeafNode>;
    using Stored=std::vector<cppgc::Member<const c::NamedExpression>>;
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;std::tuple<Stored> fields;c::AliasProjectionOptions options;};
    friend struct c::NodeFactory<Probe>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,std::vector<Named> expressions,c::AliasProjectionOptions options={}) {
        return {capture_origin(),prepare_children(access,{}),std::tuple<Stored>(c::FieldCodec<std::vector<Named>>::store(access,expressions)),options};
    }
public:
    Probe(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept
        :Base(access,std::move(args.origin),args.options,std::move(args.children)),fields_(std::move(args.fields)){++live_probes;}
    ~Probe(){--live_probes;}
    inline static int live_probes=0;
    void Trace(cppgc::Visitor *v)const override{Base::Trace(v);fields_.Trace(v);}
    c::PlanningSequence<Expr> project(const Expr&e)const{return project_expression(e);}
    Attrs output()const override{Attrs out;for(auto&e:output_expressions())out.push_back(e->to_attribute());return out;}
    std::string node_name()const override{return "AliasProbeFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    std::vector<Named> output_expressions()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    Expressions expression_arguments()const override{auto values=output_expressions();return {values.begin(),values.end()};}
    Ptr copy_with_expressions(Expressions)const override{return make<Probe>(output_expressions(),alias_projection_options());}
    Ptr copy_with_children(Children)const override{return make<Probe>(output_expressions(),alias_projection_options());}
    bool same_parameters(const c::LogicalPlan&p)const override{
        const auto values=output_expressions(),other=static_cast<const Probe&>(p).output_expressions();if(values.size()!=other.size())return false;
        for(size_t i=0;i<values.size();++i)if(!values[i]->fast_equals(*other[i]))return false;return true;
    }
    size_t parameter_hash()const override{return 0;}
private:c::PlanningFields<Stored>fields_;
};
class GeneratorFixture final:public c::Generator {
    struct GCArgs{PreparedOrigin origin;std::tuple<std::vector<cppgc::Member<const c::Expression>>> fields;};friend struct c::NodeFactory<GeneratorFixture>;
    static GCArgs prepare(c::PlanningOwnerAccess &){return {capture_origin(),{}};}
public:
    GeneratorFixture(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::Generator(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::Generator::Trace(v);fields_.Trace(v);}
    c::PlanningChildrenView<const c::Expression>children()const override{return this->member_view(fields_.get<0>());}
    d::LogicalType element_schema()const override{return d::LogicalType::STRUCT({{"n",d::LogicalType::INTEGER}});}
    std::string node_name()const override{return "GeneratorFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const c::Expression&)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    Expr copy_with_children(Children)const override{return make<GeneratorFixture>();}
private:c::PlanningFields<std::vector<cppgc::Member<const c::Expression>>> fields_;
};
class PlanExpr final:public c::PlanExpression<c::LogicalPlan>{
    using Base=c::PlanExpression<c::LogicalPlan>;
    struct GCArgs{PreparedOrigin origin;std::tuple<cppgc::Member<const c::LogicalPlan>,std::vector<cppgc::Member<const c::Expression>>> fields;};
    friend struct c::NodeFactory<PlanExpr>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,PlanPtr p){return {capture_origin(),{access.member(p),{}}};}
public:
    PlanExpr(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Base(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Base::Trace(v);fields_.Trace(v);}
    PlanPtr plan()const override{auto access=c::CurrentAccess::get();return access.local(fields_.get<0>());}
    c::ExprId expr_id()const override{return c::ExprId(1);}
    c::PlanningBorrow<const Base>with_new_plan(PlanPtr p)const override{return make<PlanExpr>(std::move(p));}
    c::PlanningChildrenView<const c::Expression>children()const override{return this->member_view(fields_.get<1>());}
    bool nullable()const override{return true;}
    d::LogicalType data_type()const override{return d::LogicalType::INTEGER;}
    std::string node_name()const override{return "ProjectSubqueryFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const c::Expression&p)const override{return plan()->fast_equals(*static_cast<const PlanExpr&>(p).plan());}
    size_t parameter_hash()const override{return plan()->hash_code();}
    Expr copy_with_children(Children)const override{return make<PlanExpr>(plan());}
private:c::PlanningFields<cppgc::Member<const c::LogicalPlan>,std::vector<cppgc::Member<const c::Expression>>>fields_;
};
void project_contracts(){
    auto a=make<c::AttributeReference>("a",d::LogicalType::INTEGER,false),b=make<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto source=make<Source>(Attrs{a,b},c::SortOrder::Ordering{},c::DistinctKeys{c::ExpressionSet({a})});
    auto alias=make<c::Alias>(a,"renamed");
    auto p=make<c::Project>(c::Project::ProjectList{alias,b},source);
    check(p->resolved()&&p->output()[0]->expr_id()==alias->expr_id()&&p->max_rows()==10&&p->max_rows_per_partition()==4,"Project output identity/resolution and both bounds");
    check(p->canonicalized()->fast_equals(*source->canonicalized()),"name-only projection canonicalizes to its child");
    auto explicit_metadata=make<c::Alias>(a,"renamed",c::ExprId::new_expr_id(),std::vector<std::string>{},c::Metadata{});
    check(cast<const c::Project>(make<c::Project>(c::Project::ProjectList{explicit_metadata,b},source)->canonicalized())!=nullptr,"explicit empty metadata prevents name-only stripping");
    check(cast<const c::Project>(make<c::Project>(c::Project::ProjectList{b,a},source)->canonicalized())!=nullptr,"column reorder is not stripped");
    check(p->metadata_output().size()==2,"metadata propagates by default");p->set_tag_value(c::Project::hidden_output_tag,Attrs{});
    check(p->metadata_output().empty()&&p->clone()->get_tag_value(c::Project::hidden_output_tag)->empty(),"hidden-output empty override and clone tags");
    check(p->distinct_keys({})==c::DistinctKeys{c::ExpressionSet({alias->to_attribute()})},"typed Project distinct-key visitor remaps actual output aliases");
    check(p->stats({true})==c::Statistics(160,10),"CBO Project recomputes bytes from child row count even without column stats");
    auto generator=make<GeneratorFixture>();
    auto invalid=make<c::Project>(c::Project::ProjectList{make<c::Alias>(generator,"g")},source);
    check(!invalid->resolved(),"generator must be extracted before Project is resolved");
    auto subplan=make<Source>(Attrs{a},c::SortOrder::Ordering{},c::DistinctKeys{},c::LogicalPlan::Expressions{generator});
    auto subquery=make<PlanExpr>(subplan);
    check(subquery->tree_pattern_bits().contains_pattern(c::TreePattern::GENERATOR)&&!subquery->has_own_pattern(c::TreePattern::GENERATOR),"subquery aggregate/generator bits are not intrinsic current-expression identity");
    check(make<c::Project>(c::Project::ProjectList{make<c::Alias>(subquery,"q")},source)->resolved(),"special expressions in an inner plan do not invalidate the outer Project");
    auto access=c::CurrentAccess::get();
    c::ConstraintOptions options;options.null_safe_equality=c::ConstraintOptions::EqualityFactory::make(access,std::tuple<>{},
        [](c::PlanningOwnerAccess &access,const std::tuple<> &,const Expr &l,const Expr &r){
            d::DuckDB db(nullptr);d::Connection connection(db);
            lemo::CatalystExpressionCompiler binder(connection,c::AttributeSeq(Attrs{}));
            return access.cast<const c::EqualNullSafe>(binder.bind_equality(c::NodeFactory<c::EqualNullSafe>::make(access,l,r)));
        });
    check(p->constraints(options).contains(make<c::IsNotNull>(alias->to_attribute())),"Project obtains alias constraints through query-scoped native binding");
    auto unbound=make<c::Project>(c::Project::ProjectList{alias,b},source);
    rejects([&]{unbound->constraints({});},"require native NULL-safe equality");
    check(!unbound->constraints(options).empty(),"failed binding inference can retry with a valid query semantic service");
    auto disabled=make<c::Project>(c::Project::ProjectList{alias,b},source);
    check(disabled->constraints({false}).empty(),"disabled constraint propagation needs no binding callback");
    rejects([&]{p->map_expressions([](const Expr&){return c::Literal::true_literal();});},"requires NamedExpression");
}
void prepared_project_and_relation_alias_contracts(){
    auto a=make<c::AttributeReference>("prepared_a",d::LogicalType::INTEGER,false);
    auto b=make<c::AttributeReference>("prepared_b",d::LogicalType::INTEGER,true);
    auto source=make<Source>(Attrs{a,b});
    rejects([&]{make<c::Project>(c::Project::ProjectList{c::LogicalPlan::Named{}},Ptr{});},"null Catalyst child");
    rejects([&]{make<c::Project>(c::Project::ProjectList{c::LogicalPlan::Named{}},source);},"null Project named expression");
    rejects([&]{make<c::SubqueryAlias>(std::vector<std::string>{},Ptr{});},"nonempty multipart identifier");
    rejects([&]{make<c::SubqueryAlias>("prepared",Ptr{});},"null Catalyst child");
    c::Origin origin;origin.line=121;origin.object_name=std::u16string(2048,u'R');
    c::PlanningBorrow<const c::Project> project;
    c::PlanningBorrow<const c::SubqueryAlias> qualified;
    c::CurrentOrigin::with_origin(origin,[&]{
        qualified=make<c::SubqueryAlias>(std::vector<std::string>{"catalog","schema","prepared"},source,c::AliasProjectionOptions{8,true});
        auto output=qualified->output();
        project=make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(output[1],"renamed"),make<c::Alias>(output[0],"again")},qualified,c::AliasProjectionOptions{6,true});
    });
    check(qualified->child()==source && qualified->origin().line==121 && qualified->identifier().qualifier==std::vector<std::string>({"catalog","schema"}) &&
        qualified->output()[0]->qualifier()==std::vector<std::string>({"catalog","schema","prepared"}) &&
        qualified->output()[0]->expr_id()==a->expr_id(),"prepared SubqueryAlias keeps multipart qualifier and source identity");
    check(project->child()==qualified && project->origin().object_name==origin.object_name && project->output()[0]->name()=="renamed" &&
        project->output()[0]->nullable() && !project->output()[1]->nullable(),"prepared Project retains actual typed output and captured Origin");
    const c::TreeNodeTag<int> tag{"prepared_project"};project->set_tag_value(tag,5);qualified->set_tag_value(tag,7);
    auto cloned=cast<const c::Project>(project->clone());
    auto cloned_alias=cloned?cast<const c::SubqueryAlias>(cloned->child()):c::PlanningBorrow<const c::SubqueryAlias>{};
    check(cloned && cloned_alias && cloned_alias->identifier()==qualified->identifier() && cloned_alias->child()!=source &&
        cloned->project_list().to_vector()==project->project_list().to_vector() && cloned->get_tag_value(tag)==5 && cloned_alias->get_tag_value(tag)==7 &&
        cloned->origin().line==121 && !cloned->projection_options().empty_to_null_ordering_compatible,
        "Project/SubqueryAlias clone preserves aliases/tags/Origin while clearing only changed-child ordering proof");
    check(cloned!=project && cloned->expressions().to_vector()==project->expressions().to_vector() && &cloned->schema()!=&project->schema() && cloned->schema().data_type()==project->schema().data_type(),"prepared Project clone retains expression and schema values on its independent node");
    check(project->canonicalized()==project->canonicalized() && project->canonicalized()->is_canonicalized_plan() &&
        !project->is_canonicalized_plan(),"prepared Project publishes stable independent canonical result");
    check(make<c::Project>(c::Project::ProjectList{},source)->project_list().empty(),
        "preparation does not invent a nonempty Project guard or widen its lowerer");
}
void alias_ordering(){
    auto a=make<c::AttributeReference>("a",d::LogicalType::INTEGER),b=make<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto x1=make<c::Alias>(a,"x1"),x2=make<c::Alias>(a,"x2"),y=make<c::Alias>(b,"y");
    auto sa=make<c::SortOrder>(a,c::SortDirection::descending(),c::NullOrdering::nulls_first(),c::Expression::Children{a});
    auto sb=make<c::SortOrder>(b,c::SortDirection::ascending());
    auto source=make<Source>(Attrs{a,b},c::SortOrder::Ordering{sa,sb});
    auto p=make<c::Project>(c::Project::ProjectList{x1,x2,y},source,c::AliasProjectionOptions{2});auto order=p->output_ordering();
    check(order.size()==2&&order[0]->child()->semantic_equals(*x2->to_attribute())&&order[0]->same_order_expressions().size()==1&&order[0]->same_order_expressions()[0]->semantic_equals(*x1->to_attribute()),"last alias has priority, duplicate source equivalents are deduplicated and candidate cap is per key");
    auto x3=make<c::Alias>(a,"x3");
    for(int limit:{0,1,2,5}) {
        auto projected=make<c::Project>(c::Project::ProjectList{x1,x2,x3},source,c::AliasProjectionOptions{limit})->output_ordering();
        const auto expected=std::min(limit,3);
        check(expected?projected.size()==1&&projected[0]->same_order_expressions().size()==static_cast<size_t>(expected-1):projected.empty(),"SPARK-42049 candidate limits 0/1/2/5 retain source counts");
    }
    check(!order[0]->is_ascending()&&order[0]->null_ordering().is_nulls_first(),"direction and explicit NULL policy survive alias replacement");
    check(make<c::Project>(c::Project::ProjectList{y},source)->output_ordering().empty(),"a missing leading key prevents preserving a later key");
    check(make<c::Project>(c::Project::ProjectList{x1},source)->output_ordering().size()==1,"preserved ordering is a prefix");
    check(make<c::Project>(c::Project::ProjectList{x1,x2,y},source,c::AliasProjectionOptions{-1})->output_ordering().empty(),"negative source limit disables alias projection");
    check(make<c::Project>(c::Project::ProjectList{a,b},source,c::AliasProjectionOptions{-1})->output_ordering().size()==2,"disabled aliases do not discard valid direct attributes");
    auto equivalent=make<Source>(Attrs{a,b},c::SortOrder::Ordering{make<c::SortOrder>(a,c::SortDirection::ascending(),c::Expression::Children{b})});
    auto direct=make<c::Project>(c::Project::ProjectList{b},equivalent)->output_ordering();
    check(direct.size()==1&&direct[0]->child()->semantic_equals(*b),"no-alias path can select a valid equivalence expression");
    auto lazy=[&]{auto probe=make<Probe>(std::vector<c::LogicalPlan::Named>{x1,x2});return probe->project(a);}();
    check(lazy.take(2).size()==2,"lazy alias projection owns immutable snapshots after local plan handle release");
    auto coalesce=make<c::Coalesce>(c::Expression::Children{a,a});
    auto probe=make<Probe>(std::vector<c::LogicalPlan::Named>{x1,x2});
    check(probe->project(coalesce).take(5).size()==4,"nested alternatives retain the source lazy Cartesian product");
    auto whole=make<c::Alias>(coalesce,"whole");
    check(make<Probe>(std::vector<c::LogicalPlan::Named>{whole,a})->project(coalesce).take(3).size()==2,"a compound alias keeps the original expression alternative when its children remain output");
    auto s=make<c::AttributeReference>("s",d::LogicalType::VARCHAR);
    auto empty=make<c::Empty2Null>(s);auto name=make<c::Alias>(empty,"normalized");
    auto strings=make<Source>(Attrs{s},c::SortOrder::Ordering{make<c::SortOrder>(s,c::SortDirection::ascending(),c::NullOrdering::nulls_last())});
    check(make<c::Project>(c::Project::ProjectList{name},strings)->output_ordering().empty(),"unknown Empty2Null ordering compatibility does not publish a false guarantee");
    auto compatible=make<Source>(Attrs{s},c::SortOrder::Ordering{make<c::SortOrder>(s,c::SortDirection::ascending(),c::NullOrdering::nulls_first())});
    auto proved=make<c::Project>(c::Project::ProjectList{name},compatible,c::AliasProjectionOptions{100,true});
    check(proved->output_ordering().size()==1,"the fixed strip mechanism remains available when a compatible-domain proof is supplied");
    check(proved->with_new_children({strings})->output_ordering().empty(),"changed child invalidates the old context-specific Empty2Null proof");
}
void alias_sequence_survives_source_collection(lemo::execution::PlanningHeapHost &host){
    using Sequence=c::PlanningSequence<Expr>;
    int64_t first_id=0,second_id=0;
    auto root=host.export_root([&](c::PlanningOwnerAccess &){
        auto a=make<c::AttributeReference>("snapshot",d::LogicalType::INTEGER);
        auto first=make<c::Alias>(a,"first"),second=make<c::Alias>(a,"second");
        first_id=first->expr_id().id;second_id=second->expr_id().id;
        auto probe=make<Probe>(std::vector<c::LogicalPlan::Named>{first,second});
        return probe->project(a).state();
    });
    host.collect();
    host.invoke([&](c::PlanningOwnerAccess &access){
        Sequence sequence(access.borrow(root));const auto values=sequence.take(2);
        check(Probe::live_probes==0 && values.size()==2 &&
            cast<const c::Attribute>(values[0])->expr_id().id==second_id &&
            cast<const c::Attribute>(values[1])->expr_id().id==first_id,
            "lazy alias projection owns immutable snapshots after source plan collection across owner frames");
    });
    root.reset();host.collect();
}
void empty_to_null_native(){
    d::DuckDB db(nullptr);d::Connection connection(db);lemo::CatalystExpressionCompiler constants(connection,c::AttributeSeq(Attrs{}));
    for(const auto &text:std::vector<d::Value>{d::Value(""),d::Value("abc"),d::Value("中文"),d::Value(d::LogicalType::VARCHAR)}){
        auto e=make<c::Empty2Null>(make<c::Literal>(text));
        auto actual=constants.evaluate_constant(e);
        check((text.IsNull()||text.ToString().empty())?actual.IsNull():d::Value::NotDistinctFrom(actual,text),"Empty2Null native byte emptiness/NULL/value result");
        check(e->nullable()&&!e->null_intolerant(),"source string trait metadata is not strengthened");
    }
    rejects([&]{constants.compile(make<c::Empty2Null>(make<c::Literal>(d::Value::INTEGER(1))));},"resolved expression");
    auto fixture=connection.Query("SELECT list(s ORDER BY s ASC NULLS LAST),list(CASE WHEN strlen(s)=0 THEN NULL ELSE s END ORDER BY s ASC NULLS LAST),list(CASE WHEN strlen(s)=0 THEN NULL ELSE s END ORDER BY CASE WHEN strlen(s)=0 THEN NULL ELSE s END ASC NULLS LAST) FROM (VALUES (''),('a'),(NULL::VARCHAR)) t(s)");
    check(!fixture->HasError(),"ordering counterexample fixture");auto batch=fixture->Fetch();
    check(!d::Value::NotDistinctFrom(batch->GetValue(1,0),batch->GetValue(2,0)),"Empty2Null can change explicit NULLS LAST ordering in DuckDB");
    auto native=constants.compile(make<c::Empty2Null>(make<c::Literal>(d::Value("placeholder"))));int64_t calls=0;
    d::ScalarFunction function("empty_probe",d::vector<d::LogicalType>{},d::LogicalType::VARCHAR,[&](d::DataChunk&input,d::ExpressionState&,d::Vector&output){for(d::idx_t i=0;i<input.size();++i)output.SetValue(i,d::Value(++calls%2?"":"value"));});function.SetVolatile();
    native->Cast<d::BoundFunctionExpression>().GetChildrenMutable()[1]=d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(function),d::vector<d::unique_ptr<d::Expression>>{},nullptr);
    d::DataChunk rows;rows.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::INTEGER});rows.SetChildCardinality(7);
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*native);d::Vector out(d::LogicalType::VARCHAR);executor.ExecuteExpression(rows,out);for (d::idx_t row = 0; row < rows.size(); ++row) {
            const auto actual = out.GetValue(row);
            check(actual.type() == d::LogicalType::VARCHAR &&
                (row % 2 == 0 ? actual.IsNull() : (!actual.IsNull() && actual.GetValue<std::string>() == "value")),
                "all volatile native rows preserve independently expected NULL/value results");
        }});
    check(calls==7,"Empty2Null evaluates its input exactly once per row");
}
}
int main(){try{lemo::execution::PlanningHeapHost host;host.invoke([](c::PlanningOwnerAccess &){project_contracts();prepared_project_and_relation_alias_contracts();alias_ordering();empty_to_null_native();});host.collect();alias_sequence_survives_source_collection(host);std::cout<<"Project and alias-aware ordering passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
