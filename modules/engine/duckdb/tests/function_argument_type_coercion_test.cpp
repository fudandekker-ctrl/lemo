#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/analysis/function_argument_type_coercion.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/least.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_type_coercion.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_concat.hpp"
#include "lemo/native_planning/catalyst_least.hpp"
#include <duckdb.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <iostream>
namespace {
using namespace lemo::catalyst;
namespace d=duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
using Wider=FunctionArgumentTypeCoercionBindings::FindWiderType;
using E=Expression::Ptr;
using P=LogicalPlan::Ptr;
void check(bool ok,const char *message){if(!ok)throw std::runtime_error(message);}
template<class F>void rejects(F f,const std::string &text, int line = __builtin_LINE()){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection at line " + std::to_string(line) + ": " + text);}
template<class T,class U>auto as(const PlanningBorrow<U>&p){auto r=planning_cast<const T>(p);check(bool(r),"unexpected argument coercion shape");return r;}
E lit(d::Value v){return planning_node<Literal>(std::move(v));}
E integer(int n){return lit(d::Value::INTEGER(n));}
E real(double n){return lit(d::Value::DOUBLE(n));}
E null(){return lit(d::Value(d::LogicalType::SQLNULL));}
P project(E e){return planning_node<Project>(Project::ProjectList{planning_node<Alias>(std::move(e),"v")},planning_node<OneRowRelation>());}
E value(const P&p){return as<Alias>(as<Project>(p)->project_list()[0])->child();}
d::Value oracle(d::Connection&c,const std::string&sql){auto r=c.Query(sql);if(r->HasError())throw std::runtime_error(r->GetError());auto b=r->Fetch();check(b&&b->size()==1,"SQL oracle cardinality");return b->GetValue(0,0);}
bool same(const d::Value&a,const d::Value&b){return a.type()==b.type()&&a.IsNull()==b.IsNull()&&(a.IsNull()||a==b);}
class Batch final:public RuleExecutor<LogicalPlan>{
    struct GCArgs{std::tuple<cppgc::Member<const FunctionArgumentConversion>> fields;};
    friend struct lemo::catalyst::NodeFactory<Batch>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const FunctionArgumentConversion> rule){return {{access.member(rule)}};}
public:Batch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:std::string name()const override{return "FunctionArgumentCoercionSourceBatch";}
    std::vector<RuleExecutor<LogicalPlan>::Batch>batches()const override{auto access=CurrentAccess::get();return {{"Resolution",fixed_point(3,true,"functionArgumentCoercionTestMaxIterations"),{access.local(fields_.get<0>())}}};}
private:PlanningFields<cppgc::Member<const FunctionArgumentConversion>> fields_;
};
class Observations final:public lemo::execution::PlanningHeapObject{
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Observations>;
    static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:Observations(PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access){}
    mutable int lookups=0,without=0;mutable std::vector<std::string> events;
};
using WiderCapture=std::tuple<Wider,PlanningBorrow<const Observations>>;
void native_results_and_source_gates(){
    d::DuckDB db(nullptr);auto connection_owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &connection=*connection_owner.get();auto access=CurrentAccess::get();lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
    auto bindings=lemo::native_function_argument_type_coercion_bindings(access,connection_owner);auto helper=planning_node<FunctionArgumentTypeCoercion>(bindings);auto rule=planning_node<FunctionArgumentConversion>(helper,true);auto batch=planning_node<Batch>(rule);
    std::vector<std::pair<E,std::string>>cases{
        {planning_node<CreateArray>(Expression::Children{integer(1),real(2.5),null()},true),"SELECT [1,2.5::DOUBLE,NULL]"},
        {planning_node<CreateMap>(Expression::Children{integer(1),integer(3),real(2),real(4.5)},true),"SELECT map([1::DOUBLE,2::DOUBLE],[3::DOUBLE,4.5::DOUBLE])"},
        {planning_node<Coalesce>(Expression::Children{null(),integer(1),real(2.5)}),"SELECT coalesce(NULL,1,2.5::DOUBLE)"},
        {planning_node<CreateArray>(Expression::Children{lit(d::Value::DECIMAL(123,7,2)),integer(2)}),"SELECT [1.23::DECIMAL(7,2),2]"},
        {planning_node<Coalesce>(Expression::Children{lit(d::Value("2")),integer(3)}),"SELECT coalesce('2',3)"}
    };
    for(const auto &entry:cases){auto input=project(entry.first);const TreeNodeTag<int>tag{"function_argument_coercion"};input->set_tag_value(tag,8);auto output=batch->execute(input);auto result=value(output);
        check(result->resolved()&&same(compiler.evaluate_constant(result),oracle(connection,entry.second)),"source rewrite to complete native expression matches independent SQL type/value");
        check(as<Alias>(as<Project>(input)->project_list()[0])->expr_id()==as<Alias>(as<Project>(output)->project_list()[0])->expr_id()&&output->get_tag_value(tag)==8&&value(input)==entry.first,"original tree, output identity and tags");
        check(batch->execute(output)->fast_equals(*output),"source FixedPoint(3) converges");
    }
    auto array=as<CreateArray>(value(batch->execute(project(cases[0].first))));check(array->use_string_type_when_empty()&&as<Cast>(array->children()[0])->child()==cases[0].first->children()[0]&&array->children()[1]==cases[0].first->children()[1],"array config retained and already-target child not recast");
    auto map=as<CreateMap>(value(batch->execute(project(cases[1].first))));check(map->use_string_type_when_empty()&&map->keys()[1]==as<CreateMap>(cases[1].first)->keys()[1]&&map->values()[1]==as<CreateMap>(cases[1].first)->values()[1],"map config, interleaving and same-type children retained");
    auto waiting=project(planning_node<CreateArray>(Expression::Children{planning_node<UnresolvedAttribute>(std::vector<std::string>{"x"}),real(2)}));check(rule->apply(waiting)->fast_equals(*waiting),"childrenResolved before common-type reads");
    auto analyzed=project(cases[0].first);analyzed->set_analyzed();check(rule->apply(analyzed)==analyzed,"analyzed subtree skipped");
    auto empty=planning_node<CreateArray>(Expression::Children{},true);auto single=planning_node<CreateArray>(Expression::Children{integer(1)});check(helper->apply(empty)==empty&&helper->apply(single)==single,"empty and singleton source sameType gate");
    auto odd=planning_node<CreateMap>(Expression::Children{integer(1),integer(2),real(3)});check(helper->apply(odd)==odd,"odd map width guard before type merge");bool arity_error=false;try{odd->check_input_data_types();}catch(const AnalysisException&e){arity_error=e.condition=="WRONG_NUM_ARGS.WITHOUT_SUGGESTION"&&e.sql_state=="42605";}check(arity_error,"odd map retains structured source arity error");
    auto combined=planning_node<CombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{planning_node<FunctionArgumentConversion>(helper)});check(value(combined->apply(project(cases[0].first)))->fast_equals(*array),"production Combined consumes original transform");
    auto bad=compiler.bind_cast(planning_node<Cast>(lit(d::Value("bad")),d::LogicalType::INTEGER));
    auto skipped=helper->apply(planning_node<Coalesce>(Expression::Children{real(1),bad}));check(same(compiler.evaluate_constant(skipped),oracle(connection,"SELECT coalesce(1::DOUBLE,CAST('bad' AS INTEGER))")),"coalesce unused fallible value stays lazy");
    auto selected=helper->apply(planning_node<Coalesce>(Expression::Children{null(),bad,real(2)}));rejects([&]{compiler.evaluate_constant(selected);},"bad");
    auto duplicate=helper->apply(planning_node<CreateMap>(Expression::Children{integer(1),integer(2),real(1),integer(3)}));rejects([&]{compiler.evaluate_constant(duplicate);},"unique");
    auto x=planning_node<AttributeReference>("x",d::LogicalType::INTEGER);lemo::CatalystExpressionCompiler columns(connection,AttributeSeq({x}));
    auto least=as<Least>(helper->apply(planning_node<Least>(Expression::Children{x,lit(d::Value::SMALLINT(2))})));check(!least->resolved()&&least->children()[0]==x&&as<Cast>(least->children()[1])->data_type()==d::LogicalType::INTEGER,"Least source distinct wider service to prepared INTEGER domain");
    auto prepared=lemo::bind_native_least(connection,least);auto native=columns.compile(prepared);d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::INTEGER});input.SetChildCardinality(3);input.data[0].SetValue(0,d::Value::INTEGER(1));input.data[0].SetValue(1,d::Value::INTEGER(7));input.data[0].SetValue(2,d::Value(d::LogicalType::INTEGER));d::Vector out(d::LogicalType::INTEGER);
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*native);executor.ExecuteExpression(input,out);});
    auto expected=connection.Query("SELECT least(v,2::SMALLINT) FROM (VALUES(1::INTEGER),(7),(NULL))t(v)");check(!expected->HasError(),"least oracle");auto rows=expected->Fetch();check(rows&&rows->size()==3,"least oracle rows");for(size_t i=0;i<3;++i)check(same(out.GetValue(i),rows->GetValue(0,i)),"native Least NULL and column-batch results");
    auto greatest=as<Greatest>(helper->apply(planning_node<Greatest>(Expression::Children{x,lit(d::Value::SMALLINT(2))})));
    check(!greatest->resolved() && greatest->children()[0]==x && as<Cast>(greatest->children()[1])->data_type()==d::LogicalType::INTEGER,
        "Greatest source wider service retains its class and actual input attribute");
    auto maximum=columns.compile(lemo::bind_native_greatest(connection,greatest));d::Vector maximum_out(d::LogicalType::INTEGER);
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*maximum);executor.ExecuteExpression(input,maximum_out);});
    auto maximum_expected=connection.Query("SELECT greatest(v,2::SMALLINT) FROM (VALUES(1::INTEGER),(7),(NULL))t(v)");
    check(!maximum_expected->HasError(),"greatest oracle");auto maximum_rows=maximum_expected->Fetch();check(maximum_rows && maximum_rows->size()==3,"greatest oracle rows");
    for(size_t i=0;i<3;++i)check(same(maximum_out.GetValue(i),maximum_rows->GetValue(0,i)),"native Greatest type coercion, NULL and column results");
}
void map_independent_groups_and_failures(){
    d::DuckDB db(nullptr);auto connection_owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &connection=*connection_owner.get();auto access=CurrentAccess::get();auto base=lemo::native_function_argument_type_coercion_bindings(access,connection_owner);auto input=planning_node<CreateMap>(Expression::Children{integer(1),integer(3),real(2),real(4)});
    auto observations=planning_node<Observations>();auto &events=observations->events;auto b=base;auto &lookups=observations->lookups;b.wider_common=Wider::make(access,WiderCapture{base.wider_common,observations},[](PlanningOwnerAccess &,const WiderCapture &c,const Expression &owner,const Expression::Children &values)->std::optional<AnnotatedType>{auto count=std::get<1>(c);count->events.push_back(++count->lookups==1?"keys":"values");return std::get<0>(c)(owner,values);});b.cast=CastSupport::CastFactory::make(access,std::make_tuple(base.cast,observations),[](PlanningOwnerAccess &,const std::tuple<CastSupport::CastFactory,PlanningBorrow<const Observations>> &c,E e,d::LogicalType t)->PlanningBorrow<const Cast>{std::get<1>(c)->events.push_back("cast");return std::get<0>(c)(std::move(e),std::move(t));});
    auto result=as<CreateMap>(planning_node<FunctionArgumentTypeCoercion>(b)->apply(input));check(events==std::vector<std::string>{"keys","cast","values","cast"}&&result->resolved(),"source queries and casts keys before querying values");
    lookups=0;events.clear();b.wider_common=Wider::make(access,WiderCapture{base.wider_common,observations},[](PlanningOwnerAccess &,const WiderCapture &c,const Expression &owner,const Expression::Children &values)->std::optional<AnnotatedType>{if(++std::get<1>(c)->lookups==1)return {};return std::get<0>(c)(owner,values);});
    auto partial=as<CreateMap>(planning_node<FunctionArgumentTypeCoercion>(b)->apply(input));check(lookups==2&&partial->keys()==input->keys()&&as<Cast>(partial->values()[0])->data_type()==d::LogicalType::DOUBLE&&!partial->resolved(),"key None does not suppress value conversion; invalid mixed keys remain unaccepted");
    lookups=0;b.wider_common=Wider::make(access,observations,[](PlanningOwnerAccess &,const PlanningBorrow<const Observations> &c,const Expression &,const Expression::Children &)->std::optional<AnnotatedType>{if(++c->lookups==1)return {};throw std::runtime_error("values failed");});rejects([&]{planning_node<FunctionArgumentTypeCoercion>(b)->apply(input);},"values failed");
    auto only_keys=planning_node<CreateMap>(Expression::Children{integer(1),integer(3),real(2),integer(4)});lookups=0;b.wider_common=Wider::make(access,WiderCapture{base.wider_common,observations},[](PlanningOwnerAccess &,const WiderCapture &c,const Expression &owner,const Expression::Children &values)->std::optional<AnnotatedType>{++std::get<1>(c)->lookups;return std::get<0>(c)(owner,values);});planning_node<FunctionArgumentTypeCoercion>(b)->apply(only_keys);check(lookups==2,"already-same value group still calls common after key gate matched");
    auto array=planning_node<CreateArray>(Expression::Children{integer(1),real(2)});auto none=base;none.wider_common=Wider::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expression &,const Expression::Children &)->std::optional<AnnotatedType>{return {};});check(planning_node<FunctionArgumentTypeCoercion>(none)->apply(array)==array,"None preserves original non-map expression");
    auto incomplete=base;incomplete.wider_common=Wider::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expression &,const Expression::Children &)->std::optional<AnnotatedType>{return AnnotatedType(d::LogicalType());});rejects([&]{planning_node<FunctionArgumentTypeCoercion>(incomplete)->apply(array);},"incomplete");rejects([&]{planning_node<FunctionArgumentTypeCoercion>()->apply(array);},"service unavailable");
    auto least=planning_node<Least>(Expression::Children{integer(1),real(2)});auto distinct=base;distinct.wider_common=Wider::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expression &,const Expression::Children &)->std::optional<AnnotatedType>{throw std::runtime_error("wrong general common");});auto &without=observations->without;distinct.wider_without_string_promotion=Wider::make(access,WiderCapture{base.wider_without_string_promotion,observations},[](PlanningOwnerAccess &,const WiderCapture &c,const Expression &owner,const Expression::Children &values)->std::optional<AnnotatedType>{++std::get<1>(c)->without;return std::get<0>(c)(owner,values);});auto least_result=as<Least>(planning_node<FunctionArgumentTypeCoercion>(distinct)->apply(least));check(without==1,"Least uses separate source wider-without-string-promotion role");
    rejects([&]{lemo::bind_native_least(connection,least);},"aligned");
    auto bound_least = lemo::bind_native_least(connection, least_result);
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    check(bound_least->resolved() &&
        same(compiler.evaluate_constant(bound_least), oracle(connection, "SELECT least(1,2::DOUBLE)")),
        "qualified DOUBLE operands retain their native Least result");
    auto schema=d::LogicalType::STRUCT({{"x",d::LogicalType::INTEGER}});auto a=TypeAnnotations::struct_type(schema,{{"x",d::LogicalType::INTEGER,true,MetadataBuilder().put("m",int64_t(1)).build(),{}}});auto c=TypeAnnotations::struct_type(schema,{{"x",d::LogicalType::INTEGER,false,MetadataBuilder().put("m",int64_t(2)).build(),{}}});
    auto left=planning_node<AttributeReference>("a",schema,true,Metadata{},ExprId::new_expr_id(),std::vector<std::string>{},a);auto right=planning_node<AttributeReference>("b",schema,false,Metadata{},ExprId::new_expr_id(),std::vector<std::string>{},c);auto same_schema=planning_node<CreateArray>(Expression::Children{left,right});check(planning_node<FunctionArgumentTypeCoercion>()->apply(same_schema)==same_schema,"sameType ignores nullability and metadata without consulting service");
    auto collation=planning_node<AttributeReference>("s",d::LogicalType::VARCHAR_COLLATION("nocase"));rejects([&]{planning_node<FunctionArgumentTypeCoercion>(base)->apply(planning_node<Coalesce>(Expression::Children{collation,integer(1)}));},"collation requires qualified");
    Expression::Rule transform;{auto h=planning_node<FunctionArgumentTypeCoercion>(base);transform=planning_node<FunctionArgumentConversion>(h,true)->transform();}check(transform(array).has_value(),"transform owns helper lifetime");
}
void array_concat_source_structure(){
    d::DuckDB db(nullptr);auto connection_owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &connection=*connection_owner.get();auto access=CurrentAccess::get();lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));auto base=lemo::native_function_argument_type_coercion_bindings(access,connection_owner);
    // Alternate explicitly supplied native type capability qualifies only these
    // LIST fixtures; the default function-argument provider still rejects them.
    auto qualified=base;qualified.wider_common=Wider::make(access,std::make_tuple(base.wider_common,qualify_native(connection_owner)),[](PlanningOwnerAccess &,const std::tuple<Wider,QualifiedNative<lemo::NativePlanningConnection>> &capture,const Expression &owner,const Expression::Children &values)->std::optional<AnnotatedType>{if(!dynamic_cast<const Concat*>(&owner))return std::get<0>(capture)(owner,values);auto &connection=*std::get<1>(capture).get().get();std::optional<AnnotatedType>result;connection.context->RunFunctionInTransaction([&]{auto type=values[0]->data_type();for(size_t i=1;i<values.size();++i)if(!d::LogicalType::TryGetMaxLogicalType(*connection.context,type,values[i]->data_type(),type))return;result.emplace(type);});return result;});
    for(auto kind:{NativeConcatKind::Operator,NativeConcatKind::Function}){
        auto null_list=lit(d::Value(d::LogicalType::LIST(d::LogicalType::INTEGER)));auto ints=lit(d::Value::LIST(d::LogicalType::INTEGER,{d::Value::INTEGER(1)}));auto doubles=lit(d::Value::LIST(d::LogicalType::DOUBLE,{d::Value::DOUBLE(2.5)}));
        auto bound=lemo::bind_native_concat(connection,{null_list,ints},kind);auto changed=as<Concat>(bound->with_new_children({null_list,doubles}));
        rejects([&]{planning_node<FunctionArgumentTypeCoercion>(base)->apply(changed);},"operator context requires qualified");
        auto rewritten=as<Concat>(planning_node<FunctionArgumentTypeCoercion>(qualified)->apply(changed));check(rewritten->function()==changed->function()&&rewritten->function()->kind()==kind&&!rewritten->binding_matches_input()&&!rewritten->resolved(),"source array Concat retains native kind but not a valid stale type proof");
        auto prepared=lemo::bind_native_concat(connection,rewritten->children().to_vector(),rewritten->function()->kind());
        const auto sql=kind==NativeConcatKind::Operator?"SELECT NULL::INTEGER[] || [2.5::DOUBLE]":"SELECT concat(NULL::INTEGER[],[2.5::DOUBLE])";
        check(same(compiler.evaluate_constant(prepared),oracle(connection,sql)),"qualified source structure to explicit native rebind retains Operator/Function NULL semantics");
    }
    auto scalar=planning_node<Concat>(Expression::Children{integer(1),real(2)});check(planning_node<FunctionArgumentTypeCoercion>(base)->apply(scalar)==scalar,"function argument helper does not treat scalar concat as array concat");
}
void producer_lifetime(){
    lemo::execution::PlanningHeapHost host;lemo::execution::PlanningRoot<const Expression> description;std::weak_ptr<d::Connection> producer;
    {d::DuckDB old(nullptr);host.invoke([&](PlanningOwnerAccess &access){auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(old));producer=owner.get();auto helper=planning_node<FunctionArgumentTypeCoercion>(lemo::native_function_argument_type_coercion_bindings(access,owner));description=access.export_root(helper->apply(planning_node<CreateArray>(Expression::Children{integer(1),real(2)})));});host.collect();check(producer.expired(),"FunctionArgument native description releases producer Connection after owner-frame collection");}
    host.invoke([&](PlanningOwnerAccess &access){d::DuckDB db(nullptr);d::Connection connection(db);lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));check(same(compiler.evaluate_constant(access.borrow(description)),oracle(connection,"SELECT [1,2::DOUBLE]")),"only native descriptors cross instance lifetime");});description.reset();host.collect();host.close();
}
} // namespace
int main(){try{lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{native_results_and_source_gates();map_independent_groups_and_failures();array_concat_source_structure();});producer_lifetime();std::cout<<"Function argument type coercion contracts passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
