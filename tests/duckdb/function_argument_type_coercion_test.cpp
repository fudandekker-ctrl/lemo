#include "cspark/catalyst/analysis/function_argument_type_coercion.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/collection_operations.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/least.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_type_coercion.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_concat.hpp"
#include "cspark/native_planning/catalyst_least.hpp"
#include <duckdb.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d=duckdb;
using E=Expression::Ptr;
using P=LogicalPlan::Ptr;
void check(bool ok,const char *message){if(!ok)throw std::runtime_error(message);}
template<class F>void rejects(F f,const std::string &text){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection");}
template<class T,class U>auto as(const std::shared_ptr<U>&p){auto r=std::dynamic_pointer_cast<const T>(p);check(bool(r),"unexpected argument coercion shape");return r;}
E lit(d::Value v){return std::make_shared<Literal>(std::move(v));}
E integer(int n){return lit(d::Value::INTEGER(n));}
E real(double n){return lit(d::Value::DOUBLE(n));}
E null(){return lit(d::Value(d::LogicalType::SQLNULL));}
P project(E e){return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::move(e),"v")},std::make_shared<OneRowRelation>());}
E value(const P&p){return as<Alias>(as<Project>(p)->project_list()[0])->child();}
d::Value oracle(d::Connection&c,const std::string&sql){auto r=c.Query(sql);if(r->HasError())throw std::runtime_error(r->GetError());auto b=r->Fetch();check(b&&b->size()==1,"SQL oracle cardinality");return b->GetValue(0,0);}
bool same(const d::Value&a,const d::Value&b){return a.type()==b.type()&&a.IsNull()==b.IsNull()&&(a.IsNull()||a==b);}
class Batch final:public RuleExecutor<LogicalPlan>{
public:explicit Batch(std::shared_ptr<const FunctionArgumentConversion>r):rule_(std::move(r)){}
protected:std::string name()const override{return "FunctionArgumentCoercionSourceBatch";}
std::vector<RuleExecutor<LogicalPlan>::Batch>batches()const override{return {{"Resolution",fixed_point(3,true,"functionArgumentCoercionTestMaxIterations"),{rule_}}};}
private:std::shared_ptr<const FunctionArgumentConversion>rule_;
};
void native_results_and_source_gates(){
    d::DuckDB db(nullptr);d::Connection connection(db);cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
    auto bindings=cspark::native_function_argument_type_coercion_bindings(connection);auto helper=std::make_shared<FunctionArgumentTypeCoercion>(bindings);auto rule=std::make_shared<FunctionArgumentConversion>(helper,true);Batch batch(rule);
    std::vector<std::pair<E,std::string>>cases{
        {std::make_shared<CreateArray>(Expression::Children{integer(1),real(2.5),null()},true),"SELECT [1,2.5::DOUBLE,NULL]"},
        {std::make_shared<CreateMap>(Expression::Children{integer(1),integer(3),real(2),real(4.5)},true),"SELECT map([1::DOUBLE,2::DOUBLE],[3::DOUBLE,4.5::DOUBLE])"},
        {std::make_shared<Coalesce>(Expression::Children{null(),integer(1),real(2.5)}),"SELECT coalesce(NULL,1,2.5::DOUBLE)"},
        {std::make_shared<CreateArray>(Expression::Children{lit(d::Value::DECIMAL(123,7,2)),integer(2)}),"SELECT [1.23::DECIMAL(7,2),2]"},
        {std::make_shared<Coalesce>(Expression::Children{lit(d::Value("2")),integer(3)}),"SELECT coalesce('2',3)"}
    };
    for(const auto &entry:cases){auto input=project(entry.first);const TreeNodeTag<int>tag{"function_argument_coercion"};input->set_tag_value(tag,8);auto output=batch.execute(input);auto result=value(output);
        check(result->resolved()&&same(compiler.evaluate_constant(result),oracle(connection,entry.second)),"source rewrite to complete native expression matches independent SQL type/value");
        check(as<Alias>(as<Project>(input)->project_list()[0])->expr_id()==as<Alias>(as<Project>(output)->project_list()[0])->expr_id()&&output->get_tag_value(tag)==8&&value(input)==entry.first,"original tree, output identity and tags");
        check(batch.execute(output)->fast_equals(*output),"source FixedPoint(3) converges");
    }
    auto array=as<CreateArray>(value(batch.execute(project(cases[0].first))));check(array->use_string_type_when_empty()&&as<Cast>(array->children()[0])->child()==cases[0].first->children()[0]&&array->children()[1]==cases[0].first->children()[1],"array config retained and already-target child not recast");
    auto map=as<CreateMap>(value(batch.execute(project(cases[1].first))));check(map->use_string_type_when_empty()&&map->keys()[1]==as<CreateMap>(cases[1].first)->keys()[1]&&map->values()[1]==as<CreateMap>(cases[1].first)->values()[1],"map config, interleaving and same-type children retained");
    auto waiting=project(std::make_shared<CreateArray>(Expression::Children{std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"x"}),real(2)}));check(rule->apply(waiting)->fast_equals(*waiting),"childrenResolved before common-type reads");
    auto analyzed=project(cases[0].first);analyzed->set_analyzed();check(rule->apply(analyzed)==analyzed,"analyzed subtree skipped");
    auto empty=std::make_shared<CreateArray>(Expression::Children{},true);auto single=std::make_shared<CreateArray>(Expression::Children{integer(1)});check(helper->apply(empty)==empty&&helper->apply(single)==single,"empty and singleton source sameType gate");
    auto odd=std::make_shared<CreateMap>(Expression::Children{integer(1),integer(2),real(3)});check(helper->apply(odd)==odd,"odd map width guard before type merge");bool arity_error=false;try{odd->check_input_data_types();}catch(const AnalysisException&e){arity_error=e.condition=="WRONG_NUM_ARGS.WITHOUT_SUGGESTION"&&e.sql_state=="42605";}check(arity_error,"odd map retains structured source arity error");
    CombinedTypeCoercionRule combined({std::make_shared<FunctionArgumentConversion>(helper)});check(value(combined.apply(project(cases[0].first)))->fast_equals(*array),"production Combined consumes original transform");
    auto bad=compiler.bind_cast(std::make_shared<Cast>(lit(d::Value("bad")),d::LogicalType::INTEGER));
    auto skipped=helper->apply(std::make_shared<Coalesce>(Expression::Children{real(1),bad}));check(same(compiler.evaluate_constant(skipped),oracle(connection,"SELECT coalesce(1::DOUBLE,CAST('bad' AS INTEGER))")),"coalesce unused fallible value stays lazy");
    auto selected=helper->apply(std::make_shared<Coalesce>(Expression::Children{null(),bad,real(2)}));rejects([&]{compiler.evaluate_constant(selected);},"bad");
    auto duplicate=helper->apply(std::make_shared<CreateMap>(Expression::Children{integer(1),integer(2),real(1),integer(3)}));rejects([&]{compiler.evaluate_constant(duplicate);},"unique");
    auto x=std::make_shared<AttributeReference>("x",d::LogicalType::INTEGER);cspark::CatalystExpressionCompiler columns(connection,AttributeSeq({x}));
    auto least=as<Least>(helper->apply(std::make_shared<Least>(Expression::Children{x,lit(d::Value::SMALLINT(2))})));check(!least->resolved()&&least->children()[0]==x&&as<Cast>(least->children()[1])->data_type()==d::LogicalType::INTEGER,"Least source distinct wider service to prepared INTEGER domain");
    auto prepared=cspark::bind_native_least(connection,least);auto native=columns.compile(prepared);d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::INTEGER});input.SetChildCardinality(3);input.data[0].SetValue(0,d::Value::INTEGER(1));input.data[0].SetValue(1,d::Value::INTEGER(7));input.data[0].SetValue(2,d::Value(d::LogicalType::INTEGER));d::Vector out(d::LogicalType::INTEGER);
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*native);executor.ExecuteExpression(input,out);});
    auto expected=connection.Query("SELECT least(v,2::SMALLINT) FROM (VALUES(1::INTEGER),(7),(NULL))t(v)");check(!expected->HasError(),"least oracle");auto rows=expected->Fetch();check(rows&&rows->size()==3,"least oracle rows");for(size_t i=0;i<3;++i)check(same(out.GetValue(i),rows->GetValue(0,i)),"native Least NULL and column-batch results");
}
void map_independent_groups_and_failures(){
    d::DuckDB db(nullptr);d::Connection connection(db);auto base=cspark::native_function_argument_type_coercion_bindings(connection);auto input=std::make_shared<CreateMap>(Expression::Children{integer(1),integer(3),real(2),real(4)});
    std::vector<std::string>events;auto b=base;int lookups=0;b.wider_common=[&](const Expression&owner,const Expression::Children&values)->std::optional<AnnotatedType>{events.push_back(++lookups==1?"keys":"values");return base.wider_common(owner,values);};b.cast=[&](auto e,auto t){events.push_back("cast");return base.cast(std::move(e),std::move(t));};
    auto result=as<CreateMap>(FunctionArgumentTypeCoercion(b).apply(input));check(events==std::vector<std::string>{"keys","cast","values","cast"}&&result->resolved(),"source queries and casts keys before querying values");
    lookups=0;events.clear();b.wider_common=[&](const Expression&owner,const Expression::Children&values)->std::optional<AnnotatedType>{if(++lookups==1)return {};return base.wider_common(owner,values);};
    auto partial=as<CreateMap>(FunctionArgumentTypeCoercion(b).apply(input));check(lookups==2&&partial->keys()==input->keys()&&as<Cast>(partial->values()[0])->data_type()==d::LogicalType::DOUBLE&&!partial->resolved(),"key None does not suppress value conversion; invalid mixed keys remain unaccepted");
    lookups=0;b.wider_common=[&](const Expression&,const Expression::Children&)->std::optional<AnnotatedType>{if(++lookups==1)return {};throw std::runtime_error("values failed");};rejects([&]{FunctionArgumentTypeCoercion(b).apply(input);},"values failed");
    auto only_keys=std::make_shared<CreateMap>(Expression::Children{integer(1),integer(3),real(2),integer(4)});lookups=0;b.wider_common=[&](const Expression&owner,const Expression::Children&values){++lookups;return base.wider_common(owner,values);};FunctionArgumentTypeCoercion(b).apply(only_keys);check(lookups==2,"already-same value group still calls common after key gate matched");
    auto array=std::make_shared<CreateArray>(Expression::Children{integer(1),real(2)});auto none=base;none.wider_common=[](const Expression&,const Expression::Children&)->std::optional<AnnotatedType>{return {};};check(FunctionArgumentTypeCoercion(none).apply(array)==array,"None preserves original non-map expression");
    auto incomplete=base;incomplete.wider_common=[](const Expression&,const Expression::Children&)->std::optional<AnnotatedType>{return AnnotatedType(d::LogicalType());};rejects([&]{FunctionArgumentTypeCoercion(incomplete).apply(array);},"incomplete");rejects([&]{FunctionArgumentTypeCoercion().apply(array);},"service unavailable");
    auto least=std::make_shared<Least>(Expression::Children{integer(1),real(2)});auto distinct=base;distinct.wider_common=[](const Expression&,const Expression::Children&)->std::optional<AnnotatedType>{throw std::runtime_error("wrong general common");};int without=0;distinct.wider_without_string_promotion=[&](const Expression&owner,const Expression::Children&values){++without;return base.wider_without_string_promotion(owner,values);};auto least_result=as<Least>(FunctionArgumentTypeCoercion(distinct).apply(least));check(without==1,"Least uses separate source wider-without-string-promotion role");rejects([&]{cspark::bind_native_least(connection,least_result);},"INTEGER");
    auto schema=d::LogicalType::STRUCT({{"x",d::LogicalType::INTEGER}});auto a=TypeAnnotations::struct_type(schema,{{"x",d::LogicalType::INTEGER,true,MetadataBuilder().put("m",int64_t(1)).build(),{}}});auto c=TypeAnnotations::struct_type(schema,{{"x",d::LogicalType::INTEGER,false,MetadataBuilder().put("m",int64_t(2)).build(),{}}});
    auto left=std::make_shared<AttributeReference>("a",schema,true,Metadata{},ExprId::new_expr_id(),std::vector<std::string>{},a);auto right=std::make_shared<AttributeReference>("b",schema,false,Metadata{},ExprId::new_expr_id(),std::vector<std::string>{},c);auto same_schema=std::make_shared<CreateArray>(Expression::Children{left,right});check(FunctionArgumentTypeCoercion().apply(same_schema)==same_schema,"sameType ignores nullability and metadata without consulting service");
    auto collation=std::make_shared<AttributeReference>("s",d::LogicalType::VARCHAR_COLLATION("nocase"));rejects([&]{FunctionArgumentTypeCoercion(base).apply(std::make_shared<Coalesce>(Expression::Children{collation,integer(1)}));},"collation requires qualified");
    E description;{d::DuckDB old(nullptr);d::Connection con(old);description=FunctionArgumentTypeCoercion(cspark::native_function_argument_type_coercion_bindings(con)).apply(array);}cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));check(same(compiler.evaluate_constant(description),oracle(connection,"SELECT [1,2::DOUBLE]")),"only native descriptors cross instance lifetime");
    Expression::Rule transform;{auto h=std::make_shared<FunctionArgumentTypeCoercion>(base);transform=FunctionArgumentConversion(h,true).transform();}check(transform(array).has_value(),"transform owns helper lifetime");
}
void array_concat_source_structure(){
    d::DuckDB db(nullptr);d::Connection connection(db);cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));auto base=cspark::native_function_argument_type_coercion_bindings(connection);
    // Alternate explicitly supplied native type capability qualifies only these
    // LIST fixtures; the default function-argument provider still rejects them.
    auto qualified=base;qualified.wider_common=[&](const Expression&owner,const Expression::Children&values)->std::optional<AnnotatedType>{if(!dynamic_cast<const Concat*>(&owner))return base.wider_common(owner,values);std::optional<AnnotatedType>result;connection.context->RunFunctionInTransaction([&]{auto type=values[0]->data_type();for(size_t i=1;i<values.size();++i)if(!d::LogicalType::TryGetMaxLogicalType(*connection.context,type,values[i]->data_type(),type))return;result.emplace(type);});return result;};
    for(auto kind:{NativeConcatKind::Operator,NativeConcatKind::Function}){
        auto null_list=lit(d::Value(d::LogicalType::LIST(d::LogicalType::INTEGER)));auto ints=lit(d::Value::LIST(d::LogicalType::INTEGER,{d::Value::INTEGER(1)}));auto doubles=lit(d::Value::LIST(d::LogicalType::DOUBLE,{d::Value::DOUBLE(2.5)}));
        auto bound=cspark::bind_native_concat(connection,{null_list,ints},kind);auto changed=as<Concat>(bound->with_new_children({null_list,doubles}));
        rejects([&]{FunctionArgumentTypeCoercion(base).apply(changed);},"operator context requires qualified");
        auto rewritten=as<Concat>(FunctionArgumentTypeCoercion(qualified).apply(changed));check(rewritten->function()==changed->function()&&rewritten->function()->kind()==kind&&!rewritten->binding_matches_input()&&!rewritten->resolved(),"source array Concat retains native kind but not a valid stale type proof");
        auto prepared=cspark::bind_native_concat(connection,rewritten->children(),rewritten->function()->kind());
        const auto sql=kind==NativeConcatKind::Operator?"SELECT NULL::INTEGER[] || [2.5::DOUBLE]":"SELECT concat(NULL::INTEGER[],[2.5::DOUBLE])";
        check(same(compiler.evaluate_constant(prepared),oracle(connection,sql)),"qualified source structure to explicit native rebind retains Operator/Function NULL semantics");
    }
    auto scalar=std::make_shared<Concat>(Expression::Children{integer(1),real(2)});check(FunctionArgumentTypeCoercion(base).apply(scalar)==scalar,"function argument helper does not treat scalar concat as array concat");
}
} // namespace
int main(){try{native_results_and_source_gates();map_independent_groups_and_failures();array_concat_source_structure();std::cout<<"Function argument type coercion contracts passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
