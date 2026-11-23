#include "cspark/native_planning/catalyst_callable.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/catalyst/expressions/apply_function_expression.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/analysis/resolve_functions.hpp"
#include "cspark/catalyst/analysis/pull_out_nondeterministic.hpp"
#include "cspark/catalyst/analysis/function_resolution.hpp"
#include "cspark/catalyst/analysis/relation_resolution.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/catalog/session_catalog.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/analysis/unresolved_function.hpp"
#include <duckdb.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;namespace d=duckdb;
using E=Expression::Ptr;using Fn=std::shared_ptr<const NativeScalarFunction>;
void check(bool ok,const char *s){if(!ok)throw std::runtime_error(s);}
template<class F>void rejects(F f){try{f();}catch(const std::exception&){return;}throw std::runtime_error("expected rejection");}
E literal(int32_t i){return std::make_shared<Literal>(d::Value::INTEGER(i));}
std::shared_ptr<const ApplyFunctionExpression> apply(d::Connection &c,const std::string &name,Expression::Children args){
    std::vector<AnnotatedType> types;for(const auto &arg:args)types.emplace_back(arg->data_type(),arg->type_annotations());
    return std::make_shared<ApplyFunctionExpression>(cspark::bind_native_scalar_function(c,"main",name,std::move(types)),std::move(args));
}
d::Value sql_value(d::Connection &c,const std::string &sql){auto result=c.Query(sql);check(!result->HasError(),"independent native SQL failed");auto chunk=result->Fetch();check(chunk&&chunk->size()==1,"independent native SQL cardinality");return chunk->GetValue(0,0);}
void arity_and_binding(){
    d::DuckDB database(nullptr);d::Connection connection(database);cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
    auto pi=apply(connection,"pi",{});check(pi->resolved()&&pi->input_types().empty()&&pi->foldable()&&compiler.evaluate_constant(pi)==sql_value(connection,"SELECT pi()"),"zero-argument native definition and result");
    auto greatest=apply(connection,"greatest",{literal(3),std::make_shared<Literal>(d::Value::DOUBLE(2.5)),literal(7)});
    check(greatest->resolved()&&greatest->data_type()==d::LogicalType::DOUBLE&&greatest->input_types().size()==3&&
        compiler.evaluate_constant(greatest)==sql_value(connection,"SELECT greatest(3,2.5::DOUBLE,7)"),"nary native implicit casts remain in restored native tree");
    check(dynamic_cast<const UserDefinedExpression*>(greatest.get())&&dynamic_cast<const ImplicitCastInputTypes*>(greatest.get())&&
        dynamic_cast<const UserDefinedExpression&>(*greatest).name()=="main.greatest","fixed-source metadata roles and bound name");
    auto power=apply(connection,"pow",{std::make_shared<Literal>(d::Value::DOUBLE(2)),std::make_shared<Literal>(d::Value::DOUBLE(3))});
    auto reversed=std::dynamic_pointer_cast<const ApplyFunctionExpression>(power->with_new_children({power->children()[1],power->children()[0]}));
    check(compiler.evaluate_constant(power).GetValue<double>()==8&&compiler.evaluate_constant(reversed).GetValue<double>()==9,"argument slot order is preserved");
    auto wrong=std::dynamic_pointer_cast<const ApplyFunctionExpression>(greatest->with_new_children({literal(1),literal(2),literal(3)}));
    check(!wrong->resolved(),"input type change requires an explicit rebind");
    auto missing=std::make_shared<ApplyFunctionExpression>(greatest->function(),Expression::Children{literal(1)});check(!missing->resolved(),"input arity change rejects");
    auto random=apply(connection,"random",{});check(!random->deterministic()&&!random->foldable(),"native volatile facts, not a Spark seeded-Rand claim");
    auto sort=std::make_shared<Sort>(SortOrder::Ordering{compiler.bind_order(std::make_shared<SortOrder>(random,SortDirection::ascending()))},true,std::make_shared<OneRowRelation>());
    check(std::dynamic_pointer_cast<const Project>(PullOutNondeterministic().apply(sort))!=nullptr,"real extraction recognizes Apply UserDefinedExpression role");
    auto cast=compiler.bind_cast(std::make_shared<Cast>(std::make_shared<Literal>(d::Value("bad")),d::LogicalType::INTEGER));
    auto fallible=apply(connection,"greatest",{cast,literal(1)});check(fallible->throwable(),"child errors retained in scalar metadata");rejects([&]{(void)compiler.evaluate_constant(fallible);});
    rejects([&]{(void)cspark::bind_native_scalar_function(connection,"main","__missing_nary",{AnnotatedType(d::LogicalType::INTEGER)});});
    auto list=d::LogicalType::LIST(d::LogicalType::INTEGER);auto annotations=TypeAnnotations::collection(list,false);
    rejects([&]{(void)cspark::bind_native_scalar_function(connection,"main","list_concat",{AnnotatedType(list,annotations),AnnotatedType(list)});});
    auto structure=d::LogicalType::STRUCT({{"a",d::LogicalType::INTEGER}});
    rejects([&]{(void)cspark::bind_native_scalar_function(connection,"main","struct_extract",{AnnotatedType(structure),AnnotatedType(d::LogicalType::VARCHAR)});});
}
void cross_instance_and_rows(){
    Fn definition;
    {d::DuckDB database(nullptr);d::Connection connection(database);definition=cspark::bind_native_scalar_function(connection,"main","greatest",{AnnotatedType(d::LogicalType::INTEGER),AnnotatedType(d::LogicalType::INTEGER)});}
    d::DuckDB database(nullptr);d::Connection connection(database);
    auto a=std::make_shared<AttributeReference>("a",d::LogicalType::INTEGER),b=std::make_shared<AttributeReference>("b",d::LogicalType::INTEGER);
    auto call=std::make_shared<ApplyFunctionExpression>(definition,Expression::Children{a,b});
    auto native=cspark::CatalystExpressionCompiler(connection,AttributeSeq({a,b})).compile(call);
    d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::INTEGER,d::LogicalType::INTEGER});input.SetChildCardinality(5);
    const std::vector<std::vector<d::Value>> rows{{d::Value(-2),d::Value(5)},{d::Value(d::LogicalType::INTEGER),d::Value(3)},{d::Value(4),d::Value(d::LogicalType::INTEGER)},{d::Value(d::LogicalType::INTEGER),d::Value(d::LogicalType::INTEGER)},{d::Value(4),d::Value(d::LogicalType::INTEGER)}};
    for(size_t i=0;i<rows.size();++i)for(size_t j=0;j<2;++j)input.data[j].SetValue(i,rows[i][j]);
    d::Vector output(d::LogicalType::INTEGER);
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*native);executor.ExecuteExpression(input,output);});
    std::vector<d::Value> expected{d::Value(5),d::Value(3),d::Value(4),d::Value(d::LogicalType::INTEGER),d::Value(4)};
    for(size_t i=0;i<expected.size();++i){
        const auto actual=output.GetValue(i);
        check(actual.IsNull()==expected[i].IsNull() && (actual.IsNull() || actual==expected[i]),"new engine restores all argument slots, NULLs and duplicates");
    }
    auto other=cspark::bind_native_scalar_function(connection,"main","greatest",{AnnotatedType(d::LogicalType::INTEGER),AnnotatedType(d::LogicalType::INTEGER)});
    check(!definition->equals(*other)&&call->clone()->fast_equals(*call),"independent definition identity and stable expression copy");
}
class Session final:public SessionCatalog{public:using SessionCatalog::SessionCatalog;std::string get_current_database()const override{return "default";}void set_current_database(const std::string&)override{}void set_current_database_with_name_check(const std::string&,const std::function<void(const std::string&)> &)override{}};
class Plugin final:public CatalogPlugin{public:void initialize(std::string,CaseInsensitiveStringMap)override{}std::string name()const override{return "spark_catalog";}};
void real_function_resolution(){
    d::DuckDB database(nullptr);d::Connection connection(database);
    auto registry=std::make_shared<SimpleFunctionRegistry>(),builtins=std::make_shared<SimpleFunctionRegistry>(),internal=std::make_shared<SimpleFunctionRegistry>();
    auto session=std::make_shared<Session>(registry,builtins);auto manager=std::make_shared<CatalogManager>(std::make_shared<Plugin>(),session);
    auto relations=std::make_shared<RelationResolution>(manager,[](const std::string&a,const std::string&b){return a==b;});
    auto functions=std::make_shared<FunctionResolution>(manager,relations,internal);
    auto builder=std::make_shared<FunctionRegistry::Builder>("NativeNaryBuilder",[&](const Expression::Children &args)->E{return apply(connection,"greatest",args);});
    registry->register_function(FunctionIdentifier("native_greatest"),std::make_shared<ExpressionInfo>("NativeNaryBuilder","native_greatest"),builder);
    auto unresolved=std::make_shared<UnresolvedFunction>(std::vector<std::string>{"native_greatest"},Expression::Children{literal(2),literal(9)},false);
    auto plan=std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(unresolved,"result")},std::make_shared<OneRowRelation>());
    auto result=std::dynamic_pointer_cast<const Project>(ResolveFunctions(functions).apply(plan));
    auto expression=std::dynamic_pointer_cast<const Alias>(result->project_list()[0])->child();
    check(result->resolved()&&cspark::CatalystExpressionCompiler(connection,AttributeSeq({})).evaluate_constant(expression)==d::Value::INTEGER(9),"real function lookup/builder to complete native scalar expression");
}
}
int main(){try{arity_and_binding();cross_instance_and_rows();real_function_resolution();std::cout<<"nary native scalar contracts passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
