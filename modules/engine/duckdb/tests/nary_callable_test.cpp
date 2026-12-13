#include "gtest_runner.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/analysis/resolve_functions.hpp"
#include "lemo/catalyst/analysis/pull_out_nondeterministic.hpp"
#include "lemo/catalyst/analysis/function_resolution.hpp"
#include "lemo/catalyst/analysis/relation_resolution.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/catalog/session_catalog.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/analysis/unresolved_function.hpp"
#include <duckdb.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
using namespace lemo::catalyst;namespace d=duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using E=Expression::Ptr;using Fn=lemo::execution::PlanningBorrow<const NativeScalarFunction>;
void check(bool ok,const char *s){if(!ok)throw std::runtime_error(s);}
template<class F>void rejects(F f){try{f();}catch(const std::exception&){return;}throw std::runtime_error("expected rejection");}
E literal(int32_t i){return planning_node<Literal>(d::Value::INTEGER(i));}
lemo::execution::PlanningBorrow<const ApplyFunctionExpression> apply(d::Connection &c,const std::string &name,Expression::Children args){
    std::vector<AnnotatedType> types;for(const auto &arg:args)types.emplace_back(arg->data_type(),arg->type_annotations());
    return planning_node<ApplyFunctionExpression>(lemo::bind_native_scalar_function(c,"main",name,std::move(types)),std::move(args));
}
d::Value sql_value(d::Connection &c,const std::string &sql){auto result=c.Query(sql);check(!result->HasError(),"independent native SQL failed");auto chunk=result->Fetch();check(chunk&&chunk->size()==1,"independent native SQL cardinality");return chunk->GetValue(0,0);}
void arity_and_binding(){
    d::DuckDB database(nullptr);d::Connection connection(database);lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
    auto pi=apply(connection,"pi",{});check(pi->resolved()&&pi->input_types().empty()&&pi->foldable()&&compiler.evaluate_constant(pi)==sql_value(connection,"SELECT pi()"),"zero-argument native definition and result");
    auto greatest=apply(connection,"greatest",{literal(3),planning_node<Literal>(d::Value::DOUBLE(2.5)),literal(7)});
    check(greatest->resolved()&&greatest->data_type()==d::LogicalType::DOUBLE&&greatest->input_types().size()==3&&
        compiler.evaluate_constant(greatest)==sql_value(connection,"SELECT greatest(3,2.5::DOUBLE,7)"),"nary native implicit casts remain in restored native tree");
    check(dynamic_cast<const UserDefinedExpression*>(greatest.operator->())&&dynamic_cast<const ImplicitCastInputTypes*>(greatest.operator->())&&
        dynamic_cast<const UserDefinedExpression&>(*greatest).name()=="main.greatest","fixed-source metadata roles and bound name");
    auto power=apply(connection,"pow",{planning_node<Literal>(d::Value::DOUBLE(2)),planning_node<Literal>(d::Value::DOUBLE(3))});
    auto reversed=planning_cast<const ApplyFunctionExpression>(power->with_new_children({power->children()[1],power->children()[0]}));
    check(compiler.evaluate_constant(power).GetValue<double>()==8&&compiler.evaluate_constant(reversed).GetValue<double>()==9,"argument slot order is preserved");
    auto wrong=planning_cast<const ApplyFunctionExpression>(greatest->with_new_children({literal(1),literal(2),literal(3)}));
    check(!wrong->resolved(),"input type change requires an explicit rebind");
    auto missing=planning_node<ApplyFunctionExpression>(greatest->function(),Expression::Children{literal(1)});check(!missing->resolved(),"input arity change rejects");
    auto random=apply(connection,"random",{});check(!random->deterministic()&&!random->foldable(),"native volatile facts, not a Spark seeded-Rand claim");
    auto sort=planning_node<Sort>(SortOrder::Ordering{compiler.bind_order(planning_node<SortOrder>(random,SortDirection::ascending()))},true,planning_node<OneRowRelation>());
    check(bool(planning_cast<const Project>(planning_node<PullOutNondeterministic>()->apply(sort))),"real extraction recognizes Apply UserDefinedExpression role");
    auto cast=compiler.bind_cast(planning_node<Cast>(planning_node<Literal>(d::Value("bad")),d::LogicalType::INTEGER));
    auto fallible=apply(connection,"greatest",{cast,literal(1)});check(fallible->throwable(),"child errors retained in scalar metadata");rejects([&]{(void)compiler.evaluate_constant(fallible);});
    rejects([&]{(void)lemo::bind_native_scalar_function(connection,"main","__missing_nary",{AnnotatedType(d::LogicalType::INTEGER)});});
    auto list=d::LogicalType::LIST(d::LogicalType::INTEGER);auto annotations=TypeAnnotations::collection(list,false);
    rejects([&]{(void)lemo::bind_native_scalar_function(connection,"main","list_concat",{AnnotatedType(list,annotations),AnnotatedType(list)});});
    auto structure=d::LogicalType::STRUCT({{"a",d::LogicalType::INTEGER}});
    rejects([&]{(void)lemo::bind_native_scalar_function(connection,"main","struct_extract",{AnnotatedType(structure),AnnotatedType(d::LogicalType::VARCHAR)});});
}
void cross_instance_and_rows(){
    Fn definition;
    {d::DuckDB database(nullptr);d::Connection connection(database);definition=lemo::bind_native_scalar_function(connection,"main","greatest",{AnnotatedType(d::LogicalType::INTEGER),AnnotatedType(d::LogicalType::INTEGER)});}
    d::DuckDB database(nullptr);d::Connection connection(database);
    auto a=planning_node<AttributeReference>("a",d::LogicalType::INTEGER),b=planning_node<AttributeReference>("b",d::LogicalType::INTEGER);
    auto call=planning_node<ApplyFunctionExpression>(definition,Expression::Children{a,b});
    auto native=lemo::CatalystExpressionCompiler(connection,AttributeSeq({a,b})).compile(call);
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
    auto other=lemo::bind_native_scalar_function(connection,"main","greatest",{AnnotatedType(d::LogicalType::INTEGER),AnnotatedType(d::LogicalType::INTEGER)});
    check(!definition->equals(*other)&&call->clone()->fast_equals(*call),"independent definition identity and stable expression copy");
}
class Session final:public SessionCatalog {
    struct GCArgs { BaseGCArgs base; };
    friend struct lemo::catalyst::NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const FunctionRegistry> registry,
        PlanningBorrow<const FunctionRegistry> builtins) { return {prepare_base(access,registry,builtins)}; }
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)){}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string&)const override{}
    void set_current_database_with_name_check(const std::string&,const std::function<void(const std::string&)> &)const override{}
};
class Plugin final:public CatalogPlugin {
    struct GCArgs{};
    friend struct lemo::catalyst::NodeFactory<Plugin>;
    static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&)noexcept:CatalogPlugin(access){}
    void initialize(std::string,CaseInsensitiveStringMap)const override{}
    std::string name()const override{return "spark_catalog";}
};
void real_function_resolution(){
    d::DuckDB database(nullptr);
    auto lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    auto &connection=*lease.get();
    auto access=lemo::execution::CurrentAccess::get();
    auto registry=planning_node<SimpleFunctionRegistry>(),builtins=planning_node<SimpleFunctionRegistry>(),internal=planning_node<SimpleFunctionRegistry>();
    auto session=planning_node<Session>(registry,builtins);auto manager=planning_node<CatalogManager>(planning_node<Plugin>(),session);
    using Names=PlanningClosure<bool(const std::string&,const std::string&)>;
    auto names=Names::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,
        const std::string &a,const std::string &b)->bool{return a==b;});
    auto relations=planning_node<RelationResolution>(manager,names);
    auto functions=planning_node<FunctionResolution>(manager,relations,internal);
    using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
    using BuilderAction=PlanningClosure<E(const Expression::Children &)>;
    auto action=BuilderAction::make(access,Captures{qualify_native(lease)},
        [](PlanningOwnerAccess &,const Captures &captures,const Expression::Children &args)->E{
            return apply(*std::get<0>(captures).get().get(),"greatest",args);
        });
    auto builder=planning_node<FunctionRegistry::Builder>("NativeNaryBuilder",action);
    registry->register_function(FunctionIdentifier("native_greatest"),planning_node<ExpressionInfo>("NativeNaryBuilder","native_greatest"),builder);
    auto unresolved=planning_node<UnresolvedFunction>(std::vector<std::string>{"native_greatest"},Expression::Children{literal(2),literal(9)},false);
    auto plan=planning_node<Project>(Project::ProjectList{planning_node<Alias>(unresolved,"result")},planning_node<OneRowRelation>());
    auto result=planning_cast<const Project>(planning_node<ResolveFunctions>(functions)->apply(plan));
    auto expression=planning_cast<const Alias>(result->project_list()[0])->child();
    check(result->resolved()&&lemo::CatalystExpressionCompiler(connection,AttributeSeq({})).evaluate_constant(expression)==d::Value::INTEGER(9),"real function lookup/builder to complete native scalar expression");
}
}

TEST(CatalystNaryCallable, ArityAndBinding) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        arity_and_binding();
    });
    host.close();
}

TEST(CatalystNaryCallable, CrossInstanceAndRows) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        cross_instance_and_rows();
    });
    host.close();
}

TEST(CatalystNaryCallable, RealFunctionResolution) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        real_function_resolution();
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
