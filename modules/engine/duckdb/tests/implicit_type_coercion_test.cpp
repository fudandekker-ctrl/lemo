#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/native_planning/catalyst_type_coercion.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/analysis/datetime_operations.hpp"
#include "lemo/catalyst/analysis/resolve_functions.hpp"
#include "lemo/catalyst/analysis/function_resolution.hpp"
#include "lemo/catalyst/analysis/relation_resolution.hpp"
#include "lemo/catalyst/analysis/unresolved_function.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/catalog/session_catalog.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <duckdb.hpp>
#include <iostream>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
using E = Expression::Ptr;
using P = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection");
}
E lit(d::Value v) { return planning_node<Literal>(std::move(v)); }
E number(int v) { return lit(d::Value::INTEGER(v)); }
P project(E e) { return planning_node<Project>(Project::ProjectList{planning_node<Alias>(std::move(e), "v")}, planning_node<OneRowRelation>()); }
E value(const P &p) { return planning_cast<const Alias>(planning_cast<const Project>(p)->project_list()[0])->child(); }
d::Value oracle(d::Connection &connection, const std::string &sql) {
    auto r = connection.Query(sql); check(!r->HasError(), "SQL oracle failed"); auto c = r->Fetch(); check(c && c->size() == 1, "oracle cardinality"); return c->GetValue(0, 0);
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
void declared_function_and_real_lookup() {
    d::DuckDB database(nullptr); auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*owner.get();auto access=CurrentAccess::get();
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto helper = planning_node<ImplicitTypeCoercion>(lemo::native_implicit_type_coercion_bindings(access,owner));
    auto rule=planning_node<ImplicitTypeCasts>(helper,true);
    auto function = lemo::bind_native_scalar_function(connection, "main", "pow", {AnnotatedType(d::LogicalType::DOUBLE), AnnotatedType(d::LogicalType::DOUBLE)});
    auto registry = planning_node<SimpleFunctionRegistry>();
    auto session = planning_node<Session>(registry, planning_node<SimpleFunctionRegistry>());
    auto manager = planning_node<CatalogManager>(planning_node<Plugin>(), session);
    auto relations = planning_node<RelationResolution>(manager, PlanningClosure<bool(const std::string &,const std::string &)>::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return a==b;}));
    auto functions = planning_node<FunctionResolution>(manager, relations, planning_node<SimpleFunctionRegistry>());
    auto builder = planning_node<FunctionRegistry::Builder>("DeclaredNativePow", PlanningClosure<E(const Expression::Children &)>::make(access,function,[](PlanningOwnerAccess &,const PlanningBorrow<const NativeScalarFunction> &capture,const Expression::Children &children)->E{return planning_node<ApplyFunctionExpression>(capture,children);}));
    registry->register_function(FunctionIdentifier("declared_pow"), planning_node<ExpressionInfo>("DeclaredNativePow", "declared_pow"), builder);
    auto input = project(planning_node<UnresolvedFunction>(std::vector<std::string>{"declared_pow"}, Expression::Children{number(2), lit(d::Value::SMALLINT(3))}, false));
    auto found = planning_node<ResolveFunctions>(functions)->apply(input);
    check(!value(found)->resolved(), "lookup returns declared function before argument coercion");
    auto result = rule->apply(found);
    auto apply = planning_cast<const ApplyFunctionExpression>(value(result));
    check(apply && apply->resolved() && apply->function() == function && result->output()[0]->expr_id() == planning_cast<const Alias>(planning_cast<const Project>(found)->project_list()[0])->expr_id(), "implicit cast retains declaration and output identity");
    check(dynamic_cast<const Cast *>((&*apply->children()[0])) && dynamic_cast<const Cast *>((&*apply->children()[1])), "formal native input types produce actual Cast nodes");
    check(compiler.evaluate_constant(apply) == oracle(connection, "SELECT pow(2::DOUBLE,3::DOUBLE)"), "function lookup to native cast to complete native expression");
    check(rule->apply(result)->fast_equals(*result), "coercion fixed point");
    auto null_call = planning_node<ApplyFunctionExpression>(function, Expression::Children{lit(d::Value(d::LogicalType::SQLNULL)), number(3)});
    auto null_result = value(rule->apply(project(null_call)));
    check(null_result->resolved() && dynamic_cast<const Cast *>((&*null_result->children()[0])) && compiler.evaluate_constant(null_result).IsNull(), "implicit NULL uses declared target Cast");
    auto bad = planning_node<ApplyFunctionExpression>(function, Expression::Children{lit(d::Value("bad")), number(3)});
    auto bad_result = value(rule->apply(project(bad)));
    check(!bad_result->resolved() && bad_result->children()[0] == bad->children()[0], "native unavailable implicit cast retains original input");
    rejects([&] { compiler.compile(bad_result); }, "resolved expression");
    auto malformed = planning_node<ApplyFunctionExpression>(function, Expression::Children{number(2)});
    rejects([&] { rule->apply(project(malformed)); }, "arity");
}
void binary_and_null_requirements() {
    d::DuckDB database(nullptr); auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*owner.get();auto access=CurrentAccess::get();
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto helper = planning_node<ImplicitTypeCoercion>(lemo::native_implicit_type_coercion_bindings(access,owner));
    auto rule=planning_node<ImplicitTypeCasts>(helper,true);
    auto binary = planning_node<Add>(number(2), lit(d::Value::DOUBLE(0.5)), EvalMode::Ansi);
    auto converted = planning_cast<const BinaryArithmetic>(value(rule->apply(project(binary))));
    check(converted->left()->data_type() == d::LogicalType::DOUBLE && converted->right() == binary->right() && dynamic_cast<const Cast *>((&*converted->left())), "native common type casts only changed operand");
    check(!converted->resolved(), "casts do not manufacture a parent arithmetic binding");
    auto bound = lemo::bind_native_binary_arithmetic(connection, converted);
    check(bound->resolved() && compiler.evaluate_constant(bound) == oracle(connection, "SELECT 2 + 0.5::DOUBLE"), "existing native arithmetic binder consumes coerced operands");
    auto equal = planning_node<EqualTo>(number(2), lit(d::Value::DOUBLE(2)));
    auto comparison = planning_cast<const BinaryComparison>(value(rule->apply(project(equal))));
    check(compiler.evaluate_constant(compiler.bind_comparison(comparison)) == oracle(connection, "SELECT 2 = 2::DOUBLE"), "comparison consumes native common-type preparation");
    auto decimal = lit(d::Value::DECIMAL(123, 6, 2));
    auto deferred = planning_node<Add>(decimal, number(2), EvalMode::Ansi);
    check(helper->apply(deferred) == deferred, "source decimal precision responsibility is retained");
    auto decimal_null = planning_node<Add>(decimal, lit(d::Value(d::LogicalType::SQLNULL)), EvalMode::Ansi);
    auto prepared_null = helper->apply(decimal_null);
    check(prepared_null->children()[1]->data_type() == decimal->data_type() && dynamic_cast<const Cast *>((&*prepared_null->children()[1])), "source decimal plus untyped NULL exception");
    auto date_null = planning_node<DateAdd>(lit(d::Value(d::LogicalType::SQLNULL)), lit(d::Value(d::LogicalType::SQLNULL)));
    auto typed = value(rule->apply(project(date_null)));
    check(typed->resolved() && typed->children()[0]->data_type() == d::LogicalType::DATE && typed->children()[1]->data_type() == d::LogicalType::INTEGER && dynamic_cast<const Literal *>((&*typed->children()[1])), "ExpectsInputTypes creates typed native NULL literals using declared defaults");
    check(compiler.evaluate_constant(typed).IsNull(), "typed NULLs reach native date calculation");
    auto cast=CastSupport::CastFactory::make(access,qualify_native(owner),[](PlanningOwnerAccess &,const QualifiedNative<lemo::NativePlanningConnection> &capture,E input,d::LogicalType target)->PlanningBorrow<const Cast>{lemo::CatalystExpressionCompiler compiler(*capture.get().get(),AttributeSeq({}));return compiler.bind_cast(planning_node<Cast>(std::move(input),std::move(target)));});
    auto combined=planning_node<CombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{planning_node<ImplicitTypeCasts>(helper),planning_node<DateTimeOperations>(cast)});
    auto start_string = planning_node<DateSub>(lit(d::Value("2021-01-01")), lit(d::Value(d::LogicalType::SQLNULL)));
    auto combined_result = value(combined->apply(project(start_string)));
    check(combined_result->resolved() && compiler.evaluate_constant(combined_result).IsNull(), "source ImplicitTypeCasts precedes DateTimeOperations in real Combined consumer");
    auto unresolved = project(planning_node<Add>(planning_node<UnresolvedAttribute>(std::vector<std::string>{"a"}), number(2)));
    check(rule->apply(unresolved)->fast_equals(*unresolved), "unresolved inputs wait without a type read");
    auto analyzed = project(binary); analyzed->set_analyzed(); check(rule->apply(analyzed) == analyzed, "analyzed subtree skipped");
    rejects([&] { helper->apply(planning_node<UnaryPositive>(lit(d::Value(d::LogicalType::SQLNULL)))); }, "abstract family");
}
void service_errors() {
    d::DuckDB database(nullptr); auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*owner.get();auto access=CurrentAccess::get();
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto function = lemo::bind_native_scalar_function(connection, "main", "abs", {AnnotatedType(d::LogicalType::DOUBLE)});
    auto node = planning_node<ApplyFunctionExpression>(function, Expression::Children{number(2)});
    auto missing=planning_node<ImplicitTypeCoercion>();
    rejects([&] { missing->apply(node); }, "implicit-cast service");
    rejects([&] { missing->apply(planning_node<Add>(number(1), lit(d::Value::DOUBLE(2)))); }, "common-type service");
    auto incomplete=planning_node<ImplicitTypeCoercion>(ImplicitTypeCoercion::FindTightestCommonType::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const AnnotatedType &,const AnnotatedType &)->std::optional<AnnotatedType>{return AnnotatedType(d::LogicalType());}));
    rejects([&] { incomplete->apply(planning_node<Add>(number(1), lit(d::Value::DOUBLE(2)))); }, "incomplete");
    auto bad=planning_node<ImplicitTypeCoercion>(ImplicitTypeCoercion::FindTightestCommonType{},ImplicitTypeCoercion::ImplicitCast::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const E &,const NativeInputType &)->std::optional<E>{return lit(d::Value::DOUBLE(3));}));
    rejects([&] { bad->apply(node); }, "incompatible");
    auto broken=planning_node<ImplicitTypeCoercion>(ImplicitTypeCoercion::FindTightestCommonType{},ImplicitTypeCoercion::ImplicitCast::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const E &,const NativeInputType &)->std::optional<E>{throw std::runtime_error("native failure");}));
    rejects([&] { broken->apply(node); }, "native failure");
    auto unsupported = planning_node<DateAdd>(lit(d::Value(d::LogicalType::SQLNULL)), number(1));
    auto bad_default=planning_node<ImplicitTypeCoercion>(ImplicitTypeCoercion::FindTightestCommonType{},ImplicitTypeCoercion::ImplicitCast{},ImplicitTypeCoercion::DefaultConcreteType::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const NativeInputType &)->AnnotatedType{return AnnotatedType(d::LogicalType::VARCHAR);}));
    rejects([&] { bad_default->apply(unsupported); }, "violates");
    auto native = planning_node<ImplicitTypeCoercion>(lemo::native_implicit_type_coercion_bindings(access,owner));
    auto transform = planning_node<ImplicitTypeCasts>(native)->transform();
    check((*transform(node))->resolved(), "helper ownership outlives temporary rule");
    rejects([&] { (void)RuleIdCollection().get_rule_id(planning_node<ImplicitTypeCasts>(native)->rule_name()); }, "not registered");
}
}

TEST(CatalystImplicitTypeCoercion, DeclaredFunctionAndRealLookup) {
    lemo::test::physical::owner_run([] {
        declared_function_and_real_lookup();
    });
}

TEST(CatalystImplicitTypeCoercion, BinaryAndNullRequirements) {
    lemo::test::physical::owner_run([] {
        binary_and_null_requirements();
    });
}

TEST(CatalystImplicitTypeCoercion, ServiceErrors) {
    lemo::test::physical::owner_run([] {
        service_errors();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
