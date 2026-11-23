#include "cspark/native_planning/catalyst_type_coercion.hpp"
#include "cspark/native_planning/catalyst_callable.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/catalyst/analysis/datetime_operations.hpp"
#include "cspark/catalyst/analysis/resolve_functions.hpp"
#include "cspark/catalyst/analysis/function_resolution.hpp"
#include "cspark/catalyst/analysis/relation_resolution.hpp"
#include "cspark/catalyst/analysis/unresolved_function.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/catalog/session_catalog.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/expressions/apply_function_expression.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include "cspark/catalyst/expressions/datetime_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <duckdb.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using E = Expression::Ptr;
using P = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection");
}
E lit(d::Value v) { return std::make_shared<Literal>(std::move(v)); }
E number(int v) { return lit(d::Value::INTEGER(v)); }
P project(E e) { return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::move(e), "v")}, std::make_shared<OneRowRelation>()); }
E value(const P &p) { return std::dynamic_pointer_cast<const Alias>(std::dynamic_pointer_cast<const Project>(p)->project_list()[0])->child(); }
d::Value oracle(d::Connection &connection, const std::string &sql) {
    auto r = connection.Query(sql); check(!r->HasError(), "SQL oracle failed"); auto c = r->Fetch(); check(c && c->size() == 1, "oracle cardinality"); return c->GetValue(0, 0);
}
class Session final : public SessionCatalog {
public:
    using SessionCatalog::SessionCatalog;
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) override {}
    void set_current_database_with_name_check(const std::string &, const std::function<void(const std::string &)> &) override {}
};
class Plugin final : public CatalogPlugin {
public:
    void initialize(std::string, CaseInsensitiveStringMap) override {}
    std::string name() const override { return "spark_catalog"; }
};
void declared_function_and_real_lookup() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto helper = std::make_shared<ImplicitTypeCoercion>(cspark::native_implicit_type_coercion_bindings(connection));
    ImplicitTypeCasts rule(helper, true);
    auto function = cspark::bind_native_scalar_function(connection, "main", "pow", {AnnotatedType(d::LogicalType::DOUBLE), AnnotatedType(d::LogicalType::DOUBLE)});
    auto registry = std::make_shared<SimpleFunctionRegistry>();
    auto session = std::make_shared<Session>(registry, std::make_shared<SimpleFunctionRegistry>());
    auto manager = std::make_shared<CatalogManager>(std::make_shared<Plugin>(), session);
    auto relations = std::make_shared<RelationResolution>(manager, [](const auto &a, const auto &b) { return a == b; });
    auto functions = std::make_shared<FunctionResolution>(manager, relations, std::make_shared<SimpleFunctionRegistry>());
    auto builder = std::make_shared<FunctionRegistry::Builder>("DeclaredNativePow", [function](const Expression::Children &children) -> E {
        return std::make_shared<ApplyFunctionExpression>(function, children);
    });
    registry->register_function(FunctionIdentifier("declared_pow"), std::make_shared<ExpressionInfo>("DeclaredNativePow", "declared_pow"), builder);
    auto input = project(std::make_shared<UnresolvedFunction>(std::vector<std::string>{"declared_pow"}, Expression::Children{number(2), lit(d::Value::SMALLINT(3))}, false));
    auto found = ResolveFunctions(functions).apply(input);
    check(!value(found)->resolved(), "lookup returns declared function before argument coercion");
    auto result = rule.apply(found);
    auto apply = std::dynamic_pointer_cast<const ApplyFunctionExpression>(value(result));
    check(apply && apply->resolved() && apply->function() == function && result->output()[0]->expr_id() == std::dynamic_pointer_cast<const Alias>(std::dynamic_pointer_cast<const Project>(found)->project_list()[0])->expr_id(), "implicit cast retains declaration and output identity");
    check(dynamic_cast<const Cast *>(apply->children()[0].get()) && dynamic_cast<const Cast *>(apply->children()[1].get()), "formal native input types produce actual Cast nodes");
    check(compiler.evaluate_constant(apply) == oracle(connection, "SELECT pow(2::DOUBLE,3::DOUBLE)"), "function lookup to native cast to complete native expression");
    check(rule.apply(result)->fast_equals(*result), "coercion fixed point");
    auto null_call = std::make_shared<ApplyFunctionExpression>(function, Expression::Children{lit(d::Value(d::LogicalType::SQLNULL)), number(3)});
    auto null_result = value(rule.apply(project(null_call)));
    check(null_result->resolved() && dynamic_cast<const Cast *>(null_result->children()[0].get()) && compiler.evaluate_constant(null_result).IsNull(), "implicit NULL uses declared target Cast");
    auto bad = std::make_shared<ApplyFunctionExpression>(function, Expression::Children{lit(d::Value("bad")), number(3)});
    auto bad_result = value(rule.apply(project(bad)));
    check(!bad_result->resolved() && bad_result->children()[0] == bad->children()[0], "native unavailable implicit cast retains original input");
    rejects([&] { compiler.compile(bad_result); }, "resolved expression");
    auto malformed = std::make_shared<ApplyFunctionExpression>(function, Expression::Children{number(2)});
    rejects([&] { rule.apply(project(malformed)); }, "arity");
}
void binary_and_null_requirements() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto helper = std::make_shared<ImplicitTypeCoercion>(cspark::native_implicit_type_coercion_bindings(connection));
    ImplicitTypeCasts rule(helper, true);
    auto binary = std::make_shared<Add>(number(2), lit(d::Value::DOUBLE(0.5)), EvalMode::Ansi);
    auto converted = std::dynamic_pointer_cast<const BinaryArithmetic>(value(rule.apply(project(binary))));
    check(converted->left()->data_type() == d::LogicalType::DOUBLE && converted->right() == binary->right() && dynamic_cast<const Cast *>(converted->left().get()), "native common type casts only changed operand");
    check(!converted->resolved(), "casts do not manufacture a parent arithmetic binding");
    auto bound = cspark::bind_native_binary_arithmetic(connection, converted);
    check(bound->resolved() && compiler.evaluate_constant(bound) == oracle(connection, "SELECT 2 + 0.5::DOUBLE"), "existing native arithmetic binder consumes coerced operands");
    auto equal = std::make_shared<EqualTo>(number(2), lit(d::Value::DOUBLE(2)));
    auto comparison = std::dynamic_pointer_cast<const BinaryComparison>(value(rule.apply(project(equal))));
    check(compiler.evaluate_constant(compiler.bind_comparison(comparison)) == oracle(connection, "SELECT 2 = 2::DOUBLE"), "comparison consumes native common-type preparation");
    auto decimal = lit(d::Value::DECIMAL(123, 6, 2));
    auto deferred = std::make_shared<Add>(decimal, number(2), EvalMode::Ansi);
    check(helper->apply(deferred) == deferred, "source decimal precision responsibility is retained");
    auto decimal_null = std::make_shared<Add>(decimal, lit(d::Value(d::LogicalType::SQLNULL)), EvalMode::Ansi);
    auto prepared_null = helper->apply(decimal_null);
    check(prepared_null->children()[1]->data_type() == decimal->data_type() && dynamic_cast<const Cast *>(prepared_null->children()[1].get()), "source decimal plus untyped NULL exception");
    auto date_null = std::make_shared<DateAdd>(lit(d::Value(d::LogicalType::SQLNULL)), lit(d::Value(d::LogicalType::SQLNULL)));
    auto typed = value(rule.apply(project(date_null)));
    check(typed->resolved() && typed->children()[0]->data_type() == d::LogicalType::DATE && typed->children()[1]->data_type() == d::LogicalType::INTEGER && dynamic_cast<const Literal *>(typed->children()[1].get()), "ExpectsInputTypes creates typed native NULL literals using declared defaults");
    check(compiler.evaluate_constant(typed).IsNull(), "typed NULLs reach native date calculation");
    auto cast = [&compiler](E input, d::LogicalType target) { return compiler.bind_cast(std::make_shared<Cast>(std::move(input), std::move(target))); };
    CombinedTypeCoercionRule combined({std::make_shared<ImplicitTypeCasts>(helper), std::make_shared<DateTimeOperations>(cast)});
    auto start_string = std::make_shared<DateSub>(lit(d::Value("2021-01-01")), lit(d::Value(d::LogicalType::SQLNULL)));
    auto combined_result = value(combined.apply(project(start_string)));
    check(combined_result->resolved() && compiler.evaluate_constant(combined_result).IsNull(), "source ImplicitTypeCasts precedes DateTimeOperations in real Combined consumer");
    auto unresolved = project(std::make_shared<Add>(std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"a"}), number(2)));
    check(rule.apply(unresolved)->fast_equals(*unresolved), "unresolved inputs wait without a type read");
    auto analyzed = project(binary); analyzed->set_analyzed(); check(rule.apply(analyzed) == analyzed, "analyzed subtree skipped");
    rejects([&] { helper->apply(std::make_shared<UnaryPositive>(lit(d::Value(d::LogicalType::SQLNULL)))); }, "abstract family");
}
void service_errors() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto function = cspark::bind_native_scalar_function(connection, "main", "abs", {AnnotatedType(d::LogicalType::DOUBLE)});
    auto node = std::make_shared<ApplyFunctionExpression>(function, Expression::Children{number(2)});
    ImplicitTypeCoercion missing;
    rejects([&] { missing.apply(node); }, "implicit-cast service");
    rejects([&] { missing.apply(std::make_shared<Add>(number(1), lit(d::Value::DOUBLE(2)))); }, "common-type service");
    ImplicitTypeCoercion incomplete([](const AnnotatedType &, const AnnotatedType &) -> std::optional<AnnotatedType> { return AnnotatedType(d::LogicalType()); });
    rejects([&] { incomplete.apply(std::make_shared<Add>(number(1), lit(d::Value::DOUBLE(2)))); }, "incomplete");
    ImplicitTypeCoercion bad({}, [](const E &, const NativeInputType &) -> std::optional<E> { return lit(d::Value::DOUBLE(3)); });
    rejects([&] { bad.apply(node); }, "incompatible");
    ImplicitTypeCoercion broken({}, [](const E &, const NativeInputType &) -> std::optional<E> { throw std::runtime_error("native failure"); });
    rejects([&] { broken.apply(node); }, "native failure");
    auto unsupported = std::make_shared<DateAdd>(lit(d::Value(d::LogicalType::SQLNULL)), number(1));
    ImplicitTypeCoercion bad_default({}, {}, [](const NativeInputType &) { return AnnotatedType(d::LogicalType::VARCHAR); });
    rejects([&] { bad_default.apply(unsupported); }, "violates");
    auto native = std::make_shared<ImplicitTypeCoercion>(cspark::native_implicit_type_coercion_bindings(connection));
    auto transform = ImplicitTypeCasts(native).transform();
    check((*transform(node))->resolved(), "helper ownership outlives temporary rule");
    rejects([&] { (void)RuleIdCollection().get_rule_id(ImplicitTypeCasts(native).rule_name()); }, "not registered");
}
}
int main() {
    try { declared_function_and_real_lookup(); binary_and_null_requirements(); service_errors(); std::cout << "implicit coercion native contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
