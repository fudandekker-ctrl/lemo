#include "../planning_fixture.hpp"
#include "../execution/managed_physical_fixture.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include "cspark/catalyst/analysis/conditional_type_coercion.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/native_planning/catalyst_type_coercion.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_callable.hpp"
#include "cspark/catalyst/expressions/apply_function_expression.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using cspark::test::planning_node;using cspark::test::planning_cast;
using E = Expression::Ptr;
using P = LogicalPlan::Ptr;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection");
}
E lit(d::Value v) { return planning_node<Literal>(std::move(v)); }
E integer(int value) { return lit(d::Value::INTEGER(value)); }
E boolean(bool value) { return lit(d::Value::BOOLEAN(value)); }
E real(double value) { return lit(d::Value::DOUBLE(value)); }
E null() { return lit(d::Value(d::LogicalType::SQLNULL)); }
P project(E e) { return planning_node<Project>(Project::ProjectList{planning_node<Alias>(std::move(e), "v")}, planning_node<OneRowRelation>()); }
E value(const P &p) { return planning_cast<const Alias>(planning_cast<const Project>(p)->project_list()[0])->child(); }
d::Value oracle(d::Connection &c, const std::string &sql) {
    auto r = c.Query(sql); check(!r->HasError(), "independent SQL oracle failed"); auto chunk = r->Fetch(); check(chunk && chunk->size() == 1, "oracle cardinality"); return chunk->GetValue(0, 0);
}
bool same(const d::Value &a, const d::Value &b) { return a.type() == b.type() && a.IsNull() == b.IsNull() && (a.IsNull() || a == b); }
class Batch final : public RuleExecutor<LogicalPlan> {
    using Rules=std::vector<RuleExecutor<LogicalPlan>::Batch::RulePtr>;
    using Stored=FieldCodec<Rules>::Stored;
    struct GCArgs{std::tuple<Stored> fields;};friend struct cspark::catalyst::NodeFactory<Batch>;
    static GCArgs prepare(PlanningOwnerAccess &access,CombinedTypeCoercionRule::Rules rules){return {{FieldCodec<Rules>::store(access,Rules(rules.begin(),rules.end()))}};}
public:
    Batch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name() const override { return "ConditionalCoercionSourceBatch"; }
    std::vector<RuleExecutor<LogicalPlan>::Batch> batches() const override {auto access=CurrentAccess::get();return {{"Resolution",fixed_point(10,true,"conditionalCoercionTestMaxIterations"),FieldRead<Stored>::read(access,fields_.get<0>())}};}
private:PlanningFields<Stored> fields_;
};
void source_sequence_and_native_results() {
    d::DuckDB database(nullptr);auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*owner.get();auto access=CurrentAccess::get();
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bindings = cspark::native_conditional_type_coercion_bindings(access,owner);
    auto if_helper = planning_node<IfTypeCoercion>(bindings);
    auto case_helper = planning_node<CaseWhenTypeCoercion>(bindings);
    auto if_rule = planning_node<IfCoercion>(if_helper, true);
    auto case_rule = planning_node<CaseWhenCoercion>(case_helper, true);
    auto batch=planning_node<Batch>(CombinedTypeCoercionRule::Rules{case_rule,if_rule});
    auto original = planning_node<If>(null(), integer(1), real(2.5));
    auto first = planning_cast<const If>(if_helper->apply(original));
    check(first->predicate() == original->predicate() && first->true_value()->data_type() == d::LogicalType::DOUBLE && !first->resolved(), "source first matching case only converts values");
    auto second = planning_cast<const If>(if_helper->apply(first));
    check(second->resolved() && second->predicate()->data_type() == d::LogicalType::BOOLEAN && dynamic_cast<const Literal *>((&*second->predicate())), "subsequent source match types literal NULL predicate");
    auto original_plan = project(original);
    auto alias = planning_cast<const Alias>(planning_cast<const Project>(original_plan)->project_list()[0]);
    const TreeNodeTag<int> tag{"conditional_coercion"}; original_plan->set_tag_value(tag, 9);
    auto result = batch->execute(original_plan);
    check(result->output()[0]->expr_id() == alias->expr_id() && result->get_tag_value(tag) == 9 && value(original_plan) == original, "fresh tree, stable output identity and tags");
    check(same(compiler.evaluate_constant(value(result)), oracle(connection, "SELECT CASE WHEN NULL THEN 1 ELSE 2.5::DOUBLE END")), "multiple source passes reach native CASE");
    check(batch->execute(result)->fast_equals(*result), "conditional coercion fixed point");
    auto predicate = planning_node<AttributeReference>("p", d::LogicalType::SQLNULL);
    auto nonliteral = planning_cast<const If>(if_helper->apply(planning_node<If>(predicate, integer(1), integer(2))));
    auto cast = planning_cast<const Cast>(nonliteral->predicate());
    check(cast && cast->child() == predicate && cast->resolved() && cast->data_type() == d::LogicalType::BOOLEAN, "nonliteral NULL predicate keeps its child under native Cast");
    auto numeric_predicate = planning_node<If>(integer(1), integer(2), integer(3));
    check(if_helper->apply(numeric_predicate) == numeric_predicate && !numeric_predicate->resolved(), "helper does not invent boolean conversion for nonNULL predicate");
    auto when = planning_node<CaseWhen>(CaseWhen::Branches{{boolean(false), integer(1)}, {boolean(true), real(2.5)}});
    auto converted = planning_cast<const CaseWhen>(value(case_rule->apply(project(when))));
    check(converted->resolved() && !converted->else_value() && converted->branches()[0].first == when->branches()[0].first && converted->branches()[1].first == when->branches()[1].first, "CASE preserves conditions, order and absent ELSE");
    check(same(compiler.evaluate_constant(converted), oracle(connection, "SELECT CASE WHEN FALSE THEN 1 WHEN TRUE THEN 2.5::DOUBLE END")), "native CASE without ELSE");
    auto no_match = planning_node<CaseWhen>(CaseWhen::Branches{{boolean(false), integer(1)}, {boolean(false), real(2.5)}});
    check(compiler.evaluate_constant(value(case_rule->apply(project(no_match)))).IsNull(), "absent ELSE returns typed NULL only at execution");
    auto small = planning_node<AttributeReference>("small", d::LogicalType::SMALLINT);
    cspark::CatalystExpressionCompiler column_compiler(connection, AttributeSeq({small}));
    for (int n : {1, 100000}) {
        auto inferred = if_helper->apply(planning_node<If>(boolean(true), integer(n), small));
        auto expected = oracle(connection, "SELECT CASE WHEN TRUE THEN " + std::to_string(n) + " ELSE s END FROM (VALUES (2::SMALLINT)) t(s)");
        check(inferred->data_type() == expected.type(), "native integer literal binding determines width");
        auto native = column_compiler.compile(inferred);
        d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::SMALLINT}); input.SetChildCardinality(1); input.data[0].SetValue(0, d::Value::SMALLINT(2));
        d::Vector output(inferred->data_type());
        connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output); });
        check(same(output.GetValue(0), expected), "literal-aware width cast executes inside native CASE");
    }
    auto decimal = lit(d::Value::DECIMAL(123, 7, 2));
    auto decimal_case = planning_node<CaseWhen>(CaseWhen::Branches{{boolean(false), integer(100)}}, decimal);
    auto decimal_result = value(case_rule->apply(project(decimal_case)));
    check(same(compiler.evaluate_constant(decimal_result), oracle(connection, "SELECT CASE WHEN FALSE THEN 100 ELSE 1.23::DECIMAL(7,2) END")), "native decimal CASE type and value, no Spark precision formula");
    auto combination = planning_node<If>(boolean(true), boolean(true), integer(3));
    check(same(compiler.evaluate_constant(value(if_rule->apply(project(combination)))), oracle(connection, "SELECT CASE WHEN TRUE THEN TRUE ELSE 3 END")), "DuckDB combination cast differs from function implicit-cast costs");
    auto nested = planning_node<If>(boolean(true), when, lit(d::Value::BIGINT(8)));
    auto combined=planning_node<CombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{planning_node<CaseWhenCoercion>(case_helper),planning_node<IfCoercion>(if_helper)});
    check(same(compiler.evaluate_constant(value(combined->apply(project(nested)))), oracle(connection, "SELECT CASE WHEN TRUE THEN CASE WHEN FALSE THEN 1 WHEN TRUE THEN 2.5::DOUBLE END ELSE 8::BIGINT END")), "real Combined consumes child CASE before outer If");
    auto unresolved = project(planning_node<If>(boolean(true), planning_node<UnresolvedAttribute>(std::vector<std::string>{"x"}), real(2)));
    check(if_rule->apply(unresolved)->fast_equals(*unresolved), "If children wait before type reads");
    auto pending_case = project(planning_node<CaseWhen>(CaseWhen::Branches{{boolean(true), planning_node<UnresolvedAttribute>(std::vector<std::string>{"x"})}}, real(2)));
    check(case_rule->apply(pending_case)->fast_equals(*pending_case), "CaseWhen children wait");
    auto analyzed = project(original); analyzed->set_analyzed(); check(if_rule->apply(analyzed) == analyzed, "analyzed subtree skipped");
}
void branch_errors_and_batches() {
    d::DuckDB database(nullptr);auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*owner.get();auto access=CurrentAccess::get();
    auto p = planning_node<AttributeReference>("p", d::LogicalType::BOOLEAN);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({p}));
    auto bindings = cspark::native_conditional_type_coercion_bindings(access,owner);
    auto if_helper = planning_node<IfTypeCoercion>(bindings);
    auto case_helper = planning_node<CaseWhenTypeCoercion>(bindings);
    auto bad = compiler.bind_cast(planning_node<Cast>(lit(d::Value("bad")), d::LogicalType::INTEGER));
    auto unused = value(planning_node<IfCoercion>(if_helper, true)->apply(project(planning_node<If>(boolean(false), bad, real(2.5)))));
    check(same(compiler.evaluate_constant(unused), oracle(connection, "SELECT CASE WHEN FALSE THEN CAST('bad' AS INTEGER) ELSE 2.5::DOUBLE END")), "unused fallible branch stays lazy");
    auto selected = value(planning_node<IfCoercion>(if_helper, true)->apply(project(planning_node<If>(boolean(true), bad, real(2.5)))));
    rejects([&] { compiler.evaluate_constant(selected); }, "bad");
    auto branches = planning_node<CaseWhen>(CaseWhen::Branches{{p, integer(1)}, {boolean(true), real(2.5)}}, real(8.5));
    auto expression = value(planning_node<CaseWhenCoercion>(case_helper, true)->apply(project(branches)));
    auto native = compiler.compile(expression);
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BOOLEAN}); input.SetChildCardinality(4);
    input.data[0].SetValue(0, d::Value::BOOLEAN(true)); input.data[0].SetValue(1, d::Value::BOOLEAN(false)); input.data[0].SetValue(2, d::Value(d::LogicalType::BOOLEAN)); input.data[0].SetValue(3, d::Value::BOOLEAN(true));
    d::Vector output(d::LogicalType::DOUBLE);
    connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output); });
    check(output.GetValue(0) == d::Value::DOUBLE(1) && output.GetValue(1) == d::Value::DOUBLE(2.5) && output.GetValue(2) == d::Value::DOUBLE(2.5) && output.GetValue(3) == d::Value::DOUBLE(1), "native selection, overlapping conditions, NULL predicate and duplicates");

}
// Metadata only: no C++ evaluator. This node has no qualified native probe.
class UnknownIntegralBinding final : public LeafExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct cspark::catalyst::NodeFactory<UnknownIntegralBinding>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {capture_origin(),prepare_children(access,{})};}
public:
    UnknownIntegralBinding(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExpression(access,std::move(args.origin),std::move(args.children)){}
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    std::string node_name() const override { return "UnknownIntegralBindingFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return planning_node<UnknownIntegralBinding>(); }
};
void literal_probe_boundaries() {
    d::DuckDB database(nullptr);auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*owner.get();auto access=CurrentAccess::get();
    auto small = planning_node<AttributeReference>("s", d::LogicalType::SMALLINT);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({small}));
    auto bindings = cspark::native_conditional_type_coercion_bindings(access,owner);
    auto helper=planning_node<IfTypeCoercion>(bindings);
    auto identity_cast = compiler.bind_cast(planning_node<Cast>(integer(1), d::LogicalType::INTEGER));
    check(identity_cast->native_binding()->identity, "fixture has type-only cast identity");
    auto cast_result = helper->apply(planning_node<If>(boolean(true), identity_cast, small));
    check(cast_result->data_type() == oracle(connection, "SELECT CASE WHEN TRUE THEN CAST(1 AS INTEGER) ELSE s END FROM (VALUES (2::SMALLINT)) t(s)").type(), "identity Cast keeps its native nonliteral binding class");
    auto positive = planning_node<UnaryPositive>(integer(1));
    auto positive_result = helper->apply(planning_node<If>(boolean(true), positive, small));
    check(positive_result->data_type() == d::LogicalType::SMALLINT, "UnaryPositive delegates literal binding to its replacement");
    auto function = cspark::bind_native_scalar_function(connection, "main", "cast_to_type", {AnnotatedType(d::LogicalType::INTEGER), AnnotatedType(d::LogicalType::INTEGER)});
    auto definition = cspark::restore_native_scalar_function(connection, *function);
    check(dynamic_cast<const d::BoundReferenceExpression *>(definition.get()) && dynamic_cast<const d::BoundReferenceExpression *>(definition.get())->Index() == 0, "native fixture returns root argument slot");
    auto call = planning_node<ApplyFunctionExpression>(function, Expression::Children{integer(1), integer(0)});
    auto actual_operand = compiler.compile(call);
    // Independent probe oracle: inspect what the actual compiler produced,
    // rather than the planning provider's inferred root/slot classification.
    d::LogicalType expected;
    connection.context->RunFunctionInTransaction([&] {
        check(d::LogicalType::TryGetMaxLogicalType(*connection.context, d::LogicalType::SMALLINT,
              d::ExpressionBinder::GetExpressionReturnType(*actual_operand), expected), "actual native operand has a common type");
        expected = d::LogicalType::NormalizeType(expected);
    });
    auto slot_result = helper->apply(planning_node<If>(boolean(true), call, small));
    check(slot_result->data_type() == expected && expected == d::LogicalType::SMALLINT, "Apply root slot preserves actual argument literal binding");
    rejects([&] { helper->apply(planning_node<If>(boolean(true), planning_node<UnknownIntegralBinding>(), small)); }, "literal-sensitive binding probe");
}
void qualification_and_service_contracts() {
    d::DuckDB database(nullptr);auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto &connection=*owner.get();auto access=CurrentAccess::get();
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bindings = cspark::native_conditional_type_coercion_bindings(access,owner);
    auto if_helper = planning_node<IfTypeCoercion>(bindings);
    auto case_helper = planning_node<CaseWhenTypeCoercion>(bindings);
    auto incompatible = planning_node<If>(boolean(true), lit(oracle(connection, "SELECT DATE '2021-01-01'")), integer(1));
    check(if_helper->apply(incompatible) == incompatible, "native no-common-type remains unchanged");
    auto mixed_string = planning_node<If>(boolean(true), lit(d::Value("1")), real(2));
    check(same(compiler.evaluate_constant(if_helper->apply(mixed_string)), oracle(connection, "SELECT CASE WHEN TRUE THEN '1' ELSE 2::DOUBLE END")), "native string-literal binding context");
    auto node = planning_node<If>(null(), integer(1), real(2));
    rejects([&] { planning_node<IfTypeCoercion>()->apply(node); }, "service unavailable");
    auto none = bindings;
    none.wider_two = decltype(none.wider_two)::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const E &,const E &)->std::optional<AnnotatedType>{return {};});
    check(planning_node<IfTypeCoercion>(none)->apply(node) == node, "source None does not fall through to NULL predicate rewrite");
    auto invalid = bindings;
    invalid.wider_two = decltype(invalid.wider_two)::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const E &,const E &)->std::optional<AnnotatedType>{return AnnotatedType(d::LogicalType());});
    rejects([&] { planning_node<IfTypeCoercion>(invalid)->apply(node); }, "incomplete");
    auto failed = bindings;
    failed.wider_common = decltype(failed.wider_common)::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Children &,bool)->std::optional<AnnotatedType>{throw std::runtime_error("conditional native failure");});
    rejects([&] { planning_node<CaseWhenTypeCoercion>(failed)->apply(planning_node<CaseWhen>(CaseWhen::Branches{{boolean(true), integer(1)}}, real(2))); }, "conditional native failure");
    auto wrong = bindings;
    wrong.cast = decltype(wrong.cast)::make(access,qualify_native(owner),[](PlanningOwnerAccess &,const QualifiedNative<cspark::NativePlanningConnection> &value,E e,d::LogicalType t)->PlanningBorrow<const Cast>{cspark::CatalystExpressionCompiler compiler(*value.get().get(),AttributeSeq({}));return compiler.bind_cast(planning_node<Cast>(std::move(e),std::move(t),CastMode::Try));});
    rejects([&] { planning_node<IfTypeCoercion>(wrong)->apply(node); }, "incompatible");
    auto transform = planning_node<IfCoercion>(if_helper)->transform(); check((*transform(node))->children()[0] == node->predicate(), "captured helper outlives temporary rule");
    rejects([&] { (void)RuleIdCollection().get_rule_id(planning_node<IfCoercion>(if_helper)->rule_name()); }, "not registered");
    rejects([&] { (void)RuleIdCollection().get_rule_id(planning_node<CaseWhenCoercion>(case_helper)->rule_name()); }, "not registered");
    auto schema = d::LogicalType::STRUCT({{"x", d::LogicalType::INTEGER}});
    auto a = TypeAnnotations::struct_type(schema, {{"x", d::LogicalType::INTEGER, true, MetadataBuilder().put("m", int64_t(1)).build(), {}}});
    auto b = TypeAnnotations::struct_type(schema, {{"x", d::LogicalType::INTEGER, false, MetadataBuilder().put("m", int64_t(2)).build(), {}}});
    auto left = planning_node<AttributeReference>("a", schema, true, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, a);
    auto right = planning_node<AttributeReference>("b", schema, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, b);
    auto same_shape = planning_node<If>(boolean(true), left, right);
    check(planning_node<IfTypeCoercion>()->apply(same_shape) == same_shape, "sameType ignores nullability and metadata without querying a common type");
}
void producer_lifetime(){
    cspark::execution::PlanningHeapHost host;
    cspark::execution::PlanningRoot<const Expression> description;
    std::weak_ptr<d::Connection> producer;
    {
        d::DuckDB old(nullptr);
        host.invoke([&](PlanningOwnerAccess &access){
            auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(old));producer=owner.get();
            auto bindings=cspark::native_conditional_type_coercion_bindings(access,owner);
            auto rule=planning_node<IfCoercion>(planning_node<IfTypeCoercion>(bindings),true);
            description=access.export_root(value(rule->apply(project(planning_node<If>(boolean(true),integer(1),real(2))))));
        });
        host.collect();
        check(producer.expired(),"conditional native description releases its producer Connection after owner-frame collection");
    }
    host.invoke([&](PlanningOwnerAccess &access){d::DuckDB database(nullptr);d::Connection connection(database);cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
        check(same(compiler.evaluate_constant(access.borrow(description)),oracle(connection,"SELECT 1::DOUBLE")),"only the native descriptor crosses producer lifetime");
    });
    description.reset();host.collect();host.close();
}

}
int main() {
    try { cspark::test::initialize_planner_conf();cspark::test::physical::owner_run([]{source_sequence_and_native_results();branch_errors_and_batches();literal_probe_boundaries();qualification_and_service_contracts();});producer_lifetime(); std::cout << "conditional coercion source contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
