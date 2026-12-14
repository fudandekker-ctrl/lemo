#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/optimizer/simplify_conditionals.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>

namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
namespace e=lemo::execution;
using Expr = c::Expression::Ptr;
using Plan = c::LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &e) {
        if (std::string(e.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected rejection: " + text);
}
class Flagged final:public c::UnaryExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<bool,bool> fields;};friend struct c::NodeFactory<Flagged>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Expr child,bool deterministic,bool throwable=false){return {capture_origin(),prepare_children(access,{child}),{deterministic,throwable}};}
public:
    Flagged(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    bool nullable()const override{return child()->nullable();}bool deterministic()const override{return fields_.get<0>();}bool throwable()const override{return fields_.get<1>();}
    d::LogicalType data_type()const override{return d::LogicalType::BOOLEAN;}
    std::string node_name()const override{return "ConditionalEffectFixture";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{UnaryExpression::Trace(visitor);fields_.Trace(visitor);}
protected:
    bool same_parameters(const c::Expression &other)const override{const auto &value=static_cast<const Flagged&>(other);return deterministic()==value.deterministic()&&throwable()==value.throwable();}
    size_t parameter_hash()const override{return deterministic()|(throwable()<<1);}
    Expr copy_with_children(Children children)const override{return planning_node<Flagged>(children.at(0),deterministic(),throwable());}
private:c::PlanningFields<bool,bool> fields_;
};
class Executor final:public c::RuleExecutor<c::LogicalPlan> {
    using Stored=c::FieldCodec<c::SimplifyConditionals::EqualityFactory>::Stored;
    struct GCArgs{std::tuple<Stored,bool> fields;};friend struct c::NodeFactory<Executor>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,c::SimplifyConditionals::EqualityFactory equality={},bool enabled=true){return {{c::FieldCodec<c::SimplifyConditionals::EqualityFactory>::store(access,std::move(equality)),enabled}};}
public:
    Executor(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name()const override{return "SimplifyConditionalsFixture";}
    std::vector<Batch> batches()const override{auto access=c::CurrentAccess::get();std::vector<Batch::RulePtr> rules;if(fields_.get<1>())rules.push_back(planning_node<c::SimplifyConditionals>(c::FieldRead<Stored>::read(access,fields_.get<0>())));return {{"Simplify Conditionals",fixed_point(50),std::move(rules)}};}
private:c::PlanningFields<Stored,bool> fields_;
};
class Counter final:public e::PlanningHeapObject {
    struct GCArgs{std::tuple<size_t> fields;};friend struct c::NodeFactory<Counter>;
    static GCArgs prepare(e::PlanningOwnerAccess &){return {{0}};}
public:
    Counter(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void increment()const{++fields_.get<0>();}size_t value()const{return fields_.get<0>();}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<size_t> fields_;
};
Expr integer(int n) { return planning_node<c::Literal>(d::Value::INTEGER(n)); }
Expr null_value(const d::LogicalType &type) { return planning_node<c::Literal>(d::Value(type)); }
Expr if_then(Expr condition, Expr yes, Expr no) { return planning_node<c::If>(condition, yes, no); }
Expr when(c::CaseWhen::Branches branches, Expr otherwise = {}) {
    return planning_node<c::CaseWhen>(std::move(branches), otherwise);
}
Plan project(Expr expression) {
    return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(expression, "out")},
        planning_node<c::OneRowRelation>());
}
Expr result(const Plan &plan) {
    return planning_cast<const c::Alias>(
        planning_cast<const c::Project>(plan)->project_list()[0])->child();
}
void source_contracts() {
    const Expr t = c::Literal::true_literal(), f = c::Literal::false_literal();
    const Expr n = null_value(d::LogicalType::BOOLEAN), v = integer(7), w = integer(9);
    const Expr p = planning_node<c::AttributeReference>("p", d::LogicalType::BOOLEAN, false);
    const Expr q = planning_node<c::AttributeReference>("q", d::LogicalType::BOOLEAN);
    const Expr volatile_p = planning_node<Flagged>(p, false);
    const Expr volatile_q = planning_node<Flagged>(q, false);
    auto simplify = [&](const Expr &e) { return result(planning_node<Executor>()->execute(project(e))); };
    auto equivalent = [&](const Expr &e, const Expr &expected) {
        check(simplify(e)->semantic_equals(*expected), "source structural conditional result differs");
    };
    equivalent(if_then(t, v, w), v);
    equivalent(if_then(f, v, w), w);
    equivalent(if_then(n, v, w), w);
    equivalent(if_then(p, t, f), p);
    equivalent(if_then(p, f, t), planning_node<c::Not>(p));
    equivalent(if_then(p, v, integer(7)), v);
    auto unstable_if = if_then(volatile_p, v, v);
    check(simplify(unstable_if) == unstable_if, "non-deterministic If predicate is retained");
    const Expr throwing_p = planning_node<Flagged>(p, true, true);
    auto throwing_if = if_then(throwing_p, v, v);
    check(simplify(throwing_if) == throwing_if, "equal If outputs retain a throwable condition");
    auto throwing_case = planning_cast<const c::CaseWhen>(simplify(
        when({{p, v}, {throwing_p, v}, {q, v}}, integer(7))));
    check(throwing_case && throwing_case->branches().size() == 2 &&
        throwing_case->branches()[1].first == throwing_p,
        "equal CASE outputs retain prefix through throwable condition and prune safe tail");
    auto scalar = planning_node<c::ScalarSubquery>(planning_node<c::Union>(
        c::LogicalPlan::Children{project(t),project(f)}));
    auto scalar_if = if_then(scalar,v,v);
    check(simplify(scalar_if)==scalar_if,"equal If outputs retain an opaque scalar query condition");
    auto scalar_case = when({{scalar,v}},v);
    auto retained_scalar_case=planning_cast<const c::CaseWhen>(simplify(scalar_case));
    check(retained_scalar_case && retained_scalar_case->branches().size()==1 &&
        retained_scalar_case->branches()[0].first->fast_equals(*scalar),
        "equal CASE outputs retain scalar cardinality evaluation");
    auto volatile_output = if_then(p, volatile_q, volatile_q);
    check(simplify(volatile_output) == volatile_output, "pointer-identical volatile values are not semantically equal");
    equivalent(when({}, v), v);
    equivalent(if_then(p, n, f), planning_node<c::And>(p, n));
    equivalent(if_then(p, n, t), planning_node<c::Or>(planning_node<c::Not>(p), n));
    equivalent(if_then(p, f, n), planning_node<c::And>(planning_node<c::Not>(p), n));
    equivalent(if_then(p, t, n), planning_node<c::Or>(p, n));
    for (const auto &b : {t, f}) {
        auto yes_null = if_then(q, n, b), no_null = if_then(q, b, n);
        check(simplify(yes_null) == yes_null && simplify(no_null) == no_null,
            "nullable predicate excludes NULL/Boolean And/Or rewrites");
    }
    equivalent(when({{f, v}, {p, w}, {n, v}}), when({{p, w}}));
    equivalent(when({{f, v}, {n, w}}, v), v);
    equivalent(when({{f, v}, {n, w}}), null_value(d::LogicalType::INTEGER));
    equivalent(when({{t, v}, {p, w}}), v);
    equivalent(when({{p, w}, {t, v}, {q, w}}, w), when({{p, w}, {t, v}}));
    equivalent(when({{p, v}, {q, integer(7)}}, integer(7)), v);
    equivalent(when({{q, null_value(d::LogicalType::INTEGER)}}), null_value(d::LogicalType::INTEGER));
    auto nondet = planning_cast<const c::CaseWhen>(simplify(
        when({{volatile_p, v}, {p, v}, {volatile_q, v}, {q, v}, {p, v}}, integer(7))));
    check(nondet && nondet->branches().size() == 3 &&
        nondet->branches()[0].first == volatile_p && nondet->branches()[1].first == p &&
        nondet->branches()[2].first == volatile_q && nondet->else_value(),
        "retain original prefix through last nondeterministic condition, discard only deterministic tail");
    auto null_nondet = planning_cast<const c::CaseWhen>(simplify(
        when({{volatile_p, n}, {p, n}}, n)));
    check(null_nondet && null_nondet->branches().size() == 1 && !null_nondet->else_value(),
        "all NULL outputs retain volatile condition and omit explicit NULL else");
    equivalent(when({{q, v}}, null_value(d::LogicalType::INTEGER)), when({{q, v}}));
    equivalent(when({{p, t}}, f), p);
    equivalent(when({{p, f}}, t), planning_node<c::Not>(p));
    auto one_pass = project(when({{t, v}, {f, w}}));
    auto intermediate = result(planning_node<c::SimplifyConditionals>()->apply(one_pass));
    check(planning_cast<const c::CaseWhen>(intermediate) &&
        result(planning_node<Executor>()->execute(one_pass)) == v, "source first-match precedence requires a later pass after false-branch pruning");
    auto nested = project(if_then(p, if_then(t, v, w), v));
    check(result(planning_node<c::SimplifyConditionals>()->apply(nested)) == v, "expression traversal is bottom-up inside one plan visit");
    auto no_op = project(v);
    check(planning_node<c::SimplifyConditionals>()->apply(no_op) == no_op && planning_node<Executor>(c::SimplifyConditionals::EqualityFactory{},false)->execute(one_pass) == one_pass,
        "pattern pruning and independent rule exclusion preserve exact plan");
    auto limited = planning_node<c::LocalLimit>(integer(1), one_pass);
    auto rewritten = planning_cast<const c::LocalLimit>(planning_node<Executor>()->execute(limited));
    check(rewritten && result(rewritten->child()) == v, "plan traversal reaches nested expressions");
    rejects([&] { simplify(if_then(q, t, f)); }, "requires native NULL-safe equality");
    auto access=c::CurrentAccess::get();
    auto invalid_factory=c::SimplifyConditionals::EqualityFactory::make(access,std::tuple<>{},[](e::PlanningOwnerAccess &,const std::tuple<> &,const Expr &l,const Expr &r)->e::PlanningBorrow<const c::EqualNullSafe>{return planning_node<c::EqualNullSafe>(l,r);});
    auto invalid=planning_node<c::SimplifyConditionals>(invalid_factory);
    rejects([&] { invalid->apply(project(if_then(q, t, f))); }, "invalid native NULL-safe equality");
    rejects([&] { planning_node<c::SimplifyConditionals>()->apply(nullptr); }, "null conditional");
    c::AnalysisHelperContext::TestingScope testing(true);
    c::AnalysisHelperContext::mark_in_analyzer([&] {
        rejects([&] { planning_node<c::SimplifyConditionals>()->apply(one_pass); }, "transform method called in Analyzer");
    });
    auto struct_type = d::LogicalType::STRUCT({{"x", d::LogicalType::INTEGER}});
    auto annotations = c::TypeAnnotations::struct_type(struct_type, {{"x", d::LogicalType::INTEGER, false, {}, {}}});
    Expr struct_null = planning_node<c::Literal>(d::Value(struct_type), annotations);
    auto generated = simplify(when({{f, struct_null}}));
    check(generated->data_type() == struct_type && generated->nullable() &&
        c::same_type_annotations(generated->type_annotations(), annotations), "typed NULL retains native nested type annotations");
}
void native_truth_tables() {
    d::DuckDB database(nullptr);
    auto connection_owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    d::Connection &connection=*connection_owner.get();
    auto p = planning_node<c::AttributeReference>("p", d::LogicalType::BOOLEAN, false);
    auto q = planning_node<c::AttributeReference>("q", d::LogicalType::BOOLEAN);
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({p, q}));
    auto bindings=planning_node<Counter>();auto access=c::CurrentAccess::get();
    using Capture=std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>,c::LogicalPlan::Attributes,e::PlanningBorrow<const Counter>>;
    auto factory=c::SimplifyConditionals::EqualityFactory::make(access,Capture{c::qualify_native(connection_owner),{p,q},bindings},[](e::PlanningOwnerAccess &,const Capture &capture,const Expr &l,const Expr &r)->e::PlanningBorrow<const c::EqualNullSafe>{
        std::get<2>(capture)->increment();lemo::CatalystExpressionCompiler compiler(*std::get<0>(capture).get().get(),c::AttributeSeq(std::get<1>(capture)));
        return planning_cast<const c::EqualNullSafe>(compiler.bind_comparison(planning_node<c::EqualNullSafe>(l,r)));
    });
    auto optimizer=planning_node<Executor>(factory);
    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BOOLEAN, d::LogicalType::BOOLEAN});
    input.SetChildCardinality(6);
    const std::vector<d::Value> values{d::Value::BOOLEAN(true), d::Value::BOOLEAN(false), d::Value(d::LogicalType::BOOLEAN)};
    for (d::idx_t i = 0; i < 6; ++i) {
        input.data[0].SetValue(i, d::Value::BOOLEAN(i < 3));
        input.data[1].SetValue(i, values[i % 3]);
    }
    auto evaluate = [&](const Expr &e) {
        auto native = compiler.compile(e);
        auto output = d::make_uniq<d::DataChunk>();
        output->Initialize(d::Allocator::DefaultAllocator(), {native->GetReturnType()});
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context, *native);
            executor.Execute(input, *output);
        });
        return output;
    };
    std::vector<Expr> literals{c::Literal::true_literal(), c::Literal::false_literal(), null_value(d::LogicalType::BOOLEAN)};
    for (const Expr &condition : std::vector<Expr>{p, q}) for (const auto &yes : literals) for (const auto &no : literals) {
        for (const auto &original : {if_then(condition, yes, no), when({{condition, yes}}, no)}) {
            auto simplified = result(optimizer->execute(project(original)));
            auto before = evaluate(original), after = evaluate(simplified);
            check(before->size() == 6 && after->size() == 6, "native expression execution retains row cardinality");
            for (d::idx_t i = 0; i < 6; ++i) {
                const bool take_yes=condition==p ? i<3 : i%3==0;
                const auto expected=planning_cast<const c::Literal>(take_yes?yes:no)->value();
                for(const auto *actual:{before.get(),after.get()})
                    check(actual->GetValue(0,i).type()==d::LogicalType::BOOLEAN && d::Value::NotDistinctFrom(actual->GetValue(0,i),expected),
                        "each native conditional matches independently selected literal for fixed Boolean/NULL inputs");
            }
        }
    }
    check(bindings->value() == 4, "only four nullable Boolean-shape rewrites bind equality");
    auto bad = compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("bad")), d::LogicalType::INTEGER));
    auto unreachable = if_then(c::Literal::true_literal(), integer(7), bad);
    auto observed = compiler.evaluate_constant(result(optimizer->execute(project(unreachable))));
    check(observed == d::Value::INTEGER(7), "unreachable native throwing branch is eliminated");
    auto still_reachable = if_then(p, bad, integer(7));
    check(result(optimizer->execute(project(still_reachable))) == still_reachable, "reachable throwing branch remains in plan");
    auto expected = connection.Query("SELECT CASE WHEN true THEN 7 ELSE CAST('bad' AS INTEGER) END");
    check(!expected->HasError() && expected->Fetch()->GetValue(0, 0) == observed, "unreachable-error behavior agrees with native SQL oracle");
}
void native_comparison_case_order() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto text = planning_node<c::AttributeReference>("text", d::LogicalType::VARCHAR);
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({text}));
    auto predicate = compiler.bind_cast(planning_node<c::Cast>(text, d::LogicalType::BOOLEAN));
    auto conditional = if_then(predicate, integer(1), integer(2));
    auto missing = null_value(d::LogicalType::INTEGER);
    auto equal = [&](Expr left, Expr right) {
        return compiler.bind_comparison(planning_node<c::EqualTo>(std::move(left), std::move(right)));
    };
    auto null_safe = [&](Expr left, Expr right) {
        return compiler.bind_comparison(planning_node<c::EqualNullSafe>(std::move(left), std::move(right)));
    };
    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::VARCHAR});
    input.SetValue(0, 0, d::Value("invalid_boolean"));
    input.SetCardinality(1);
    auto execute = [&](const Expr &expression) {
        auto native = compiler.compile(expression);
        d::DataChunk output;
        output.Initialize(d::Allocator::DefaultAllocator(), {native->GetReturnType()});
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context, *native);
            executor.Execute(input, output);
        });
        check(output.size() == 1, "native CASE evaluation retains cardinality");
        return output.GetValue(0, 0);
    };
    auto simplify = [&](const Expr &expression) {
        return result(planning_node<Executor>()->execute(project(expression)));
    };
    for (const auto &expression : {if_then(predicate, integer(1), integer(1)),
            when({{predicate, integer(1)}}, integer(1)),
            when({{predicate, null_value(d::LogicalType::INTEGER)}})}) {
        rejects([&] { execute(expression); }, "Could not convert");
        rejects([&] { execute(simplify(expression)); }, "Could not convert");
    }
    // A foldable, deterministic, nonthrowing left operand can still suppress
    // evaluation of the right CASE. Moving CASE above it introduces an error.
    check(missing->foldable() && missing->deterministic() && !missing->throwable(), "NULL literal satisfies weak pushdown guards");
    check(execute(equal(missing, conditional)).IsNull(), "native ordinary comparison skips right CASE after constant NULL");
    auto distributed = if_then(predicate, equal(missing, integer(1)), equal(missing, integer(2)));
    rejects([&] { execute(distributed); }, "Could not convert");
    // SPECIAL_HANDLING null-safe equality does evaluate the CASE in both forms.
    rejects([&] { execute(null_safe(missing, conditional)); }, "Could not convert");
    auto distributed_null_safe = if_then(predicate, null_safe(missing, integer(1)), null_safe(missing, integer(2)));
    rejects([&] { execute(distributed_null_safe); }, "Could not convert");
}
}

TEST(CatalystSimplifyConditionals, SourceContracts) {
    lemo::test::physical::owner_run([] {
        source_contracts();
    });
}

TEST(CatalystSimplifyConditionals, NativeTruthTables) {
    lemo::test::physical::owner_run([] {
        native_truth_tables();
    });
}

TEST(CatalystSimplifyConditionals, NativeComparisonCaseOrder) {
    lemo::test::physical::owner_run([] {
        native_comparison_case_order();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
