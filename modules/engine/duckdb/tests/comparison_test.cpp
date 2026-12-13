#include "gtest_runner.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/query_plan_constraints.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"

namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr = c::Expression::Ptr;
using Comparison = lemo::execution::PlanningBorrow<const c::BinaryComparison>;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &message) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("Expected rejection: " + message);
}
Comparison comparison(int op, Expr l, Expr r) {
    switch (op) {
    case 0: return planning_node<c::LessThan>(l,r);
    case 1: return planning_node<c::LessThanOrEqual>(l,r);
    case 2: return planning_node<c::GreaterThan>(l,r);
    case 3: return planning_node<c::GreaterThanOrEqual>(l,r);
    default: throw std::logic_error("comparison fixture operation");
    }
}
void contracts() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
    auto a = planning_node<c::AttributeReference>("a",d::LogicalType::INTEGER);
    auto b = planning_node<c::AttributeReference>("b",d::LogicalType::INTEGER);
    for (int op = 0; op < 4; ++op) {
        auto raw = comparison(op,a,b);
        check(!raw->resolved() && !raw->deterministic() && raw->throwable(),"unbound comparisons are conservative");
        auto bound = compiler.bind_comparison(raw);
        check(bound->resolved() && bound->deterministic() && bound->null_intolerant() && bound->nullable(),"native comparison facts");
        check(!bound->supports_constraint_substitution(),"ordering comparison is not equality substitution");
        check(bound->has_own_pattern(c::TreePattern::BINARY_COMPARISON),"source comparison pattern");
        auto reversed = compiler.bind_comparison(comparison(op ^ 2,b,a));
        check(bound->semantic_equals(*reversed) && bound->semantic_hash() == reversed->semantic_hash(),"strict hash ordering reverses inequality direction");
        auto negated = planning_node<c::Not>(bound);
        auto complement = compiler.bind_comparison(comparison(3-op,a,b));
        check(negated->semantic_equals(*complement),"Not canonicalizes comparison complement");
        check(bound->clone()->fast_equals(*bound) && bound->clone()->hash_code() == bound->hash_code(),"copy preserves comparison kind and binding");
        check(!bound->with_new_children({a,planning_node<c::Literal>(d::Value::BIGINT(2))})->resolved(),"type changes invalidate binding");
        auto misplaced = planning_node<c::EqualTo>(a,b,bound->native_binding());
        check(!misplaced->resolved(),"ordering facts cannot satisfy equality binding");
        rejects([&] { compiler.bind_equality(raw); },"equality description");
        rejects([&] { compiler.compile(raw); },"resolved expression");
    }
    auto less = compiler.bind_comparison(comparison(0,a,b));
    auto non_null = c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({less}),{});
    auto not_non_null = c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({planning_node<c::Not>(less)}),{});
    const c::ExpressionSet expected_non_null({planning_node<c::IsNotNull>(a),planning_node<c::IsNotNull>(b)});
    check(non_null == expected_non_null && not_non_null == expected_non_null,"native comparison and Not propagate nonnull constraints");
    auto equal = compiler.bind_equality(planning_node<c::EqualTo>(a,b));
    check(!planning_node<c::LessThan>(a,b,equal->native_binding())->resolved(),"equality facts cannot satisfy ordering binding");
    rejects([&] { compiler.bind_comparison(planning_node<c::LessThan>(a,planning_node<c::Literal>(d::Value::BIGINT(2)))); },"identically typed");
    auto five = planning_node<c::Literal>(d::Value::INTEGER(5));
    auto self = compiler.bind_comparison(comparison(0,five,five));
    check(self->canonicalized()->node_name() == "LessThan", "strict hash tie does not swap operator");
    check(self->foldable() && !compiler.evaluate_constant(self).GetValue<bool>(),"constant comparison evaluated by native executor");
    lemo::execution::PlanningBorrow<const c::Literal> null = planning_node<c::Literal>(d::Value(d::LogicalType::BOOLEAN));
    for (auto value : {c::Literal::true_literal(),c::Literal::false_literal(),null}) {
        auto negated = planning_node<c::Not>(value);
        check(negated->resolved() && negated->null_intolerant() && negated->has_own_pattern(c::TreePattern::NOT),"Not typed trait and pattern");
        auto result = compiler.evaluate_constant(negated);
        check(value == null ? result.IsNull() : result.GetValue<bool>() != value->value().GetValue<bool>(),"Not complete three valued truth table");
        check(negated->clone()->fast_equals(*negated),"Not clone");
    }
    auto bad_not = planning_node<c::Not>(five);
    check(!bad_not->resolved() && bad_not->check_input_data_types().is_failure(),"Not does not implement implicit casts itself");
    auto not_equal = planning_node<c::Not>(equal);
    check(not_equal->canonicalized()->node_name() == "Not", "Not equality remains Not; no invented NotEqual node");
    check(planning_node<c::Not>(planning_node<c::Not>(c::Literal::true_literal()))->canonicalized()->node_name() == "Not", "double Not belongs to optimizer, not canonicalization");
    // Binding uses metadata slots, so a throwing constant child is not executed.
    auto bad_cast = compiler.bind_cast(planning_node<c::Cast>(planning_node<c::Literal>(d::Value("bad")),d::LogicalType::INTEGER));
    auto throwing = compiler.bind_comparison(comparison(0,bad_cast,five));
    check(throwing->resolved() && throwing->throwable(),"type-only comparison binding preserves child exception");
    rejects([&] { compiler.evaluate_constant(throwing); },"convert");
}
void native_batches() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    const std::vector<std::string> fixtures = {
        "VALUES (1::INTEGER,2::INTEGER),(2,1),(2,2),(NULL,1),(1,NULL),(NULL,NULL)",
        "VALUES (true,false),(false,true),(true,true),(NULL,NULL)",
        "VALUES ('a'::VARCHAR,'b'::VARCHAR),('b','a'),('a','a'),(NULL,'b')",
        "VALUES ('NaN'::DOUBLE,'Infinity'::DOUBLE),('NaN','NaN'),(0.0,'-0.0'),('-Infinity',1),(NULL,NULL)",
        "VALUES (1.25::DECIMAL(12,2),1.26::DECIMAL(12,2)),(2.0,1.0),(NULL,NULL)",
        "VALUES (DATE '2020-01-01',DATE '2021-01-01'),(NULL,NULL)",
        "VALUES ([1,NULL]::INTEGER[],[1,2]::INTEGER[]),([1,2],[1,3]),([1],[1]),(NULL,NULL)",
        "VALUES ({'n':1,'s':NULL::VARCHAR},{'n':1,'s':'a'}),({'n':2,'s':'b'},{'n':1,'s':'b'}),(NULL,NULL)",
        "VALUES (MAP([1],['a']),MAP([1],['b'])),(MAP([1],['a']),MAP([1],['a'])),(NULL,NULL)"
    };
    for (const auto &values : fixtures) {
        auto result = connection.Query("SELECT l,r,l<r,l<=r,l>r,l>=r FROM ("+values+") t(l,r)");
        if (result->HasError()) throw std::runtime_error(result->GetError());
        auto batch = result->Fetch();
        auto l = planning_node<c::AttributeReference>("l",batch->data[0].GetType());
        auto r = planning_node<c::AttributeReference>("r",batch->data[1].GetType());
        lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({l,r}));
        d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(),{l->data_type(),r->data_type()}); input.SetChildCardinality(batch->size());
        for (d::idx_t i = 0; i < batch->size(); ++i) for (d::idx_t col = 0; col < 2; ++col) input.data[col].SetValue(i,batch->GetValue(col,i));
        for (int op = 0; op < 4; ++op) {
            auto bound = compiler.bind_comparison(comparison(op,l,r));
            const std::vector<Expr> variants{bound,bound->canonicalized(),planning_node<c::Not>(bound),planning_node<c::Not>(bound)->canonicalized()};
            for (size_t v = 0; v < variants.size(); ++v) {
                auto native = compiler.compile(variants[v]);
                connection.context->RunFunctionInTransaction([&] {
                    d::ExpressionExecutor executor(*connection.context,*native); d::Vector output(d::LogicalType::BOOLEAN);
                    executor.ExecuteExpression(input,output);
                    for (d::idx_t i = 0; i < batch->size(); ++i) {
                        auto expected = batch->GetValue(op+2,i);
                        if (v >= 2 && !expected.IsNull()) expected = d::Value::BOOLEAN(!expected.GetValue<bool>());
                        check(d::Value::NotDistinctFrom(output.GetValue(i),expected),"comparison/Not/canonical native results agree with SQL including nested NULL and NaN");
                    }
                });
            }
        }
    }
    auto collated = d::LogicalType::VARCHAR_COLLATION("nocase");
    auto l = planning_node<c::AttributeReference>("l",collated), r = planning_node<c::AttributeReference>("r",collated);
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({l,r}));
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(),{collated,collated}); input.SetChildCardinality(1);
    input.data[0].SetValue(0,d::Value("A")); input.data[1].SetValue(0,d::Value("a"));
    for (int op = 0; op < 4; ++op) {
        auto bound = compiler.bind_comparison(comparison(op,l,r)); auto native = compiler.compile(bound);
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context,*native); d::Vector output(d::LogicalType::BOOLEAN); executor.ExecuteExpression(input,output);
            check(output.GetValue(0).GetValue<bool>() == (op == 1 || op == 3),"ordering comparison uses native collation");
        });
        auto changed = bound->with_new_children({planning_node<c::AttributeReference>("l",d::LogicalType::VARCHAR),r});
        check(!changed->resolved(),"collation changes invalidate comparison facts");
    }
}
// Qualification evidence for fixed Spark OptimizeJoinCondition.scala:29-44.
// The OR form and null-safe equality preserve the set of TRUE rows at a join
// root, but they are not interchangeable BOOLEAN values under all ancestors.
void join_null_equivalence() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
    const std::vector<d::Value> inputs{d::Value(d::LogicalType::INTEGER),d::Value::INTEGER(0),d::Value::INTEGER(1)};
    auto qualifies = [](const d::Value &value) { return !value.IsNull() && value.GetValue<bool>(); };
    size_t value_differences = 0, not_match_differences = 0, null_observer_differences = 0;
    for (const auto &left : inputs) for (const auto &right : inputs) {
        auto l = planning_node<c::Literal>(left), r = planning_node<c::Literal>(right);
        auto ordinary = compiler.bind_comparison(planning_node<c::EqualTo>(l,r));
        auto original = planning_node<c::Or>(ordinary,
            planning_node<c::And>(planning_node<c::IsNull>(l),planning_node<c::IsNull>(r)));
        auto replacement = compiler.bind_comparison(planning_node<c::EqualNullSafe>(l,r));
        const auto original_value = compiler.evaluate_constant(original);
        const auto replacement_value = compiler.evaluate_constant(replacement);
        check(qualifies(original_value) == qualifies(replacement_value),
            "root join acceptance agrees for all NULL/0/1 input pairs");
        if (!d::Value::NotDistinctFrom(original_value,replacement_value)) ++value_differences;
        const auto original_not = compiler.evaluate_constant(planning_node<c::Not>(original));
        const auto replacement_not = compiler.evaluate_constant(planning_node<c::Not>(replacement));
        if (qualifies(original_not) != qualifies(replacement_not)) ++not_match_differences;
        const auto original_is_null = compiler.evaluate_constant(planning_node<c::IsNull>(original));
        const auto replacement_is_null = compiler.evaluate_constant(planning_node<c::IsNull>(replacement));
        if (qualifies(original_is_null) != qualifies(replacement_is_null)) ++null_observer_differences;
        if (left.IsNull() != right.IsNull()) {
            check(original_value.IsNull() && !replacement_value.IsNull() && !replacement_value.GetValue<bool>(),
                "one NULL input gives original UNKNOWN versus replacement FALSE");
            check(original_not.IsNull() && !replacement_not.IsNull() && replacement_not.GetValue<bool>(),
                "NOT exposes a join-match-changing difference");
        }
    }
    check(value_differences == 4 && not_match_differences == 4 && null_observer_differences == 4,
        "four one-NULL input pairs distinguish value-observing contexts");
}

}

TEST(CatalystComparison, Contracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        contracts();
    });
    host.close();
}

TEST(CatalystComparison, NativeBatches) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        native_batches();
    });
    host.close();
}

TEST(CatalystComparison, JoinNullEquivalence) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) {
        join_null_equivalence();
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
