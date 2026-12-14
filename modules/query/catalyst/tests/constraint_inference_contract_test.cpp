#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/query_plan_constraints.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"

namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args &&...args) {
    auto access=CurrentAccess::get();
    return NodeFactory<T>::make(access,std::forward<Args>(args)...);
}

TEST(ConstraintInferenceContract, QualifiedEqualitySubstitutesAttributesAndReturnsOnlyNewConstraints) {
    duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        auto a=make<AttributeReference>("a",duckdb::LogicalType::INTEGER,true);
        auto b=make<AttributeReference>("b",duckdb::LogicalType::INTEGER,true);
        auto seven=make<Literal>(duckdb::Value::INTEGER(7));
        lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({a,b}));
        const auto equal=[&](Expression::Ptr left,Expression::Ptr right) {
            return compiler.bind_equality(make<EqualTo>(left,right));
        };
        auto bridge=equal(a,b), known=equal(b,seven), expected=equal(a,seven);
        ASSERT_TRUE(bridge->supports_constraint_substitution());
        ExpressionSet original({bridge,known});
        const auto inferred=ConstraintHelper::infer_additional_constraints(original);
        EXPECT_EQ(inferred.size(),1u); EXPECT_TRUE(inferred.contains(expected));
        EXPECT_FALSE(inferred.contains(bridge)); EXPECT_FALSE(inferred.contains(known));
        const auto complete=original.concat(inferred.iterator());
        EXPECT_TRUE(ConstraintHelper::infer_additional_constraints(complete).empty());
        EXPECT_EQ(original.size(),2u); EXPECT_FALSE(original.contains(expected));
    });
}

TEST(ConstraintInferenceContract, UnboundAndNullSafeEqualitiesDoNotGrantSubstitution) {
    duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        auto a=make<AttributeReference>("a",duckdb::LogicalType::INTEGER,true);
        auto b=make<AttributeReference>("b",duckdb::LogicalType::INTEGER,true);
        auto seven=make<Literal>(duckdb::Value::INTEGER(7));
        lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({a,b}));
        auto known=compiler.bind_equality(make<EqualTo>(b,seven));
        auto unbound=make<EqualTo>(a,b);
        EXPECT_FALSE(unbound->supports_constraint_substitution());
        EXPECT_TRUE(ConstraintHelper::infer_additional_constraints(ExpressionSet({unbound,known})).empty());
        auto null_safe=compiler.bind_equality(make<EqualNullSafe>(a,b));
        EXPECT_TRUE(null_safe->binding_matches_input());
        EXPECT_TRUE(ConstraintHelper::infer_additional_constraints(ExpressionSet({null_safe,known})).empty());
        EXPECT_TRUE(ConstraintHelper::infer_additional_constraints(ExpressionSet({make<IsNotNull>(a)})).empty());
    });
}

TEST(ConstraintInferenceContract, NullInferenceUsesIntoleranceAndNonnullableOutputWithoutRepeatingInput) {
    duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        auto a=make<AttributeReference>("a",duckdb::LogicalType::INTEGER,true);
        auto b=make<AttributeReference>("b",duckdb::LogicalType::INTEGER,true);
        auto required=make<AttributeReference>("required",duckdb::LogicalType::INTEGER,false);
        lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({a,b,required}));
        auto equality=compiler.bind_equality(make<EqualTo>(a,b));
        ASSERT_TRUE(equality->null_intolerant());
        auto present=make<IsNotNull>(a);
        const auto inferred=ConstraintHelper::construct_is_not_null_constraints(
            ExpressionSet({equality,present}),{a,b,required});
        EXPECT_EQ(inferred.size(),2u);
        EXPECT_TRUE(inferred.contains(make<IsNotNull>(b)));
        EXPECT_TRUE(inferred.contains(make<IsNotNull>(required)));
        EXPECT_FALSE(inferred.contains(present));
        auto null_safe=compiler.bind_equality(make<EqualNullSafe>(a,b));
        auto fallback=make<IsNotNull>(make<Coalesce>(Expression::Children{a,b}));
        EXPECT_TRUE(ConstraintHelper::construct_is_not_null_constraints(
            ExpressionSet({null_safe,make<IsNull>(a),fallback}),{}).empty());
    });
}
}

int main(int argc,char **argv) {
    lemo::test::initialize_googletest(argc,argv);
    return RUN_ALL_TESTS();
}
