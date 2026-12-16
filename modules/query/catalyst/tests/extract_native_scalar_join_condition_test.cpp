#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/extract_native_scalar_udf_from_join_condition.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/native_scalar_udf.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/execution/planning_heap.hpp"

namespace {
using namespace lemo::catalyst;
template<class T, class... Args> auto make(Args &&...args) {
    auto access = CurrentAccess::get();
    return NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
struct Fixture {
    AttributePtr a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER, true);
    AttributePtr b = make<AttributeReference>("b", duckdb::LogicalType::INTEGER, true);
    LogicalPlan::Ptr left = make<LocalRelation>(LogicalPlan::Attributes{a});
    LogicalPlan::Ptr right = make<LocalRelation>(LogicalPlan::Attributes{b});
    JoinHint hint{HintInfo{BROADCAST}, HintInfo{SHUFFLE_HASH}};
    // Existing NativeScalarUDF is planning metadata; no Python callable or execution.
    Expression::Ptr udf(Expression::Children children) {
        return make<NativeScalarUDF>("metadata_only", PlanningBorrow<const NativeScalarFunction>{},
            AnnotatedType(duckdb::LogicalType::BOOLEAN), std::move(children), true);
    }
    auto joined(Expression::Ptr condition, JoinType::Ptr type = {}) {
        return make<Join>(left, right, type ? type : make<Inner>(), condition, hint);
    }
};

TEST(ExtractNativeScalarJoinCondition, SplitsConjunctionAndPreservesJoinIdentityFields) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &access) {
        Fixture f;
        auto udf = f.udf({f.a, f.b});
        auto equality = make<EqualTo>(f.a, f.b);
        auto condition = make<And>(equality, udf);
        auto input = f.joined(condition);
        auto rule = make<ExtractNativeScalarUDFFromJoinCondition>();
        auto result = access.cast<const Filter>(rule->apply(input));
        ASSERT_TRUE(result);
        EXPECT_EQ(result->condition(), udf);
        auto join = access.cast<const Join>(result->child());
        ASSERT_TRUE(join); ASSERT_TRUE(join->condition());
        EXPECT_EQ(*join->condition(), equality);
        EXPECT_EQ(join->left(), f.left); EXPECT_EQ(join->right(), f.right);
        EXPECT_EQ(join->join_type(), input->join_type()); EXPECT_EQ(join->hint(), f.hint);
        EXPECT_EQ(result->output(), input->output());
        EXPECT_TRUE(rule->apply(result)->fast_equals(*result));
        EXPECT_EQ(*input->condition(), condition);
    });
}

TEST(ExtractNativeScalarJoinCondition, UdfOnlyConditionBecomesFilterAboveConditionlessJoin) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &access) {
        Fixture f; auto udf = f.udf({f.a, f.b});
        for (auto type : std::vector<JoinType::Ptr>{make<Inner>(), make<Cross>()}) {
            auto input = f.joined(udf, type);
            auto result = access.cast<const Filter>(make<ExtractNativeScalarUDFFromJoinCondition>()->apply(input));
            ASSERT_TRUE(result); EXPECT_EQ(result->condition(), udf);
            auto join = access.cast<const Join>(result->child()); ASSERT_TRUE(join);
            EXPECT_FALSE(join->condition()); EXPECT_EQ(join->join_type(), type);
            EXPECT_EQ(join->hint(), f.hint); EXPECT_EQ(join->left(), f.left); EXPECT_EQ(join->right(), f.right);
            ASSERT_TRUE(input->condition()); EXPECT_EQ(*input->condition(), udf);
        }
    });
}

TEST(ExtractNativeScalarJoinCondition, SingleSideAndNoInputCallsRemainAtJoin) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        Fixture f; auto rule = make<ExtractNativeScalarUDFFromJoinCondition>();
        for (auto predicate : Expression::Children{f.udf({f.a}), f.udf({f.b}), f.udf({})}) {
            auto input = f.joined(predicate, make<LeftOuter>());
            EXPECT_EQ(rule->apply(input), input);
        }
        auto no_condition = make<Join>(f.left, f.right, make<FullOuter>());
        EXPECT_EQ(rule->apply(no_condition), no_condition);
        EXPECT_EQ(rule->apply(f.left), f.left);
    });
}

TEST(ExtractNativeScalarJoinCondition, DisjunctionMovesAsWhole) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &access) {
        Fixture f; auto rule = make<ExtractNativeScalarUDFFromJoinCondition>();
        {
            auto condition = make<Or>(f.udf({f.a, f.b}), make<EqualTo>(f.a, f.b));
            auto result = access.cast<const Filter>(rule->apply(f.joined(condition)));
            ASSERT_TRUE(result); EXPECT_EQ(result->condition(), condition);
            auto join = access.cast<const Join>(result->child()); ASSERT_TRUE(join);
            EXPECT_FALSE(join->condition());
        }
    });
}

TEST(ExtractNativeScalarJoinCondition, UnsupportedJoinReportsStructuredAnalysisFailure) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        Fixture f; auto rule = make<ExtractNativeScalarUDFFromJoinCondition>();
        for (auto type : std::vector<JoinType::Ptr>{make<LeftOuter>(), make<RightOuter>(),
                make<FullOuter>(), make<LeftSemi>(), make<LeftAnti>()}) {
            auto input = f.joined(f.udf({f.a, f.b}), type);
            try { rule->apply(input); FAIL() << "cross-side scalar UDF must be rejected"; }
            catch (const AnalysisException &error) {
                EXPECT_EQ(error.condition, "UNSUPPORTED_FEATURE.PYTHON_UDF_IN_ON_CLAUSE");
                EXPECT_EQ(error.sql_state, "0A000");
                EXPECT_EQ(std::string(error.what()), "Native scalar UDF in the ON clause of a " +
                    type->sql() + " join is not supported.");
                EXPECT_EQ(error.parameters, (std::map<std::string, std::string>{{"joinType", type->sql()}}));
            }
            EXPECT_EQ(input->join_type(), type); ASSERT_TRUE(input->condition());
        }
    });
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
