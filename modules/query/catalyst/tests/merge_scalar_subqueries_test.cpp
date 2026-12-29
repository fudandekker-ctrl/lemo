#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/merge_scalar_subqueries.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/planning_connection.hpp"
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
    LogicalPlan::Ptr relation = make<LocalRelation>(LogicalPlan::Attributes{a, b});
    PlanningBorrow<const ScalarSubquery> first = make<ScalarSubquery>(make<Project>(Project::ProjectList{a}, relation));
    PlanningBorrow<const ScalarSubquery> second = make<ScalarSubquery>(make<Project>(Project::ProjectList{b}, relation));
    PlanningBorrow<const Project> input = make<Project>(Project::ProjectList{
        make<Alias>(first, "first"), make<Alias>(second, "second")}, make<OneRowRelation>());
    MergeScalarSubqueries::BindStruct binder;
    explicit Fixture(lemo::NativePlanningConnection lease) {
        auto access = CurrentAccess::get();
        binder = MergeScalarSubqueries::BindStruct::make(access, qualify_native(lease),
            [](PlanningOwnerAccess &, const QualifiedNative<lemo::NativePlanningConnection> &connection,
                    const PlanningBorrow<const CreateNamedStruct> &expression) {
                return lemo::CatalystExpressionCompiler(*connection.get().get(), AttributeSeq({})).bind_named_struct(expression);
            });
    }
};
template<class F> void with_fixture(F scenario) {
    duckdb::DuckDB db(nullptr);
    lemo::execution::PlanningHeapHost heap;
    auto conf = std::make_shared<lemo::sql::internal::SQLConf>();
    conf->set_conf_string("spark.sql.execution.reuseSubquery", "true");
    heap.invoke([&](PlanningOwnerAccess &access) {
        lemo::sql::internal::SQLConf::ExistingScope scope(conf);
        Fixture fixture(lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(db)));
        scenario(access, fixture, conf);
    });
}

TEST(MergeScalarSubqueries, NativeStructPreservesFieldsAndScalarExpressionIdentities) {
    with_fixture([](PlanningOwnerAccess &access, Fixture &f, auto) {
        auto rule = make<MergeScalarSubqueries>(f.binder);
        auto result = access.cast<const WithCTE>(rule->apply(f.input)); ASSERT_TRUE(result);
        auto definitions = result->cte_defs(); ASSERT_EQ(definitions.size(), 1u);
        EXPECT_TRUE(definitions[0]->under_subquery());
        auto packed = access.cast<const Project>(definitions[0]->child()); ASSERT_TRUE(packed);
        ASSERT_EQ(packed->project_list().size(), 1u);
        auto packed_alias = access.cast<const Alias>(packed->project_list()[0]); ASSERT_TRUE(packed_alias);
        auto structure = access.cast<const CreateNamedStruct>(packed_alias->child()); ASSERT_TRUE(structure);
        EXPECT_TRUE(structure->binding_matches_input()); ASSERT_EQ(structure->children().size(), 4u);
        EXPECT_EQ(structure->children()[1]->data_type(), duckdb::LogicalType::INTEGER);
        EXPECT_EQ(structure->children()[3]->data_type(), duckdb::LogicalType::INTEGER);
        auto first_attribute = access.cast<const Attribute>(structure->children()[1]); ASSERT_TRUE(first_attribute);
        auto second_attribute = access.cast<const Attribute>(structure->children()[3]); ASSERT_TRUE(second_attribute);
        EXPECT_EQ(first_attribute->expr_id(), f.a->expr_id());
        EXPECT_EQ(second_attribute->expr_id(), f.b->expr_id());
        auto project = access.cast<const Project>(result->plan()); ASSERT_TRUE(project);
        ASSERT_EQ(project->project_list().size(), 2u);
        const std::vector<ExprId> ids{f.first->expr_id(), f.second->expr_id()};
        for (size_t i = 0; i < 2; ++i) {
            auto alias = access.cast<const Alias>(project->project_list()[i]); ASSERT_TRUE(alias);
            EXPECT_EQ(alias->expr_id(), f.input->project_list()[i]->expr_id());
            auto field = access.cast<const GetStructField>(alias->child()); ASSERT_TRUE(field);
            EXPECT_EQ(field->ordinal(), static_cast<int32_t>(i));
            auto scalar = access.cast<const ScalarSubquery>(field->child()); ASSERT_TRUE(scalar);
            EXPECT_EQ(scalar->expr_id(), ids[i]);
            auto reference = access.cast<const CTERelationRef>(scalar->plan()); ASSERT_TRUE(reference);
            EXPECT_EQ(reference->cte_id(), definitions[0]->id()); ASSERT_EQ(reference->output().size(), packed->output().size());
            for (size_t i = 0; i < reference->output().size(); ++i)
                EXPECT_TRUE(reference->output()[i]->fast_equals(*packed->output()[i]));
        }
        ASSERT_EQ(result->output().size(), f.input->output().size());
        for (size_t i = 0; i < result->output().size(); ++i)
            EXPECT_TRUE(result->output()[i]->fast_equals(*f.input->output()[i]));
        EXPECT_EQ(rule->apply(result), result); // already wrapped CTE is outside this rule invocation
        auto again = access.cast<const WithCTE>(rule->apply(f.input)); ASSERT_TRUE(again);
        ASSERT_EQ(again->cte_defs().size(), 1u);
        EXPECT_NE(again->cte_defs()[0]->id(), definitions[0]->id()); // no retained invocation cache
        EXPECT_EQ(f.first->plan()->output(), (LogicalPlan::Attributes{f.a}));
        EXPECT_EQ(f.second->plan()->output(), (LogicalPlan::Attributes{f.b}));
    });
}

TEST(MergeScalarSubqueries, PackNullExtendedFieldsFromMergedOuterJoin) {
    with_fixture([](PlanningOwnerAccess &access, Fixture &f, auto) {
        auto x = make<AttributeReference>("x", duckdb::LogicalType::INTEGER, false);
        auto y = make<AttributeReference>("y", duckdb::LogicalType::DECIMAL(12, 3), false);
        auto right = make<LocalRelation>(LogicalPlan::Attributes{x, y});
        auto left = make<LocalRelation>(LogicalPlan::Attributes{f.a});
        const auto scalar = [&](AttributePtr column) {
            auto branch = make<Project>(Project::ProjectList{column}, right);
            auto join = make<Join>(left, branch, make<LeftOuter>());
            return make<ScalarSubquery>(make<Project>(Project::ProjectList{join->output().at(1)}, join));
        };
        auto host = make<Project>(Project::ProjectList{make<Alias>(scalar(x), "first"),
            make<Alias>(scalar(y), "second")}, make<OneRowRelation>());
        auto result = access.cast<const WithCTE>(make<MergeScalarSubqueries>(f.binder)->apply(host));
        ASSERT_TRUE(result);
        ASSERT_EQ(result->cte_defs().size(), 1u);
        auto packed = access.cast<const Project>(result->cte_defs()[0]->child());
        ASSERT_TRUE(packed);
        auto alias = access.cast<const Alias>(packed->project_list()[0]);
        ASSERT_TRUE(alias);
        auto structure = access.cast<const CreateNamedStruct>(alias->child());
        ASSERT_TRUE(structure);
        ASSERT_EQ(structure->children().size(), 4u);
        EXPECT_TRUE(structure->children()[1]->nullable());
        EXPECT_TRUE(structure->children()[3]->nullable());
        EXPECT_TRUE(structure->children()[1]->same_annotated_type(*x));
        EXPECT_TRUE(structure->children()[3]->same_annotated_type(*y));
        EXPECT_TRUE(structure->binding_matches_input());
    });
}

TEST(MergeScalarSubqueries, KeepDifferentNullabilityOnTheSameInputSlotSeparate) {
    with_fixture([](PlanningOwnerAccess &access, Fixture &f, auto) {
        auto key = make<AttributeReference>("id", duckdb::LogicalType::INTEGER, false);
        auto input = make<LocalRelation>(LogicalPlan::Attributes{key});
        const auto scalar = [&](bool nullable) {
            return make<ScalarSubquery>(make<Project>(Project::ProjectList{key->with_nullability(nullable)}, input));
        };
        for (bool first_nullable : {false, true}) {
            auto host = make<Project>(Project::ProjectList{make<Alias>(scalar(first_nullable), "first"),
                make<Alias>(scalar(!first_nullable), "second")}, make<OneRowRelation>());
            auto result = access.cast<const Project>(make<MergeScalarSubqueries>(f.binder)->apply(host));
            ASSERT_TRUE(result);
            for (size_t i = 0; i < 2; ++i) {
                auto alias = access.cast<const Alias>(result->project_list()[i]);
                ASSERT_TRUE(alias);
                auto query = access.cast<const ScalarSubquery>(alias->child());
                ASSERT_TRUE(query);
                EXPECT_EQ(query->plan()->output()[0]->nullable(), i == 0 ? first_nullable : !first_nullable);
            }
        }
    });
}

TEST(MergeScalarSubqueries, OptionalBindingAndConfigurationPreserveInput) {
    with_fixture([](PlanningOwnerAccess &, Fixture &f, auto conf) {
        EXPECT_EQ(make<MergeScalarSubqueries>()->apply(f.input), f.input);
        auto rule = make<MergeScalarSubqueries>(f.binder);
        conf->set_conf_string("spark.sql.execution.reuseSubquery", "false");
        EXPECT_EQ(rule->apply(f.input), f.input);
        conf->set_conf_string("spark.sql.execution.reuseSubquery", "true");
        auto wrapper = make<Subquery>(f.input, false);
        EXPECT_EQ(rule->apply(wrapper), wrapper);
        EXPECT_THROW(rule->apply(nullptr), std::invalid_argument);
    });
}

TEST(MergeScalarSubqueries, IdenticalPlansReuseWithoutSyntheticStructAndCorrelatedInputsStaySeparate) {
    with_fixture([](PlanningOwnerAccess &access, Fixture &f, auto) {
        auto other = make<ScalarSubquery>(f.first->plan());
        auto input = make<Project>(Project::ProjectList{make<Alias>(f.first, "one"),
            make<Alias>(other, "two")}, make<OneRowRelation>());
        // If identical-plan reuse tries to create a struct, this binder fails.
        auto reject_binding = MergeScalarSubqueries::BindStruct::make(access, std::tuple<>{},
            [](PlanningOwnerAccess &, const std::tuple<> &, const PlanningBorrow<const CreateNamedStruct> &)
                    -> PlanningBorrow<const CreateNamedStruct> {
                throw std::logic_error("identical plan must not need native struct");
            });
        auto result = access.cast<const Project>(make<MergeScalarSubqueries>(reject_binding)->apply(input));
        ASSERT_TRUE(result); ASSERT_EQ(result->project_list().size(), 2u);
        const std::vector<ExprId> ids{f.first->expr_id(), other->expr_id()};
        for (size_t i = 0; i < 2; ++i) {
            auto alias = access.cast<const Alias>(result->project_list()[i]); ASSERT_TRUE(alias);
            auto scalar = access.cast<const ScalarSubquery>(alias->child()); ASSERT_TRUE(scalar);
            EXPECT_EQ(scalar->expr_id(), ids[i]); EXPECT_EQ(scalar->plan(), f.first->plan());
        }
        auto correlated = make<ScalarSubquery>(f.second->plan(), Expression::Children{f.a});
        auto mixed = make<Project>(Project::ProjectList{make<Alias>(f.first, "plain"),
            make<Alias>(correlated, "correlated")}, make<OneRowRelation>());
        auto unchanged = access.cast<const Project>(make<MergeScalarSubqueries>(f.binder)->apply(mixed));
        ASSERT_TRUE(unchanged);
        auto alias = access.cast<const Alias>(unchanged->project_list()[1]); ASSERT_TRUE(alias);
        EXPECT_EQ(alias->child(), correlated);
    });
}

TEST(MergeScalarSubqueries, InvalidNativeStructBindingFailsBeforePublishingCte) {
    with_fixture([](PlanningOwnerAccess &access, Fixture &f, auto) {
        auto unbound = MergeScalarSubqueries::BindStruct::make(access, std::tuple<>{},
            [](PlanningOwnerAccess &, const std::tuple<> &, const PlanningBorrow<const CreateNamedStruct> &input) {
                return input; // deliberate invalid binding result; never a replacement native backend
            });
        auto missing = MergeScalarSubqueries::BindStruct::make(access, std::tuple<>{},
            [](PlanningOwnerAccess &, const std::tuple<> &, const PlanningBorrow<const CreateNamedStruct> &) {
                return PlanningBorrow<const CreateNamedStruct>{};
            });
        for (auto binder : {unbound, missing}) {
            try { make<MergeScalarSubqueries>(binder)->apply(f.input); FAIL() << "invalid native binding accepted"; }
            catch (const std::logic_error &error) {
                EXPECT_NE(std::string(error.what()).find("merged scalar struct has no valid native binding"), std::string::npos);
            }
        }
        EXPECT_EQ(f.input->project_list().size(), 2u);
        EXPECT_NO_THROW(make<MergeScalarSubqueries>(f.binder)->apply(f.input));
    });
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
