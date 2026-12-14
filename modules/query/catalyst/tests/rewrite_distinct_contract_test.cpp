#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/rewrite_distinct_aggregates.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/execution/planning_heap.hpp"

namespace {
using namespace lemo::catalyst;
template<class T, class... Args> auto make(Args &&...args) {
    auto access = CurrentAccess::get();
    return NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
struct Fixture {
    AttributePtr g = make<AttributeReference>("g", duckdb::LogicalType::INTEGER, true);
    AttributePtr x = make<AttributeReference>("x", duckdb::LogicalType::INTEGER, true);
    AttributePtr y = make<AttributeReference>("y", duckdb::LogicalType::INTEGER, true);
    AttributePtr filter = make<AttributeReference>("f", duckdb::LogicalType::BOOLEAN, true);
    LogicalPlan::Ptr relation = make<LocalRelation>(LogicalPlan::Attributes{g, x, y, filter});
    RewriteDistinctAggregateBindings bindings;
    PlanningBorrow<const AggregateExpression> dx, dy, regular;
    explicit Fixture(lemo::NativePlanningConnection lease) {
        using Capture = QualifiedNative<lemo::NativePlanningConnection>;
        auto capture = qualify_native(lease); auto access = CurrentAccess::get();
        bindings.max = decltype(bindings.max)::make(access, capture,
            [](PlanningOwnerAccess &, const Capture &connection, const Expression::Ptr &child)
                    -> RewriteDistinctAggregateBindings::Function {
                return lemo::bind_native_max(*connection.get().get(), child);
            });
        bindings.first = decltype(bindings.first)::make(access, capture,
            [](PlanningOwnerAccess &, const Capture &connection, const Expression::Ptr &child, bool ignore_nulls)
                    -> RewriteDistinctAggregateBindings::Function {
                return lemo::bind_native_first(*connection.get().get(), child, ignore_nulls);
            });
        bindings.equality = decltype(bindings.equality)::make(access, capture,
            [](PlanningOwnerAccess &access, const Capture &connection, const Expression::Ptr &left, const Expression::Ptr &right) {
                return access.cast<const EqualTo>(lemo::CatalystExpressionCompiler(*connection.get().get(), AttributeSeq({}))
                    .bind_equality(make<EqualTo>(left, right)));
            });
        dx = lemo::bind_native_max(*lease.get(), x)->to_aggregate_expression(true, filter);
        dy = lemo::bind_native_max(*lease.get(), y)->to_aggregate_expression(true);
        regular = lemo::bind_native_max(*lease.get(), x)->to_aggregate_expression();
    }
    auto input(bool filtered = true) {
        auto first = filtered ? dx : dx->aggregate_function()->to_aggregate_expression(true);
        return make<Aggregate>(Expression::Children{g}, Aggregate::AggregateList{g,
            make<Alias>(first, "dx"), make<Alias>(dy, "dy"), make<Alias>(regular, "regular")}, relation);
    }
};
template<class F> void with_fixture(F scenario) {
    duckdb::DuckDB db(nullptr); lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &access) {
        Fixture fixture(lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(db)));
        scenario(access, fixture);
    });
}

TEST(RewriteDistinctContracts, NativeBindingsProduceDisjointExpandAndPreserveResultIdentity) {
    with_fixture([](PlanningOwnerAccess &access, Fixture &f) {
        auto input = f.input(); auto rule = make<RewriteDistinctAggregates>(f.bindings);
        auto output = access.cast<const Aggregate>(rule->apply(input)); ASSERT_TRUE(output);
        auto inner = access.cast<const Aggregate>(output->child()); ASSERT_TRUE(inner);
        auto expand = access.cast<const Expand>(inner->child()); ASSERT_TRUE(expand);
        EXPECT_TRUE(output->resolved()); EXPECT_TRUE(inner->resolved()); EXPECT_TRUE(expand->resolved());
        EXPECT_EQ(expand->child(), f.relation); ASSERT_EQ(expand->projections().size(), 3u);
        ASSERT_EQ(expand->output().size(), 6u); // G, Dx, Dy, gid, filter, regular input
        EXPECT_EQ(expand->output()[0]->expr_id(), f.g->expr_id());
        EXPECT_FALSE(expand->output()[3]->nullable());
        EXPECT_NE(expand->output()[1]->expr_id(), f.x->expr_id());
        EXPECT_NE(expand->output()[1]->expr_id(), expand->output()[5]->expr_id());
        for (size_t row = 0; row < 3; ++row) {
            auto projection = expand->projections()[row]; ASSERT_EQ(projection.size(), 6u);
            auto gid = access.cast<const Literal>(projection[3]); ASSERT_TRUE(gid);
            EXPECT_EQ(gid->value().GetValue<int32_t>(), static_cast<int32_t>(row));
            EXPECT_EQ(projection[0], f.g);
            if (row == 0) {
                auto null_x = access.cast<const Literal>(projection[1]); ASSERT_TRUE(null_x);
                auto null_y = access.cast<const Literal>(projection[2]); ASSERT_TRUE(null_y);
                EXPECT_TRUE(null_x->value().IsNull()); EXPECT_TRUE(null_y->value().IsNull());
                EXPECT_EQ(projection[5], f.x);
            } else {
                auto null_regular = access.cast<const Literal>(projection[5]); ASSERT_TRUE(null_regular);
                EXPECT_TRUE(null_regular->value().IsNull());
                EXPECT_EQ(projection[row], row == 1 ? f.x : f.y);
            }
        }
        ASSERT_EQ(output->output().size(), input->output().size());
        for (size_t i = 0; i < output->output().size(); ++i)
            EXPECT_TRUE(output->output()[i]->fast_equals(*input->output()[i]));
        const std::vector<ExprId> ids{f.dx->result_id(), f.dy->result_id(), f.regular->result_id()};
        for (size_t i = 1; i < output->aggregate_expressions().size(); ++i) {
            auto alias = access.cast<const Alias>(output->aggregate_expressions()[i]); ASSERT_TRUE(alias);
            auto aggregate = access.cast<const AggregateExpression>(alias->child()); ASSERT_TRUE(aggregate);
            EXPECT_FALSE(aggregate->is_distinct());
            if (i < 3) EXPECT_EQ(aggregate->result_id(), ids[i - 1]);
            ASSERT_TRUE(aggregate->filter());
        }
        auto regular_alias = access.cast<const Alias>(inner->aggregate_expressions().back()); ASSERT_TRUE(regular_alias);
        auto inner_regular = access.cast<const AggregateExpression>(regular_alias->child()); ASSERT_TRUE(inner_regular);
        EXPECT_EQ(inner_regular->result_id(), f.regular->result_id());
        auto first = access.cast<const AggregateExpression>(access.cast<const Alias>(output->aggregate_expressions()[1])->child());
        EXPECT_TRUE(access.cast<const And>(*first->filter()));
        EXPECT_TRUE(rule->apply(output)->fast_equals(*output));
        EXPECT_TRUE(f.dx->is_distinct()); EXPECT_EQ(*f.dx->filter(), f.filter);
    });
}

TEST(RewriteDistinctContracts, SingleSemanticDistinctSetDoesNotRequireBindings) {
    with_fixture([](PlanningOwnerAccess &access, Fixture &f) {
        auto distinct = f.dx->aggregate_function()->to_aggregate_expression(true);
        auto input = make<Aggregate>(Expression::Children{f.g}, Aggregate::AggregateList{f.g,
            make<Alias>(distinct, "one"), make<Alias>(distinct, "two"), make<Alias>(f.regular, "regular")}, f.relation);
        auto rule = make<RewriteDistinctAggregates>();
        EXPECT_EQ(rule->apply(input), input);
        EXPECT_EQ(rule->apply(f.relation), f.relation);
        EXPECT_THROW(rule->apply(nullptr), std::invalid_argument);
    });
}

TEST(RewriteDistinctContracts, MissingAndIncompatibleNativeBindingsRejectRequiredRewrite) {
    with_fixture([](PlanningOwnerAccess &access, Fixture &f) {
        auto input = f.input();
        const auto rejected = [&](RewriteDistinctAggregateBindings bindings, const char *message) {
            try { make<RewriteDistinctAggregates>(bindings)->apply(input); FAIL() << "invalid binding accepted"; }
            catch (const std::logic_error &error) { EXPECT_NE(std::string(error.what()).find(message), std::string::npos); }
        };
        auto bindings = f.bindings; bindings.max = {}; rejected(bindings, "requires native Max binding");
        bindings = f.bindings; bindings.first = {}; rejected(bindings, "requires native First(ignoreNulls=true) binding");
        bindings = f.bindings; bindings.equality = {}; rejected(bindings, "requires native equality binding");
        bindings = f.bindings;
        bindings.max = decltype(bindings.max)::make(access, std::tuple<>{},
            [](PlanningOwnerAccess &, const std::tuple<> &, const Expression::Ptr &)
                    -> RewriteDistinctAggregateBindings::Function { return {}; });
        rejected(bindings, "received incompatible native aggregate binding");
        bindings = f.bindings;
        bindings.equality = decltype(bindings.equality)::make(access, std::tuple<>{},
            [](PlanningOwnerAccess &, const std::tuple<> &, const Expression::Ptr &left, const Expression::Ptr &right) {
                return make<EqualTo>(left, right); // fault: unbound, not a substitute native implementation
            });
        rejected(bindings, "received incompatible native equality binding");
        EXPECT_NO_THROW(make<RewriteDistinctAggregates>(f.bindings)->apply(input));
    });
}
} // namespace
int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
