#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/inject_runtime_filter.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/execution/planning_heap.hpp"

namespace {
using namespace lemo::catalyst;
template<class T, class... Args> auto make(Args &&...args) {
    auto access = CurrentAccess::get();
    return NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
// A tripwire for optional gates only. Supplies no hash/Bloom implementation.
class RejectBackend final : public RuntimeFilterBackend {
    struct GCArgs {};
    friend struct NodeFactory<RejectBackend>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    RejectBackend(PlanningOwnerAccess &access, GCArgs &&) noexcept : RuntimeFilterBackend(access) {}
    bool can_bind_pair(Expression::Ptr, Expression::Ptr) const override { throw std::logic_error("unexpected native filter pair request"); }
    Expression::Ptr bind_hash64(Expression::Ptr) const override { throw std::logic_error("unexpected hash binding"); }
    PlanningBorrow<const AggregateFunction> bind_bloom_aggregate(Expression::Ptr, std::optional<int64_t>, const RuntimeBloomFilterSizing &) const override {
        throw std::logic_error("unexpected Bloom binding");
    }
    Expression::Ptr bind_might_contain(Expression::Ptr, Expression::Ptr) const override { throw std::logic_error("unexpected membership binding"); }
    std::optional<Expression::Ptr> application_key(Expression::Ptr) const override { throw std::logic_error("unexpected membership inspection"); }
};
struct Fixture {
    AttributePtr a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER, true);
    AttributePtr b = make<AttributeReference>("b", duckdb::LogicalType::INTEGER, true);
    LogicalPlan::Ptr left = make<LocalRelation>(LogicalPlan::Attributes{a});
    LogicalPlan::Ptr right = make<LocalRelation>(LogicalPlan::Attributes{b});
    PlanningBorrow<const Join> join = make<Join>(left, right, make<Inner>(), make<EqualTo>(a, b));
};
template<class F> void with_fixture(F scenario) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        auto conf = std::make_shared<lemo::sql::internal::SQLConf>();
        lemo::sql::internal::SQLConf::ExistingScope scope(conf);
        Fixture fixture; scenario(fixture, conf);
    });
}
TEST(RuntimeFilterOptional, MissingNativeBackendKeepsExactPlanAcrossConfigurationValues) {
    with_fixture([](Fixture &f, auto conf) {
        auto rule = make<InjectRuntimeFilter>();
        for (const char *enabled : {"true", "false"}) {
            conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.enabled", enabled);
            for (const char *limit : {"0", "1", "10"}) {
                conf->set_conf_string("spark.sql.optimizer.runtimeFilter.number.threshold", limit);
                EXPECT_EQ(rule->apply(f.join), f.join);
                EXPECT_EQ(rule->apply(f.left), f.left);
            }
        }
        EXPECT_EQ(f.join->left(), f.left); EXPECT_EQ(f.join->right(), f.right);
        EXPECT_EQ(f.join->output(), (LogicalPlan::Attributes{f.a, f.b}));
    });
}
TEST(RuntimeFilterOptional, DisabledAndCorrelatedGatesDoNotRequestNativeKernels) {
    with_fixture([](Fixture &f, auto conf) {
        auto rule = make<InjectRuntimeFilter>(make<RejectBackend>());
        conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.enabled", "false");
        EXPECT_EQ(rule->apply(f.join), f.join);
        conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.enabled", "true");
        auto correlated = make<Subquery>(f.join, true);
        EXPECT_EQ(rule->apply(correlated), correlated);
    });
}
TEST(RuntimeFilterOptional, NullInputRejectedBeforeOptionalConfigurationFallback) {
    with_fixture([](Fixture &, auto conf) {
        auto rule = make<InjectRuntimeFilter>();
        for (const char *enabled : {"true", "false"}) {
            conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.enabled", enabled);
            try { rule->apply(nullptr); FAIL() << "null input accepted"; }
            catch (const std::invalid_argument &error) { EXPECT_STREQ(error.what(), "null InjectRuntimeFilter input"); }
        }
    });
}
} // namespace
int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
