#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/inject_runtime_filter.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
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
// Stop at the binding boundary. No aggregate, predicate, or executable plan
// can escape this test double. The BIGINT key only carries the expected type.
struct BindingRequest {
    std::optional<int64_t> rows;
    RuntimeBloomFilterSizing sizing;
};
class BindingProbe final : public RuntimeFilterBackend {
    struct GCArgs { bool inspect; };
    friend struct NodeFactory<BindingProbe>;
    static GCArgs prepare(PlanningOwnerAccess &, bool inspect) { return {inspect}; }
    const bool inspect_;
public:
    mutable unsigned requests = 0;
    BindingProbe(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : RuntimeFilterBackend(access), inspect_(args.inspect) {}
    bool can_bind_pair(Expression::Ptr, Expression::Ptr) const override {
        ++requests;
        return inspect_;
    }
    Expression::Ptr bind_hash64(Expression::Ptr key) const override { return key; }
    PlanningBorrow<const AggregateFunction> bind_bloom_aggregate(Expression::Ptr, std::optional<int64_t> rows,
                                                                const RuntimeBloomFilterSizing &sizing) const override {
        throw BindingRequest{rows, sizing};
    }
    Expression::Ptr bind_might_contain(Expression::Ptr, Expression::Ptr) const override {
        throw std::logic_error("binding probe cannot create a predicate");
    }
    std::optional<Expression::Ptr> application_key(Expression::Ptr) const override { return {}; }
};
LogicalPlan::Ptr selective_join() {
    auto scan = make<Range>(0, 100, 1, std::optional<int32_t>{2});
    auto build = make<Range>(0, 10, 1, std::optional<int32_t>{2});
    auto key = build->output().at(0);
    auto filtered = make<Filter>(make<EqualTo>(key, make<Literal>(duckdb::Value::BIGINT(4))), build);
    return make<Join>(scan, filtered, make<Inner>(), make<EqualTo>(scan->output().at(0), key));
}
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
        EXPECT_TRUE(conf->runtime_filter_bloom_filter_enabled());
        EXPECT_EQ(conf->runtime_filter_number_threshold(), 10);
        EXPECT_EQ(conf->runtime_filter_creation_side_threshold(), 10LL << 20);
        EXPECT_EQ(conf->runtime_bloom_filter_application_side_scan_size_threshold(), 10LL << 30);
        EXPECT_EQ(conf->runtime_bloom_filter_expected_num_items(), 1000000);
        EXPECT_EQ(conf->runtime_bloom_filter_max_num_items(), 4000000);
        EXPECT_EQ(conf->runtime_bloom_filter_num_bits(), 8388608);
        EXPECT_EQ(conf->runtime_bloom_filter_max_num_bits(), 67108864);
        conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.creationSideThreshold", "32MB");
        conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.applicationSideScanSizeThreshold", "0");
        conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.expectedNumItems", "7");
        conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.maxNumItems", "11");
        conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.numBits", "64");
        conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.maxNumBits", "128");
        EXPECT_EQ(conf->runtime_filter_creation_side_threshold(), 32LL << 20);
        EXPECT_EQ(conf->runtime_bloom_filter_application_side_scan_size_threshold(), 0);
        EXPECT_EQ(conf->runtime_bloom_filter_expected_num_items(), 7);
        EXPECT_EQ(conf->runtime_bloom_filter_max_num_items(), 11);
        EXPECT_EQ(conf->runtime_bloom_filter_num_bits(), 64);
        EXPECT_EQ(conf->runtime_bloom_filter_max_num_bits(), 128);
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
TEST(RuntimeFilterOptional, EligibleScanAndBuildHaveInclusiveIndependentThresholds) {
    with_fixture([](Fixture &, auto conf) {
        conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold", "-1");
        auto plan = selective_join();
        auto probe = make<BindingProbe>(false);
        auto rule = make<InjectRuntimeFilter>(probe);
        const auto check = [&](int scan, int build, int limit, bool enabled, unsigned expected) {
            conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.enabled", enabled ? "true" : "false");
            conf->set_conf_string("spark.sql.optimizer.runtimeFilter.number.threshold", std::to_string(limit));
            conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.applicationSideScanSizeThreshold", std::to_string(scan));
            conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.creationSideThreshold", std::to_string(build));
            const auto before = probe->requests;
            EXPECT_EQ(rule->apply(plan), plan);
            EXPECT_EQ(probe->requests - before, expected);
        };
        check(800, 80, 1, true, 1);
        check(801, 80, 1, true, 0);
        check(800, 79, 1, true, 0);
        check(800, 80, 0, true, 0);
        check(800, 80, 1, false, 0);
        check(800, 80, 1, true, 1);
        EXPECT_EQ(make<InjectRuntimeFilter>()->apply(plan), plan);
    });
}
TEST(RuntimeFilterOptional, RefusedPairDoesNotConsumeTheNextJoinsBudget) {
    with_fixture([](Fixture &, auto conf) {
        conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold", "-1");
        conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.applicationSideScanSizeThreshold", "800");
        conf->set_conf_string("spark.sql.optimizer.runtimeFilter.number.threshold", "1");
        auto probe = make<BindingProbe>(false);
        auto rule = make<InjectRuntimeFilter>(probe);
        auto plan = make<Join>(selective_join(), selective_join(), make<Cross>(), std::optional<Expression::Ptr>{});
        EXPECT_EQ(rule->apply(plan), plan);
        EXPECT_EQ(probe->requests, 2u);
    });
}
TEST(RuntimeFilterOptional, AggregateBindingReceivesSizingAndOnlyKnownPositiveRowCounts) {
    with_fixture([](Fixture &, auto conf) {
        conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold", "-1");
        conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.applicationSideScanSizeThreshold", "800");
        conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.expectedNumItems", "7");
        conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.maxNumItems", "11");
        conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.numBits", "64");
        conf->set_conf_string("spark.sql.optimizer.runtime.bloomFilter.maxNumBits", "128");
        for (const bool cbo : {false, true}) {
            StatisticsOptions statistics;
            statistics.cbo_enabled = cbo;
            auto rule = make<InjectRuntimeFilter>(make<BindingProbe>(true), statistics);
            try {
                rule->apply(selective_join());
                FAIL() << "eligible pair did not reach aggregate binding";
            } catch (const BindingRequest &request) {
                EXPECT_EQ(request.rows, cbo ? std::optional<int64_t>{1} : std::nullopt);
                EXPECT_EQ(request.sizing.expected_num_items, 7);
                EXPECT_EQ(request.sizing.max_num_items, 11);
                EXPECT_EQ(request.sizing.num_bits, 64);
                EXPECT_EQ(request.sizing.max_num_bits, 128);
            }
        }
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
