#include "gtest_runner.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/common/query_trace.h"
#include "lemo/common/async_log.hpp"
#include <sstream>
#include <algorithm>
namespace {
namespace d = duckdb;
namespace c = lemo::catalyst;
namespace e = lemo::execution;
// Logging is asynchronous. Keep the redirected sink alive until all accepted
// records drain, outside the planning callback/owner lock.
struct CloneLogCapture {
    std::ostringstream output;
    std::streambuf *previous;
    CloneLogCapture() { lemo::drain_logging(); previous = std::clog.rdbuf(output.rdbuf()); }
    ~CloneLogCapture() { lemo::drain_logging(); std::clog.rdbuf(previous); }
    std::vector<std::string> records() {
        lemo::drain_logging();
        std::vector<std::string> result;
        std::istringstream lines(output.str());
        for (std::string line; std::getline(lines, line);)
            if (line.find("\"event\":\"native_region_clone\"") != std::string::npos) result.push_back(line);
        return result;
    }
};
struct CloneTraceDecision {
    int previous;
    explicit CloneTraceDecision(bool enabled) : previous(lemo_query_trace_exchange(enabled)) {}
    ~CloneTraceDecision() { lemo_query_trace_exchange(previous); }
};

TEST(NativeRegionCloneTrace, RegionCloneTraceCountsEachTopLevelCopyAndPreservesTraceOffBehavior) {
    CloneLogCapture capture;
    e::PlanningHeapHost heap;
    std::string expected_source_ids;
    heap.invoke([&](c::PlanningOwnerAccess &access) {
        auto key = c::NodeFactory<c::AttributeReference>::make(access, "key", d::LogicalType::BIGINT);
        auto logical = c::NodeFactory<c::LocalRelation>::make(access, c::LogicalPlan::Attributes{key});
        auto leaf = c::NodeFactory<e::EmptyRelationExec>::make(access, logical);
        auto condition = c::NodeFactory<c::Literal>::make(access, d::Value::BOOLEAN(true));
        auto filter = c::NodeFactory<e::FilterExec>::make(access, condition, leaf);
        auto project = c::NodeFactory<e::ProjectExec>::make(access, e::ProjectExec::NamedList{key}, filter);
        expected_source_ids = std::to_string(project->id()) + "," + std::to_string(filter->id()) + "," + std::to_string(leaf->id());
        {
            CloneTraceDecision trace(true);
            auto copy = lemo::clone_native_region(project);
            EXPECT_NE(copy, project);
            EXPECT_TRUE(copy->fast_equals(*project));
            EXPECT_NE(copy->children()[0], filter);
            auto subcopy = lemo::clone_native_region(filter);
            EXPECT_TRUE(subcopy->fast_equals(*filter));
        }
        {
            CloneTraceDecision trace(false);
            auto copy = lemo::clone_native_region(project);
            EXPECT_NE(copy, project);
            EXPECT_TRUE(copy->fast_equals(*project));
        }
    });
    heap.close();
    const auto records = capture.records();
    ASSERT_EQ(records.size(), 2U);
    EXPECT_NE(records[0].find("\"source_plan_ids\":\"" + expected_source_ids + "\""), std::string::npos);
    EXPECT_NE(records[0].find("\"copy_calls\":3"), std::string::npos);
    EXPECT_NE(records[1].find("\"copy_calls\":2"), std::string::npos);
    for (const auto &record : records) {
        EXPECT_NE(record.find("\"retained_boundaries\":0"), std::string::npos);
        EXPECT_NE(record.find("\"completed\":1"), std::string::npos);
        EXPECT_NE(record.find("\"ids_truncated\":0"), std::string::npos);
        EXPECT_NE(record.find("\"duration_ns\":"), std::string::npos);
    }
}

TEST(NativeRegionCloneTrace, RegionCloneTracePreservesMetricIdentityAndFailureScope) {
    CloneLogCapture capture;
    e::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &access) {
        CloneTraceDecision trace(true);
        EXPECT_THROW(lemo::clone_native_region({}), std::logic_error);
        auto logical = c::NodeFactory<c::LocalRelation>::make(access, c::LogicalPlan::Attributes{});
        auto leaf = c::NodeFactory<e::EmptyRelationExec>::make(access, logical);
        auto metrics = c::NodeFactory<e::CollectMetricsExec>::make(access, "observed", e::CollectMetricsExec::Metrics{}, leaf);
        EXPECT_EQ(lemo::clone_native_region(metrics), metrics);
    });
    heap.close();
    const auto records = capture.records();
    ASSERT_EQ(records.size(), 2U);
    EXPECT_NE(records[0].find("\"completed\":0"), std::string::npos);
    EXPECT_NE(records[0].find("\"copy_calls\":0"), std::string::npos);
    EXPECT_NE(records[1].find("\"completed\":1"), std::string::npos);
    EXPECT_NE(records[1].find("\"copy_calls\":0"), std::string::npos);
    EXPECT_NE(records[1].find("\"retained_boundaries\":1"), std::string::npos);
}

TEST(NativeRegionCloneTrace, RegionCloneTraceBoundsIdentityPayloadWithoutLosingCopyCount) {
    CloneLogCapture capture;
    e::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &access) {
        CloneTraceDecision trace(true);
        auto logical = c::NodeFactory<c::LocalRelation>::make(access, c::LogicalPlan::Attributes{});
        e::SparkPlan::Ptr root = c::NodeFactory<e::EmptyRelationExec>::make(access, logical);
        auto condition = c::NodeFactory<c::Literal>::make(access, d::Value::BOOLEAN(true));
        for (size_t i = 0; i < 260; ++i) root = c::NodeFactory<e::FilterExec>::make(access, condition, root);
        EXPECT_TRUE(lemo::clone_native_region(root)->fast_equals(*root));
    });
    heap.close();
    const auto records = capture.records();
    ASSERT_EQ(records.size(), 1U);
    EXPECT_NE(records[0].find("\"copy_calls\":261"), std::string::npos);
    EXPECT_NE(records[0].find("\"ids_truncated\":1"), std::string::npos);
    const std::string key = "\"source_plan_ids\":\"";
    const auto begin = records[0].find(key);
    ASSERT_NE(begin, std::string::npos);
    const auto start = begin + key.size();
    const auto end = records[0].find('"', start);
    ASSERT_NE(end, std::string::npos);
    const auto payload = records[0].substr(start, end - start);
    EXPECT_EQ(std::count(payload.begin(), payload.end(), ','), 255);

    EXPECT_NE(records[0].find("\"completed\":1"), std::string::npos);
}


} // namespace
int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
