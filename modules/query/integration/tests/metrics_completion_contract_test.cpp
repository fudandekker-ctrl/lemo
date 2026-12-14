#include "gtest_runner.hpp"
#include "../../../../tests/native_fragment_binding_fixture.hpp"
#include "../../execution/tests/native_query_services_fixture.hpp"
#include "lemo/cli/metrics_completion.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/metrics.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/rdd/thread_context.hpp"
#include "lemo/spark_task/metrics.hpp"
#include <duckdb/parser/parser.hpp>
#include <algorithm>

namespace {
using namespace lemo;
namespace e = execution;
namespace d = duckdb;
struct CompletionInput {
    TaskSpec spec;
    ResultManifest result;
    std::vector<e::metric::SQLMetric::Ptr> counters;
};
CompletionInput completion_input(bool with_metrics=true) {
    CompletionInput input;
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread=util::ThreadContext::bind_root();
        test::native_query::SparkHost context;
        d::DuckDB database(nullptr);
        d::Connection connection(database);
        NativeTaskSource source{1,"metrics-contract-input",{{1,"k",{TypeKind::BigInt},true}}};
        register_native_fragment_source(connection,native_source_definition(source));
        d::Parser parser(*connection.context);
        parser.ParseQuery("SELECT k FROM lemo_fragment_input_1()");
        auto owned=test::bind_fragment(connection,std::move(parser.statements.at(0)));
        if (with_metrics) for (unsigned i=0;i<2;++i) {
            auto counter=e::metric::SQLMetrics::create_metric(context,"rows-"+std::to_string(i));
            auto binding=bind_native_output_rows_metric(connection,counter);
            input.result.metrics.push_back({counter->id(),counter->native_row_count_identity(),true,{},{},{}});
            owned.root=d::make_uniq<LogicalMetricsFilter>(std::move(binding),std::move(owned.root));
            counter->add(10+int64_t(i));
            input.counters.push_back(std::move(counter));
        }
        // Frozen, actually bound fragment and zero-state receipts only. No
        // input, output or metric state file is created or read by this UT.
        input.spec.native_fragment=native_task_fragment(serialize_native_fragment(connection,owned),{source},source.schema);
    });
    heap.close();
    input.spec.identity={"metrics-contract",1,0,0};
    input.spec.inputs={TaskInput{"/contract-only/not-read/input.parquet",0}};
    input.spec.input_ports={{1,{0}}};
    input.spec.output_directory="/contract-only/not-written/output";
    input.spec.output_ports={{0,OutputLayout::Single,1,0,0}};
    input.result.identity=input.spec.identity;
    input.result.outputs={{0,"/contract-only/not-written/output/part.parquet",0,0}};
    return input;
}

TEST(MetricsCompletionContract, NoMetricsStillValidateTaskAndReceipt) {
    auto input=completion_input(false);
    e::MetricsCompletion gate;
    EXPECT_FALSE(gate.prepare(input.spec,input.result,true));
    auto wrong=input.result; ++wrong.identity.attempt_id;
    try { gate.prepare(input.spec,wrong,true); FAIL() << "foreign receipt accepted"; }
    catch (const std::runtime_error &error) { EXPECT_STREQ(error.what(), "task protocol: result identity mismatch"); }
    wrong=input.result; wrong.outputs.clear();
    try { gate.prepare(input.spec,wrong,false); FAIL() << "incomplete receipt accepted"; }
    catch (const std::runtime_error &error) { EXPECT_STREQ(error.what(), "task protocol: incomplete result ports/partitions"); }
    EXPECT_FALSE(gate.prepare(input.spec,input.result,false));
}

TEST(MetricsCompletionContract, PreparationDoesNotReserveAttemptAndCommitRejectsConflictingReceipt) {
    auto input=completion_input();
    e::MetricsCompletion gate({},input.counters);
    auto original=gate.prepare(input.spec,input.result,false);
    auto reversed=input.result; std::reverse(reversed.metrics.begin(),reversed.metrics.end());
    auto competing=gate.prepare(input.spec,reversed,false);
    ASSERT_TRUE(original); ASSERT_TRUE(competing);
    EXPECT_EQ(input.counters[0]->value(),10); EXPECT_EQ(input.counters[1]->value(),11);
    EXPECT_TRUE(competing()); EXPECT_TRUE(competing());
    EXPECT_THROW(original(),std::logic_error);
    EXPECT_THROW(gate.prepare(input.spec,input.result,false),std::logic_error);
    EXPECT_TRUE(gate.prepare(input.spec,reversed,false)());
    EXPECT_EQ(input.counters[0]->value(),10); EXPECT_EQ(input.counters[1]->value(),11);
}

TEST(MetricsCompletionContract, DiscardedPreparationAndResultVersusMapRetryUseDifferentFences) {
    for (bool source_result : {false,true}) {
        auto input=completion_input();
        e::MetricsCompletion gate({},input.counters);
        { auto discarded=gate.prepare(input.spec,input.result,source_result); ASSERT_TRUE(discarded); }
        auto reversed=input.result; std::reverse(reversed.metrics.begin(),reversed.metrics.end());
        EXPECT_TRUE(gate.prepare(input.spec,reversed,source_result)());
        ++input.spec.identity.attempt_id; input.result.identity=input.spec.identity;
        reversed.identity=input.spec.identity;
        EXPECT_TRUE(gate.prepare(input.spec,input.result,source_result)());
        if (source_result) EXPECT_TRUE(gate.prepare(input.spec,reversed,true)());
        else EXPECT_THROW(gate.prepare(input.spec,reversed,false),std::logic_error);
        EXPECT_EQ(input.counters[0]->value(),10); EXPECT_EQ(input.counters[1]->value(),11);
    }
}

TEST(MetricsCompletionContract, PreparedCommitRetainsCanonicalOwnersAfterGateDestruction) {
    auto input=completion_input();
    std::weak_ptr<e::metric::SQLMetric> first=input.counters[0], second=input.counters[1];
    std::function<bool()> commit;
    {
        e::MetricsCompletion gate({},input.counters);
        commit=gate.prepare(input.spec,input.result,true);
        input.counters.clear();
    }
    EXPECT_FALSE(first.expired()); EXPECT_FALSE(second.expired());
    ASSERT_TRUE(commit); EXPECT_TRUE(commit()); EXPECT_TRUE(commit());
    commit={};
    EXPECT_TRUE(first.expired()); EXPECT_TRUE(second.expired());
}
}

int main(int argc,char **argv) {
    lemo::test::initialize_googletest(argc,argv);
    return RUN_ALL_TESTS();
}
