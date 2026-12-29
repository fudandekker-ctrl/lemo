#include "gtest_runner.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "lemo/cli/native_read_application.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/native_planning/fragment_read.hpp"
#include "lemo/query/query_error.hpp"
#include <algorithm>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>

namespace {
using namespace lemo;

// No file is opened. Compare the two compilers at the fixed-source boundary,
// before either a Result action or a Worker can supply missing information.
class NativeReadComparison : public testing::Test {
protected:
    const LogicalSchema fields{{17, "k", {LogicalTypeId::BigInt}, true},
                               {28, "v", {LogicalTypeId::BigInt}, true}};
    const StorageSchema expected{{1, "k", {StorageTypeId::BigInt}, true},
                                 {2, "a", {StorageTypeId::BigInt}, true},
                                 {3, "b", {StorageTypeId::BigInt}, true}};
    std::shared_ptr<NativePlanningRuntime> runtime = NativePlanningRuntime::create_native_safe();
    std::shared_ptr<NativeReadPlanningApplication> application = make_native_read_application(runtime);

    NativeQuery projection(const TableDefinition &table) const {
        auto query = test::scan_query_fixture("t", table);
        const auto key = test::query_column(query, 1, "k");
        const auto value = test::query_column(query, 1, "v");
        query.native_blocks.front().filter = comparison_expression(">", value, integer_expression(0));
        test::query_outputs(query, {{"k", key}, {"a", value}, {"b", value}});
        validate_native_query(query);
        return query;
    }

    NativeReadCompilationResult production(const NativeQuery &query, const TableCatalog &fixed) const {
        const auto prepared = prepare_native_read_query(query, 4, NativePlanningOptions{}, false, false, false);
        // Use the same storage boundary as ScopedQueryCompiler, never the
        // output of the fragment compiler or the test's expected schema.
        const auto storage = scalar_storage_schema(query.native_blocks.back().output_schema);
        return application->compile(query, fixed, prepared.conf, prepared.configure,
            prepared.identity, prepared.session, [] {}, storage);
    }

    static StorageSchema result_schema(const ExecutionPlan &plan) {
        const auto result = std::find_if(plan.stages.begin(), plan.stages.end(),
            [&](const PlanStage &stage) { return stage.id == plan.result_stage; });
        if (result == plan.stages.end()) throw std::logic_error("missing read result Stage");
        return stage_output_schema(*result, plan.result_port);
    }

    static void expect_inputs(const ExecutionPlan &plan, const std::multiset<std::string> &files) {
        // The fixture has only whole-file occurrences. Allow the compilers to
        // pack them differently, but check the reads bound to each source port.
        std::multiset<std::string> actual;
        size_t empty_inputs = 0;
        for (const auto &stage : plan.stages) {
            EXPECT_TRUE(stage.exchanges.empty());
            for (const auto &task : stage.tasks) for (const auto &port : task.input_ports) {
                if (port.kind != PartitionReadKind::Source) continue;
                for (auto index : port.inputs) {
                    const auto &input = task.inputs.at(index);
                    EXPECT_FALSE(input.producer || input.cache || input.shuffle);
                    EXPECT_FALSE(input.range);
                    if (input.empty) {
                        EXPECT_TRUE(input.uri.empty());
                        ++empty_inputs;
                    } else {
                        actual.insert(input.uri);
                    }
                }
            }
        }
        EXPECT_EQ(actual, files);
        EXPECT_EQ(empty_inputs, files.empty() ? 1u : 0u);
    }

    void compare(const TableDefinition &table, const std::multiset<std::string> &files,
            const StorageSchema &slots) const {
        const auto query = projection(table);
        const TableCatalog fixed{{"t", table}};
        const auto full = production(query, fixed);
        const auto direct = compile_fragment_read(query, fixed, *runtime, 4);
        ASSERT_TRUE(full.query.validation);
        ASSERT_TRUE(full.query.result_action_factory);
        ASSERT_NO_THROW(validate_plan(full.query));
        ASSERT_NO_THROW(validate_plan(direct));
        const auto storage = result_schema(full.query);
        const auto fragment = result_schema(direct);
        ASSERT_EQ(storage.size(), slots.size());
        ASSERT_EQ(fragment, slots);
        ASSERT_EQ(full.result.bindings.size(), slots.size());
        ASSERT_EQ(full.result.columns.size(), slots.size());
        ASSERT_EQ(full.public_schema.fields.size(), slots.size());
        ASSERT_EQ(full.output_expr_ids.size(), slots.size());
        // The branch returns EP only. Its public order comes from the input
        // query, while the production adapter has an explicit slot mapping.
        for (size_t i = 0; i < slots.size(); ++i) {
            SCOPED_TRACE(i);
            const auto &binding = full.result.bindings[i];
            const auto &column = full.result.columns[i];
            const auto &field = full.public_schema.fields[i];
            ASSERT_EQ(binding.target_ordinal, i);
            ASSERT_LT(binding.source_ordinal, storage.size());
            EXPECT_EQ(binding.value, column.value);
            EXPECT_EQ(storage[binding.source_ordinal], fragment[i]);
            EXPECT_EQ(column.name, slots[i].name);
            EXPECT_EQ(field.name, slots[i].name);
            EXPECT_EQ(field.nullable, slots[i].nullable);
            EXPECT_EQ(column.nullable, field.nullable);
            EXPECT_TRUE(field.data_type.EqualsIncludingCollation(decode_duckdb_type(slots[i].type)));
            EXPECT_TRUE(column.type.EqualsIncludingCollation(field.data_type));
        }
        {
            SCOPED_TRACE("production");
            expect_inputs(full.query, files);
        }
        {
            SCOPED_TRACE("fragment");
            expect_inputs(direct, files);
        }
    }
};

TEST_F(NativeReadComparison, FilteredProjectionKeepsBothAliasesAndBothFiles) {
    const TableDefinition table({"/fixed/a.parquet", "/fixed/b.parquet"}, fields);
    compare(table, {"file:///fixed/a.parquet", "file:///fixed/b.parquet"}, expected);
}

TEST_F(NativeReadComparison, RepeatedFileOccurrenceIsNotDeduplicated) {
    const TableDefinition table({"/fixed/a.parquet", "/fixed/a.parquet"}, fields);
    compare(table, {"file:///fixed/a.parquet", "file:///fixed/a.parquet"}, expected);
}

TEST_F(NativeReadComparison, TypedEmptySourceKeepsTheDeclaredOutput) {
    TableDefinition table({}, fields);
    table.empty_source = true;
    compare(table, {}, expected);
}

TEST_F(NativeReadComparison, RequiredStringKeyRemainsDistinctFromNullableValues) {
    auto schema = fields;
    schema[0] = {17, "k", {LogicalTypeId::Varchar}, false};
    auto slots = expected;
    slots[0] = {1, "k", {StorageTypeId::Varchar}, false};
    const TableDefinition table({"/fixed/typed.parquet"}, schema);
    compare(table, {"file:///fixed/typed.parquet"}, slots);
}

TEST_F(NativeReadComparison, StaleFieldIdentityFailsAtSourceBinding) {
    const TableDefinition table({"/fixed/original.parquet"}, fields);
    ASSERT_NO_FATAL_FAILURE(compare(table, {"file:///fixed/original.parquet"}, expected));
    const auto query = projection(table);
    TableCatalog stale{{"t", table}};
    stale.at("t").schema.front().id = 42;
    try {
        (void)production(query, stale);
        FAIL() << "production accepted a replaced field";
    } catch (const ClusterQueryError &error) {
        EXPECT_EQ(error.sqlstate, "0A000");
        EXPECT_NE(std::string(error.what()).find("source_binding/stale_source_signature"), std::string::npos);
    }
    try {
        (void)compile_fragment_read(query, stale, *runtime, 4);
        FAIL() << "fragment compiler accepted a replaced field";
    } catch (const NativeQueryPlanningError &error) {
        EXPECT_EQ(error.phase, "source_binding");
        EXPECT_EQ(error.code, "stale_source_signature");
    }
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    lemo::install_native_planning_sql_conf_runtime(lemo::internal::config::SystemProvider([](const std::string &key) {
        return lemo::internal::config::EnvProvider{}.get(key);
    }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
    return RUN_ALL_TESTS();
}
