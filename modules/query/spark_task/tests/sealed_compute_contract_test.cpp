#include "gtest_runner.hpp"
#include "../../../../tests/native_fragment_binding_fixture.hpp"
#include "lemo/spark_task/native_rdd_compute.hpp"
#include "lemo/spark_task/native_rdd_services.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/executor/executor.hpp"
#include <duckdb.hpp>
#include <duckdb/parser/parser.hpp>

namespace {
namespace d = duckdb;
using Compute = lemo::NativeRDDSealedCompute;
class SealedComputeContract : public ::testing::Test {
protected:
    d::DuckDB database_{nullptr};
    d::Connection connection_{database_};
    const lemo::Schema schema_{{901, "k", {lemo::TypeKind::BigInt}, true}};
    std::shared_ptr<const lemo::TaskComputationBase> computation() {
        const lemo::NativeTaskSource source{1, "sealed-compute-source@3", {{41, "k", {lemo::TypeKind::BigInt}, true}}};
        lemo::register_native_fragment_source(connection_, lemo::native_source_definition(source));
        d::Parser parser(connection_.context->GetParserOptions());
        parser.ParseQuery("SELECT k FROM lemo_fragment_input_1()");
        auto plan = lemo::test::bind_fragment(connection_, std::move(parser.statements[0]));
        return lemo::finalize_native_task_fragment(lemo::serialize_native_fragment(connection_, plan), {source}, schema_);
    }
    template<class F> void refuses(F action, const char *reason) {
        try { action(); FAIL() << "expected refusal: " << reason; }
        catch (const std::invalid_argument &error) {
            EXPECT_NE(std::string(error.what()).find(reason), std::string::npos) << error.what();
        }
    }
};
class ComputeTask final : public lemo::TaskContextImpl {
public:
    ComputeTask() : TaskContextImpl(1, 0, 0, 700, 0, 1, {}, std::make_shared<lemo::LocalProperties>(), {}, {}, 1) {}
};
class PreflightServices final : public lemo::NativeRDDTaskServices {
public:
    mutable unsigned executor_calls = 0;
    std::shared_ptr<lemo::SparkContext> spark_context() const override { return {}; }
    std::unique_ptr<lemo::NativeRDDCompileSession> open_compile_session() const override {
        throw std::logic_error("preflight must not compile");
    }
    std::unique_ptr<lemo::DuckDBExecutor> create_executor(lemo::TaskContext &) const override {
        ++executor_calls;
        throw std::logic_error("preflight must not create an executor");
    }
    std::unique_ptr<lemo::NativeRDDInputLease> open_input_lease(
        const std::vector<std::string> &, std::shared_ptr<lemo::DuckDBExecutor>) const override {
        throw std::logic_error("preflight must not acquire inputs");
    }
};

TEST_F(SealedComputeContract, PreparationRequiresActualSourceLayoutAndRecipeAttestation) {
    const auto checked = computation();
    ASSERT_TRUE(checked);
    refuses([&] { Compute::prepare({}, Compute::Input::FixedSource, 1, schema_); }, "requires its sealed computation");
    refuses([&] { Compute::prepare(checked, static_cast<Compute::Input>(9), 1, schema_); }, "invalid native RDD direct input role");
    refuses([&] { Compute::prepare(checked, Compute::Input::None, 0, schema_); }, "fabricated external inputs");
    refuses([&] { Compute::prepare(checked, Compute::Input::FixedSource, 2, schema_); }, "actual single fixed source");
    auto wrong = schema_; wrong[0].name = "foreign";
    refuses([&] { Compute::prepare(checked, Compute::Input::FixedSource, 1, wrong); }, "direct output layout differs");
    refuses([&] { Compute::prepare(checked, Compute::Input::FixedSource, 1, schema_, 1); }, "explicit partition-domain attestation");
    const auto prepared = Compute::prepare(checked, Compute::Input::FixedSource, 1, schema_);
    ASSERT_TRUE(prepared);
    EXPECT_EQ(prepared->computation(), checked);
    EXPECT_EQ(prepared->input(), Compute::Input::FixedSource);
    EXPECT_EQ(prepared->source_port(), 1U);
    EXPECT_EQ(prepared->output_schema(), schema_);
    EXPECT_FALSE(prepared->region_recipe_partitions());
}

TEST_F(SealedComputeContract, TaskAndInputPreflightRejectsBeforeExecutorAcquisition) {
    const auto prepared = Compute::prepare(computation(), Compute::Input::FixedSource, 1, schema_);
    ComputeTask stack_task;
    refuses([&] { prepared->execute(stack_task, {}); }, "requires a shared TaskContext");
    auto live = std::make_shared<ComputeTask>();
    refuses([&] { prepared->execute(*live, {}); }, "requires actual task-local execution services");
    refuses([&] { prepared->execute(*live, {}, {}, {}, {}, {}, 0); }, "missing or foreign source Partition");
    auto services = std::make_shared<PreflightServices>();
    refuses([&] { prepared->execute(*live, services); }, "foreign input role");
    EXPECT_EQ(services->executor_calls, 0U);
    auto completed = std::make_shared<ComputeTask>();
    completed->mark_task_completed();
    refuses([&] { prepared->execute(*completed, services); }, "completed TaskContext");
    EXPECT_EQ(services->executor_calls, 0U);
}
}
