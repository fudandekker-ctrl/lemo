#include "gtest_runner.hpp"
#include "native_worker_process.hpp"
#include "../../../../tests/native_fragment_binding_fixture.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/execution/native_scalar/native_scalar_eval_exec.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/spark_task/empty_relation.hpp"
#include "lemo/spark_task/unary.hpp"
#include <duckdb/parser/parser.hpp>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <memory>
#include <optional>

namespace {
using namespace lemo;
using namespace lemo::test::worker_process;
namespace d = duckdb;
namespace c = lemo::catalyst;
namespace e = lemo::execution;
using K = NativeScalarKernel;

fs::path worker_executable;
const NativeTaskSource input{1, "operands@1", {{1, "a", {}, true}, {2, "b", {}, true}}};

struct Policy {
    NativeQueryDialect dialect;
    bool ieee;
    bool strict;
};

void configure(d::Connection &connection, Policy policy) {
    NativeQuery query;
    query.dialect = policy.dialect;
    configure_native_query_dialect(connection, query);
    for (auto sql : {policy.ieee ? "SET SESSION ieee_floating_point_ops=true" :
                                   "SET SESSION ieee_floating_point_ops=false",
                     policy.strict ? "SET SESSION error_on_division_by_zero=true" :
                                     "SET SESSION error_on_division_by_zero=false"}) {
        auto result = connection.Query(sql);
        require(result && !result->HasError(), sql);
    }
}

NativeTaskFragment compile_configured_fragment(d::Connection &connection, std::optional<K> kernel) {
    freeze_native_binding_environment(connection);
    register_native_fragment_source(connection, {input.port, input.identity, {"a", "b"},
        {d::LogicalType::BIGINT, d::LogicalType::BIGINT}});

    // Raw callable tests exercise DuckDB overloads. SQL division also needs
    // Catalyst's guarded expression around that overload.
    const bool guarded = kernel == K::GuardedFloatingNull || kernel == K::GuardedFloatingError;
    const bool divide = guarded || kernel == K::FloatingIEEE || kernel == K::FloatingNull;
    d::Parser parser(*connection.context);
    parser.ParseQuery(divide ? "SELECT a::DOUBLE AS a, b::DOUBLE AS b FROM lemo_fragment_input_1()" :
                               "SELECT a, b FROM lemo_fragment_input_1()");
    auto plan = test::bind_fragment(connection, std::move(parser.statements.at(0)));
    auto output = input.schema;
    if (kernel) {
        const d::LogicalType type = divide ? d::LogicalType::DOUBLE : d::LogicalType::BIGINT;
        e::PlanningHeapHost heap;
        heap.invoke([&](c::PlanningOwnerAccess &access) {
            auto a = c::NodeFactory<c::AttributeReference>::make(access, "a", type, true);
            auto b = c::NodeFactory<c::AttributeReference>::make(access, "b", type, true);
            // The physical child supplies attribute identities only. The real
            // input below is the file-backed logical operator in plan.root.
            auto logical = c::NodeFactory<c::LocalRelation>::make(access, e::SparkPlan::Attributes{a, b});
            auto child = c::NodeFactory<e::EmptyRelationExec>::make(access, logical);
            if (guarded) {
                auto operation = c::NodeFactory<c::Divide>::make(access, a, b, native_division_mode(connection));
                auto expression = bind_native_binary_arithmetic(connection, operation);
                const auto selected = native_scalar_selection(*expression->function());
                require(selected && selected->logical_name == "DIVIDE" && selected->native_name == "main./" &&
                    selected->kernel == *kernel, "query selected an unexpected division kernel");
                auto answer = c::NodeFactory<c::Alias>::make(access, expression, "answer");
                auto project = c::NodeFactory<e::ProjectExec>::make(access,
                    e::ProjectExec::NamedList{a, b, answer}, child);
                plan.root = compile_native_project(connection, *project, std::move(plan.root), d::TableIndex(17000));
                return;
            }
            auto fn = bind_native_scalar_function(connection, "main", divide ? "/" : "%",
                {c::AnnotatedType(type), c::AnnotatedType(type)});
            const auto selected = native_scalar_selection(*fn);
            require(selected && selected->logical_name == (divide ? "DIVIDE" : "REMAINDER") &&
                selected->native_name == (divide ? "main./" : "main.%") && selected->kernel == *kernel,
                "unexpected physical UDF at planning");
            auto udf = c::NodeFactory<c::NativeScalarUDF>::make(access, selected->logical_name, fn, fn->result_type(),
                c::Expression::Children{a, b}, fn->deterministic());
            using Eval = e::native_scalar::NativeScalarEvalExec;
            auto eval = c::NodeFactory<Eval>::make(access, Eval::UDFs{udf},
                e::SparkPlan::Attributes{udf->result_attribute()}, child);
            uint64_t index = 17000;
            plan.root = compile_native_scalar_eval(connection, eval, std::move(plan.root),
                [&] { return d::TableIndex(index++); });
        });
        plan.names.emplace_back("answer");
        plan.types = plan.root->types;
        if (divide) output[0].type = output[1].type = {StorageTypeId::Double};
        output.push_back({3, "answer", output[0].type, true});
    }
    return native_task_fragment(serialize_native_fragment(connection, plan), {input}, std::move(output));
}

NativeTaskFragment compile_fragment(Policy policy, std::optional<K> kernel) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    configure(connection, policy);
    return compile_configured_fragment(connection, kernel);
}

NativeTaskFragment query_division(NativeQueryDialect dialect, std::optional<bool> ansi, K expected) {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    NativeQuery query;
    query.dialect = dialect;
    query.spark_ansi = ansi;
    configure_native_query_dialect(connection, query);
    return compile_configured_fragment(connection, expected);
}

NativeTaskFragment region(Policy source, const NativeTaskFragment &udf) {
    NativeExecutionRegionNode producer{1, compile_fragment(source, std::nullopt), {{1, 0, 1}}};
    NativeExecutionRegionNode consumer{2, udf, {{1, 1, 0}}};
    return make_native_region_base({{producer, consumer}, {{0, 2}}}, {input})->fragment();
}

class NativeUdfRetry : public testing::Test {
protected:
    fs::path root;
    std::unique_ptr<DuckDBExecutor> oracle;
    std::unique_ptr<Worker> first, second;

    void SetUp() override {
        auto pattern = (fs::temp_directory_path() / "lemo-udf-retry-XXXXXX").string();
        const auto directory = ::mkdtemp(pattern.data());
        ASSERT_NE(directory, nullptr);
        root = directory;
        oracle = std::make_unique<DuckDBExecutor>((root / "spill").string());
        oracle->query("COPY (SELECT a::BIGINT AS a, b::BIGINT AS b FROM "
            "(VALUES (7,2), (7,0), (NULL,0), (7,NULL)) t(a,b)) TO " +
            sql_string((root / "operands.parquet").string()) + " (FORMAT PARQUET)");
        first = std::make_unique<Worker>(worker_executable, root / "first");
        second = std::make_unique<Worker>(worker_executable, root / "second");
        ASSERT_NE(first->incarnation, second->incarnation);
    }

    void TearDown() override {
        second.reset();
        first.reset();
        oracle.reset();
        if (HasFailure()) std::cerr << "UDF retry evidence: " << root << '\n';
        else if (!root.empty()) fs::remove_all(root);
    }

    RemoteTask request(uint32_t stage, NativeTaskFragment fragment) const {
        return task(root, "udf-retry", stage, std::move(fragment),
            {{{}, 0, "file://" + (root / "operands.parquet").string()}}, {{}});
    }

    void verify_result(const Worker &worker, const RemoteTask &attempt, d::Value normal, d::Value zero) {
        SCOPED_TRACE(remote_task_key(attempt.spec.identity));
        NetworkClient client(worker.endpoint, 1000);
        client.submit(worker.incarnation, attempt);
        const auto result = success(worker, attempt);
        ASSERT_EQ(result.outputs.size(), 1U);
        ASSERT_EQ(result.outputs.front().rows, 4U);
        const auto path = root / (remote_task_key(attempt.spec.identity) + ".parquet");
        client.download(key(result), result.outputs.front().bytes, path);
        const auto type = normal.type();
        const auto value = [&](int n) {
            return type == d::LogicalType::DOUBLE ? d::Value::DOUBLE(n) : d::Value::BIGINT(n);
        };
        const d::Value missing(type);
        const d::Value expected[][3] = {
            {value(7), value(0), zero},
            {value(7), value(2), normal},
            {value(7), missing, missing},
            {missing, value(0), missing}
        };
        size_t row = 0;
        oracle->query("SELECT a,b,answer FROM read_parquet(" + sql_string(path.string()) +
            ") ORDER BY a NULLS LAST, b NULLS LAST", [&](duckdb_data_chunk data) {
            auto &chunk = *reinterpret_cast<d::DataChunk *>(data);
            for (size_t i = 0; i < chunk.size(); ++i, ++row) {
                require(row < 4, "unexpected extra output row");
                for (size_t column = 0; column < 3; ++column) {
                    SCOPED_TRACE(testing::Message() << "row " << row << ", column " << column);
                    const auto actual = chunk.GetValue(column, i);
                    EXPECT_EQ(actual.type(), type);
                    EXPECT_TRUE(d::Value::NotDistinctFrom(actual, expected[row][column]))
                        << actual.ToString() << " vs " << expected[row][column].ToString();
                }
            }
            return true;
        });
        EXPECT_EQ(row, 4U);
    }

    void verify_remainder(const Worker &worker, const RemoteTask &attempt) {
        verify_result(worker, attempt, d::Value::BIGINT(1), d::Value(d::LogicalType::BIGINT));
    }

    void verify_failure(const Worker &worker, const RemoteTask &attempt, const char *reason, bool arithmetic) {
        SCOPED_TRACE(remote_task_key(attempt.spec.identity));
        NetworkClient client(worker.endpoint, 1000);
        client.submit(worker.incarnation, attempt);
        const auto status = await(worker, attempt.spec.identity);
        ASSERT_EQ(status.state, "failed") << status.detail();
        EXPECT_FALSE(status.result);
        EXPECT_EQ(status.executions, 1U);
        ASSERT_TRUE(status.failure);
        EXPECT_EQ(status.failure->category, TaskFailureCategory::Execution);
        EXPECT_NE(status.detail().find(reason), std::string::npos) << status.detail();
        ASSERT_TRUE(status.failure->engine);
        const auto &engine = *status.failure->engine;
        EXPECT_EQ(engine.engine, "duckdb");
        EXPECT_EQ(engine.version, DuckDBExecutor::version());
        if (arithmetic) {
            EXPECT_EQ(engine.code, DUCKDB_ERROR_INVALID_INPUT);
        } else {
            // The executor wraps the environment guard's invalid_argument
            // during plan restoration, before DuckDB evaluates any row.
            EXPECT_EQ(engine.phase, EngineErrorPhase::Prepare);
            EXPECT_FALSE(engine.code.has_value());
        }
        try {
            client.download(remote_task_key(attempt.spec.identity) + output_suffix(0, 0), 1, root / "unexpected");
            FAIL() << "failed attempt published an artifact";
        } catch (const NetworkError &error) {
            EXPECT_EQ(std::string(error.what()).find("unknown or retired artifact"), 0U) << error.what();
        }
    }
};

constexpr Policy spark{NativeQueryDialect::Spark401V1, false, false};
constexpr Policy baseline{NativeQueryDialect::Unspecified, false, false};

TEST_F(NativeUdfRetry, CancelThenReplayNullableRemainderOnBothWorkers) {
    auto attempt = request(1, region(spark, compile_fragment(spark, K::IntegralNull)));
    NetworkClient client(first->endpoint, 1000);
    ASSERT_TRUE(client.cancel(first->incarnation, attempt.spec.identity));
    client.submit(first->incarnation, attempt);
    const auto cancelled = await(*first, attempt.spec.identity);
    ASSERT_EQ(cancelled.state, "cancelled");
    ASSERT_EQ(cancelled.executions, 0U);
    ASSERT_FALSE(cancelled.result);
    attempt.spec.identity.attempt_id = 1;
    verify_remainder(*second, attempt);
    attempt.spec.identity.attempt_id = 2;
    verify_remainder(*first, attempt);
}

TEST_F(NativeUdfRetry, RecomputeAfterOriginalWorkerExitsBeforeDownload) {
    auto attempt = request(1, compile_fragment(spark, K::IntegralNull));
    NetworkClient client(first->endpoint, 1000);
    client.submit(first->incarnation, attempt);
    const auto result = success(*first, attempt);
    ASSERT_EQ(result.outputs.at(0).rows, 4U);
    ASSERT_TRUE(first->stop());
    attempt.spec.identity.attempt_id = 1;
    verify_remainder(*second, attempt);
}

TEST_F(NativeUdfRetry, StrictRemainderFailsOnBothWorkersWithoutPoisoningNullableRetry) {
    const Policy strict{spark.dialect, false, true};
    auto failing = request(1, compile_fragment(strict, K::IntegralError));
    auto valid = request(2, compile_fragment(spark, K::IntegralNull));
    verify_failure(*first, failing, "Division by zero", true);
    verify_remainder(*second, valid);
    failing.spec.identity.attempt_id = 1;
    valid.spec.identity.attempt_id = 1;
    verify_failure(*second, failing, "Division by zero", true);
    verify_remainder(*first, valid);
}

TEST_F(NativeUdfRetry, FloatingDivisionRetainsIeeeAcrossOppositeWorkerHistory) {
    const Policy ieee{baseline.dialect, true, false};
    auto infinity = request(1, compile_fragment(ieee, K::FloatingIEEE));
    auto nullable = request(2, compile_fragment(baseline, K::FloatingNull));
    const auto quotient = d::Value::DOUBLE(3.5);
    const auto inf = d::Value::DOUBLE(std::numeric_limits<double>::infinity());
    const d::Value missing(d::LogicalType::DOUBLE);
    verify_result(*first, infinity, quotient, inf);
    verify_result(*second, nullable, quotient, missing);
    infinity.spec.identity.attempt_id = 1;
    nullable.spec.identity.attempt_id = 1;
    verify_result(*second, infinity, quotient, inf);
    verify_result(*first, nullable, quotient, missing);
}

TEST_F(NativeUdfRetry, GuardedSqlDivisionSurvivesRetryAcrossOppositePolicies) {
    auto nullable = request(1, query_division(NativeQueryDialect::Spark401V1, false, K::GuardedFloatingNull));
    auto strict = request(2, query_division(NativeQueryDialect::Spark401V1, true, K::GuardedFloatingError));
    auto pg = request(3, query_division(NativeQueryDialect::Postgres174V1, std::nullopt, K::GuardedFloatingError));
    const auto normal = d::Value::DOUBLE(3.5);
    const d::Value missing(d::LogicalType::DOUBLE);
    verify_result(*first, nullable, normal, missing);
    verify_failure(*second, strict, "Division by zero", true);
    verify_failure(*first, pg, "Division by zero", true);
    nullable.spec.identity.attempt_id = strict.spec.identity.attempt_id = pg.spec.identity.attempt_id = 1;
    verify_result(*second, nullable, normal, missing);
    verify_failure(*first, strict, "Division by zero", true);
    verify_failure(*second, pg, "Division by zero", true);
}

TEST_F(NativeUdfRetry, RejectMixedRegionDialectsThenAcceptConsistentRegion) {
    const auto udf = compile_fragment(spark, K::IntegralNull);
    auto mixed = request(1, region(baseline, udf));
    verify_failure(*first, mixed, "mixed execution environments", false);
    mixed.spec.identity.attempt_id = 1;
    verify_failure(*second, mixed, "mixed execution environments", false);
    verify_remainder(*second, request(2, region(spark, udf)));
}

TEST_F(NativeUdfRetry, PostgresRetriesAndRejectsUnmarkedInputWithTheSameBackendMode) {
    const Policy pg{NativeQueryDialect::Postgres174V1, false, false};
    const auto udf = compile_fragment(pg, K::IntegralNull);
    auto valid = request(1, region(pg, udf));
    auto mixed = request(2, region(baseline, udf));
    verify_remainder(*first, valid);
    verify_failure(*second, mixed, "mixed execution environments", false);
    valid.spec.identity.attempt_id = 1;
    mixed.spec.identity.attempt_id = 1;
    verify_remainder(*second, valid);
    verify_failure(*first, mixed, "mixed execution environments", false);
}

TEST_F(NativeUdfRetry, RejectMixedSparkKeyPoliciesBeforeReplay) {
    const Policy trimmed{NativeQueryDialect::Spark401RtrimV1, false, false};
    const auto udf = compile_fragment(trimmed, K::IntegralNull);
    auto mixed = request(1, region(spark, udf));
    auto valid = request(2, region(trimmed, udf));
    verify_failure(*first, mixed, "mixed execution environments", false);
    verify_remainder(*second, valid);
    ++mixed.spec.identity.attempt_id;
    ++valid.spec.identity.attempt_id;
    verify_failure(*second, mixed, "mixed execution environments", false);
    verify_remainder(*first, valid);
}

TEST_F(NativeUdfRetry, RejectMixedRegionDivisionPolicies) {
    const auto udf = compile_fragment(spark, K::IntegralNull);
    auto mixed = request(1, region({spark.dialect, false, true}, udf));
    verify_failure(*first, mixed, "mixed execution environments", false);
    mixed.spec.identity.attempt_id = 1;
    verify_failure(*second, mixed, "mixed execution environments", false);
    verify_remainder(*first, request(2, region(spark, udf)));
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    if (argc != 2) return 1;
    worker_executable = fs::canonical(argv[1]);
    return RUN_ALL_TESTS();
}
