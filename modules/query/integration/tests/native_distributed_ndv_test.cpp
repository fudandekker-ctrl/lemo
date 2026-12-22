#include "gtest_runner.hpp"
#include "lemo/common/ndv.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "lemo/cli/metadata_maintenance.hpp"
#include <cerrno>
#include <chrono>
#include <fcntl.h>
#include <fstream>
#include <signal.h>
#include <spawn.h>
#include <sys/wait.h>
#include <thread>
#include <duckdb/common/types/data_chunk.hpp>
#include "../../../../tests/support/semantic_call_site.hpp"
#include "../../../../tests/support/shared_worker_fixture.hpp"
#include <functional>
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include <cstdlib>
#include <unistd.h>
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "../../execution/tests/native_query_services_fixture.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/spark_task/aggregate.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/duckdb/types.hpp"
#include <algorithm>
#include <iostream>
#include <map>
#include <set>
#include <memory>
#include <string>
#include <vector>
extern char **environ;
namespace {
using namespace lemo;
std::string metadata_binary;
namespace c = catalyst;
namespace e = execution;
namespace p = physical;
namespace d = duckdb;
namespace fs = std::filesystem;
using test::native_query::make;
using Services = test::native_query::PlanningServices;

struct Directory {
    fs::path path;
    bool success = false;
    Directory() {
        auto text = (fs::temp_directory_path() / "lemo-ndv-rdd-XXXXXX").string();
        if (!mkdtemp(text.data())) throw std::runtime_error("NDV fixture directory");
        path = text;
    }
    ~Directory() {
        std::error_code error;
        if (success) fs::remove_all(path, error);
        if (!success || error) std::cerr << "NDV fixture retained: " << path<<'\n';
    }
};
// Real query runtime, each helper owns a distinct binding connection. No Task
// executor/lease provider is installed on this Master compilation path.
class Hints final : public c::HintErrorHandler {
    friend struct c::NodeFactory<Hints>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Hints(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : HintErrorHandler(access) {}
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &) const override { fail(); }
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &) const override { fail(); }
    void join_not_found_for_join_hint(const c::HintInfo &) const override { fail(); }
    void join_hint_not_supported(const c::HintInfo &,const std::string &) const override { fail(); }
    void hint_overridden(const c::HintInfo &) const override { fail(); }
private:
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("Aggregate fixture has no hints"); }
};
enum class Layout { Whole, Pack, Slice };

NativeRDDExecution compile(const TableDefinition &fixed, Layout layout, size_t ordinal = 0) {
    e::PlanningHeapHost host;
    std::optional<NativeRDDExecution> out;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto binding = util::ThreadContext::bind_root();
        auto runtime = NativePlanningRuntime::create_native_safe();
        auto context = NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
            NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
        auto services = Services::create(runtime, context);
        auto owner = NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
        auto conf = sql::internal::SQLConf::create_native_safe();
        conf->set_conf_string("spark.sql.adaptive.enabled", "false");
        auto session = NativeReadSession::create(access, owner, make_bound_native_read_catalog(access), make<Hints>(),
            c::NativeSQLConfLease::acquire(conf), make<sql::ExperimentalMethods>(),
            make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),
            make_native_read_log_diagnostics(access), NativeReadCachePolicy::DisabledRegistration, NativeReadSessionOptions{});
        auto provider = make_native_fixed_read_builder(access, {{"data", fixed}},
            NativeFixedSplitProvider::make(access, std::tuple{int(layout)},
                [](e::PlanningOwnerAccess &, const std::tuple<int> &args, p::SourcePartitionDomain domain) {
                    auto parts = p::fixed_source_domain_partitions(domain);
                    if (Layout(std::get<0>(args)) == Layout::Pack)
                        return p::pack_source_domain_partitions(domain, std::move(parts), 1ULL << 30, 4ULL << 20, 2);
                    if (Layout(std::get<0>(args)) == Layout::Slice)
                        return p::parquet_source_domain_partitions(domain, 1);
                    return parts;
                }));
        auto &connection = *owner.get();
        auto input = build_catalyst_query(connection, test::scan_query_fixture("data", fixed), provider);
        auto logical = build_native_ndv_aggregate(connection, input, ordinal);
        auto query = session->execute_plan(logical);
        out.emplace(lower_native_rdd_execution(query->to_rdd(), {p::PlanId(120), 0}, p::SessionId(121)));
    });
    host.collect();
    host.close();
    return std::move(out.value());
}

void verify(Layout layout, bool retry = false, bool all_null = false) {
    Directory directory;
    DuckDBExecutor oracle((directory.path / "oracle").string());
    const auto a = directory.path / "a.parquet", b = directory.path / "b.parquet";
    // A and B overlap, but have different NULL counts. Swapping A,B,A
    // for A,B,B leaves the sketch and total rows unchanged.
    const uint64_t rows = 3 * 8192;
    const uint64_t nulls = all_null ? rows : 2 * 1171 + 1024;
    const auto write = [&](const fs::path &path, int offset, int modulus) {
        const std::string predicate = all_null ? "false" : "i%" + std::to_string(modulus) + "<>0";
        oracle.query("COPY (SELECT CASE WHEN " + predicate + " THEN i+" + std::to_string(offset) +
            " END AS k FROM range(8192) t(i)) TO " + sql_string(path.string()) +
            " (FORMAT PARQUET, ROW_GROUP_SIZE 2048)");
    };
    write(a, 0, 7);
    write(b, 4096, 8);
    auto built = compile(discover_parquet_table({a, b, a}), layout);
    const auto &plan = built.query;
    ASSERT_EQ(plan.stages.size(), 2u);
    const auto &maps = plan.stages[0].id == plan.result_stage ? plan.stages[1] : plan.stages[0];
    ASSERT_EQ(maps.tasks.size(), layout == Layout::Whole ? 3u : layout == Layout::Pack ? 2u : 12u);
    ASSERT_EQ(maps.exchanges.size(), 1u);
    ASSERT_EQ(maps.exchanges.front().kind, ExchangeKind::Gather);
    ASSERT_TRUE(maps.native_fragment);
    const auto partial = native_output_fragment(*maps.native_fragment, maps.exchanges.front().port);
    ASSERT_EQ(partial.partitioning.scope, NativePartitionScope::PartialAggregate);
    ASSERT_TRUE(partial.format_version == 3 || partial.state_codec);
    test::FixtureWorkers workers(directory.path);
    const auto endpoints = workers.endpoints();
    SchedulingHooks hooks;
    fs::path victim_root;
    bool removed = false;
    const auto victim = maps.tasks.front().id;
    if (retry) hooks.reserve = [&](const SchedulingWorker &worker, const TaskIdentity &id) {
        if (id.stage_id == maps.id && id.task_id == victim && !id.attempt_id) {
            const auto root = directory.path / (worker.endpoint.str() == endpoints.front().str() ? "worker-a" : "worker-b");
            victim_root = root / ("session-" + worker.incarnation) / "tasks" / remote_task_key(id);
        } else if (!removed && id.stage_id == plan.result_stage) {
            if (victim_root.empty()) throw std::runtime_error("missing NDV producer reservation");
            const auto file = victim_root / "output" / output_file_name(maps.exchanges.front().port, 0);
            if (!fs::remove(file)) throw std::runtime_error("cannot inject selected NDV output loss");
            removed = true;
        }
        return true;
    };
    test::RegisteredCoordinator coordinator(directory.path / "job", endpoints, {}, hooks);
    const auto result = coordinator.execute(plan);
    ASSERT_EQ(removed, retry);
    std::map<uint32_t, uint32_t> selected;
    std::set<std::string> participants;
    unsigned lost = 0, final_selected = 0;
    for (const auto &attempt : coordinator.attempts()) {
        if (attempt.identity.stage_id == plan.result_stage) {
            if (attempt.state == "selected") {
                ++final_selected;
                EXPECT_EQ(attempt.identity.attempt_id, retry ? 1u : 0u);
            }
            if (attempt.failure && attempt.failure->category == TaskFailureCategory::Fetch) {
                ++lost;
                ASSERT_TRUE(attempt.failure->shuffle);
                const auto &producer = attempt.failure->shuffle->producer;
                EXPECT_EQ(producer.stage_id, maps.id);
                EXPECT_EQ(producer.task_id, victim);
                EXPECT_EQ(producer.attempt_id, 0u);
            }
            continue;
        }
        participants.insert(attempt.worker.str());
        if (attempt.state == "selected") {
            ASSERT_TRUE(selected.emplace(attempt.identity.task_id, attempt.identity.attempt_id).second);
        }
    }
    ASSERT_EQ(final_selected, 1u);
    ASSERT_EQ(lost, retry ? 1u : 0u);
    ASSERT_EQ(participants.size(), 2u);
    ASSERT_EQ(selected.size(), maps.tasks.size());
    for (const auto &task : maps.tasks)
        EXPECT_EQ(selected.at(task.id), retry && task.id == victim ? 1u : 0u);
    const auto source = "read_parquet([" + sql_string(a.string()) + "," + sql_string(b.string()) +
        "," + sql_string(a.string()) + "])";
    const auto expected = "SELECT approx_count_distinct(k), count(k), count(*) FROM " + source;
    const auto actual = "SELECT * FROM read_parquet(" + sql_string(result.string()) + ")";
    EXPECT_EQ(oracle.query("WITH e AS (" + expected + "), a AS (" + actual +
        ") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows, 0u);
    uint64_t value = 0;
    const auto stats = oracle.query(actual, [&](duckdb_data_chunk raw) {
        auto &chunk = *reinterpret_cast<d::DataChunk *>(raw);
        value = chunk.GetValue(0, 0).GetValue<uint64_t>();
        EXPECT_EQ(chunk.GetValue(1, 0).GetValue<uint64_t>(), rows - nulls);
        EXPECT_EQ(chunk.GetValue(2, 0).GetValue<uint64_t>(), rows);
        return true;
    });
    ASSERT_EQ(stats.rows, 1u);
    if (all_null) { EXPECT_EQ(value, 0u); }
    const NdvIdentity identity{"data", directory.path.string(), "a,b,a", 1, {TypeKind::BigInt},
                               "approx_count_distinct", d::DuckDB::LibraryVersion()};
    NdvEstimate candidate{identity, value};
    auto estimate = Ndv::estimate(candidate, identity, rows, nulls);
    EXPECT_EQ(estimate.kind(), NdvKind::Approximate);
    EXPECT_EQ(estimate.for_cost(), value);
    EXPECT_FALSE(estimate.exact());
    candidate.identity.coverage.clear();
    EXPECT_FALSE(Ndv::estimate(candidate, identity, rows, nulls).for_cost());
    candidate.identity.coverage = "a,b";
    EXPECT_FALSE(Ndv::estimate(candidate, identity, rows, nulls).for_cost());
    std::cout << "N04 maps=" << maps.tasks.size() << " selected=" << selected.size()
              << " fetch_failures=" << lost << " ndv=" << value << '\n';
    workers.check_drained();
    directory.success = !testing::Test::HasFailure();
}

// Keep the C++23 service out of the query binary and exercise both wire codecs.
struct MetadataProcess {
    pid_t pid = -1;
    Endpoint start(const fs::path &root) {
        auto warehouse = (root / "warehouse").string();
        const auto log = root / "metadata.log";
        std::string bind = "127.0.0.1:0";
        char *args[] = {metadata_binary.data(), bind.data(), warehouse.data(), nullptr};
        posix_spawn_file_actions_t actions;
        if (posix_spawn_file_actions_init(&actions)) throw std::runtime_error("NDV spawn initialization");
        const auto failed = posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, log.c_str(),
                                                             O_CREAT | O_WRONLY | O_TRUNC, 0600) ||
                            posix_spawn(&pid, args[0], &actions, nullptr, args, environ);
        posix_spawn_file_actions_destroy(&actions);
        if (failed) {
            pid = -1;
            throw std::runtime_error("NDV metadata spawn failed");
        }
        for (int i = 0; i < 500; ++i) {
            std::ifstream lines(log);
            for (std::string line; std::getline(lines, line);)
                if (!lines.eof() && line.rfind("metadata=", 0) == 0) return Endpoint::parse(line.substr(9));
            if (waitpid(pid, nullptr, WNOHANG) == pid) {
                pid = -1;
                throw std::runtime_error("NDV metadata exited during startup");
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        throw std::runtime_error("NDV metadata startup timeout");
    }
    ~MetadataProcess() {
        if (pid <= 0) return;
        kill(pid, SIGTERM);
        while (waitpid(pid, nullptr, 0) < 0 && errno == EINTR) {}
    }
};

TEST(DistributedNdv, ManagedReadPublishesOnlyCompleteSelectedResult) {
    Directory directory;
    MetadataProcess process;
    MetadataClient client(process.start(directory.path));
    const MetadataTable table{"local", "default", "ndv"};
    const auto base = client.create(table, "create-ndv", {{1, "other", {TypeKind::BigInt}, true},
                                                         {2, "k", {TypeKind::BigInt}, true}});
    const MetadataWrite write{table, "append-ndv", "append-ndv", base.table_id, base.metadata,
                              false, base.schema_id, base.schema};
    client.begin(write);
    DuckDBExecutor oracle((directory.path / "oracle").string());
    const auto folder = fs::path(client.describe_table_v2(table).table.location) / "data" / write.operation;
    std::vector<MetadataFile> files;
    for (uint32_t task = 0; task < 2; ++task) {
        auto path = folder / ("stage-0-task-" + std::to_string(task) + "-attempt-0-file-0.parquet");
        MetadataFile attempt{write.query, 0, task, 0, path.string()};
        client.record_partition_attempt(write, attempt, "fixture-worker", {}, {}, 5000, {});
        fs::create_directories(folder);
        oracle.query("COPY (SELECT 1::BIGINT AS other, CASE WHEN i%4<>0 THEN i+" +
                     std::to_string(task * 4) + " END AS k FROM range(8) t(i)) TO " + sql_string(path.string()) +
                     " (FORMAT PARQUET, FIELD_IDS {other:1,k:2})");
        auto file = attempt;
        const auto fingerprint = fingerprint_local_file(path);
        file.rows = 8;
        file.bytes = fingerprint.bytes;
        file.sha256 = fingerprint.sha256;
        client.record_partition_attempt(write, attempt, "fixture-worker", {}, {file}, 5000, {});
        files.push_back(file);
    }
    client.seal(write, files);
    const auto head = client.commit(write);
    const auto read = client.begin_read_transaction(table, "ndv-collect", 0, head.table_id);
    ASSERT_EQ(read.files.size(), 2u);
    const std::string version = d::DuckDB::LibraryVersion();
    using metadata::NdvReason;
    const metadata::NdvPolicy policy{true, 16, 2, {2}, {}};
    auto collect = [&](const NdvExecution &run, const CancellationContext &cancel = {}) {
        return collect_managed_ndv(client, read, version, policy, run, cancel);
    };
    EXPECT_EQ(collect_managed_ndv(client, read, version, {}, {}).reason, NdvReason::Disabled);
    EXPECT_THROW(collect([](const auto &, size_t, const auto &) {
        return metadata::NdvSample{8, 6, 6};
    }), std::invalid_argument);
    bool cancelled = false;
    EXPECT_THROW(collect([&](const auto &, size_t, const auto &) {
        cancelled = true;
        return metadata::NdvSample{16, 12, 9};
    }, [&] { if (cancelled) throw Cancelled(); }), Cancelled);
    EXPECT_THROW(collect([](const auto &, size_t, const auto &) -> metadata::NdvSample {
        throw std::runtime_error("injected NDV execution failure");
    }), std::runtime_error);
    ASSERT_EQ(client.plan_ndv(read, version, policy).reason, NdvReason::Collect);
    const auto decision = collect([&](const TableDefinition &fixed, size_t ordinal, const CancellationContext &cancel) {
        EXPECT_EQ(ordinal, 1u);
        EXPECT_EQ(fixed.schema, read.schema);
        EXPECT_EQ(fixed.selected_file_rows, read.selected_file_rows);
        if (!fixed.snapshot || fixed.snapshot->metadata_uri != read.metadata || fixed.files.size() != 2)
            throw std::runtime_error("lost NDV input identity");
        auto built = compile(fixed, Layout::Whole, ordinal);
        test::FixtureWorkers workers(directory.path);
        test::RegisteredCoordinator coordinator(directory.path / "job", workers.endpoints());
        cancel();
        const auto result = coordinator.execute(built.query);
        std::set<std::string> selected;
        for (const auto &attempt : coordinator.attempts())
            if (attempt.identity.stage_id != built.query.result_stage && attempt.state == "selected")
                selected.insert(attempt.worker.str());
        EXPECT_EQ(selected.size(), 2u);
        workers.check_drained();
        metadata::NdvSample sample{};
        const auto actual = "SELECT * FROM read_parquet(" + sql_string(result.string()) + ")";
        const auto expected = "SELECT approx_count_distinct(k), count(k), count(*) FROM read_parquet([" +
            sql_string(read.files[0]) + "," + sql_string(read.files[1]) + "])";
        EXPECT_EQ(oracle.query("(" + actual + ") EXCEPT ALL (" + expected + ")").rows, 0u);
        const auto stats = oracle.query(actual, [&](duckdb_data_chunk raw) {
            auto &chunk = *reinterpret_cast<d::DataChunk *>(raw);
            sample = {chunk.GetValue(2, 0).GetValue<uint64_t>(), chunk.GetValue(1, 0).GetValue<uint64_t>(),
                      chunk.GetValue(0, 0).GetValue<uint64_t>()};
            return true;
        });
        if (stats.rows != 1 || sample.non_null != 12 || testing::Test::HasFailure())
            throw std::runtime_error("unexpected managed NDV result");
        return sample;
    });
    ASSERT_EQ(decision.reason, NdvReason::Collect);
    EXPECT_EQ(collect({}).reason, NdvReason::Cached);
    client.commit_read_transaction(table, read.transaction_id);
    EXPECT_EQ(client.plan_ndv(read, version, policy).reason, NdvReason::InvalidInput);
    const auto next = client.begin_read_transaction(table, "ndv-reuse", 0, head.table_id);
    EXPECT_EQ(client.plan_ndv(next, version, policy).reason, NdvReason::Cached);
    client.commit_read_transaction(table, next.transaction_id);
    directory.success = !testing::Test::HasFailure();
}

TEST(DistributedNdv, OverlapAndRepeatedFile) { verify(Layout::Whole); }
TEST(DistributedNdv, AllNull) { verify(Layout::Whole, false, true); }
TEST(DistributedNdv, PackedOccurrences) { verify(Layout::Pack); }
TEST(DistributedNdv, RowGroupSlices) { verify(Layout::Slice); }
TEST(DistributedNdv, RecomputeLostMap) { verify(Layout::Whole, true); }

TEST(DistributedNdv, RejectIntegerOutsideBigIntContract) {
    Directory directory;
    DuckDBExecutor oracle((directory.path / "oracle").string());
    const auto file = directory.path / "narrow.parquet";
    oracle.query("COPY (SELECT 1::INTEGER AS k) TO " + sql_string(file.string()) + " (FORMAT PARQUET)");
    try {
        (void)compile(discover_parquet_table({file, file}), Layout::Whole);
        FAIL() << "unqualified NDV input reached execution";
    } catch (const std::exception &error) {
        EXPECT_NE(std::string(error.what()).find("requires qualified bound native functions"), std::string::npos)
            << error.what();
    }
    directory.success = !testing::Test::HasFailure();
}

TEST(DistributedNdv, RejectMissingOccurrence) {
    const std::vector<p::SourceRange> ranges{{"a", {}}, {"b", {}}, {"a", {}}};
    auto parts = p::fixed_source_domain_partitions({ranges, false});
    parts.pop_back();
    try {
        p::validate_source_domain_partitions({ranges, false}, parts);
        FAIL() << "incomplete NDV input accepted";
    } catch (const p::InvalidPhysicalPlan &error) {
        EXPECT_NE(std::string(error.what()).find("source occurrence coverage is incomplete"), std::string::npos);
    }
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    if (argc != 2) throw std::invalid_argument("expected metadata binary");
    metadata_binary = argv[1];
    install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
        return internal::config::EnvProvider{}.get(key);
    }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
    auto binding = util::ThreadContext::bind_root();
    return RUN_ALL_TESTS();
}
