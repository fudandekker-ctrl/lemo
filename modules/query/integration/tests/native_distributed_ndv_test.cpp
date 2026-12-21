#include "gtest_runner.hpp"
#include "lemo/common/ndv.hpp"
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
namespace {
using namespace lemo;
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

NativeRDDExecution compile(const TableDefinition &fixed, Layout layout) {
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
        auto key = input->output().at(0);
        auto ndv = bind_native_catalyst_aggregate(connection, "approx_count_distinct", {key});
        auto count = bind_native_catalyst_aggregate(connection, "count", {key});
        auto logical = make<c::Aggregate>(c::LogicalPlan::Expressions{}, c::Aggregate::AggregateList{
            make<c::Alias>(ndv->to_aggregate_expression(), "ndv"),
            make<c::Alias>(count->to_aggregate_expression(), "non_null"),
            make<c::Alias>(bind_native_count_star(connection)->to_aggregate_expression(), "n")}, input);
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
    install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
        return internal::config::EnvProvider{}.get(key);
    }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
    auto binding = util::ThreadContext::bind_root();
    return RUN_ALL_TESTS();
}
