#include "gtest_runner.hpp"
#include "lemo/common/ndv.hpp"
#include "lemo/common/rpc_trace.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "../../../application/src/result_journal.hpp"
#include "lemo/storage/uri.hpp"
#include "lemo/cli/metadata_maintenance.hpp"
#include "lemo/cli/ndv_maintenance.hpp"
#include "../src/ndv_scan_budget.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include "lemo/cli/fixed_sources.hpp"
#include "lemo/protocol/worker_wire.hpp"
#include "lemo/transport/grpc.hpp"
#include <future>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <fcntl.h>
#include <fstream>
#include <signal.h>
#include <spawn.h>
#include <sqlite3.h>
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
#include "lemo/client/cluster.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/worker/registration.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/table/scan.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/duckdb/types.hpp"
#include <algorithm>
#include <iostream>
#include <map>
#include <set>
#include <memory>
#include <string>
#include <string_view>
#include <vector>
extern char **environ;
#include "lemo/protocol/result_wire.hpp"

#include "lemo/executor/output_writer.hpp"

namespace {
using namespace lemo;
std::string metadata_binary, master_binary, extension_directory;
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

const PlanStage &ndv_map_stage(const ExecutionPlan &plan) {
    if (plan.stages.size() != 2) throw std::runtime_error("unexpected NDV stages");
    return plan.stages[0].id == plan.result_stage ? plan.stages[1] : plan.stages[0];
}

// Require both Workers to execute maps even if one rejects a reservation.
// With another eligible offer the scheduler must avoid the rejected Worker.
// A failed reservation stops the scheduling round. Only narrow the offers
// for a rejected map when no earlier map still needs a first reservation.
SchedulingHooks spread_maps(test::RegisteredWorkers &cluster, const std::vector<Endpoint> &endpoints,
                            const PlanStage &maps) {
    auto hooks = cluster.scheduling();
    enum class Pending { Initial, Rejected };
    auto pending = std::make_shared<std::map<uint32_t, Pending>>();
    std::vector<uint32_t> order;
    for (const auto &task : maps.tasks) {
        order.push_back(task.id);
        pending->emplace(task.id, Pending::Initial);
    }
    auto target = [endpoints](uint32_t task) { return endpoints.at(task % endpoints.size()).str(); };
    hooks.offers = [offers = hooks.offers, pending, order, target] {
        auto candidates = offers();
        for (auto id : order) {
            const auto it = pending->find(id);
            if (it == pending->end()) continue;
            if (it->second == Pending::Initial) break;
            const auto endpoint = target(id);
            for (auto &candidate : candidates)
                if (candidate.worker.endpoint.str() != endpoint) candidate.available = false;
            break;
        }
        return candidates;
    };
    hooks.release = [release = hooks.release, pending, stage = maps.id](
            const SchedulingWorker &worker, const TaskIdentity &id) {
        release(worker, id);
        if (id.stage_id == stage && !id.attempt_id) (*pending)[id.task_id] = Pending::Rejected;
    };
    hooks.reserve = [reserve = hooks.reserve, pending, target, stage = maps.id](
            const SchedulingWorker &worker, const TaskIdentity &id) {
        if (id.stage_id != stage || id.attempt_id) return reserve(worker, id);
        if (worker.endpoint.str() != target(id.task_id) || !reserve(worker, id)) return false;
        pending->erase(id.task_id);
        return true;
    };
    return hooks;
}

TEST(DistributedNdv, MapPlacementAllowsBusyReselectionWithSameAttempt) {
    Directory directory;
    test::FixtureWorkers workers(directory.path);
    const auto endpoints = workers.endpoints();
    test::RegisteredWorkers cluster(endpoints);
    auto hooks = cluster.scheduling();
    auto nodes = hooks.discover();
    ASSERT_EQ(nodes.size(), 2u);
    if (nodes.front().endpoint.str() != endpoints.front().str()) std::swap(nodes[0], nodes[1]);
    const TaskIdentity map{"ndv-placement", 0, 0, 0};
    // The unfiltered Registry permits a different target for the same attempt.
    ASSERT_TRUE(hooks.reserve(nodes[0], map));
    hooks.release(nodes[0], map);
    ASSERT_TRUE(hooks.reserve(nodes[1], map));
    hooks.release(nodes[1], map);

    // Exercise both busy releases deterministically, including the packed
    // two-map case where losing either target would lose Worker coverage.
    PlanStage maps;
    maps.tasks.resize(2);
    maps.tasks[1].id = 1;
    auto spread = spread_maps(cluster, endpoints, maps);
    const TaskIdentity other{"ndv-placement", 0, 1, 0};
    const auto available = [&] {
        std::set<std::string> result;
        for (const auto &candidate : spread.offers())
            if (candidate.available) result.insert(candidate.worker.endpoint.str());
        return result;
    };
    // Map 1 can finish preparation and be rejected before Map 0 is ready.
    // The next round must still offer A to Map 0 at the head of the queue.
    ASSERT_TRUE(spread.reserve(nodes[1], other));
    spread.release(nodes[1], other);
    EXPECT_EQ(available().size(), 2u);
    EXPECT_FALSE(spread.reserve(nodes[1], map));
    ASSERT_TRUE(spread.reserve(nodes[0], map));
    EXPECT_EQ(available(), std::set<std::string>{endpoints[1].str()});
    spread.release(nodes[0], map);
    EXPECT_EQ(available(), std::set<std::string>{endpoints[0].str()});
    EXPECT_FALSE(spread.reserve(nodes[1], map));
    ASSERT_TRUE(spread.reserve(nodes[0], map));
    EXPECT_EQ(available(), std::set<std::string>{endpoints[1].str()});
    ASSERT_TRUE(spread.reserve(nodes[1], other));
    EXPECT_EQ(available().size(), 2u);
    spread.release(nodes[0], map);
    spread.release(nodes[1], other);
    directory.success = !testing::Test::HasFailure();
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
    const auto &maps = ndv_map_stage(plan);
    ASSERT_EQ(maps.tasks.size(), layout == Layout::Whole ? 3u : layout == Layout::Pack ? 2u : 12u);
    ASSERT_EQ(maps.exchanges.size(), 1u);
    ASSERT_EQ(maps.exchanges.front().kind, ExchangeKind::Gather);
    ASSERT_TRUE(maps.native_fragment);
    const auto partial = native_output_fragment(*maps.native_fragment, maps.exchanges.front().port);
    ASSERT_EQ(partial.partitioning.scope, NativePartitionScope::PartialAggregate);
    ASSERT_TRUE(partial.format_version == 3 || partial.state_codec);
    test::FixtureWorkers workers(directory.path);
    const auto endpoints = workers.endpoints();
    test::RegisteredWorkers cluster(endpoints);
    auto hooks = spread_maps(cluster, endpoints, maps);
    fs::path victim_root;
    bool removed = false;
    const auto victim = maps.tasks.front().id;
    if (retry) hooks.reserve = [&, reserve = hooks.reserve](const SchedulingWorker &worker, const TaskIdentity &id) {
        if (!reserve(worker, id)) return false;
        if (id.stage_id == maps.id && id.task_id == victim && !id.attempt_id) {
            const auto root = directory.path / (worker.endpoint.str() == endpoints.front().str() ? "worker-a" : "worker-b");
            victim_root = root / "tmp" / ("session-" + worker.incarnation) / "tasks" / remote_task_key(id);
        } else if (!removed && id.stage_id == plan.result_stage) {
            if (victim_root.empty()) throw std::runtime_error("missing NDV producer reservation");
            const auto file = victim_root / "output" / output_file_name(maps.exchanges.front().port, 0);
            if (!fs::remove(file)) throw std::runtime_error("cannot inject selected NDV output loss");
            removed = true;
        }
        return true;
    };
    test::MetadataCoordinator coordinator(directory.path / "job", {}, std::move(hooks), cluster.scheduler());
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
        if (attempt.state == "selected") {
            participants.insert(attempt.worker.str());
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
    const NdvIdentity identity{"data", directory.path.string(), "a,b,a", 1, {LogicalTypeId::BigInt},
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
struct ServiceProcess {
    pid_t pid = -1;
    Endpoint start(const fs::path &root) {
        auto warehouse = (root / "warehouse").string();
        std::string init = "init";
        char *args[] = {metadata_binary.data(), init.data(), warehouse.data(), nullptr};
        pid_t child;
        int status = 0;
        if (posix_spawn(&child, args[0], nullptr, nullptr, args, environ) ||
            waitpid(child, &status, 0) != child || !WIFEXITED(status) || WEXITSTATUS(status))
            throw std::runtime_error("NDV Catalog initialization failed");
        return launch(root / "metadata.log", "metadata=", {metadata_binary, "127.0.0.1:0", warehouse});
    }
    Endpoint launch(const fs::path &log, const std::string &prefix, std::vector<std::string> command,
                    const std::string &experiment = {}) {
        // Only the new Worker process sees the requested writer mode.
        std::vector<char *> environment;
        const std::string key = "LEMO_WORKER_SHUFFLE_PARQUET_EXPERIMENT=";
        auto setting = key + experiment;
        if (!experiment.empty()) {
            for (auto entry = environ; *entry; ++entry)
                if (std::string_view(*entry).substr(0, key.size()) != key) environment.push_back(*entry);
            environment.push_back(setting.data());
            environment.push_back(nullptr);
        }
        std::vector<char *> args;
        for (auto &arg : command) args.push_back(arg.data());
        args.push_back(nullptr);
        posix_spawn_file_actions_t actions;
        if (posix_spawn_file_actions_init(&actions)) throw std::runtime_error("NDV spawn initialization");
        const auto failed = posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, log.c_str(),
                                                             O_CREAT | O_WRONLY | O_TRUNC, 0600) ||
                            posix_spawn_file_actions_adddup2(&actions, STDOUT_FILENO, STDERR_FILENO) ||
                            posix_spawn(&pid, args[0], &actions, nullptr, args.data(), environment.empty() ? environ : environment.data());
        posix_spawn_file_actions_destroy(&actions);
        if (failed) {
            pid = -1;
            throw std::runtime_error("NDV service spawn failed");
        }
        for (int i = 0; i < 500; ++i) {
            std::ifstream lines(log);
            for (std::string line; std::getline(lines, line);)
                if (!lines.eof() && line.rfind(prefix, 0) == 0) {
                    auto address = line.substr(prefix.size());
                    if (prefix == "worker=") address = address.substr(0, address.find(' '));
                    return Endpoint::parse(address);
                }
            if (waitpid(pid, nullptr, WNOHANG) == pid) {
                pid = -1;
                throw std::runtime_error("NDV service exited during startup");
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        throw std::runtime_error("NDV service startup timeout");
    }
    enum class Exit { Clean, Terminated };
    bool stop(Exit expected = Exit::Clean) {
        if (pid <= 0) return true;
        kill(pid, SIGTERM);
        int status = 0;
        pid_t result;
        do { result = waitpid(pid, &status, 0); } while (result < 0 && errno == EINTR);
        pid = -1;
        if (expected == Exit::Terminated)
            return result > 0 && WIFSIGNALED(status) && WTERMSIG(status) == SIGTERM;
        return result > 0 && WIFEXITED(status) && WEXITSTATUS(status) == 0;
    }
    ~ServiceProcess() { stop(); }
};

template<class Check>
bool eventually(Check check) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    do {
        if (check()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    } while (std::chrono::steady_clock::now() < deadline);
    return false;
}

TEST(DistributedNdv, DemandUsesBoundFieldsAndPromotesJoinAndGroupKeys) {
    const LogicalSchema schema{{1, "other", {LogicalTypeId::BigInt}, true}, {2, "k", {LogicalTypeId::BigInt}, true},
                        {3, "text", {LogicalTypeId::Varchar}, true}};
    TableCatalog fixed{{"a", TableDefinition({}, schema)}, {"b", TableDefinition({}, schema)}};
    fixed.at("a").snapshot = SourceSnapshot{"left", 1, "left.json", 2};
    fixed.at("b").snapshot = SourceSnapshot{"right", 1, "right.json", 3};
    const std::map<std::string, MetadataTable> tables{{"a", {"local", "default", "a"}},
                                                      {"b", {"local", "default", "b"}}};
    const auto query = test::join_query_fixture(fixed, "a", "b");
    validate_native_query(query);
    const auto demands = ndv_demands(query, fixed, tables);
    ASSERT_EQ(demands.size(), 3u);
    EXPECT_EQ(demands[0].field, 2u);
    EXPECT_EQ(demands[1].field, 2u);
    EXPECT_NE(demands[0].snapshot.table_id, demands[1].snapshot.table_id);
    EXPECT_TRUE(demands[0].key && demands[1].key);
    EXPECT_TRUE(demands[0].join_key && demands[1].join_key);
    EXPECT_FALSE(demands[2].key);
    EXPECT_FALSE(demands[2].join_key);
    const auto null_safe = test::join_query_fixture(fixed, "a", "b", NativeJoinKind::Inner, true);
    const auto ordinary = ndv_demands(null_safe, fixed, tables);
    EXPECT_TRUE(std::none_of(ordinary.begin(), ordinary.end(), [](const auto &d) { return d.join_key; }));
    EXPECT_EQ(demands[2].field, 1u);
    EXPECT_TRUE(ndv_demands(query, fixed, {}).empty());
    auto grouped = test::scan_query_fixture("a", fixed.at("a"));
    auto &block = grouped.native_blocks.front();
    block.groups = {test::query_column(grouped, 1, "k")};
    block.aggregation = true;
    test::query_outputs(grouped, {{"k", block.groups.front()}});
    validate_native_query(grouped);
    const auto group = ndv_demands(grouped, fixed, tables);
    ASSERT_EQ(group.size(), 1u);
    EXPECT_TRUE(group[0].key);
    EXPECT_FALSE(group[0].join_key);
    EXPECT_EQ(group[0].field, 2u);
    fixed.at("a").snapshot.reset();
    EXPECT_TRUE(ndv_demands(grouped, fixed, tables).empty());
}

TEST(DistributedNdv, ProjectionUsesPinnedFieldIdsWithoutCreatingJoinOrGroupKeys) {
    const LogicalSchema schema{{11, "k", {LogicalTypeId::BigInt}, true},
                               {29, "v", {LogicalTypeId::BigInt}, true},
                               {42, "text", {LogicalTypeId::Varchar}, true}};
    TableCatalog fixed{{"orders", TableDefinition({}, schema)}};
    fixed.at("orders").snapshot = SourceSnapshot{"orders-id", 7, "orders.json", 31};
    const std::map<std::string, MetadataTable> tables{{"orders", {"local", "default", "orders"}}};
    // Predicate-only k, a repeated projection of v, and an ineligible type.
    const ProjectionColumns columns{"orders", {0, 1, 1, 2}};
    const auto demands = ndv_demands(columns, fixed, tables);
    ASSERT_EQ(demands.size(), 2u);
    EXPECT_EQ(demands[0].field, 11u);
    EXPECT_EQ(demands[1].field, 29u);
    for (const auto &demand : demands) {
        EXPECT_EQ(demand.snapshot.snapshot_id, 31);
        EXPECT_FALSE(demand.key || demand.join_key || demand.collect_files);
    }
    EXPECT_TRUE(ndv_demands(columns, fixed, {}).empty());
    EXPECT_TRUE(ndv_demands(ProjectionColumns{"orders", {0, 3}}, fixed, tables).empty());
    fixed.at("orders").snapshot.reset();
    EXPECT_TRUE(ndv_demands(columns, fixed, tables).empty());
}

TEST(DistributedNdv, BoundJoinKeepsEachSidesKeyAndSnapshotWithoutGroupSampling) {
    const LogicalSchema schema{{11, "k", {LogicalTypeId::BigInt}, true},
                               {29, "v", {LogicalTypeId::BigInt}, true}};
    TableCatalog fixed{{"orders", TableDefinition({}, schema)}, {"items", TableDefinition({}, schema)}};
    fixed.at("orders").snapshot = SourceSnapshot{"orders-id", 7, "orders.json", 31};
    fixed.at("items").snapshot = SourceSnapshot{"items-id", 8, "items.json", 44};
    const std::map<std::string, MetadataTable> tables{{"orders", {"local", "default", "orders"}},
                                                      {"items", {"local", "default", "items"}}};
    ProjectionColumns columns{"orders", {1, 1}, {}, ProjectionColumns::Join{"items", 0, 1, {1, 0}}};
    const auto demands = ndv_demands(columns, fixed, tables);
    ASSERT_EQ(demands.size(), 4u);
    EXPECT_EQ(demands[0].field, 11u);
    EXPECT_EQ(demands[0].snapshot.snapshot_id, 31);
    EXPECT_EQ(demands[1].field, 29u);
    EXPECT_EQ(demands[1].snapshot.snapshot_id, 44);
    for (size_t i = 0; i < demands.size(); ++i) {
        EXPECT_EQ(demands[i].key, i < 2);
        EXPECT_EQ(demands[i].join_key, i < 2);
        EXPECT_FALSE(demands[i].collect_files);
    }
    columns.join->ordinals = {0, 0, 1};
    columns.join->right_group_ordinal = 0;
    const auto grouped = ndv_demands(columns, fixed, tables);
    ASSERT_EQ(grouped.size(), 4u);
    EXPECT_EQ(grouped[2].field, 11u);
    EXPECT_EQ(grouped[2].snapshot.snapshot_id, 44);
    EXPECT_TRUE(grouped[2].key);
    EXPECT_FALSE(grouped[2].join_key || grouped[2].collect_files);
    columns.group_ordinal = 1;
    EXPECT_TRUE(ndv_demands(columns, fixed, tables).empty());
    columns.group_ordinal.reset();
    columns.join->right_key = 2;
    EXPECT_TRUE(ndv_demands(columns, fixed, tables).empty());
}

TEST(DistributedNdv, BoundGroupKeyRetainsFileSamplingWithoutPromotingSumInputs) {
    const LogicalSchema schema{{11, "k", {LogicalTypeId::BigInt}, true},
                               {29, "v", {LogicalTypeId::BigInt}, true}};
    TableCatalog fixed{{"orders", TableDefinition({}, schema)}};
    fixed.at("orders").snapshot = SourceSnapshot{"orders-id", 7, "orders.json", 31};
    const std::map<std::string, MetadataTable> tables{{"orders", {"local", "default", "orders"}}};
    const ProjectionColumns columns{"orders", {1, 1, 0}, 1};
    const auto demands = ndv_demands(columns, fixed, tables);
    ASSERT_EQ(demands.size(), 2u);
    EXPECT_EQ(demands[0].field, 29u);
    EXPECT_TRUE(demands[0].key && demands[0].collect_files);
    EXPECT_FALSE(demands[0].join_key);
    EXPECT_EQ(demands[1].field, 11u);
    EXPECT_FALSE(demands[1].key || demands[1].join_key || demands[1].collect_files);
    auto filtered = columns;
    filtered.filtered = true;
    const auto subset = ndv_demands(filtered, fixed, tables);
    ASSERT_EQ(subset.size(), 2u);
    EXPECT_TRUE(subset.front().key);
    EXPECT_FALSE(subset.front().collect_files || subset.back().collect_files);
    EXPECT_TRUE(ndv_demands(ProjectionColumns{"orders", {0, 1}, 1}, fixed, tables).empty());
    EXPECT_TRUE(ndv_demands(ProjectionColumns{"orders", {2}, 2}, fixed, tables).empty());

    fixed.at("orders").statistics.emplace().rows = 10;
    const auto known = ndv_demands(columns, fixed, tables);
    ASSERT_EQ(known.size(), 2u);
    EXPECT_TRUE(known.front().key);
    EXPECT_FALSE(known.front().collect_files);
}

TEST(DistributedNdv, OuterAndQuantifiedReferencesUseTheirLexicalOwner) {
    const LogicalSchema schema{{1, "k", {LogicalTypeId::BigInt}, true}};
    TableCatalog fixed{{"a", TableDefinition({}, schema)}, {"b", TableDefinition({}, schema)}};
    fixed.at("a").snapshot = SourceSnapshot{"outer", 1, "outer.json", 2};
    fixed.at("b").snapshot = SourceSnapshot{"inner", 1, "inner.json", 3};
    const std::map<std::string, MetadataTable> tables{{"a", {"local", "default", "a"}},
                                                      {"b", {"local", "default", "b"}}};
    auto query = test::scan_query_fixture("a", fixed.at("a"));
    const auto key = test::query_column(query, 1, "k");
    test::query_outputs(query, {{"one", integer_expression(1)}});
    query.relational->relations.push_back({2, "b", "s", query.relational->relations.front().definition});
    query.relational->relations.back().definition.snapshot = fixed.at("b").snapshot;
    auto root = query.native_blocks.front();
    auto child = root;
    child.parent = 2;
    child.inputs[0].source = 2;
    BoundExpression outer{ExpressionKind::Scalar, key->type, true};
    outer.name = "__lemo_native_outer_ref";
    outer.integer = 1;
    outer.children = {key};
    child.filter = comparison_expression(">", std::make_shared<const BoundExpression>(outer), integer_expression(1));
    BoundExpression marker{ExpressionKind::Scalar, {LogicalTypeId::Boolean}, false};
    marker.name = "__lemo_native_subquery";
    marker.integer = 1;
    root.filter = std::make_shared<const BoundExpression>(marker);
    root.subqueries = {{NativeQuerySubqueryKind::Exists, 1, {}}};
    query.native_root = 2;
    const auto check_owner = [&] {
        query.native_blocks = {child, root};
        validate_native_query(query);
        const auto demand = ndv_demands(query, fixed, tables);
        ASSERT_EQ(demand.size(), 1u);
        EXPECT_EQ(demand[0].snapshot.table_id, "outer");
        EXPECT_EQ(demand[0].field, 1u);
    };
    check_owner();
    child.filter.reset();
    marker.nullable = true;
    root.filter = std::make_shared<const BoundExpression>(marker);
    BoundExpression slot{ExpressionKind::Scalar, key->type, true};
    slot.name = "__lemo_native_subquery_column";
    slot.integer = 1;
    root.subqueries = {{NativeQuerySubqueryKind::Any, 1,
        comparison_expression("=", key, std::make_shared<const BoundExpression>(slot))}};
    check_owner();
}

TEST(DistributedNdv, GeneratorOnlyReferencesReachMaintenance) {
    const auto check = [](const NativeQuery &query) {
        validate_native_query(query);
        const auto &relation = query.relational->relations.front();
        auto source = relation.definition;
        source.snapshot = SourceSnapshot{"generator", 1, "generator.json", 2};
        auto demands = ndv_demands(query, {{relation.table, source}}, {{relation.table, {"local", "default", "g"}}});
        ASSERT_EQ(demands.size(), 1u);
        EXPECT_EQ(demands.front().field, 1u);
    };
    check(test::row_project_set_query_fixture());
    auto lateral = test::ordinal_lateral_query_fixture();
    test::query_outputs(lateral, {{"v", test::query_column(lateral, 2, "v")}});
    check(lateral);
}

TEST(DistributedNdv, WindowChargesAtDispatchAfterSlowDecision) {
    using namespace std::chrono_literals;
    ndv_detail::ScanBudget budget(16, 2, 500ms);
    const auto start = ndv_detail::ScanBudget::Clock::time_point{};
    EXPECT_TRUE(budget.charge(start, 4, 1));
    // A metadata decision starts during the first window, then crosses its deadline.
    EXPECT_TRUE(budget.charge(start + 600ms, 16, 2));
    EXPECT_FALSE(budget.charge(start + 610ms, 1, 1));
    EXPECT_EQ(budget.reset(), start + 1100ms);
    EXPECT_TRUE(budget.charge(start + 1100ms, 8, 2));
    EXPECT_FALSE(budget.charge(start + 1101ms, 1, 1));
}

// Only the fixture's seed writer and independent reader use the backing paths.
fs::path fixture_file(const std::string &uri) {
    const auto *root = std::getenv("LEMO_TEST_HDFS_ROOT");
    const std::string prefix = "hdfs://warehouse/";
    if (!root || uri.rfind(prefix, 0) != 0 || uri.find("..") != uri.npos)
        throw std::invalid_argument("unexpected NDV fixture URI: " + uri);
    const auto relative = fs::path(uri.substr(prefix.size()));
    if (relative.empty() || relative.is_absolute()) throw std::invalid_argument("invalid NDV object name");
    return fs::path(root) / relative;
}

MetadataRead seed_files(MetadataClient &client, const MetadataTable &table, DuckDBExecutor &oracle,
                        const LogicalSchema &schema, uint64_t rows_per_file,
                        const std::function<std::string(uint32_t)> &projection, uint32_t file_count = 2, bool split = false) {
    const auto base = client.create(table, "create-ndv", schema);
    std::string ids;
    for (const auto &field : schema) {
        if (!ids.empty()) ids += ",";
        ids += field.name + ":" + std::to_string(field.id);
    }
    const MetadataWrite write{table, "append-ndv", "append-ndv", base.table_id, base.metadata,
                              false, base.schema_id, base.schema};
    client.begin(write);
    const auto folder = client.describe_table_v2(table).table.location + "/data/" + write.operation;
    std::vector<MetadataFile> files;
    for (uint32_t task = 0; task < file_count; ++task) {
        const auto uri = folder + "/stage-0-task-" + std::to_string(task) + "-attempt-0.parquet";
        const auto path = fixture_file(uri);
        MetadataFile attempt{write.query, 0, task, 0, uri};
        client.record_write_attempt(write, attempt, "fixture-worker", false, {}, 5000, {});
        fs::create_directories(path.parent_path());
        oracle.query("COPY (" + projection(task) + ") TO " + sql_string(path.string()) +
                     " (FORMAT PARQUET, FIELD_IDS {" + ids + "}" + (split ? ", ROW_GROUP_SIZE 2048)" : ")"));
        auto file = attempt;
        const auto fingerprint = fingerprint_local_file(path);
        file.rows = rows_per_file;
        file.bytes = fingerprint.bytes;
        file.sha256 = fingerprint.sha256;
        client.record_write_attempt(write, file, "fixture-worker", true, {}, 5000, {});
        files.push_back(file);
    }
    client.seal(write, files);
    return client.commit(write);
}

MetadataRead seed_table(MetadataClient &client, const MetadataTable &table, DuckDBExecutor &oracle) {
    return seed_files(client, table, oracle, {{1, "other", {LogicalTypeId::BigInt}}, {2, "k", {LogicalTypeId::BigInt}}},
        8, [](uint32_t task) {
            return "SELECT 1::BIGINT AS other, CASE WHEN i%4<>0 THEN i+" +
                   std::to_string(task * 4) + " END AS k FROM range(8) t(i)";
        });
}

TEST(DistributedNdv, MasterCancellationDrainsPlanningBeforeReturningPin) {
    Directory directory;
    ClusterQueryService service({"127.0.0.1", 0}, "127.0.0.1", directory.path, {}, 60000,
        [](const auto &, uint32_t, const auto &, const auto &) -> CompiledQuery {
            throw std::logic_error("unexpected foreground compilation");
        });
    struct Pin : ExecutionLifecycle {
        void bind(const std::string &) override {}
        void before_dispatch(const SchedulingWorker &) override {}
        void execution_started() override {}
        void local_drained() override {}
        void finish(bool) override { finished = true; }
        std::atomic<bool> finished{false};
    };
    auto pin = std::make_shared<Pin>();
    CancellationSource stop;
    std::atomic<bool> drained{false}, consumed{false};
    ClusterQueryService::MaintenanceRead read{pin,
        [&](const PlanningCheck &check) -> CompiledQuery {
            ClusterClient frontend(service.endpoint(), 3000);
            const auto live = frontend.observe();
            EXPECT_EQ(live.queries_size(), 1);
            if (live.queries_size() == 1) {
                const auto &id = live.queries(0).id();
                EXPECT_THROW(frontend.wait_query(id, 100), std::exception);
                EXPECT_THROW(frontend.query_status(id), std::exception);
                EXPECT_THROW(frontend.query_artifact(id), std::exception);
                EXPECT_THROW(frontend.cancel_query(id), std::exception);
                EXPECT_THROW(frontend.release_query(id), std::exception);
            }
            stop.cancel();
            try {
                if (!eventually([&] { check(); return false; }))
                    throw std::runtime_error("planning did not observe cancellation");
            } catch (const Cancelled &) {
                drained = true;
                throw;
            }
            throw std::logic_error("unexpected completion");
        }, [&](const auto &) { consumed = true; }};
    EXPECT_THROW(service.run_maintenance_read(std::move(read), CancellationContext{}.with(stop.token())), Cancelled);
    EXPECT_TRUE(drained);
    EXPECT_FALSE(consumed);
    EXPECT_FALSE(pin->finished);
    directory.success = !testing::Test::HasFailure();
}

TEST(DistributedNdv, ObservationDoesNotTurnTimeoutOrMalformedCountsIntoEstimates) {
    Directory directory;
    struct LookupFixture final : wire::Metadata::CallbackService {
        NetworkServer server;
        std::atomic<bool> cancelled{false};
        explicit LookupFixture(const fs::path &path)
            : server({"127.0.0.1", 0}, "127.0.0.1", path, ServerOptions{128, 32, 2}) {
            server.add_service(this);
            server.start();
        }
        ~LookupFixture() { server.stop(); server.join(); }
        grpc::ServerUnaryReactor *LookupNdv(grpc::CallbackServerContext *context,
                const wire::MetadataNdvLookup *request, wire::MetadataNdvBatch *response) override {
            return server.dispatch(context, [this, context, request, response] {
                if (request->version() == ndv_engine_version()) {
                    const auto limit = std::chrono::steady_clock::now() + std::chrono::seconds(2);
                    while (!context->IsCancelled() && std::chrono::steady_clock::now() < limit)
                        std::this_thread::sleep_for(std::chrono::milliseconds(5));
                    cancelled = context->IsCancelled();
                    return;
                }
                response->set_current(true);
                auto *column = response->add_columns();
                column->set_field_id(1);
                column->set_non_null(0);
                if (request->version() != "missing")
                    column->set_estimate(request->version() == "zero" ? 0 : 1);
            }, RpcDispatch::Control);
        }
    } fixture(directory.path / "rpc");
    MetadataRead read;
    read.table = {"local", "default", "ndv"};
    read.transaction_id = "read";
    read.table_id = "table";
    read.revision = read.snapshot = read.schema_id = 1;
    read.metadata = "metadata.json";
    read.files = {"input.parquet"};
    read.schema = {{1, "k", {LogicalTypeId::BigInt}, true}};
    read.selected_file_rows = 8;
    MetadataClient client(fixture.server.endpoint());
    EXPECT_THROW(client.lookup_ndv(read, "missing", {1}, 1000), MetadataError);
    EXPECT_THROW(client.lookup_ndv(read, "invalid", {1}, 1000), MetadataError);
    const auto zero = client.lookup_ndv(read, "zero", {1}, 1000);
    ASSERT_TRUE(zero);
    EXPECT_EQ(zero->at(1).estimate, 0u);
    const TableCatalog fixed{{"data", fixed_metadata_source(read)}};
    const auto query = test::scan_query_fixture("data", fixed.at("data"));
    lookup_planning_ndv(fixture.server.endpoint(), query, fixed, {{"data", read}}, {"data"}, {}, true, nullptr);
    EXPECT_TRUE(eventually([&] { return fixture.cancelled.load(); }));
    fixture.cancelled = false;
    const ProjectionColumns projection{"data", {0, 0}};
    FixedCostCatalog costs;
    const auto groups = lookup_planning_ndv(fixture.server.endpoint(), projection, fixed, {{"data", read}},
        {"data"}, {}, true, &costs);
    EXPECT_TRUE(eventually([&] { return fixture.cancelled.load(); }));
    EXPECT_TRUE(groups.empty());
    EXPECT_TRUE(costs.empty());
    directory.success = !testing::Test::HasFailure();
}

ResultJournalPtr worker_journal(const Endpoint &master) {
    const auto catalog = ClusterClient(master, 5000).call<wire::ResultCatalogLocation>(
        wire::Empty{}, &wire::Cluster::Stub::ResultCatalog);
    return application_detail::result_journal(Endpoint::parse(catalog.endpoint()), "worker", query_result_storage_root());
}

struct RegisteredPair {
    WorkerServer first, second;
    std::unique_ptr<WorkerRegistration> a, b;
    RegisteredPair(const fs::path &root, const Endpoint &address)
        : first({"127.0.0.1", 0}, "127.0.0.1", root / "a", worker_journal(address)),
          second({"127.0.0.1", 0}, "127.0.0.1", root / "b", worker_journal(address)) {
        for (auto *worker : {&first, &second}) {
            worker->set_cluster_registration("");
            worker->start();
        }
        a = std::make_unique<WorkerRegistration>(address, first, 100);
        b = std::make_unique<WorkerRegistration>(address, second, 100);
    }
    void stop_heartbeats() {
        a.reset();
        b.reset();
    }
    static bool ready(ClusterClient &frontend) {
        return eventually([&] {
            const auto members = frontend.call<wire::MembersResponse>(wire::Empty{}, &wire::Cluster::Stub::Members);
            return members.members_size() == 2 && members.members(0).state() == "alive" && members.members(1).state() == "alive";
        });
    }
};

// Keep both real registrations alive and drive the same callback continuously
// across SIGTERM. A stale registration probes dispatch without renewing a lease.
void stop_with_heartbeats(ServiceProcess &master, const Endpoint &address, WorkerServer &worker) {
    auto stub = wire::Cluster::NewStub(transport_detail::channel_for(address, false, true));
    wire::HeartbeatReportRequest request;
    request.set_worker_id(worker.worker_id());
    request.set_incarnation(worker.incarnation());
    request.set_registration("stale");
    *request.mutable_inventory() = protobuf::to_wire(worker.inventory_value());
    const auto report = [&] {
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
        wire::Ack reply;
        auto status = stub->HeartbeatReport(&context, request, &reply);
        if (status.ok()) EXPECT_EQ(reply.state(), "reregister");
        return status.error_code();
    };
    ASSERT_EQ(report(), grpc::StatusCode::OK);
    auto stopped = std::async(std::launch::async, [&] { return master.stop(); });
    while (stopped.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready) {
        const auto code = report();
        if (code == grpc::StatusCode::OK) continue;
        EXPECT_TRUE(code == grpc::StatusCode::UNAVAILABLE || code == grpc::StatusCode::CANCELLED ||
                    code == grpc::StatusCode::RESOURCE_EXHAUSTED) << code;
        break;
    }
    ASSERT_TRUE(stopped.get());
    EXPECT_EQ(report(), grpc::StatusCode::UNAVAILABLE);
}

void verify_read(ClusterClient &frontend, const Endpoint &, const NativeQuery &query,
                 const std::string &mode, const fs::path &output, DuckDBExecutor &oracle,
                 const std::string &expected, uint64_t rows, std::string &baseline, std::string &id, bool measure = false) {
    const auto started = std::chrono::steady_clock::now();
    id = frontend.submit_plan(2, "postgres", query);
    ASSERT_TRUE(eventually([&] {
        try {
            auto status = frontend.wait_query(id, 500);
            return status.state != "queued" && status.state != "running";
        } catch (const WorkerBusy &busy) {
            if (std::string(busy.what()) != "query wait registry busy; retry the same query") throw;
            return false;
        }
    }));
    const auto result = frontend.query_artifact(id);
    ASSERT_EQ(result.state(), "succeeded") << result.detail();
    const auto ready = std::chrono::steady_clock::now();
    std::cout << mode << " foreground_ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(
        ready - started).count() << std::endl;
    const auto live = frontend.observe();
    std::string plan;
    for (const auto &entry : live.queries())
        if (entry.id() == id) plan = entry.execution_plan();
    ASSERT_FALSE(plan.empty());
    if (baseline.empty()) baseline = plan;
    EXPECT_EQ(plan, baseline);
    const auto download = std::chrono::steady_clock::now();
    const auto descriptor = frontend.open_result(id,"ndv-export",{});
    ASSERT_EQ(descriptor.token,result.key());
    ParquetOutputWriter writer(oracle,scalar_storage_schema(descriptor.schema),{output});
    protobuf::ResultBatchDecoder decoder;
    for (;;) {
        const auto reply = frontend.fetch_batch(id,"ndv-export",decoder.sequence());
        auto batch = decoder.consume(reply.batch(),descriptor.limits,descriptor.schema.size());
        if (!batch) continue;
        writer.append_result(*batch);
        if (batch->end) break;
    }
    writer.finish();
    frontend.close_result(id,"ndv-export");
    if (measure) {
        const auto end = std::chrono::steady_clock::now();
        std::cout << "d06_sample " << mode << " " << id << " "
                  << std::chrono::duration_cast<std::chrono::nanoseconds>(ready - started).count() << " "
                  << std::chrono::duration_cast<std::chrono::nanoseconds>(end - download).count() << std::endl;
    }
    ASSERT_TRUE(eventually([&] {
        try {
            frontend.release_query(id);
            return true;
        } catch (const WorkerBusy &busy) {
            if (std::string(busy.what()) != "query release registry busy; retry the same query") throw;
            return false;
        }
    })) << "query release remained busy";
    const auto actual = "SELECT * FROM read_parquet(" + sql_string(output.string()) + ")";
    EXPECT_EQ(oracle.query(actual).rows, rows);
    EXPECT_EQ(oracle.query("(" + actual + ") EXCEPT ALL (" + expected + ")").rows, 0u);
    EXPECT_EQ(oracle.query("(" + expected + ") EXCEPT ALL (" + actual + ")").rows, 0u);
}

TEST(DistributedNdv, ExplainUsesPinnedManifestWithoutLookingUpCachedJoinKeys) {
    Directory directory;
    ServiceProcess metadata_service;
    const auto endpoint = metadata_service.start(directory.path);
    MetadataClient client(endpoint);
    const MetadataTable table{"local", "default", "ndv"};
    DuckDBExecutor oracle((directory.path / "oracle").string());
    const auto head = seed_table(client, table, oracle);
    const auto read = client.begin_read_transaction(table, "explain-sample", 0, head.table_id);
    // Two eight-row files, two NULLs per file and three overlapping keys.
    client.publish_ndv(read, ndv_engine_version(), 2, {16, 12, 9});
    client.commit_read_transaction(table, read.transaction_id);
    ASSERT_FALSE(read.manifest_columns.empty());

    ServiceProcess master;
    const auto log = directory.path / "master.log";
    const auto address = master.launch(log, "coordinator=", {
        master_binary, "master", "127.0.0.1:0", (directory.path / "master").string(),
        "--master-metadata-endpoint", endpoint.str(), "--master-internal-table", "data=local.default.ndv",
        "--master-auto-rewrite-enabled", "off"});
    ClusterClient frontend(address, 5000);
    const auto binding = frontend.read_context("postgres", {"data"}).at(0);
    TableDefinition source({}, binding.source_schema);
    source.snapshot = binding.snapshot;
    auto query = test::join_query_fixture({{"data", source}}, "data", "data");
    test::query_outputs(query, {{"k", test::query_column(query, 1, "k")}});
    const auto trace_id = std::string(32, 'c');
    {
        RpcTraceContext trace("00-" + trace_id + "-abababababababab-01");
        EXPECT_FALSE(frontend.explain_plan("postgres", 2, encode_native_query(query)).empty());
    }
    ASSERT_TRUE(master.stop());
    std::ifstream logs(log);
    size_t scans = 0;
    for (std::string line; std::getline(logs, line);) {
        EXPECT_EQ(line.find("/lemo.wire.Metadata/LookupNdv"), line.npos);
        if (line.find("\"event\":\"fixed_scan_statistics\"") == line.npos ||
                line.find(trace_id) == line.npos) continue;
        ++scans;
        EXPECT_NE(line.find("\"columns_source\":\"manifest\""), line.npos) << line;
        EXPECT_NE(line.find("\"ndv_columns\":0"), line.npos) << line;
    }
    EXPECT_GT(scans, 0u);
    directory.success = !testing::Test::HasFailure();
}

TEST(DistributedNdv, CboReadsCachedJoinKeysWithoutObservationOrCollection) {
    Directory directory;
    ServiceProcess metadata_service;
    const auto endpoint = metadata_service.start(directory.path);
    MetadataClient client(endpoint);
    const MetadataTable table{"local", "default", "ndv"};
    DuckDBExecutor oracle((directory.path / "oracle").string());
    const auto head = seed_table(client, table, oracle);
    const auto read = client.begin_read_transaction(table, "cbo-sample", 0, head.table_id);
    ASSERT_TRUE(read.whole_table_ndv_absent);
    ASSERT_EQ(read.files.size(), 2u);
    const auto from = "read_parquet([" + sql_string(fixture_file(read.files.at(0)).string()) + "," + sql_string(fixture_file(read.files.at(1)).string()) + "])";
    ASSERT_EQ(oracle.query("SELECT count(*) FROM " + from +
        " HAVING count(*) = 16 AND count(k) = 12 AND count(DISTINCT k) = 9").rows, 1u);
    const auto expected = "SELECT a.k FROM " + from + " a JOIN " + from + " b ON a.k=b.k JOIN " +
        from + " c ON b.k=c.k";
    ServiceProcess master;
    const auto log = directory.path / "master.log";
    const auto address = master.launch(log, "coordinator=", {
        master_binary, "master", "127.0.0.1:0", (directory.path / "master").string(),
        "--master-metadata-endpoint", endpoint.str(), "--master-internal-table", "data=local.default.ndv",
        "--master-auto-rewrite-enabled", "off",
        "--query-cbo-join-reorder-enabled", "on"});
    ClusterClient frontend(address, 5000);
    RegisteredPair workers(directory.path, address);
    ASSERT_TRUE(workers.ready(frontend));
    const auto binding = frontend.read_context("postgres", {"data"}).at(0);
    TableDefinition source({}, binding.source_schema);
    source.snapshot = binding.snapshot;
    auto query = test::join_query_fixture({{"data", source}}, "data", "data");
    auto &block = query.native_blocks.front();
    query.relational->relations.push_back({3, "data", "t", source});
    block.inputs.push_back({3, 0, "t", source.schema});
    block.joins.push_back({3, 0, 0, NativeJoinKind::Inner, {}});
    block.joins.push_back({0, 3, 4, NativeJoinKind::Inner,
        test::join_key_fixture(test::query_column(query, 2, "k"), test::query_column(query, 3, "k"), false)});
    block.join_root = 5;
    test::query_outputs(query, {{"k", test::query_column(query, 1, "k")}});
    validate_native_query(query);

    // Six keys have one occurrence and three have two. All NULLs are excluded.
    for (const std::string name : {"cold", "warm"}) {
        if (name == "warm") client.publish_ndv(read, ndv_engine_version(), 2, {16, 12, 9});
        const auto trace_id = std::string(32, name == "cold" ? 'a' : 'b');
        RpcTraceContext trace("00-" + trace_id + "-abababababababab-01");
        std::string plan, id;
        ASSERT_NO_FATAL_FAILURE(verify_read(frontend, address, query, name, directory.path / (name + ".parquet"),
            oracle, expected, 30, plan, id));
    }
    // Observation must see a later publication even on the original cold read.
    const TableCatalog fixed{{"data", fixed_metadata_source(read)}};
    FixedCostCatalog costs;
    const auto groups = lookup_planning_ndv(endpoint, query, fixed, {{"data", read}}, {"data"}, {}, true, &costs);
    EXPECT_TRUE(groups.empty());
    ASSERT_EQ(costs.size(), 1u);
    const auto &columns = costs.at("data").columns;
    ASSERT_EQ(columns.size(), 1u);
    EXPECT_EQ(columns.at(2).ndv.value, 9u);
    EXPECT_EQ(columns.at(2).nulls, 4u);

    // A reply without a hint must keep normal lookup, even alongside an
    // older acquisition of the same table that reported an empty cache.
    auto unknown = read;
    unknown.whole_table_ndv_absent = false;
    FixedCostCatalog mixed;
    lookup_planning_ndv(endpoint, query, {{"data", fixed.at("data")}, {"alias", fixed.at("data")}},
                        {{"data", read}, {"alias", unknown}}, {"data", "alias"}, {}, false, &mixed);
    ASSERT_EQ(mixed.size(), 2u);
    EXPECT_EQ(mixed.at("data").columns.at(2).ndv.value, 9u);

    workers.stop_heartbeats();
    ASSERT_TRUE(master.stop());
    std::ifstream logs(log);
    std::vector<std::string> regions;
    std::vector<std::string> lookups;
    for (std::string line; std::getline(logs, line);) {
        EXPECT_EQ(line.find("\"event\":\"ndv_observation\""), line.npos);
        if (line.find("\"event\":\"cbo_join_reorder\"") != line.npos) regions.push_back(line);
        if (line.find("\"method\":\"/lemo.wire.Metadata/LookupNdv\"") != line.npos) lookups.push_back(line);
    }
    ASSERT_EQ(lookups.size(), 1u);
    EXPECT_NE(lookups.front().find(std::string(32, 'b')), std::string::npos);
    ASSERT_EQ(regions.size(), 2u);
    for (size_t i = 0; i < regions.size(); ++i) {
        EXPECT_NE(regions[i].find(std::string(32, i ? 'b' : 'a')), std::string::npos);
        EXPECT_NE(regions[i].find("\"dp_search\":\"performed\""), std::string::npos);
        EXPECT_NE(regions[i].find("\"join_keys\":2"), std::string::npos);
        EXPECT_NE(regions[i].find("\"join_keys_with_stats\":" + std::to_string(i * 2)), std::string::npos);
    }
    client.commit_read_transaction(table, read.transaction_id);
    directory.success = !testing::Test::HasFailure();
}

TEST(DistributedNdv, ResidentMasterPublishesOnlyWithDemandAndCapacity) {
    Directory directory;
    ServiceProcess metadata_service;
    const auto endpoint = metadata_service.start(directory.path);
    MetadataClient client(endpoint);
    const MetadataTable table{"local", "default", "ndv"};
    DuckDBExecutor oracle((directory.path / "oracle").string());
    const auto head = seed_table(client, table, oracle);
    const auto read = client.begin_read_transaction(table, "ndv-proof", 0, head.table_id);
    const auto decision = [&] {
        return client.plan_ndv(read, ndv_engine_version(), {true, 16, 2, {2}, {}}).reason;
    };
    std::string baseline;
    std::vector<std::string> observed_values;
    for (const std::string mode : {"default", "cold", "busy", "enabled", "warm", "off", "both"}) {
        const bool observe = mode == "cold" || mode == "warm" || mode == "both";
        const bool cached = mode == "warm" || mode == "off" || mode == "both";
        const auto root = directory.path / mode;
        fs::create_directories(root);
        const auto log = root / "master.log";
        std::vector<std::string> command{master_binary, "master", "127.0.0.1:0", (root / "master").string(),
            "--master-metadata-endpoint", endpoint.str(), "--master-internal-table", "data=local.default.ndv",
            "--master-auto-rewrite-enabled", "off", "--master-auto-rewrite-resource-percent", mode == "busy" ? "0" : "100"};
        if (observe || mode == "off")
            command.insert(command.end(), {"--master-ndv-observation-enabled", observe ? "on" : "off"});
        if (mode == "enabled" || mode == "busy" || mode == "both") command.insert(command.end(), {"--master-auto-ndv-enabled", "on",
            "--master-auto-ndv-max-rows", "16", "--master-auto-ndv-max-files", "2",
            "--master-auto-ndv-window-ms", "500", "--master-auto-ndv-queue-capacity", "1",
            "--master-auto-ndv-retry-delay-ms", "100"});
        ServiceProcess master;
        const auto address = master.launch(log, "coordinator=", command);
        ClusterClient frontend(address, 5000);
        RegisteredPair workers(root, address);
        ASSERT_TRUE(workers.ready(frontend));
        const auto source = frontend.read_context("postgres", {"data"}).at(0);
        auto query = rewrite_files_query(source);
        test::query_outputs(query, {{"k", test::query_column(query, 1, "k")}});
        const auto run = [&](const std::string &name) {
            std::string id;
            const auto expected = "SELECT k FROM read_parquet([" + sql_string(fixture_file(read.files.at(0)).string()) + "," +
                                  sql_string(fixture_file(read.files.at(1)).string()) + "])";
            verify_read(frontend, address, query, mode, root / name, oracle, expected, 16, baseline, id);
        };
        const auto logged = [&](const std::string &reason) {
            std::ifstream lines(log);
            for (std::string line; std::getline(lines, line);)
                if (line.find("ndv_decision") != line.npos && line.find(reason) != line.npos) return true;
            return false;
        };
        ASSERT_EQ(decision(), cached ? metadata::NdvReason::Cached : metadata::NdvReason::Collect);
        ASSERT_NO_FATAL_FAILURE(run("first.parquet"));
        if (mode == "enabled") {
            ASSERT_TRUE(eventually([&] { return decision() == metadata::NdvReason::Cached && logged("published"); }));
            ASSERT_NO_FATAL_FAILURE(run("again.parquet"));
            EXPECT_TRUE(eventually([&] { return logged("cached"); }));
        } else if (mode == "busy") {
            EXPECT_TRUE(eventually([&] { return logged("no_maintenance_slot"); }));
        } else if (mode == "both") {
            EXPECT_TRUE(eventually([&] { return logged("cached"); }));
        }
        workers.stop_heartbeats();
        ASSERT_TRUE(master.stop());
        if (mode != "enabled" && mode != "busy" && mode != "both") EXPECT_FALSE(logged(""));
        if (mode == "both") EXPECT_FALSE(logged("published"));
        EXPECT_EQ(decision(), cached || mode == "enabled" ? metadata::NdvReason::Cached : metadata::NdvReason::Collect);
        unsigned summaries = 0, observations = 0;
        std::ifstream logs(log);
        for (std::string line; std::getline(logs, line);) {
            if (line.find("\"event\":\"ndv_lookup\"") != line.npos) {
                ++summaries;
                std::cout << mode << " " << line << std::endl;
                EXPECT_NE(line.find("\"eligible\":1,"), line.npos);
                EXPECT_NE(line.find("\"requests\":1,"), line.npos);
                EXPECT_NE(line.find(cached ? "\"hits\":1," : "\"hits\":0,"), line.npos);
                EXPECT_NE(line.find("\"lookup_ns\":"), line.npos);
            }
            if (line.find("\"event\":\"ndv_observation\"") == line.npos) continue;
            ++observations;
            EXPECT_NE(line.find("\"field_id\":2,"), line.npos);
            if (cached) {
                EXPECT_NE(line.find("\"reason\":\"hit\""), line.npos);
                observed_values.push_back(line);
            } else {
                EXPECT_NE(line.find("\"reason\":\"missing\""), line.npos);
                EXPECT_EQ(line.find("approx_ndv"), line.npos);
            }
        }
        EXPECT_EQ(summaries, observe ? 1u : 0u);
        EXPECT_EQ(observations, observe ? 1u : 0u);
    }
    const auto version = ndv_engine_version();
    const auto hits = client.lookup_ndv(read, version, {1, 2}, 1000);
    ASSERT_TRUE(hits);
    ASSERT_EQ(hits->size(), 1u);
    EXPECT_EQ(hits->at(2).non_null, 12u);
    const auto other_version = client.lookup_ndv(read, "unknown", {2}, 1000);
    ASSERT_TRUE(other_version);
    EXPECT_TRUE(other_version->empty());
    auto incomplete = read;
    incomplete.files.pop_back();
    EXPECT_FALSE(client.lookup_ndv(incomplete, version, {2}, 1000));
    EXPECT_THROW(client.lookup_ndv(read, version, {2, 2}, 1000), MetadataError);
    EXPECT_THROW(client.lookup_ndv(read, version, {999}, 1000), MetadataError);
    EXPECT_THROW(client.lookup_ndv(read, version, {}, 1000), MetadataError);
    CancellationSource stopped;
    stopped.cancel();
    EXPECT_THROW(client.lookup_ndv(read, version, {2}, 1000, CancellationContext{}.with(stopped.token())), Cancelled);
    client.commit_read_transaction(table, read.transaction_id);
    EXPECT_FALSE(client.lookup_ndv(read, version, {2}, 1000));
    // Read only committed catalog state after all Master processes have drained.
    sqlite3 *raw = nullptr;
    const auto status = sqlite3_open_v2((directory.path / "warehouse/data/catalog.db").c_str(),
                                        &raw, SQLITE_OPEN_READONLY, nullptr);
    std::unique_ptr<sqlite3, decltype(&sqlite3_close)> db(raw, sqlite3_close);
    ASSERT_EQ(status, SQLITE_OK);
    sqlite3_stmt *statement = nullptr;
    ASSERT_EQ(sqlite3_prepare_v2(raw, "SELECT field_id,rows,nulls,ndv FROM ice_ndv", -1,
                                 &statement, nullptr), SQLITE_OK);
    std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)> row(statement, sqlite3_finalize);
    ASSERT_EQ(sqlite3_step(statement), SQLITE_ROW);
    EXPECT_EQ(sqlite3_column_int(statement, 0), 2);
    EXPECT_EQ(sqlite3_column_int64(statement, 1), 16);
    EXPECT_EQ(sqlite3_column_int64(statement, 2), 4);
    const auto stored = sqlite3_column_int64(statement, 3);
    EXPECT_EQ(sqlite3_step(statement), SQLITE_DONE);
    EXPECT_EQ(hits->at(2).estimate, static_cast<uint64_t>(stored));
    ASSERT_EQ(observed_values.size(), 2u);
    for (const auto &observed : observed_values)
        EXPECT_NE(observed.find("\"approx_ndv\":" + std::to_string(stored) + "}"), observed.npos);
    const auto input = "read_parquet([" + sql_string(fixture_file(read.files.at(0)).string()) + "," + sql_string(fixture_file(read.files.at(1)).string()) + "])";
    const auto exact = oracle.query("SELECT count(DISTINCT k) FROM " + input, [&](duckdb_data_chunk raw) {
        const auto value = reinterpret_cast<d::DataChunk *>(raw)->GetValue(0, 0).GetValue<int64_t>();
        EXPECT_EQ(value, 9);
        std::cout << "ndv_sample exact=" << value << " approximate=" << stored
                  << " abs_error=" << std::abs(value - stored) << std::endl;
        return true;
    });
    EXPECT_EQ(exact.rows, 1u);
    const auto sql = "SELECT approx_count_distinct(k) FROM read_parquet([" + sql_string(fixture_file(read.files.at(0)).string()) +
                     "," + sql_string(fixture_file(read.files.at(1)).string()) + "]) HAVING approx_count_distinct(k) = " + std::to_string(stored);
    EXPECT_EQ(oracle.query(sql).rows, 1u);
    directory.success = !testing::Test::HasFailure();
}

TEST(DistributedNdv, SingleSparseFileBoundsBothTableAndFileEstimates) {
    Directory directory;
    ServiceProcess metadata_service;
    const auto endpoint = metadata_service.start(directory.path);
    MetadataClient client(endpoint);
    const MetadataTable table{"local", "default", "ndv"};
    DuckDBExecutor oracle((directory.path / "oracle").string());
    const auto head = seed_files(client, table, oracle, {{1, "k", {LogicalTypeId::BigInt}}}, 4096,
        [](uint32_t) { return "SELECT i * 1000003 AS k FROM range(4096) t(i)"; }, 1);
    const auto read = client.begin_read_transaction(table, "one-file", 0, head.table_id);
    ASSERT_EQ(read.files.size(), 1u);
    const auto from = " FROM read_parquet(" + sql_string(fixture_file(read.files.front()).string()) + ")";
    ASSERT_EQ(oracle.query("SELECT count(*)" + from +
        " HAVING count(DISTINCT k) = 4096 AND approx_count_distinct(k) > count(*)").rows, 1u);
    ServiceProcess master;
    const auto address = master.launch(directory.path / "master.log", "coordinator=", {
        master_binary, "master", "127.0.0.1:0", (directory.path / "master").string(),
        "--master-metadata-endpoint", endpoint.str(), "--master-internal-table", "data=local.default.ndv",
        "--master-auto-rewrite-enabled", "off", "--master-auto-rewrite-resource-percent", "100",
        "--master-auto-ndv-enabled", "on"});
    ClusterClient frontend(address, 5000);
    RegisteredPair workers(directory.path, address);
    ASSERT_TRUE(workers.ready(frontend));
    auto query = rewrite_files_query(frontend.read_context("postgres", {"data"}).at(0));
    auto &block = query.native_blocks.front();
    block.aggregation = true;
    block.groups = {test::query_column(query, 1, "k")};
    test::query_outputs(query, {{"k", block.groups.front()}});
    validate_native_query(query);
    std::string plan, id;
    ASSERT_NO_FATAL_FAILURE(verify_read(frontend, address, query, "single-sparse", directory.path / "out.parquet",
        oracle, "SELECT k" + from + " GROUP BY k", 4096, plan, id));
    MetadataClient::FileNdvBatch files{1};
    ASSERT_TRUE(eventually([&] {
        const auto whole = client.lookup_ndv(read, ndv_engine_version(), {1}, 1000, {}, &files);
        return whole && whole->count(1) && whole->at(1).estimate == 4096 && files.files.size() == 1 &&
               files.files.front().sample && files.files.front().sample->estimate == 4096;
    }));
    workers.stop_heartbeats();
    ASSERT_TRUE(master.stop());
    client.commit_read_transaction(table, read.transaction_id);
    directory.success = !testing::Test::HasFailure();
}

TEST(DistributedNdv, SliceEstimatesUseOnlyTaskOwnedRowGroups) {
    Directory directory;
    ServiceProcess metadata_service;
    const auto endpoint = metadata_service.start(directory.path);
    MetadataClient client(endpoint);
    const MetadataTable table{"local", "default", "ndv"};
    DuckDBExecutor oracle((directory.path / "oracle").string());
    const auto head = seed_files(client, table, oracle, {{1, "k", {LogicalTypeId::BigInt}}}, 8192,
        [](uint32_t) {
            return "SELECT CASE WHEN i < 2048 THEN CASE WHEN i%4<>0 THEN i%4 END "
                   "WHEN i < 4096 THEN i%17 WHEN i < 6144 THEN 999 END AS k FROM range(8192) t(i)";
        }, 1, true);
    const auto read = client.begin_read_transaction(table, "slices", 0, head.table_id);
    ASSERT_EQ(read.files.size(), 1u);
    const auto from = " FROM read_parquet(" + sql_string(fixture_file(read.files[0]).string()) + ", file_row_number=true)";
    const auto expected = "SELECT k, count(*)" + from + " GROUP BY k";
    std::vector<uint64_t> counts;
    for (size_t n = 0; n < 4; ++n)
        counts.push_back(oracle.query("SELECT k" + from + " WHERE file_row_number BETWEEN " +
            std::to_string(n * 2048) + " AND " + std::to_string((n + 1) * 2048 - 1) + " GROUP BY k").rows);
    ASSERT_EQ(counts, (std::vector<uint64_t>{4, 17, 1, 1}));
    // A failed optional probe must not change the pin or suppress another file's evidence.
    {
        auto source = fixed_metadata_source(read);
        const auto &uri = read.files.front();
        const auto broken = uri + ".bad";
        std::ofstream(fixture_file(broken)) << "corrupt footer";
        source.object_uris.insert(source.object_uris.begin(), broken);
        source.file_statistics[broken] = source.file_statistics.at(uri);
        source.file_statistics[broken].data_bytes = fs::file_size(fixture_file(broken));
        TableCatalog fixed{{"data", source}};
        collect_managed_row_groups(fixed, 1, {});
        const auto &result = fixed.at("data");
        EXPECT_EQ(result.object_uris, source.object_uris);
        EXPECT_EQ(result.file_row_groups.count(broken), 0u);
        EXPECT_FALSE(result.file_statistics.at(broken).rows_known);
        ASSERT_EQ(result.file_row_groups.at(uri).size(), 4u);
        auto mismatch = fixed_metadata_source(read);
        ++mismatch.file_statistics.at(uri).data_bytes;
        TableCatalog invalid{{"data", mismatch}};
        collect_managed_row_groups(invalid, 1, {});
        EXPECT_TRUE(invalid.at("data").file_row_groups.empty());
        EXPECT_FALSE(invalid.at("data").file_statistics.at(uri).rows_known);
        fs::remove(fixture_file(broken));
    }
    // Read the same snapshot through a registered catalog alias and both managed planners.
    const auto pin = client.begin_read_transaction(table, "manifest", 0, head.table_id, {}, true);
    ASSERT_FALSE(pin.pinned_iceberg_uuid.empty());
    ASSERT_EQ(pin.metadata, read.metadata);
    for (const std::string mode : {"split", "whole", "metadata", "pinned", "metadata-off", "pinned-off", "at-target"}) {
        const bool managed = mode != "split" && mode != "whole";
        const bool enabled = mode != "whole" && mode.find("-off") == mode.npos;
        const bool sliced = enabled && mode != "at-target";
        const auto target = mode == "at-target" ? std::to_string(fs::file_size(fixture_file(read.files.front()))) : "1";
        SCOPED_TRACE(mode);
        const auto root = directory.path / mode;
        fs::create_directories(root);
        const auto log = root / "master.log";
        ServiceProcess master;
        const auto address = master.launch(log, "coordinator=", {
            master_binary, "master", "127.0.0.1:0", (root / "master").string(),
            "--master-metadata-endpoint",
            endpoint.str(),
            managed ? "--master-internal-table" : "--master-catalog-table",
            "data=local.default.ndv",
            "--master-extension-directory", extension_directory,
            "--query-iceberg-scan-planner", mode.rfind("pinned", 0) == 0 ? "master" : "metadata",
            "--query-source-partition-bytes", target, "--query-aqe-enabled", "off",
            "--query-source-row-group-splitting-enabled", enabled ? "on" : "off"});
        ClusterClient frontend(address, 5000);
        RegisteredPair workers(root, address);
        ASSERT_TRUE(workers.ready(frontend));
        auto query = rewrite_files_query(frontend.read_context("postgres", {"data"}).at(0));
        auto &block = query.native_blocks.front();
        const auto key = test::query_column(query, 1, "k");
        block.aggregation = true;
        block.groups = {key};
        block.aggregates = {{"count_star", {LogicalTypeId::BigInt}, {}}};
        test::query_outputs(query, {{"k", key}, {"n", test::aggregate_reference({LogicalTypeId::BigInt}, 1, false)}});
        validate_native_query(query);
        std::string plan, id;
        RpcTraceContext trace("00-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-abababababababab-01");
        ASSERT_NO_FATAL_FAILURE(verify_read(frontend, address, query, mode, root / "out.parquet", oracle,
            expected, 19, plan, id));
        workers.stop_heartbeats();
        ASSERT_TRUE(master.stop());
        std::ifstream logs(log);
        std::set<size_t> seen;
        size_t scan_stages = 0, observations = 0, probes = 0;
        const size_t tasks = sliced ? counts.size() : 1;
        for (std::string line; std::getline(logs, line);) {
            if (line.find("\"event\":\"managed_row_groups\"") != line.npos) {
                ++probes;
                std::cout << "ndv_footer " << mode << " " << line << std::endl;
                const auto files = std::to_string(unsigned(sliced));
                EXPECT_NE(line.find("\"attempted_files\":" + files + ","), line.npos);
                EXPECT_NE(line.find("\"attached_files\":" + files + ","), line.npos);
                EXPECT_NE(line.find("\"failed_files\":0,"), line.npos);
            }
            if (line.find("\"event\":\"stage_state\"") != line.npos &&
                line.find("\"request_id\":\"" + id + "\"") != line.npos &&
                line.find("\"stage_id\":1,") != line.npos && line.find("\"state\":\"completed\"") != line.npos) {
                ++scan_stages;
                EXPECT_NE(line.find("\"round_selected_tasks\":" + std::to_string(tasks) + ","), line.npos);
                if (sliced) EXPECT_NE(line.find("\"round_output_rows\":23,"), line.npos);
            }
            if (line.find("\"event\":\"partial_task_estimate\"") == line.npos) continue;
            ++observations;
            std::cout << "ndv_slice " << mode << " " << line << std::endl;
            if (!sliced) {
                EXPECT_EQ(line.find("row-group-ndv"), line.npos);
                continue;
            }
            for (size_t n = 0; n < counts.size(); ++n) {
                if (line.find("\"scan_partition\":" + std::to_string(n) + ",") == line.npos) continue;
                EXPECT_TRUE(seen.insert(n).second);
                EXPECT_NE(line.find("\"reason\":\"row-group-ndv\""), line.npos);
                EXPECT_NE(line.find("\"estimated_rows\":" + std::to_string(counts[n]) + ","), line.npos);
                EXPECT_NE(line.find("\"state_plain_bytes_at_point\":" + std::to_string(8 * counts[n]) + "}"), line.npos);
            }
        }
        EXPECT_EQ(probes, unsigned(enabled));
        EXPECT_EQ(scan_stages, 1u);
        EXPECT_EQ(observations, tasks);
        if (sliced) EXPECT_EQ(seen.size(), tasks);
    }
    client.commit_read_transaction(table, pin.transaction_id);
    client.commit_read_transaction(table, read.transaction_id);
    directory.success = !testing::Test::HasFailure();
}

TEST(DistributedNdv, ManagedPackingIsIndependentOfSketchObservation) {
    Directory directory;
    ServiceProcess metadata_service;
    const auto endpoint = metadata_service.start(directory.path);
    MetadataClient client(endpoint);
    const MetadataTable table{"local", "default", "ndv"};
    DuckDBExecutor oracle((directory.path / "oracle").string());
    // Identical domains in all four files. Each packed pair must count NULL once.
    const auto head = seed_files(client, table, oracle, {{1, "k", {LogicalTypeId::BigInt}}}, 1024,
        [](uint32_t) { return "SELECT CASE WHEN i%10<>0 THEN (i%257)*1000003 END AS k FROM range(1024) t(i)"; }, 4);
    const auto read = client.begin_read_transaction(table, "packed", 0, head.table_id);
    ASSERT_EQ(read.files.size(), 4u);
    ASSERT_EQ(read.file_bytes.size(), 4u);
    std::string paths;
    for (size_t i = 0; i < 4; ++i) {
        EXPECT_EQ(read.file_bytes[i], fs::file_size(fixture_file(read.files[i])));
        paths += (paths.empty() ? "" : ",") + sql_string(fixture_file(read.files[i]).string());
    }
    const auto from = " FROM read_parquet([" + paths + "])";
    const auto expected = "SELECT k, count(*)" + from + " GROUP BY k";
    std::string packed_plan;
    uint64_t groups = 0;
    for (const std::string mode : {"unpacked", "packed", "observed", "single"}) {
        SCOPED_TRACE(mode);
        const auto root = directory.path / mode;
        fs::create_directories(root);
        const auto log = root / "master.log";
        ServiceProcess master;
        const auto address = master.launch(log, "coordinator=", {
            master_binary, "master", "127.0.0.1:0", (root / "master").string(),
            "--master-metadata-endpoint", endpoint.str(), "--master-internal-table", "data=local.default.ndv",
            "--master-auto-rewrite-enabled", "off", "--master-auto-rewrite-resource-percent", "100",
            "--query-source-small-file-packing-enabled", (mode == "unpacked" || mode == "single") ? "off" : "on",
            "--master-ndv-observation-enabled", (mode == "observed" || mode == "single") ? "on" : "off",
            "--master-auto-ndv-enabled", mode == "unpacked" ? "on" : "off"});
        ClusterClient frontend(address, 5000);
        RegisteredPair workers(root, address);
        ASSERT_TRUE(workers.ready(frontend));
        auto query = rewrite_files_query(frontend.read_context("postgres", {"data"}).at(0));
        auto &block = query.native_blocks.front();
        const auto key = test::query_column(query, 1, "k");
        block.aggregation = true;
        block.groups = {key};
        block.aggregates = {{"count_star", {LogicalTypeId::BigInt}, {}}};
        test::query_outputs(query, {{"k", key}, {"n", test::aggregate_reference({LogicalTypeId::BigInt}, 1, false)}});
        validate_native_query(query);
        std::string plan, id;
        RpcTraceContext trace("00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-abababababababab-01");
        ASSERT_NO_FATAL_FAILURE(verify_read(frontend, address, query, mode, root / "out.parquet", oracle,
            expected, 258, (mode == "unpacked" || mode == "single") ? plan : packed_plan, id));
        if (mode == "unpacked") {
            MetadataClient::FileNdvBatch files{1};
            ASSERT_TRUE(eventually([&] {
                return client.lookup_ndv(read, ndv_engine_version(), {1}, 1000, {}, &files) &&
                    files.files.size() == 4 && std::all_of(files.files.begin(), files.files.end(),
                        [](const auto &f) { return f.sample && f.sample->hll_p10.size() == 1024; });
            }));
            groups = files.files.front().sample->estimate + 1;
            ASSERT_EQ(oracle.query("SELECT count(*)" + from + " HAVING approx_count_distinct(k)+1=" +
                std::to_string(groups)).rows, 1u);
        }
        workers.stop_heartbeats();
        ASSERT_TRUE(master.stop());
        std::ifstream logs(log);
        const unsigned expected_tasks = (mode == "unpacked" || mode == "single") ? 4 : 2;
        size_t tasks = 0, scan_stages = 0;
        for (std::string line; std::getline(logs, line);) {
            if (line.find("\"event\":\"stage_state\"") != line.npos &&
                line.find("\"request_id\":\"" + id + "\"") != line.npos &&
                line.find("\"stage_id\":1,") != line.npos && line.find("\"state\":\"completed\"") != line.npos) {
                ++scan_stages;
                EXPECT_NE(line.find("\"round_selected_tasks\":" + std::to_string(expected_tasks) + ","), line.npos);
                EXPECT_NE(line.find("\"round_output_rows\":" + std::to_string(expected_tasks * 258) + ","), line.npos);
            }
            if (line.find("\"event\":\"partial_task_estimate\"") == line.npos) continue;
            ++tasks;
            std::cout << "ndv_packed " << mode << " actual=258 " << line << std::endl;
            if (mode == "observed") {
                EXPECT_NE(line.find("\"reason\":\"packed-file-ndv\""), line.npos);
                EXPECT_NE(line.find("\"estimated_rows\":" + std::to_string(groups) + ","), line.npos);
                EXPECT_NE(line.find("\"upper_rows\":2048,"), line.npos);
            } else if (mode == "single") {
                EXPECT_NE(line.find("\"reason\":\"file-ndv\""), line.npos);
                EXPECT_NE(line.find("\"upper_rows\":1024,"), line.npos);
            } else EXPECT_EQ(line.find("file-ndv"), line.npos);
        }
        EXPECT_EQ(scan_stages, 1u);
        EXPECT_EQ(tasks, expected_tasks);
    }
    client.commit_read_transaction(table, read.transaction_id);
    directory.success = !testing::Test::HasFailure();
}

struct EncodingWorkers {
    ServiceProcess first, second;

    void start(const fs::path &root, const Endpoint &address, const std::string &experiment) {
        for (auto *worker : {&first, &second}) {
            const std::string name = worker == &first ? "a" : "b";
            worker->launch(root / (name + ".log"), "worker=",
                {master_binary, "worker", address.str(), "127.0.0.1:0", (root / name).string()}, experiment);
        }
    }

    void verify(const fs::path &root, const std::string &experiment,
                const std::map<std::string, uint64_t> &expected) {
        std::map<std::string, uint64_t> written;
        std::set<std::string> seen;
        for (const auto name : {"a.log", "b.log"}) {
            std::ifstream log(root / name);
            ASSERT_TRUE(log);
            for (std::string line; std::getline(log, line);) {
                if (line.find("\"event\":\"fragment_execution_timing\"") != line.npos &&
                    line.find("\"stage_id\":1,") != line.npos)
                    std::cout << "d06_fragment " << line << std::endl;
                if (line.find("\"event\":\"shuffle_writer_timing\"") == line.npos ||
                    line.find("-stage-1-task-") == line.npos) continue;
                EXPECT_NE(line.find("\"experiment\":\"" + experiment + "\""), line.npos);
                EXPECT_NE(line.find("\"buckets\":2,"), line.npos);
                std::cout << "d06_writer " << line << std::endl;
                const std::string bytes = "\"write_bytes\":";
                const auto start = line.find(bytes);
                ASSERT_NE(start, line.npos);
                for (const auto &item : expected) {
                    for (uint32_t task = 0; task < 4; ++task) {
                        const auto key = remote_task_key({item.first, 1, task, 0});
                        if (line.find("/tasks/" + key + "/") == line.npos) continue;
                        EXPECT_TRUE(seen.insert(key).second);
                        written[item.first] += std::stoull(line.substr(start + bytes.size()));
                    }
                }
            }
        }
        EXPECT_EQ(seen.size(), expected.size() * 4);
        EXPECT_EQ(written, expected);
    }
};

void verify_group_decisions(Layout layout, bool encoding = false) {
    const bool packed = layout == Layout::Pack;
    const bool sliced = layout == Layout::Slice;
    const auto tasks = sliced ? 4u : 2u;
    const auto rows_per_task = 8192 / tasks;
    const char trace_prefix = encoding ? 'd' : sliced ? 'c' : packed ? 'b' : 'a';
    Directory directory;
    ServiceProcess metadata_service;
    const auto endpoint = metadata_service.start(directory.path);
    MetadataClient client(endpoint);
    const MetadataTable table{"local", "default", "ndv"};
    DuckDBExecutor oracle((directory.path / "oracle").string());
    struct Profile {
        std::string name;
        std::vector<uint64_t> groups;
        uint64_t result_groups;
        bool has_point = true;
        uint64_t partial_rows() const {
            uint64_t total = 0;
            for (const auto value : groups) total += value;
            return total;
        }
    };
    std::vector<Profile> profiles;
    if (sliced) {
        profiles = {{"mixed_keys", {4, 17, 1, 1}, 19}, {"repeat_keys", {257, 257, 257, 257}, 257},
                    {"unique_keys", {2048, 2048, 2048, 2048}, 8192, false}};
    } else if (packed) {
        // Every pair shares the same prefix and has disjoint private tails.
        profiles = {{"identical", {1536, 1536}, 1536}, {"overlap_keys", {2304, 2304}, 3840},
                    {"disjoint_keys", {3072, 3072}, 6144}};
    } else {
        profiles = {{"dense_repeat", {257, 257}, 257}, {"sparse_repeat", {257, 257}, 257},
                    {"dense_unique", {4096, 4096}, 4096}, {"sparse_unique", {4096, 4096}, 4096}};
    }
    LogicalSchema schema;
    for (uint32_t i = 0; i < profiles.size(); ++i)
        schema.push_back({i + 1, profiles[i].name, {LogicalTypeId::BigInt}});
    const auto file_count = sliced ? 1u : packed ? 4u : 2u;
    const auto head = seed_files(client, table, oracle, schema, 8192 / file_count, [packed, sliced](uint32_t file) {
        if (sliced) {
            return std::string("SELECT CASE WHEN i < 2048 THEN CASE WHEN i%4<>0 THEN i%4 END "
                               "WHEN i < 4096 THEN i%17 WHEN i < 6144 THEN 999 END AS mixed_keys, "
                               "(i%257)*1000003 AS repeat_keys, i*1000003 AS unique_keys FROM range(8192) t(i)");
        }
        if (packed) {
            const auto offset = std::to_string(file * 1536);
            return "SELECT k AS identical, CASE WHEN k<768 THEN k ELSE k+" + offset +
                   " END AS overlap_keys, k+" + offset + " AS disjoint_keys FROM (SELECT i%1536 AS k FROM range(2048) t(i))";
        }
        return std::string("SELECT i%257 AS dense_repeat, (i%257)*1000003 AS sparse_repeat, "
                           "i AS dense_unique, i*1000003 AS sparse_unique FROM range(4096) t(i)");
    }, file_count, sliced);
    const auto read = client.begin_read_transaction(table, "decision", 0, head.table_id);
    ASSERT_EQ(read.files.size(), file_count);
    auto files = read.files;
    // Independent DuckDB reference for each stable size-ordered pack.
    if (packed) std::stable_sort(files.begin(), files.end(), [](const auto &a, const auto &b) {
        return fs::file_size(fixture_file(a)) > fs::file_size(fixture_file(b));
    });
    const auto source = [&](size_t start, size_t count) {
        std::string paths;
        for (size_t i = start; i < start + count; ++i)
            paths += (paths.empty() ? "" : ",") + sql_string(fixture_file(files.at(i)).string());
        return " FROM read_parquet([" + paths + "])";
    };
    const auto from = source(0, file_count);
    std::map<std::string, std::string> plans;
    std::map<std::string, uint64_t> estimates;
    if (sliced) {
        const auto path = sql_string(fixture_file(files.front()).string());
        for (const auto &profile : profiles) {
            const auto footer = "SELECT * FROM parquet_metadata(" + path + ") WHERE path_in_schema=" +
                                sql_string(profile.name) + (profile.has_point ? "" : " AND stats_distinct_count IS NULL");
            ASSERT_EQ(oracle.query(footer).rows, tasks);
            for (unsigned task = 0; task < tasks; ++task) {
                const auto sql = "SELECT " + profile.name + " FROM read_parquet(" + path +
                    ", file_row_number=true) WHERE file_row_number BETWEEN " + std::to_string(task * rows_per_task) +
                    " AND " + std::to_string((task + 1) * rows_per_task - 1) + " GROUP BY " + profile.name;
                const auto actual = oracle.query(sql).rows;
                ASSERT_EQ(actual, profile.groups.at(task));
                if (profile.has_point) estimates[profile.name + std::to_string(task)] = actual;
            }
        }
    }
    // Slices rely solely on footer statistics. Only whole files need a collection pass.
    std::vector<std::string> options{"baseline", "no-bloom", "no-dictionary"};
#ifdef LEMO_NDV_PARQUET_DIAGNOSTICS
    options.emplace_back("no-statistics");
#endif
    for (unsigned pass = sliced ? 1 : 0; pass <= (encoding ? 2 * options.size() : 4); ++pass) {
        const bool disable = encoding ? pass % 2 == 0 : pass == 2 || pass == 3;
        const std::string mode = disable ? "off" : "on";
        const auto &experiment = options.at(encoding ? (pass - 1) / 2 : 0);
        const auto root = directory.path / std::to_string(pass);
        fs::create_directories(root);
        const auto log = root / "master.log";
        ServiceProcess master;
        const auto address = master.launch(log, "coordinator=", {
            master_binary, "master", "127.0.0.1:0", (root / "master").string(),
            "--master-metadata-endpoint", endpoint.str(), "--master-internal-table", "data=local.default.ndv",
            "--master-auto-rewrite-enabled", "off", "--master-auto-rewrite-resource-percent", "100",
            "--query-source-small-file-packing-enabled", packed ? "on" : "off", "--query-aqe-enabled", "off",
            "--query-source-row-group-splitting-enabled", "on",
            "--query-source-partition-bytes", sliced ? "1" : "134217728",
            "--query-state-aggregates-enabled", mode, "--master-ndv-observation-enabled", sliced ? "off" : "on",
            "--master-auto-ndv-enabled", pass ? "off" : "on"});
        ClusterClient frontend(address, 5000);
        std::unique_ptr<RegisteredPair> workers;
        EncodingWorkers processes;
        if (encoding) processes.start(root, address, experiment);
        else workers = std::make_unique<RegisteredPair>(root, address);
        ASSERT_TRUE(RegisteredPair::ready(frontend));
        const auto all = rewrite_files_query(frontend.read_context("postgres", {"data"}).at(0));
        std::map<std::string, uint64_t> requests;
        for (size_t i = 0; i < profiles.size(); ++i) {
            const auto &name = profiles[i].name;
            SCOPED_TRACE(name + mode);
            auto query = all;
            auto &block = query.native_blocks.front();
            const auto key = test::query_column(query, 1, name);
            block.aggregation = true;
            block.groups = {key};
            block.aggregates = {{"count_star", {LogicalTypeId::BigInt}, {}}};
            test::query_outputs(query, {{name, key}, {"n", test::aggregate_reference({LogicalTypeId::BigInt}, 1, false)}});
            validate_native_query(query);
            const auto expected = "SELECT " + name + ", count(*)" + from + " GROUP BY " + name;
            const auto trace_id = std::string(30, trace_prefix) + std::to_string(pass * 10 + i);
            for (unsigned round = encoding ? 5u : 0u; round <= (pass ? 5u : 0u); ++round) {
                std::unique_ptr<RpcTraceContext> trace;
                if (round == 5) trace = std::make_unique<RpcTraceContext>("00-" + trace_id + "-abababababababab-01");
                const auto label = std::to_string(pass) + "-" + mode + "-" + name + "-" + std::to_string(round);
                std::string id;
                ASSERT_NO_FATAL_FAILURE(verify_read(frontend, address, query, label, root / (label + ".parquet"),
                    oracle, expected, profiles[i].result_groups, plans[mode + name], id, pass != 0 && !encoding));
                ASSERT_TRUE(requests.emplace(id, profiles[i].partial_rows()).second);
            }
        }
        if (!pass) {
            for (uint32_t field = 1; field <= profiles.size(); ++field) {
                MetadataClient::FileNdvBatch batch{field};
                ASSERT_TRUE(eventually([&] {
                    return client.lookup_ndv(read, ndv_engine_version(), {field}, 1000, {}, &batch) &&
                        batch.files.size() == file_count && std::all_of(batch.files.begin(), batch.files.end(),
                               [](const auto &file) { return file.sample && file.sample->hll_p10.size() == 1024; });
                }));
                const auto &name = profiles[field - 1].name;
                for (unsigned task : {0u, 1u}) {
                    const auto count = file_count / 2;
                    const auto sql = "SELECT count(DISTINCT " + name + "), least(4096, approx_count_distinct(" +
                                     name + "))" + source(task * count, count);
                    uint64_t point = 0;
                    const auto result = oracle.query(sql, [&](duckdb_data_chunk raw) {
                        auto &chunk = *reinterpret_cast<d::DataChunk *>(raw);
                        EXPECT_EQ(chunk.GetValue(0, 0).GetValue<int64_t>(), profiles[field - 1].groups.at(task));
                        point = chunk.GetValue(1, 0).GetValue<int64_t>();
                        return true;
                    });
                    ASSERT_EQ(result.rows, 1u);
                    if (!packed) EXPECT_EQ(point, batch.files[task].sample->estimate);
                    if (profiles[field - 1].groups.at(task) < 2048) EXPECT_LT(point, 2048u);
                    else EXPECT_GT(point, 2048u);
                    estimates[name + std::to_string(task)] = point;
                }
            }
            workers->stop_heartbeats();
            ASSERT_TRUE(master.stop());
            continue;
        }
        if (sliced && workers) {
            ASSERT_NO_FATAL_FAILURE(stop_with_heartbeats(master, address, workers->first));
            workers->stop_heartbeats();
        } else {
            if (workers) workers->stop_heartbeats();
            else {
                ASSERT_TRUE(processes.first.stop());
                ASSERT_TRUE(processes.second.stop());
            }
            ASSERT_TRUE(master.stop());
        }
        std::ifstream logs(log);
        ASSERT_TRUE(logs);
        std::set<std::string> producers, details, selections;
        std::map<std::string, uint64_t> selected_bytes;
        for (std::string line; std::getline(logs, line);) {
            if (line.find("\"event\":\"partial_task_estimate\"") != line.npos) {
                ASSERT_EQ(mode, "on");
                for (size_t i = 0; i < profiles.size(); ++i) {
                    const auto trace_id = std::string(30, trace_prefix) + std::to_string(pass * 10 + i);
                    if (line.find("\"trace_parent\":\"00-" + trace_id + "-") == line.npos) continue;
                    EXPECT_NE(line.find("\"upper_rows\":" + std::to_string(rows_per_task) + ","), line.npos);
                    for (unsigned task = 0; task < tasks; ++task) {
                        if (line.find("\"scan_partition\":" + std::to_string(task) + ",") == line.npos) continue;
                        const auto key = profiles[i].name + std::to_string(task);
                        EXPECT_TRUE(details.insert(key).second);
                        if (!profiles[i].has_point) {
                            EXPECT_NE(line.find("\"reason\":\"rows-only\""), line.npos);
                            EXPECT_EQ(line.find("\"estimated_rows\""), line.npos);
                            EXPECT_EQ(line.find("\"exact_rows\""), line.npos);
                            EXPECT_EQ(line.find("\"state_plain_bytes_at_point\""), line.npos);
                            continue;
                        }
                        const std::string reason = sliced ? "row-group-ndv" : packed ? "packed-file-ndv" : "file-ndv";
                        EXPECT_NE(line.find("\"reason\":\"" + reason + "\""), line.npos);
                        const auto point = estimates.at(key);
                        EXPECT_NE(line.find("\"estimated_rows\":" + std::to_string(point) + ","), line.npos);
                        EXPECT_NE(line.find("\"state_plain_bytes_at_point\":" + std::to_string(8 * point) + "}"), line.npos);
                    }
                }
                std::cout << "d06_task " << line << std::endl;
            }
            if (line.find("\"event\":\"selected_hash_exchange\"") != line.npos) {
                EXPECT_NE(line.find("\"reason\":\"selected\""), line.npos);
                EXPECT_NE(line.find("\"selected_maps\":" + std::to_string(tasks) + ","), line.npos);
                for (size_t i = 0; i < profiles.size(); ++i) {
                    const auto trace_id = std::string(30, trace_prefix) + std::to_string(pass * 10 + i);
                    if (line.find("\"trace_parent\":\"00-" + trace_id + "-") == line.npos) continue;
                    EXPECT_TRUE(selections.insert(profiles[i].name).second);
                    if (encoding) {
                        const std::string query = "\"query_id\":\"", bytes = "\"stored_bytes\":";
                        const auto begin = line.find(query), value = line.find(bytes);
                        ASSERT_NE(begin, line.npos);
                        ASSERT_NE(value, line.npos);
                        const auto start = begin + query.size();
                        const auto id = line.substr(start, line.find('"', start) - start);
                        ASSERT_TRUE(selected_bytes.emplace(id, std::stoull(line.substr(value + bytes.size()))).second);
                        std::cout << "d06_encoding " << experiment << " " << mode << " " << profiles[i].name
                                  << " " << id << " " << selected_bytes.at(id) << std::endl;
                    }
                    const auto rows = mode == "on" ? profiles[i].partial_rows() : 8192;
                    EXPECT_NE(line.find("\"rows\":" + std::to_string(rows) + ","), line.npos);
                }
                std::cout << "d06_event " << line << std::endl;
            }
            if (line.find("\"event\":\"query_state\"") != line.npos ||
                line.find("\"event\":\"partial_shuffle_bytes\"") != line.npos)
                std::cout << "d06_event " << line << std::endl;
            if (line.find("\"event\":\"stage_state\"") == line.npos ||
                line.find("\"state\":\"completed\"") == line.npos) continue;
            std::cout << "d06_stage " << line << std::endl;
            EXPECT_NE(line.find("\"failed_attempts\":0"), line.npos);
            EXPECT_NE(line.find("\"retried_attempts\":0"), line.npos);
            if (line.find("\"stage_id\":1,") == line.npos) continue;
            // submit_plan returns the request ID. Execution gets a separate query ID.
            for (const auto &[id, task_groups] : requests) {
                if (line.find("\"request_id\":\"" + id + "\"") == line.npos) continue;
                EXPECT_TRUE(producers.insert(id).second);
                const auto rows = mode == "on" ? task_groups : 8192;
                EXPECT_NE(line.find("\"round_selected_tasks\":" + std::to_string(tasks) + ","), line.npos);
                EXPECT_NE(line.find("\"round_output_rows\":" + std::to_string(rows) + ","), line.npos);
            }
        }
        if (encoding) {
            ASSERT_EQ(selected_bytes.size(), profiles.size());
            ASSERT_NO_FATAL_FAILURE(processes.verify(root, experiment, selected_bytes));
        }
        EXPECT_EQ(selections.size(), profiles.size());
        EXPECT_EQ(producers.size(), requests.size());
        EXPECT_EQ(details.size(), mode == "on" ? tasks * profiles.size() : 0u);
    }
    client.commit_read_transaction(table, read.transaction_id);
    directory.success = !testing::Test::HasFailure();
}

TEST(DistributedNdv, ManagedSingleFileTaskGroupDecisions) { verify_group_decisions(Layout::Whole); }
TEST(DistributedNdv, ManagedPackedTaskGroupDecisions) { verify_group_decisions(Layout::Pack); }
TEST(DistributedNdv, ManagedSliceTaskGroupDecisions) { verify_group_decisions(Layout::Slice); }
TEST(DistributedNdv, ManagedSliceShuffleEncoding) { verify_group_decisions(Layout::Slice, true); }

TEST(DistributedNdv, DistributionAccuracyAndBatchedLookupCost) {
    Directory directory;
    ServiceProcess metadata_service;
    const auto endpoint = metadata_service.start(directory.path);
    MetadataClient client(endpoint);
    const MetadataTable table{"local", "default", "ndv"};
    DuckDBExecutor oracle((directory.path / "oracle").string());
    struct Profile {
        std::string name, expression;
        uint64_t non_null, distinct;
    };
    // The two files share all sparse keys. A different column has a hot
    // constant in the first 7800 rows and a unique tail in the second file.
    const std::vector<Profile> profiles{
        {"low_card", "i % 4", 8192, 4},
        {"sparse_keys", "(i % 4096) * 1000003", 8192, 4096},
        {"hot_key", "CASE WHEN i < 7800 THEN 0 ELSE i END", 8192, 393},
        {"mostly_null", "CASE WHEN i % 32 = 0 THEN (i // 32) % 64 END", 256, 64},
        {"constant_key", "42::BIGINT", 8192, 1},
        {"all_null", "NULL::BIGINT", 0, 0},
        {"sparse_repeat", "(i % 257) * 1000003", 8192, 257}};
    LogicalSchema schema;
    std::vector<uint32_t> fields;
    std::string projection;
    for (const auto &profile : profiles) {
        fields.push_back(static_cast<uint32_t>(fields.size() + 1));
        schema.push_back({fields.back(), profile.name, {LogicalTypeId::BigInt}});
        if (!projection.empty()) projection += ", ";
        projection += profile.expression + " AS " + profile.name;
    }
    const auto head = seed_files(client, table, oracle, schema, 4096, [&](uint32_t task) {
        return "SELECT " + projection + " FROM range(" + std::to_string(task * 4096) + "," +
               std::to_string((task + 1) * 4096) + ") t(i)";
    });
    auto read = client.begin_read_transaction(table, "distribution-proof", 0, head.table_id);
    ASSERT_EQ(read.files.size(), 2u);
    const auto from = " FROM read_parquet([" + sql_string(fixture_file(read.files.front()).string()) + "," +
                      sql_string(fixture_file(read.files.back()).string()) + "])";
    const auto lookup = [&] { return client.lookup_ndv(read, ndv_engine_version(), fields, 1000); };
    const auto file_lookup = [&](MetadataClient::FileNdvBatch &batch) {
        return client.lookup_ndv(read, ndv_engine_version(), {batch.field}, 1000, {}, &batch);
    };
    std::string one_plan, all_plan;
    std::map<std::string, std::string> group_plans;
    MetadataClient::NdvBatch warm;
    for (const std::string mode : {"disabled", "cold", "both", "invalidated"}) {
        if (mode == "invalidated") {
            client.add_nullable_column({table, "invalidate", head.table_id, head.metadata,
                                        head.schema_id, "note", {LogicalTypeId::Varchar}});
            ASSERT_FALSE(lookup());
            MetadataClient::FileNdvBatch stale{1};
            ASSERT_FALSE(file_lookup(stale));
            EXPECT_THROW(client.publish_file_ndv(read, ndv_engine_version(), 1, 0, {4096, 4096, 4}), MetadataError);
            client.commit_read_transaction(table, read.transaction_id);
            read = client.begin_read_transaction(table, "new-head", 0, head.table_id);
            ASSERT_FALSE(warm.empty());
        }
        const auto root = directory.path / mode;
        fs::create_directories(root);
        const auto log = root / "master.log";
        ServiceProcess master;
        const auto address = master.launch(log, "coordinator=", {
            master_binary, "master", "127.0.0.1:0", (root / "master").string(),
            "--master-metadata-endpoint", endpoint.str(), "--master-internal-table", "data=local.default.ndv",
            "--master-auto-rewrite-enabled", "off", "--master-auto-rewrite-resource-percent", "100",
            "--query-source-small-file-packing-enabled", "off",
            "--master-ndv-observation-enabled", mode == "disabled" ? "off" : "on",
            "--master-auto-ndv-enabled", mode == "both" ? "on" : "off"});
        ClusterClient frontend(address, 5000);
        RegisteredPair workers(root, address);
        ASSERT_TRUE(workers.ready(frontend));
        const auto all = rewrite_files_query(frontend.read_context("postgres", {"data"}).at(0));
        auto one = all;
        test::query_outputs(one, {{"low_card", test::query_column(one, 1, "low_card")}});
        struct Trial {
            std::string id, name;
            size_t columns, hits;
            uint32_t group_key = 0;
            bool warm_files = false;
            std::string trace = {};
        };
        std::vector<Trial> trials;
        const auto run = [&](bool batch, size_t hits, const std::string &name) {
            Trial trial{"", mode + "-" + name, batch ? fields.size() : 1u, hits};
            verify_read(frontend, address, batch ? all : one, trial.name, root / (name + ".parquet"), oracle,
                        (batch ? "SELECT *" : "SELECT low_card") + from, 8192,
                        batch ? all_plan : one_plan, trial.id);
            trials.push_back(trial);
        };
        const auto initial = lookup();
        ASSERT_TRUE(initial && initial->empty());
        if (mode != "invalidated") ASSERT_NO_FATAL_FAILURE(run(false, 0, "single"));
        if (mode == "both") {
            ASSERT_TRUE(eventually([&] {
                const auto first = lookup();
                return first && first->size() == 1 && first->count(1);
            }));
        }
        if (mode != "invalidated") ASSERT_NO_FATAL_FAILURE(run(true, mode == "both" ? 1 : 0, "batch"));
        if (mode == "both") {
            ASSERT_TRUE(eventually([&] {
                const auto full = lookup();
                return full && full->size() == fields.size();
            }));
            for (int round = 1; round <= 5; ++round) {
                const bool batch_first = round % 2 == 0;
                for (const bool batch : {batch_first, !batch_first}) {
                    ASSERT_NO_FATAL_FAILURE(run(batch, batch ? fields.size() : 1,
                        std::string(batch ? "warm-batch-" : "warm-single-") + std::to_string(round)));
                }
            }
        }
        const auto group = [&](uint32_t id, bool filtered, bool repeat = false) {
            const auto &profile = profiles.at(id - 1);
            const auto &column = profile.name;
            const auto shape = filtered ? "filtered" : "group-" + column;
            const auto name = repeat ? "repeat-" + shape : shape;
            auto query = all;
            auto &block = query.native_blocks.front();
            const auto key = test::query_column(query, 1, column);
            block.aggregation = true;
            block.groups = {key};
            if (filtered) block.filter = comparison_expression(">", key, integer_expression(1));
            block.aggregates = {{"count_star", {LogicalTypeId::BigInt}, {}}};
            test::query_outputs(query, {{column, key}, {"n", test::aggregate_reference({LogicalTypeId::BigInt}, 1, false)}});
            validate_native_query(query);
            Trial trial{"", mode + "-" + name, 1, mode == "both" ? 1u : 0u, filtered ? 0u : id, repeat};
            trial.trace = std::string(30, 'a') + std::to_string(10 + trials.size());
            RpcTraceContext trace("00-" + trial.trace + "-abababababababab-01");
            const auto expected = "SELECT " + column + ", count(*)" + from + (filtered ? " WHERE low_card > 1" : "") +
                                  " GROUP BY " + column;
            const auto rows = filtered ? 2u : profile.distinct + (profile.non_null < 8192);
            std::string new_plan;
            verify_read(frontend, address, query, trial.name, root / (name + ".parquet"), oracle,
                        expected, rows, mode == "invalidated" ? new_plan : group_plans[shape], trial.id);
            trials.push_back(trial);
        };
        for (auto id : fields) {
            ASSERT_NO_FATAL_FAILURE(group(id, false));
            if (mode == "invalidated") break;
        }
        ASSERT_NO_FATAL_FAILURE(group(1, true));
        std::map<uint32_t, MetadataClient::FileNdvBatch> samples;
        for (auto id : fields) {
            MetadataClient::FileNdvBatch batch{id};
            if (mode == "both") {
                ASSERT_TRUE(eventually([&] {
                    return file_lookup(batch) && batch.files.size() == 2 &&
                           batch.files[0].sample && batch.files[1].sample;
                })) << id;
                ASSERT_NO_FATAL_FAILURE(group(id, false, true));
            } else {
                ASSERT_TRUE(file_lookup(batch));
            }
            ASSERT_EQ(batch.files.size(), 2u);
            for (size_t index = 0; index < batch.files.size(); ++index) {
                const auto &file = batch.files[index];
                ASSERT_EQ(file.rows, 4096u);
                ASSERT_EQ(file.sample.has_value(), mode == "both");
                if (!file.sample) continue;
                const auto &column = profiles.at(id - 1).name;
                const auto sql = "SELECT count(*) FROM read_parquet(" + sql_string(fixture_file(read.files[index]).string()) +
                    ") HAVING count(" + column + ") = " + std::to_string(file.sample->non_null) +
                    " AND least(count(" + column + "), approx_count_distinct(" + column + ")) = " +
                    std::to_string(file.sample->estimate);
                EXPECT_EQ(oracle.query(sql).rows, 1u);
                if (column == "sparse_keys") {
                    EXPECT_EQ(file.sample->estimate, file.rows);
                    EXPECT_EQ(oracle.query("SELECT count(*) FROM read_parquet(" + sql_string(fixture_file(read.files[index]).string()) +
                        ") HAVING approx_count_distinct(sparse_keys) > count(*)").rows, 1u);
                }
            }
            samples.emplace(id, std::move(batch));
        }
        workers.stop_heartbeats();
        ASSERT_TRUE(master.stop());
        const auto cached = lookup();
        ASSERT_TRUE(cached);
        ASSERT_EQ(cached->size(), mode == "both" ? fields.size() : 0u);
        if (mode == "both") warm = *cached;
        std::ifstream logs(log);
        ASSERT_TRUE(logs);
        std::vector<std::string> events, tasks;
        for (std::string line; std::getline(logs, line);) {
            if (line.find("\"event\":\"partial_task_estimate\"") != line.npos)
                tasks.push_back(line);
            if (line.find("\"event\":\"ndv_file_observation\"") != line.npos ||
                line.find("\"event\":\"ndv_lookup\"") != line.npos ||
                line.find("\"event\":\"ndv_observation\"") != line.npos)
                events.push_back(line);
        }
        for (const auto &trial : trials) {
            if (trial.trace.empty()) continue;
            SCOPED_TRACE(trial.name);
            std::set<size_t> seen;
            size_t traced = 0;
            for (const auto &task : tasks) {
                if (task.find("\"trace_parent\":\"00-" + trial.trace + "-") == task.npos) continue;
                ++traced;
                if (!trial.warm_files) {
                    EXPECT_EQ(task.find("file-ndv"), task.npos);
                    EXPECT_EQ(task.find("state_plain_bytes_at_point"), task.npos);
                    continue;
                }
                const auto &files = samples.at(trial.group_key).files;
                for (size_t index = 0; index < files.size(); ++index) {
                    if (task.find("\"scan_partition\":" + std::to_string(index) + ",") == task.npos) continue;
                    ASSERT_TRUE(seen.insert(index).second);
                    const auto &sample = *files[index].sample;
                    const auto groups = sample.estimate + (sample.non_null < sample.rows);
                    EXPECT_NE(task.find("\"reason\":\"file-ndv\""), task.npos) << task;
                    EXPECT_NE(task.find("\"upper_rows\":4096,"), task.npos);
                    EXPECT_NE(task.find("\"estimated_rows\":" + std::to_string(groups) + ","), task.npos);
                    EXPECT_NE(task.find("\"state_plain_bytes_at_point\":" + std::to_string(8 * groups) + "}"), task.npos);
                    const auto &key = profiles.at(trial.group_key - 1).name;
                    const auto actual = oracle.query("SELECT " + key + " FROM read_parquet(" +
                        sql_string(fixture_file(read.files[index]).string()) + ") GROUP BY " + key).rows;
                    if (key == "sparse_keys" || key == "all_null" || key == "mostly_null")
                        EXPECT_EQ(groups, actual);
                    if (key == "sparse_repeat") {
                        EXPECT_EQ(actual, 257u);
                        EXPECT_LT(std::max(groups, actual) - std::min(groups, actual), sample.rows - actual);
                    }
                    std::cout << "ndv_task " << key << " actual=" << actual << " " << task << std::endl;
                }
            }
            if (trial.group_key) EXPECT_EQ(traced, 2u);
            if (trial.warm_files) EXPECT_EQ(seen.size(), 2u);
        }
        if (mode == "disabled") {
            EXPECT_TRUE(events.empty());
            continue;
        }
        for (const auto &trial : trials) {
            SCOPED_TRACE(trial.name);
            size_t summaries = 0;
            std::set<size_t> file_indices;
            std::set<uint32_t> observed;
            for (const auto &line : events) {
                if (line.find("\"request_id\":\"" + trial.id + "\"") == line.npos) continue;
                if (line.find("\"event\":\"ndv_file_observation\"") != line.npos) {
                    ASSERT_NE(trial.group_key, 0u);
                    EXPECT_NE(line.find("\"field_id\":" + std::to_string(trial.group_key) + ","), line.npos);
                    const auto &files = samples.at(trial.group_key).files;
                    for (size_t index = 0; index < files.size(); ++index) {
                        if (line.find("\"file_index\":" + std::to_string(index) + ",") == line.npos) continue;
                        EXPECT_TRUE(file_indices.insert(index).second);
                        if (trial.warm_files) {
                            const auto &sample = *files[index].sample;
                            const auto groups = sample.estimate + (sample.non_null < sample.rows);
                            EXPECT_NE(line.find("\"reason\":\"hit\""), line.npos);
                            EXPECT_NE(line.find("\"estimated_groups\":" + std::to_string(groups) + "}"), line.npos);
                            std::cout << "ndv_file " << trial.name << " " << line << std::endl;
                        } else {
                            EXPECT_NE(line.find("\"reason\":\"missing\""), line.npos);
                            EXPECT_EQ(line.find("estimated_groups"), line.npos);
                        }
                    }
                    continue;
                }
                if (line.find("\"event\":\"ndv_lookup\"") != line.npos) {
                    ++summaries;
                    EXPECT_NE(line.find("\"eligible\":" + std::to_string(trial.columns) + ","), line.npos);
                    EXPECT_NE(line.find("\"selected\":" + std::to_string(trial.columns) + ","), line.npos);
                    EXPECT_NE(line.find("\"requests\":1,"), line.npos);
                    EXPECT_NE(line.find("\"hits\":" + std::to_string(trial.hits) + ","), line.npos);
                    EXPECT_NE(line.find("\"lookup_ns\":"), line.npos);
                    std::cout << "ndv_trial " << trial.name << " " << line << std::endl;
                    continue;
                }
                EXPECT_EQ(line.find("\"group_baseline\":\"missing_column_stats\"") != line.npos, trial.group_key != 0);
                if (!trial.group_key || !trial.hits) {
                    EXPECT_EQ(line.find("estimated_groups"), line.npos);
                    EXPECT_EQ(line.find("null_group"), line.npos);
                } else {
                    const auto &profile = profiles.at(trial.group_key - 1);
                    const uint64_t extra = profile.non_null < 8192;
                    const auto estimate = cached->at(trial.group_key).estimate + extra;
                    EXPECT_NE(line.find("\"null_group\":" + std::to_string(extra) + ","), line.npos);
                    EXPECT_NE(line.find("\"estimated_groups\":" + std::to_string(estimate) + ","), line.npos);
                    std::cout << "ndv_group " << profile.name << " actual=" << profile.distinct + extra
                              << " " << line << std::endl;
                }
                for (auto id : fields) {
                    if (trial.group_key ? id != trial.group_key : id > trial.columns) continue;
                    if (line.find("\"field_id\":" + std::to_string(id) + ",") == line.npos) continue;
                    EXPECT_TRUE(observed.insert(id).second);
                    if (trial.group_key ? trial.hits != 0 : id <= trial.hits) {
                        EXPECT_NE(line.find("\"reason\":\"hit\""), line.npos);
                        EXPECT_NE(line.find("\"approx_ndv\":" + std::to_string(cached->at(id).estimate) + "}"), line.npos);
                    } else {
                        EXPECT_NE(line.find("\"reason\":\"missing\""), line.npos);
                        EXPECT_EQ(line.find("approx_ndv"), line.npos);
                    }
                }
            }
            EXPECT_EQ(file_indices.size(), trial.group_key ? 2u : 0u);
            EXPECT_EQ(summaries, 1u);
            EXPECT_EQ(observed.size(), trial.columns);
        }
    }
    for (const auto id : fields) {
        const auto &profile = profiles.at(id - 1);
        SCOPED_TRACE(profile.name);
        const auto sample = warm.at(id);
        EXPECT_EQ(sample.rows, 8192u);
        EXPECT_EQ(sample.non_null, profile.non_null);
        const auto &column = profile.name;
        const auto result = oracle.query("SELECT count(" + column + "), count(DISTINCT " + column +
            "), approx_count_distinct(" + column + ")" + from, [&](duckdb_data_chunk raw) {
                auto &chunk = *reinterpret_cast<d::DataChunk *>(raw);
                EXPECT_EQ(chunk.GetValue(0, 0).GetValue<uint64_t>(), profile.non_null);
                const auto exact = chunk.GetValue(1, 0).GetValue<uint64_t>();
                EXPECT_EQ(exact, profile.distinct);
                EXPECT_EQ(chunk.GetValue(2, 0).GetValue<uint64_t>(), sample.estimate);
                const auto error = std::max(exact, sample.estimate) - std::min(exact, sample.estimate);
                std::cout << "ndv_profile " << column << " non_null=" << sample.non_null << " exact=" << exact
                          << " estimate=" << sample.estimate << " abs_error=" << error << std::endl;
                return true;
            });
        EXPECT_EQ(result.rows, 1u);
    }
    client.commit_read_transaction(table, read.transaction_id);
    directory.success = !testing::Test::HasFailure();
}

TEST(DistributedNdv, ManagedReadPublishesOnlyCompleteSelectedResult) {
    Directory directory;
    ServiceProcess process;
    const auto endpoint = process.start(directory.path);
    MetadataClient client(endpoint);
    const MetadataTable table{"local", "default", "ndv"};
    DuckDBExecutor oracle((directory.path / "oracle").string());
    const auto head = seed_table(client, table, oracle);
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
    using namespace std::chrono_literals;
    const auto journals = directory.path / "warehouse/data/read-scopes";
    const TableCatalog sources{{"data", fixed_metadata_source(read)}};
    const std::map<std::string, MetadataTable> tables{{"data", table}};
    auto query = test::scan_query_fixture("data", sources.at("data"));
    test::query_outputs(query, {{"k", test::query_column(query, 1, "k")}});
    validate_native_query(query);
    test::FixtureWorkers workers(directory.path);
    std::atomic<int> proofs{0};
    auto reads = std::make_shared<MetadataReadManager>(endpoint);
    reads->activate([&](const SchedulingWorker &worker, const std::string &id, auto closed) {
        if (!NetworkClient(worker.endpoint, 3000).close_query(worker.incarnation, id))
            throw std::runtime_error("NDV participant still active");
        ++proofs;
        closed();
    }, "127.0.0.1:9000");
    std::atomic<bool> available{false};
    std::atomic<unsigned> calls{0};
    const NdvMaintenanceOptions options{version, 1, 16, 2, 500ms, 40ms};
    const auto drained = [&] {
        for (const auto &entry : fs::recursive_directory_iterator(journals))
            if (entry.path().extension() == ".read") return false;
        return true;
    };
    {
        NdvMaintenance cancelling(options, endpoint, reads, [] { return true; },
            [&](const auto &, size_t, const auto &, const CancellationContext &check) -> metadata::NdvSample {
                ++calls;
                while (true) { check(); std::this_thread::sleep_for(2ms); }
            });
        cancelling.observe(query, sources, tables);
        ASSERT_TRUE(eventually([&] { return calls == 1; }));
    }
    ASSERT_TRUE(eventually(drained));
    ASSERT_EQ(client.plan_ndv(read, version, policy).reason, NdvReason::Collect);
    calls = 0;
    {
        auto grouped = query;
        grouped.native_blocks.front().groups = {test::query_column(grouped, 1, "k")};
        grouped.native_blocks.front().aggregation = true;
        validate_native_query(grouped);
        const NdvMaintenanceOptions limited{"file-budget", 1, 8, 1, 300ms, 40ms};
        client.publish_file_ndv(read, limited.version, 2, 0, {8, 6, 6}); // Legacy scalar-only entry.
        NdvMaintenance files(limited, endpoint, reads, [] { return true; },
            [&](const TableDefinition &fixed, size_t ordinal, const auto &, const auto &) {
                EXPECT_EQ(fixed.object_uris.size(), 1u);
                EXPECT_EQ(fixed.selected_file_rows, 8u);
                EXPECT_EQ(ordinal, 1u);
                ++calls;
                return metadata::NdvSample{8, 6, 6, std::string(6, 1) + std::string(1018, 0)};
            });
        files.observe(grouped, sources, tables);
        ASSERT_TRUE(eventually([&] { return !files.stats().pending; }));
        EXPECT_EQ(calls, 2u);
        EXPECT_GT(files.stats().deferred, 0u);
        EXPECT_EQ(files.stats().published, 2u);
        files.observe(grouped, sources, tables);
        ASSERT_TRUE(eventually([&] { return !files.stats().pending; }));
        EXPECT_EQ(calls, 2u);
        MetadataClient::FileNdvBatch batch{2};
        auto whole = client.lookup_ndv(read, limited.version, {2}, 1000, {}, &batch);
        ASSERT_TRUE(whole && whole->empty());
        ASSERT_EQ(batch.files.size(), 2u);
        ASSERT_TRUE(batch.files[0].sample && batch.files[1].sample);
        EXPECT_EQ(batch.files[0].sample->hll_p10.size(), 1024u);
        EXPECT_THROW(client.publish_file_ndv(read, limited.version, 2, 2, {8, 6, 6}), MetadataError);
        EXPECT_THROW(client.publish_file_ndv(read, limited.version, 2, 0, {7, 6, 6}), MetadataError);
        EXPECT_THROW(client.publish_file_ndv(read, "bad", 2, 0, {8, 6, 7}), MetadataError);
        auto partial = read;
        partial.files.pop_back();
        partial.selected_file_rows = 8;
        EXPECT_FALSE(client.lookup_ndv(partial, limited.version, {2}, 1000, {}, &batch));
        EXPECT_TRUE(batch.files.empty());
        EXPECT_THROW(client.publish_file_ndv(partial, limited.version, 2, 0, {8, 6, 6}), MetadataError);
    }
    calls = 0;
    std::chrono::steady_clock::time_point failed_at;
    auto execute = [&](const TableDefinition &fixed, size_t ordinal,
                       const std::shared_ptr<ExecutionLifecycle> &scope, const CancellationContext &cancel) {
        if (++calls == 1) {
            failed_at = std::chrono::steady_clock::now();
            throw std::runtime_error("injected retryable NDV failure");
        }
        EXPECT_GE(std::chrono::steady_clock::now() - failed_at, options.retry_delay);
        EXPECT_EQ(ordinal, 1u);
        EXPECT_EQ(fixed.schema, (LogicalSchema{{1, "other", {LogicalTypeId::BigInt}, true},
                                      {2, "k", {LogicalTypeId::BigInt}, true}}));
        EXPECT_EQ(fixed.selected_file_rows, read.selected_file_rows);
        if (!fixed.snapshot || fixed.snapshot->metadata_uri != read.metadata || fixed.object_uris != read.files)
            throw std::runtime_error("lost NDV input identity");
        auto built = compile(fixed, Layout::Whole, ordinal);
        const auto endpoints = workers.endpoints();
        test::RegisteredWorkers cluster(endpoints);
        auto hooks = spread_maps(cluster, endpoints, ndv_map_stage(built.query));
        test::MetadataCoordinator coordinator(directory.path / "job", {}, std::move(hooks), cluster.scheduler());
        coordinator.attach_lifecycle(scope);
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
            sql_string(fixture_file(read.files[0]).string()) + "," + sql_string(fixture_file(read.files[1]).string()) + "])";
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
    };
    {
        NdvMaintenance background(options, endpoint, reads, [&] { return available.load(); }, execute);
        background.observe(query, sources, tables);
        ASSERT_TRUE(eventually([&] { return background.stats().busy > 0; }));
        background.observe(test::scan_query_fixture("data", sources.at("data")), sources, tables);
        EXPECT_EQ(background.stats().merged, 1u);
        EXPECT_EQ(background.stats().dropped, 1u);
        EXPECT_EQ(calls, 0u);
        EXPECT_TRUE(drained());
        available = true;
        ASSERT_TRUE(eventually([&] { return background.stats().pending == 0; }));
        EXPECT_EQ(background.stats().published, 1u);
        EXPECT_EQ(background.stats().failures, 1u);
        EXPECT_GE(background.stats().deferred, 1u);
        EXPECT_EQ(calls, 2u);
    }
    ASSERT_TRUE(eventually(drained));
    EXPECT_EQ(proofs, 2);
    {
        NdvMaintenance restart(options, endpoint, reads, [] { return true; }, execute);
        restart.observe(query, sources, tables);
        ASSERT_TRUE(eventually([&] { return restart.stats().skipped == 1; }));
        EXPECT_EQ(calls, 2u);
    }
    ASSERT_TRUE(eventually(drained));
    EXPECT_EQ(collect({}).reason, NdvReason::Cached);
    client.commit_read_transaction(table, read.transaction_id);
    EXPECT_EQ(client.plan_ndv(read, version, policy).reason, NdvReason::InvalidInput);
    const auto next = client.begin_read_transaction(table, "ndv-reuse", 0, head.table_id);
    EXPECT_EQ(client.plan_ndv(next, version, policy).reason, NdvReason::Cached);
    client.commit_read_transaction(table, next.transaction_id);

    auto other = test::scan_query_fixture("data", sources.at("data"));
    test::query_outputs(other, {{"other", test::query_column(other, 1, "other")}});
    validate_native_query(other);
    const NdvMaintenanceOptions retries{version, 2, 48, 6, 1s, 30ms};
    std::vector<std::chrono::steady_clock::time_point> attempts;
    {
        NdvMaintenance failing(retries, endpoint, reads, [] { return true; },
            [&](const auto &, size_t ordinal, const auto &, const auto &) -> metadata::NdvSample {
                EXPECT_EQ(ordinal, 0u);
                attempts.push_back(std::chrono::steady_clock::now());
                throw std::runtime_error("persistent NDV failure");
            });
        failing.observe(other, sources, tables);
        ASSERT_TRUE(eventually([&] { return failing.stats().pending == 0; }));
        EXPECT_EQ(failing.stats().failures, 3u);
        EXPECT_EQ(failing.stats().published, 0u);
    }
    ASSERT_EQ(attempts.size(), 3u);
    EXPECT_GE(attempts[1] - attempts[0], retries.retry_delay);
    EXPECT_GE(attempts[2] - attempts[1], 2 * retries.retry_delay);
    ASSERT_TRUE(eventually(drained));

    // The old pin still reads the data. A concurrent schema-only commit
    // changes the head, so a retry must discard this exact demand.
    {
        NdvMaintenance conflict(options, endpoint, reads, [] { return true; },
            [&](const auto &, size_t, const auto &, const auto &) {
                client.add_nullable_column({table, "ndv-change", head.table_id, head.metadata,
                                            head.schema_id, "note", {LogicalTypeId::Varchar}});
                return metadata::NdvSample{16, 16, 1};
            });
        conflict.observe(other, sources, tables);
        ASSERT_TRUE(eventually([&] { return conflict.stats().pending == 0; }));
        EXPECT_EQ(conflict.stats().failures, 1u);
        EXPECT_EQ(conflict.stats().skipped, 1u);
        EXPECT_EQ(conflict.stats().published, 0u);
    }
    ASSERT_TRUE(eventually(drained));
    reads->stop();
    const auto changed = client.begin_read_transaction(table, "ndv-new-head", 0, head.table_id);
    EXPECT_NE(changed.metadata, head.metadata);
    EXPECT_EQ(changed.snapshot, head.snapshot);
    EXPECT_EQ(client.plan_ndv(changed, version, {true, 16, 2, {1}, {}}).reason, NdvReason::Collect);
    client.commit_read_transaction(table, changed.transaction_id);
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
    if (argc != 4) throw std::invalid_argument("expected metadata and Master binaries and extension directory");
    extension_directory = argv[3];
    master_binary = argv[2];
    metadata_binary = argv[1];
    install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
        return internal::config::EnvProvider{}.get(key);
    }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
    auto binding = util::ThreadContext::bind_root();
    return RUN_ALL_TESTS();
}
