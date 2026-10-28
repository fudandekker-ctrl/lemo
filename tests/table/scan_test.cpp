#include "cspark/transport/server.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/table/scan.hpp"
#include "cspark/table/table.hpp"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/executor/executor.hpp"
#include <fstream>
#include <future>
#include <cstdlib>
#include <csignal>
#include <thread>
#include <sstream>
#include <iostream>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>
extern char **environ;
using namespace cspark;
namespace fs = std::filesystem;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
void rejects(const std::function<void()> &action, const std::string &detail) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(detail) != std::string::npos) return;
        throw std::runtime_error("expected rejection containing " + detail + "; got: " + error.what());
    }
    throw std::runtime_error("invalid scan accepted; expected: " + detail);
}
int64_t rows(const fs::path &path, const fs::path &spill) {
    DuckDBExecutor executor(spill.string()); int64_t count = -1;
    executor.query("SELECT COUNT(*)::BIGINT FROM read_parquet(" + sql_string(path.string()) + ")", [&](duckdb_data_chunk chunk) {
        count = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0))); return true;
    }); return count;
}
// Test-only transport alias: durable identities differ from DuckDB read paths.
// This tests identity confinement, not a real HDFS implementation.
class AliasedFileIO final : public FileIO {
    LocalFileIO local;
    std::string local_uri(const std::string &uri) const {
        const std::string prefix = "hdfs://test";
        return uri.rfind(prefix + "/", 0) == 0 ? uri.substr(prefix.size()) : uri;
    }
public:
    mutable size_t avro_reads = 0;
    bool deny_avro = false;
    std::string canonical_uri(const std::string &uri) const override {
        return "hdfs://test" + local.canonical_uri(local_uri(uri));
    }
    std::string scan_location(const std::string &uri) const override {
        if (fs::path(uri).extension() == ".avro") {
            ++avro_reads;
            if (deny_avro) throw std::runtime_error("manifest read denied by FileIO");
        }
        return local.scan_location(local_uri(uri));
    }
    std::string read_metadata(const std::string &uri) const override {
        return local.read_metadata(local_uri(uri));
    }
    void configure(DuckDBExecutor &) const override {}
};
struct WorkerProcess {
    pid_t pid = -1;
    Endpoint address;
    WorkerProcess(const std::string &exe, const fs::path &root) {
        std::vector<std::string> args{exe, "serve", "127.0.0.1", "0", root.string()};
        std::vector<char *> argv; for (auto &arg : args) argv.push_back(arg.data()); argv.push_back(nullptr);
        check(posix_spawn(&pid, exe.c_str(), nullptr, nullptr, argv.data(), environ) == 0, "worker spawn failed");
        try {
            for (int i = 0; i < 300; ++i) {
                std::ifstream in(root / "endpoint"); std::string value;
                if (in >> value) { address = Endpoint::parse(value); NetworkClient(address).health(); return; }
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
            throw std::runtime_error("worker startup timeout");
        } catch (...) { kill(pid, SIGKILL); waitpid(pid, nullptr, 0); pid = -1; throw; }
    }
    void stop() { if (pid > 0) { kill(pid, SIGKILL); while (waitpid(pid, nullptr, 0) < 0 && errno == EINTR) {} pid = -1; } }
    ~WorkerProcess() { stop(); }
    Endpoint endpoint() const { return address; }
};
// Storage tests consume owned plans; SQL parsing belongs to resident frontend tests.
enum class ScanShape { Rows, SelfJoin, Count, Sum, GroupCount, GroupSum };
BoundPlan scan_bound_fixture(const TableDefinition &table, ScanShape shape = ScanShape::Rows) {
    BoundPlan plan; plan.format_version = 4; plan.graph = BoundOperatorGraph{};
    auto &bound = *plan.graph;
    TableDefinition source({}, table.schema); source.snapshot = table.snapshot;
    bound.sources = {{1, "orders", "l", source}};
    auto &graph = bound.operators;
    graph.inputs = {{1, table.schema}};
    LocalPlanNode input; input.id = 1; input.input_port = 1; input.schema = table.schema;
    graph.nodes = {input};
    const auto field = [&](const std::string &name) -> const ColumnField & {
        for (const auto &column : table.schema) if (column.name == name) return column;
        throw std::runtime_error("scan fixture missing column: " + name);
    };
    const auto column = [](uint32_t side, const ColumnField &f) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Column, f.type, f.nullable, side, f.id, {}, f.name, 0, {}});
    };
    LocalPlanNode output; output.id = 2; output.kind = LocalNodeKind::Project; output.children = {1};
    if (shape == ScanShape::Rows) {
        uint32_t id = 0;
        for (auto f : table.schema) {
            output.expressions.push_back(column(0, f)); f.id = ++id; output.schema.push_back(f);
        }
    } else if (shape == ScanShape::SelfJoin) {
        bound.sources.push_back({2, "orders", "r", source});
        graph.inputs.push_back({2, table.schema});
        auto right = input; right.id = 2; right.input_port = 2; graph.nodes.push_back(right);
        output.id = 3; output.kind = LocalNodeKind::InnerJoin; output.children = {1, 2};
        const auto &key = field("user_id");
        output.predicate = comparison_expression("=", column(0, key), column(1, key));
        auto result = key; result.id = 1; output.schema = {result}; output.expressions = {column(0, key)};
    } else {
        output.kind = LocalNodeKind::Aggregate;
        if (shape == ScanShape::GroupCount || shape == ScanShape::GroupSum) {
            auto key = field("user_id"); output.expressions = {column(0, key)};
            key.id = 1; output.schema.push_back(key);
        }
        const auto id = static_cast<uint32_t>(output.schema.size() + 1);
        if (shape == ScanShape::Sum || shape == ScanShape::GroupSum) {
            output.schema.push_back({id, "total", {TypeKind::Decimal, 38, 0}, true});
            output.aggregates = {{LocalAggregateKind::Sum, column(0, field("amount"))}};
        } else {
            output.schema.push_back({id, "n", {}, false});
            output.aggregates = {{LocalAggregateKind::CountStar, {}}};
        }
    }
    graph.nodes.push_back(output); graph.outputs = {{0, output.id, true}};
    validate_bound_plan(plan); return plan;
}
ExecutionPlan scan_fixture(const TableDefinition &table, ScanShape shape = ScanShape::Rows, uint32_t partitions = 2) {
    return lower_bound_plan(scan_bound_fixture(table, shape), {{"orders", table}}, partitions);
}

int main(int argc, char **argv) {
    const auto root = fs::temp_directory_path() / ("cspark-scan-test-" + std::to_string(getpid()));
    try {
        check(argc == 4 || argc == 5, "expected fixture directory, extensions and executable"); fs::create_directories(root);
        const bool remote = argc == 5 && std::string(argv[4]) == "s3";
        std::ifstream fixture(fs::path(argv[1]) / "fixture.txt");
        std::string id, first, second, third, initial, empty; std::getline(fixture, id); std::getline(fixture, first); std::getline(fixture, second); std::getline(fixture, third); std::getline(fixture, initial); std::getline(fixture, empty);
        check(bool(fixture), "missing fixture manifest");
        struct Cleanup {
            fs::path path; bool success = false;
            ~Cleanup() { if (success) { std::error_code error; fs::remove_all(path, error); } }
        } cleanup{root};
        {
            DuckDBExecutor metadata_executor((root / "metadata-spill").string());
            const auto file = root / "row-groups.parquet";
            metadata_executor.query("COPY (SELECT i, i+1 AS j FROM range(5000) t(i)) TO " +
                sql_string(file.string()) + " (FORMAT PARQUET, ROW_GROUP_SIZE 2048)");
            const auto groups = parquet_row_groups(metadata_executor, file.string(), 5000);
            uint64_t rows = 0;
            check(groups.size() >= 2, "multiple row groups missing");
            for (const auto &group : groups) {
                check(group.row_start == rows && group.rows > 0 && group.compressed_bytes > 0, "invalid row group boundaries");
                rows += group.rows;
            }
            check(rows == 5000, "row group coverage differs from file");
            rejects([&] { parquet_row_groups(metadata_executor, file.string(), 4999); }, "differ from fixed row count");
            check(parquet_row_groups(metadata_executor, file.string(), 5000, 1).empty(), "row-group budget did not fall back");
            check(parquet_row_groups(metadata_executor, "missing.parquet", 0, 0).empty(), "zero budget accessed footer");
            rejects([&] { parquet_row_groups(metadata_executor, file.string(), 5000, 10001); }, "budget");
            rejects([&] { parquet_row_groups(metadata_executor, file.string(), 4999, 1); }, "differ from fixed row count");
            const auto small=root/"smallint.parquet";
            metadata_executor.query("COPY (SELECT v::SMALLINT AS value FROM (VALUES (-32768),(32767),(NULL),(1),(1)) t(v)) TO "+sql_string(small.string())+" (FORMAT PARQUET)");
            const auto small_source=discover_parquet_table({small});
            check(small_source.schema.size()==1 && small_source.schema[0].type==DataType{TypeKind::SmallInt} && small_source.statistics->rows==5,"SMALLINT source widened or lost rows");
            const auto real=root/"float.parquet";
            metadata_executor.query("COPY (SELECT v::FLOAT AS value FROM (VALUES (-2.5),(1.5),(NULL)) t(v)) TO "+sql_string(real.string())+" (FORMAT PARQUET)");
            const auto real_source=discover_parquet_table({real});check(real_source.schema[0].type==DataType{TypeKind::Float} && real_source.statistics->rows==3,"FLOAT source widened to DOUBLE");
            const auto discovered = discover_parquet_table({file});
            check(discovered.statistics->data_bytes < 128ULL*1024*1024 &&
                discovered.file_row_groups.at(file.string()).size() == groups.size(), "small file lost row-group metadata");
            const auto duplicate = discover_parquet_table({file,file});
            check(duplicate.files.size()==2 && duplicate.statistics->rows==10000 && duplicate.file_row_groups.size()==1,
                "row-group collection changed duplicate source multiplicity");
            auto collected=duplicate;collected.file_row_groups.clear();
            collect_local_row_groups(collected);
            check(collected.file_row_groups.size()==1 && collected.file_row_groups.at(file.string()).size()==groups.size() &&
                collected.files.size()==2 && collected.statistics->rows==10000,"bulk footer collection changed fixed source");
            rejects([&] {collect_local_row_groups(collected);}, "invalid local");
            auto limited=duplicate;limited.file_row_groups.clear();
            collect_local_row_groups(limited,1);
            check(limited.file_row_groups.empty(),"bulk footer collection exceeded source budget");
            const auto other=root/"wrong-row-groups.parquet";fs::copy_file(file,other);
            auto inconsistent=discovered;inconsistent.file_row_groups.clear();inconsistent.files.push_back(other);
            inconsistent.file_statistics.emplace(other.string(),TableStatistics{4999,fs::file_size(other)});
            rejects([&] {collect_local_row_groups(inconsistent);}, "differ from fixed row count");
            check(inconsistent.file_row_groups.empty(),"failed bulk footer collection published partial hints");
            TableDefinition empty_source;
            collect_local_row_groups(empty_source);
            check(empty_source.file_row_groups.empty(),"empty bulk footer collection changed source");
            const auto binding = source_binding("small", discovered);
            const auto graph = build_bound_rdds(binding, {{"small",discovered}}, 2, JoinStrategy::Auto, {1,0,0});
            uint64_t covered = 0; size_t ranges = 0;
            for (const auto &dataset : graph.rdds) for (const auto &partition : dataset.source_partitions)
                for (const auto &input : partition.inputs) {
                    check(input.range && input.range->begin==covered, "configured small scan did not use contiguous ranges");
                    covered=input.range->end;++ranges;
                }
            check(covered==5000 && ranges==groups.size(), "configured small scan lost range coverage");
        }
        CatalogStore store(root / "catalog.sqlite");
        NetworkServer catalog_server({"127.0.0.1", 0}, "127.0.0.1", root / "catalog",
            [&](const std::string &request) { return handle_catalog_request(store, request); });
        catalog_server.start(); CatalogClient catalog(catalog_server.endpoint());
        CatalogCommit commit{"initial", id, "orders", 0, initial, raw_schema()}; catalog.commit(commit);
        std::unique_ptr<FileIO> io;
        if (remote) io = std::make_unique<S3FileIO>(argv[2]); else io = std::make_unique<LocalFileIO>();
        IcebergTableFormat format(argv[2]); ScanPlanner planner(catalog, format, *io);
        const auto initial_scan = planner.pin("orders");
        check(initial_scan.table_snapshot_id == 0 && initial_scan.table.empty_source, "new table should have no snapshot and empty source");
        check(initial_scan.table.statistics && initial_scan.table.statistics->rows == 0 && initial_scan.table.statistics->data_bytes == 0, "initial empty statistics missing");
        const auto initial_plan = scan_fixture(initial_scan.table);
        commit.request_id = "first"; commit.expected_revision = 1; commit.metadata_uri = first; catalog.commit(commit);
        const auto old = planner.pin("orders");
        check(old.table.files.size() + old.table.object_uris.size() == 1 && old.table_snapshot_id > 0, "first snapshot not planned");
        const auto old_plan = scan_fixture(old.table);
        check(old_plan.snapshots.size() == 1 && old_plan.snapshots[0].metadata_uri == first, "plan lost snapshot provenance");
        commit.request_id = "second"; commit.expected_revision = 2; commit.metadata_uri = second; catalog.commit(commit);
        const auto current = planner.pin("orders");
        check(current.table.files.size() + current.table.object_uris.size() == 2 && current.table_snapshot_id != old.table_snapshot_id, "latest snapshot not advanced");
        check(old.table.file_statistics.size() == old.table.files.size() + old.table.object_uris.size(), "fixed scan file metadata missing");
        check(current.table.file_statistics.size() == current.table.files.size() + current.table.object_uris.size(), "new scan file metadata missing");
        check(old.table.statistics && current.table.statistics && old.table.statistics->rows == 4 && current.table.statistics->rows == 5 &&
            current.table.statistics->data_bytes > old.table.statistics->data_bytes, "snapshot statistics incorrect");
        const auto joined = scan_fixture(current.table, ScanShape::SelfJoin);
        check(joined.snapshots.size() == 2 && joined.snapshots[0].snapshot_id == joined.snapshots[1].snapshot_id, "self Join lost fixed snapshots");
        check(planner.pin("orders", 2).table.files == old.table.files, "historical pin changed");
        if (remote) {
            for (const auto &entry : std::vector<std::pair<std::string, std::string>>{{"second", second}, {"empty", empty}}) {
                const auto refs = collect_iceberg_references(entry.second, id, argv[2], *io);
                std::ifstream expected_file(fs::path(argv[1]) / (entry.first + ".references"));
                check(bool(expected_file), "missing independent reference set");
                std::vector<std::string> expected; std::string line;
                while (std::getline(expected_file, line)) expected.push_back(line);
                check(refs == expected, "remote references differ from independent PyIceberg traversal");
            }
            std::ifstream bad(fs::path(argv[1]) / "bad-references.txt"); std::string uri;
            check(bool(bad), "missing invalid reference fixtures");
            while (std::getline(bad, uri)) {
                bool failed = false;
                try { collect_iceberg_references(uri, id, argv[2], *io); }
                catch (const std::exception &) { failed = true; }
                check(failed, "invalid remote reference graph accepted");
            }
            for (int repeat = 0; repeat < 2; ++repeat) {
                std::vector<std::string> args{argv[3], "catalog-backfill-references", catalog_server.endpoint().str(), "orders", "3", argv[2]};
                std::vector<char *> child; for (auto &arg : args) child.push_back(arg.data()); child.push_back(nullptr);
                pid_t pid; check(posix_spawn(&pid, argv[3], nullptr, nullptr, child.data(), environ) == 0, "cannot launch S3 backfill");
                int status = 0; check(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && WEXITSTATUS(status) == 0, "S3 backfill CLI failed");
            }
            check(catalog.snapshot_references(id, 3) == std::optional<std::vector<std::string>>(
                collect_iceberg_references(second, id, argv[2], *io)), "S3 backfill index differs");
            check(catalog.load("orders").revision == 3, "backfill changed table head");
            std::cout << "PASS remote historical reachability, deleted entries, invalid graphs and idempotent CLI backfill\n";
        }
        if (!remote) {
            AliasedFileIO aliased;
            const auto mapped = format.plan(old.catalog_snapshot, aliased);
            check(aliased.avro_reads >= 2, "manifest list or manifest bypassed FileIO");
            aliased.deny_avro = true;
            rejects([&] { format.plan(old.catalog_snapshot, aliased); }, "manifest read denied by FileIO");
            aliased.deny_avro = false;
            check(mapped.table.files.empty() && mapped.table.object_uris.size() == old.table.files.size(),
                  "process-local read path leaked into persistent scan");
            for (size_t i = 0; i < old.table.files.size(); ++i)
                check(mapped.table.object_uris[i] == aliased.canonical_uri(old.table.files[i].string()),
                      "scan lost canonical object identity");
            check(mapped.table.statistics->rows == old.table.statistics->rows &&
                  mapped.table.statistics->data_bytes == old.table.statistics->data_bytes,
                  "canonical URI used as physical footer location");
            const auto mapped_plan = scan_fixture(mapped.table);
            std::vector<std::string> plan_uris;
            for (const auto &stage : mapped_plan.stages) for (const auto &task : stage.tasks)
                for (const auto &input : task.inputs) if (!input.producer && !input.empty) {
                    check(input.file.empty(), "local scan path leaked into compiled plan");
                    plan_uris.push_back(input.uri);
                }
            check(plan_uris == mapped.table.object_uris, "compiled plan lost durable identity");
            auto expected = collect_local_iceberg_references(second, id, argv[2]);
            for (auto &uri : expected) uri = aliased.canonical_uri(uri);
            const auto refs = collect_iceberg_references(aliased.canonical_uri(second), id, argv[2], aliased);
            check(refs == expected, "reference traversal persisted read locations or failed to resolve canonical URIs");
            std::cout << "PASS durable identity separated from local scan transport\n";
        }
        WorkerProcess worker(argv[3], root / "worker");
        auto compare = [&](const PlannedScan &scan, const fs::path &result, const std::string &query = "SELECT * FROM orders") {
            DuckDBExecutor baseline((root / "baseline-spill").string());
            baseline.query("LOAD " + sql_string((fs::path(argv[2]) / "httpfs.duckdb_extension").string()));
            baseline.query("LOAD " + sql_string((fs::path(argv[2]) / "iceberg.duckdb_extension").string()));
            io->configure(baseline);
            const auto source = "SELECT * FROM iceberg_scan(" + sql_string(io->scan_location(scan.catalog_snapshot.metadata_uri)) +
                ", snapshot_from_id=" + std::to_string(scan.table_snapshot_id) + ")";
            baseline.query("CREATE VIEW orders AS " + source);
            const auto expected = query;
            const auto actual = "SELECT * FROM read_parquet(" + sql_string(result.string()) + ")";
            int64_t differences = -1;
            baseline.query("SELECT COUNT(*)::BIGINT FROM ((" + expected + " EXCEPT ALL " + actual + ") UNION ALL (" + actual +
                " EXCEPT ALL " + expected + ")) differences", [&](duckdb_data_chunk chunk) {
                    differences = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0))); return true;
                });
            check(differences == 0, "scan differs from single-node Iceberg including duplicates/NULLs");
        };
        NetworkCoordinator old_query(root / "old", {worker.endpoint()});
        check(rows(old_query.execute(old_plan), root / "check-old") == 4, "old plan read new snapshot");
        compare(old, root / "old/result.parquet");
        if (!remote) {
            BoundPlan contract; contract.source_name="orders";contract.source_schema=old.table.schema;contract.snapshot=old.table.snapshot;
            contract.nodes={{1,BoundNodeKind::Scan,0,{},{}},
                {2,BoundNodeKind::Aggregate,1,{},{{{1,"total",{TypeKind::Decimal,38,0},true},
                    {BoundExprKind::Column,{},2,{},{}}}}}};
            const auto contract_file=root / "pinned.bound";
            {std::ofstream out(contract_file);out<<encode_bound_plan(contract);}
            rejects([&]{lower_bound_plan(contract,{{"orders",current.table}});},"stale source snapshot");
            std::vector<std::string> args{argv[3],"sql",(root / "bound-old-cli").string(),"--bound-plan",contract_file.string(),
                "--catalog",catalog_server.endpoint().str(),"--catalog-table","orders","--extensions",argv[2],"--worker",worker.endpoint().str(),"--partitions","4"};
            std::vector<char *> child;for(auto &arg:args)child.push_back(arg.data());child.push_back(nullptr);
            pid_t pid;check(posix_spawn(&pid,argv[3],nullptr,nullptr,child.data(),environ)==0,"bound CLI spawn failed");
            int status=0;check(waitpid(pid,&status,0)==pid && WIFEXITED(status) && WEXITSTATUS(status)==0,"bound snapshot CLI failed");
            compare(old,root / "bound-old-cli/result.parquet","SELECT SUM(amount) AS total FROM orders");
            check(catalog.load("orders").revision==3,"bound execution changed Catalog head");
            std::cout<<"PASS public contract CLI pinned historical Catalog revision after head advance\n";
        }
        NetworkCoordinator repeated(root / "old-replayed", {worker.endpoint()});
        check(rows(repeated.execute(old_plan), root / "check-replayed") == 4, "reused plan refreshed snapshot");
        NetworkCoordinator latest(root / "latest", {worker.endpoint()});
        check(rows(latest.execute(scan_fixture(current.table)), root / "check-new") == 5,
              "latest plan missed appended row");
        compare(current, root / "latest/result.parquet");
        const auto overwritten = format.plan(CatalogSnapshot{id, "orders", 3, third, raw_schema()}, *io);
        check(overwritten.table.files.size() + overwritten.table.object_uris.size() == 1, "deleted manifest entries leaked into scan");
        NetworkCoordinator overwrite_query(root / "overwritten", {worker.endpoint()});
        const auto overwrite_result = overwrite_query.execute(scan_fixture(overwritten.table));
        check(rows(overwrite_result, root / "check-overwrite") == 1, "overwritten snapshot kept old rows");
        compare(overwritten, overwrite_result);
        auto mismatch = old.catalog_snapshot; mismatch.table_id = "different";
        rejects([&] { format.plan(mismatch, *io); }, "table UUID differs");
        if (!remote) {
            mismatch = old.catalog_snapshot; mismatch.schema[0].id = 99;
            mismatch.metadata_uri = (fs::path(argv[1]) / "wrong-field.metadata.json").string();
            rejects([&] { format.plan(mismatch, *io); }, "Parquet field ID mapping mismatch");
            rejects([&] { io->read_metadata("s3://bucket/unsupported"); }, "does not support remote URI");
        } else {
            check(planner.pin("orders", 2).table.object_uris == old.table.object_uris, "old object list refreshed");
            const auto task_file = root / "old/tasks" / (task_name(old_query.attempts()[0].identity) + ".remote");
            std::ifstream in(task_file); std::ostringstream text; text << in.rdbuf();
            auto request = decode_remote_task(text.str());
            check(request.spec.inputs[0].uri == old.table.object_uris[0] && request.files[0].key.empty(), "object wire reference lost");
            // Coordinator queries now reclaim worker files. Submit one standalone
            // audit attempt so direct S3 execution can still be inspected before close.
            request.spec.identity.query_id = "s3-direct-read-audit";
            NetworkClient audit_client(worker.endpoint());
            const auto audit_session = audit_client.health();
            audit_client.submit(audit_session, request);
            const auto audit_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
            while (audit_client.status(audit_session, request.spec.identity).state != "succeeded") {
                check(std::chrono::steady_clock::now() < audit_deadline, "direct read audit did not finish");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            const auto audit_folder = root / "worker" / ("session-" + audit_session) / "tasks" / remote_task_key(request.spec.identity);
            const auto spec = read_task_spec(audit_folder / "execution.task");
            for (const auto &input : spec.inputs) check(!input.uri.empty() && input.path.empty(), "source was downloaded through coordinator");
            check(!fs::exists(audit_folder / "inputs") || fs::is_empty(audit_folder / "inputs"), "source data materialized in transfer directory");
            while (!audit_client.close_query(audit_session, request.spec.identity.query_id)) {
                check(std::chrono::steady_clock::now() < audit_deadline, "direct read audit did not clean up");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            check(!fs::exists(audit_folder), "direct read audit retained files");
            request.files[0].key = "unexpected-source";
            rejects([&] { encode_remote_task(request); }, "cannot carry network source");
            request.files[0].key.clear(); request.spec.inputs[0].uri += "*";
            rejects([&] { encode_remote_task(request); }, "without query or glob");
        }
        const auto emptied = format.plan(CatalogSnapshot{id, "orders", 5, empty, raw_schema()}, *io);
        check(emptied.table_snapshot_id > 0 && emptied.table.empty_source, "deleted table should retain its empty snapshot");
        check(emptied.table.statistics && emptied.table.statistics->rows == 0 && emptied.table.statistics->data_bytes == 0, "deleted files included in statistics");
        NetworkCoordinator pinned_empty(root / "initial-pinned", {worker.endpoint()});
        check(rows(pinned_empty.execute(initial_plan), root / "check-initial") == 0, "empty plan refreshed to latest data");
        size_t empty_index = 0;
        for (const auto &empty_scan : {initial_scan, emptied}) {
            for (uint32_t partitions : {1u, 4u}) {
                for (const auto &scenario : std::vector<std::pair<ScanShape, std::string>>{
                        {ScanShape::Rows, "SELECT * FROM orders"},
                        {ScanShape::Count, "SELECT COUNT(*) AS n FROM orders"},
                        {ScanShape::Sum, "SELECT SUM(amount) AS total FROM orders"},
                        {ScanShape::GroupCount, "SELECT user_id, COUNT(*) AS n FROM orders GROUP BY user_id"}}) {
                    const auto &sql = scenario.second;
                    const auto job = root / ("empty-" + std::to_string(empty_index++));
                    NetworkCoordinator query(job, {worker.endpoint()});
                    const auto result = query.execute(scan_fixture(empty_scan.table, scenario.first, partitions));
                    DuckDBExecutor baseline((root / "empty-baseline").string());
                    baseline.query("CREATE VIEW orders AS SELECT NULL::BIGINT AS user_id, NULL::BIGINT AS amount WHERE false");
                    int64_t differences = -1;
                    const auto actual = "SELECT * FROM read_parquet(" + sql_string(result.string()) + ")";
                    baseline.query("SELECT COUNT(*)::BIGINT FROM ((" + std::string(sql) + " EXCEPT ALL " + actual +
                        ") UNION ALL (" + actual + " EXCEPT ALL " + sql + ")) delta", [&](duckdb_data_chunk chunk) {
                        differences = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0))); return true;
                    });
                    check(differences == 0, "empty scan/aggregate/join differs from DuckDB");
                }
            }
        }
        std::ifstream empty_request_file(root / "initial-pinned/tasks" / (task_name(pinned_empty.attempts()[0].identity) + ".remote"));
        std::ostringstream empty_text; empty_text << empty_request_file.rdbuf();
        auto empty_request = decode_remote_task(empty_text.str());
        check(empty_request.spec.inputs[0].empty && empty_request.files[0].key.empty(), "empty source protocol lost marker");
        empty_request.spec.inputs[0].path = "/unexpected.parquet";
        rejects([&] { encode_remote_task(empty_request); }, "invalid empty");
        size_t query_index = 0;
        for (const auto &sql : {"SELECT user_id, SUM(amount) AS total FROM orders GROUP BY user_id"}) {
            NetworkCoordinator query(root / ("shuffle-" + std::to_string(query_index++)), {worker.endpoint()});
            compare(current, query.execute(scan_fixture(current.table, ScanShape::GroupSum, 4)), sql);
        }
        if (remote) {
            const char *gate_environment = std::getenv("CSPARK_TEST_S3_GATE");
            check(gate_environment != nullptr, "S3 failure test requires gate fixture");
            const fs::path gate(gate_environment);
            // A persistent database may serve the previous immutable object from
            // cache. Use a cold test Worker so the HTTP gate really occupies slots.
            WorkerProcess cold_worker(argv[3], root / "gate-worker");
            auto &worker = cold_worker;
            NetworkClient capacity_client(worker.endpoint());
            const auto session = capacity_client.health();
            check(capacity_client.capacity(session).slots == 2, "unexpected advertised slots");
            NetworkOptions once; once.max_attempts = 1;
            NetworkCoordinator occupying_a(root / "capacity-a", {worker.endpoint()}, once);
            NetworkCoordinator occupying_b(root / "capacity-b", {worker.endpoint()}, once);
            NetworkCoordinator waiting(root / "capacity-wait", {worker.endpoint()}, once);
            { std::ofstream armed(gate / "armed"); armed << "arm"; }
            auto a = std::async(std::launch::async, [&] { return occupying_a.execute(old_plan); });
            auto b = std::async(std::launch::async, [&] { return occupying_b.execute(old_plan); });
            const auto full_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            bool full = false;
            while (std::chrono::steady_clock::now() < full_deadline) {
                const auto capacity = capacity_client.capacity(session);
                if (capacity.running + capacity.queued == capacity.slots) { full = true; break; }
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
            auto c = std::async(std::launch::async, [&] { return waiting.execute(old_plan); });
            bool backpressured = false;
            const auto busy_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
            while (std::chrono::steady_clock::now() < busy_deadline) {
                std::ifstream events(root / "capacity-wait/events.log");
                std::ostringstream text; text << events.rdbuf();
                if (text.str().find("waiting_capacity") != std::string::npos) { backpressured = true; break; }
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
            NetworkOptions short_wait; short_wait.max_attempts = 1; short_wait.admission_timeout_ms = 100;
            NetworkCoordinator admission_failure(root / "capacity-timeout", {worker.endpoint()}, short_wait);
            bool admission_timed_out = false;
            try { admission_failure.execute(old_plan); }
            catch (const std::exception &error) {
                admission_timed_out = std::string(error.what()).find("capacity wait deadline exceeded") != std::string::npos;
            }
            const bool remained_healthy = capacity_client.health() == session;
            fs::remove(gate / "armed");
            { std::ofstream release(gate / "release"); release << "release"; }
            a.get(); b.get(); const auto after_busy = c.get();
            check(admission_timed_out && remained_healthy && !fs::exists(root / "capacity-timeout/result.parquet"),
                  "capacity timeout published a result or misclassified worker health");
            check(full && backpressured, "shared worker did not apply backpressure");
            compare(old, after_busy);
            check(waiting.attempts().size() == 1 && waiting.attempts()[0].identity.attempt_id == 0 &&
                  waiting.attempts()[0].state == "selected", "busy worker consumed failure attempts");
            fs::remove(gate / "release"); fs::remove(gate / "entered");
            WorkerProcess doomed(argv[3], root / "doomed-worker");
            NetworkOptions options; options.rpc_timeout_ms = 200; options.task_timeout_ms = 10000;
            NetworkCoordinator recovery(root / "s3-recovery", {doomed.endpoint(), worker.endpoint()}, options);
            { std::ofstream armed(gate / "armed"); armed << "arm"; }
            auto running = std::async(std::launch::async, [&] { return recovery.execute(old_plan); });
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (!fs::exists(gate / "entered") && std::chrono::steady_clock::now() < deadline)
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            const bool reading = fs::exists(gate / "entered");
            const bool published_early = fs::exists(root / "s3-recovery/result.parquet");
            doomed.stop();
            fs::remove(gate / "armed");
            { std::ofstream release(gate / "release"); release << "release"; }
            const auto recovered = running.get();
            check(reading && !published_early, "worker was not interrupted during a real object GET");
            check(rows(recovered, root / "check-recovery") == 4, "S3 retry refreshed the Catalog snapshot");
            compare(old, recovered);
            check(recovery.attempts().size() >= 2, "S3 worker failure did not retry");
            bool lost = false, selected = false;
            for (const auto &attempt : recovery.attempts()) {
                lost |= attempt.state == "lost";
                selected |= attempt.state == "selected" && attempt.identity.attempt_id > 0 && attempt.worker.str() == worker.endpoint().str();
                std::ifstream in(root / "s3-recovery/tasks" / (task_name(attempt.identity) + ".remote"));
                std::ostringstream text; text << in.rdbuf();
                const auto request = decode_remote_task(text.str());
                check(request.spec.inputs[0].uri == old.table.object_uris[0], "retry changed pinned S3 object");
            }
            check(lost && selected, "S3 failure attempt was not replaced on healthy worker");
            auto missing = old.table; missing.object_uris[0] += "-missing";
            NetworkCoordinator failed(root / "missing-object", {worker.endpoint()});
            rejects([&] { failed.execute(scan_fixture(missing)); }, "remote task error");
            check(!fs::exists(root / "missing-object/result.parquet"), "missing object published result");
        }
        const auto cli_plan = root / "cli.bound";
        { std::ofstream out(cli_plan); out << encode_bound_plan(scan_bound_fixture(current.table)); }
        std::vector<std::string> args{argv[3], "sql", (root / "cli").string(), "--catalog", catalog_server.endpoint().str(),
            "--catalog-table", "orders", "--extensions", argv[2], "--bound-plan", cli_plan.string(), "--worker", worker.endpoint().str()};
        if (remote) args.insert(args.end(), {"--storage", "s3"});
        std::vector<char *> child_args; for (auto &arg : args) child_args.push_back(arg.data()); child_args.push_back(nullptr);
        pid_t pid; check(posix_spawn(&pid, argv[3], nullptr, nullptr, child_args.data(), environ) == 0, "cannot launch bound-plan CLI");
        int status = 0; check(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && WEXITSTATUS(status) == 0, "Catalog bound-plan CLI failed");
        check(rows(root / "cli/result.parquet", root / "check-cli") == 5, "CLI read incorrect snapshot");
        std::cout << "PASS real Iceberg snapshots, remote Catalog, pinned plans, schema rejection and bound-plan CLI\n";
        cleanup.success = true; // Cleanup runs after servers stop; failures retain evidence.
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << " artifacts=" << root << '\n'; return 1; }
}
