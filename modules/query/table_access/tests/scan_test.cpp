#include "lemo/storage/file_io_engine.hpp"
#include "lemo/catalog/iceberg_references.hpp"
#include "lemo/catalog/catalog.hpp"
#include "lemo/catalog/catalog_client.hpp"
#include "lemo/catalog/catalog_rpc_service.hpp"
#include "lemo/common/environment.hpp"
#include "../../../../tests/saved_artifact_fixture.hpp"
#include "../../../../tests/schema_fixture.hpp"
#include "../../../../tests/expression_builders.hpp"
// Read the platform declaration before DuckDB defines its internal __restrict macro.
#include <spawn.h>
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/master/coordinator.hpp"
#include "lemo/worker/client.hpp"
#include <duckdb.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/main/http/http_transport_manager.hpp>
#include "lemo/storage/storage.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/cli/query_planning.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "lemo/table/scan.hpp"
#include "lemo/table/table.hpp"
#include "lemo/executor/executor.hpp"
#include <algorithm>
#include <fstream>
#include <future>
#include <functional>
#include <cstdlib>
#include <csignal>
#include <thread>
#include <sstream>
#include <iostream>
#include <sys/wait.h>
#include <unistd.h>
// Test-only observer, using the same helper friendship as pinned DuckDB tests.
namespace duckdb {
struct HTTPTransportManagerTestHelper {
    static idx_t admission_waiters(HTTPTransportManager &manager) {
        annotated_lock_guard<annotated_mutex> guard(manager.lock);
        return manager.clients.admission_waiters.size();
    }
};
}
extern char **environ;
using namespace lemo;
using lemo::test::read_task_spec;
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
class AliasedFileIO final : public DuckDBFileIO {
    LocalFileIO local;
    std::string local_uri(const std::string &uri) const {
        const std::string prefix = "hdfs://test";
        return uri.rfind(prefix + "/", 0) == 0 ? uri.substr(prefix.size()) : uri;
    }
public:
    mutable size_t avro_reads = 0, configuration_calls = 0;
    bool deny_configuration = false;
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
    void configure(DuckDBExecutor &) const override {
        ++configuration_calls;
        if (deny_configuration) throw std::runtime_error("scan configuration denied by FileIO");
    }
};
// A metadata-only wrapper is valid for the file contract, but cannot silently
// inherit another object's scan configuration capability.
class MetadataOnlyFileIO final : public FileIO {
public:
    explicit MetadataOnlyFileIO(const FileIO &files) : files_(files) {}
    std::string read_metadata(const std::string &uri) const override { return files_.read_metadata(uri); }
    std::string canonical_uri(const std::string &uri) const override { return files_.canonical_uri(uri); }
    std::string scan_location(const std::string &uri) const override { return files_.scan_location(uri); }
private:
    const FileIO &files_;
};
struct WorkerProcess {
    pid_t pid = -1;
    Endpoint address;
    WorkerProcess(const std::string &exe, const fs::path &root) {
        const auto fixture_exe = (fs::path(exe).parent_path() / "worker_server_fixture").string();
        std::vector<std::string> args{fixture_exe, "serve", "127.0.0.1", "0", root.string()};
        std::vector<char *> argv; for (auto &arg : args) argv.push_back(arg.data()); argv.push_back(nullptr);
        check(posix_spawn(&pid, fixture_exe.c_str(), nullptr, nullptr, argv.data(), environ) == 0, "worker spawn failed");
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
void footer_source_statistics() {
    const auto check=[](bool ok){if(!ok)throw std::runtime_error("Parquet footer statistics contract");};
    const auto rejects=[](const std::function<void()> &action){try{action();}catch(const std::exception &){return;}throw std::runtime_error("invalid footer statistics accepted");};
    namespace fs=std::filesystem;
    const auto root=fs::temp_directory_path()/("lemo-statistics-"+std::to_string(getpid()));
    fs::create_directories(root);
    struct Cleanup {fs::path root;~Cleanup(){std::error_code error;fs::remove_all(root,error);}} cleanup{root};
    DuckDBExecutor db((root/"spill").string());
    const auto a=root/"a' quoted.parquet",b=root/"b.parquet";
    db.query("COPY (SELECT k::BIGINT AS k,t::VARCHAR AS "+sql_identifier("a\"b")+",from_hex('00ff') AS payload FROM (VALUES (1,'汉'),(2,'ab'),(NULL,NULL)) q(k,t)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT k::BIGINT AS k,t::VARCHAR AS "+sql_identifier("a\"b")+",NULL::BLOB AS payload FROM (VALUES (2,'ab'),(3,''),(NULL,NULL)) q(k,t)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    const auto ordinary=discover_parquet_table({a,b,a});
    AliasedFileIO object_io;
    const auto objects=discover_object_parquet_table({object_io.canonical_uri(a.string()),
        object_io.canonical_uri(b.string()),object_io.canonical_uri(a.string())},object_io);
    check(objects.files.empty() && objects.object_uris.size()==3 && objects.object_uris.front()==objects.object_uris.back());
    check(objects.schema==ordinary.schema && objects.statistics->rows==9);
    check(objects.file_statistics.size()==2 && objects.file_statistics.count(object_io.canonical_uri(a.string()))==1);
    const auto same_columns=[&](const TableDefinition &local,const TableDefinition &remote) {
        check(local.statistics->columns.size()==remote.statistics->columns.size());
        for(const auto &[id,left]:local.statistics->columns) {
            const auto &right=remote.statistics->columns.at(id);
            check(left.type==right.type && left.null_count==right.null_count &&
                left.distinct_count==right.distinct_count && left.average_width==right.average_width &&
                left.minimum==right.minimum && left.maximum==right.maximum && left.range_exact==right.range_exact);
            for(const auto pair:{std::make_pair(left.ndv_evidence,right.ndv_evidence),
                std::make_pair(left.null_evidence,right.null_evidence),std::make_pair(left.range_evidence,right.range_evidence),
                std::make_pair(left.width_evidence,right.width_evidence)})
                check(pair.first.origin==pair.second.origin && pair.first.unavailable==pair.second.unavailable);
        }
    };
    same_columns(ordinary,objects);
    const auto limited=discover_object_parquet_table(objects.object_uris,object_io,1);
    check(limited.statistics->rows==9 && !limited.statistics->columns.at(1).minimum &&
        limited.statistics->columns.at(1).range_evidence.unavailable==StatisticsUnavailable::BudgetExceeded);
    const auto skipped=discover_object_parquet_table(objects.object_uris,object_io,0);
    check(skipped.statistics->rows==9 && skipped.statistics->columns.empty() &&
        skipped.statistics->column_evidence.unavailable==StatisticsUnavailable::BudgetExceeded);
    rejects([&]{discover_object_parquet_table(objects.object_uris,object_io,10001);});
    rejects([&]{discover_object_parquet_table({},object_io);});
    rejects([&]{discover_object_parquet_table({"hdfs://test/a?invalid"},object_io);});
    rejects([&]{discover_object_parquet_table({object_io.canonical_uri((root/"missing.parquet").string())},object_io);});
    const auto wrong=root/"wrong.parquet";
    db.query("COPY (SELECT 'wrong'::VARCHAR AS k) TO "+sql_string(wrong.string())+" (FORMAT PARQUET)");
    rejects([&]{discover_object_parquet_table({object_io.canonical_uri(a.string()),object_io.canonical_uri(wrong.string())},object_io);});
    const auto shared=discover_shared_parquet_table({a,b,a});
    check(shared.files.empty() && shared.object_uris.size()==3 && shared.object_uris[0]==shared.object_uris[2]);
    check(shared.schema==ordinary.schema && shared.statistics->rows==ordinary.statistics->rows);
    for(const auto &file:ordinary.files) {
        const auto uri="file://"+file.string();
        check(shared.file_statistics.at(uri).data_bytes==ordinary.file_statistics.at(file.string()).data_bytes);
        const auto groups=ordinary.file_row_groups.find(file.string());
        if(groups!=ordinary.file_row_groups.end())check(shared.file_row_groups.at(uri).size()==groups->second.size());
    }
    check(ordinary.statistics->columns.at(1).null_count==3 && ordinary.statistics->columns.at(1).minimum==1 && ordinary.statistics->columns.at(1).maximum==3);
    check(!ordinary.statistics->columns.at(1).distinct_count && !ordinary.statistics->columns.at(2).average_width);
    check(ordinary.statistics->columns.at(1).null_evidence.origin==StatisticsOrigin::Derived);
    auto budget=ordinary;budget.statistics->columns.clear();collect_parquet_footer_statistics(budget,1);
    check(!budget.statistics->columns.at(1).null_count && budget.statistics->columns.at(1).null_evidence.unavailable==StatisticsUnavailable::BudgetExceeded);
    check(budget.statistics->rows==9 && budget.statistics->data_bytes==ordinary.statistics->data_bytes);
    auto invalid=ordinary;invalid.schema[0].type={TypeKind::Varchar};
    rejects([&]{collect_parquet_footer_statistics(invalid);});
    check(invalid.statistics->columns.at(1).null_count==ordinary.statistics->columns.at(1).null_count);
    invalid=ordinary;invalid.statistics->rows=8;
    rejects([&]{collect_parquet_footer_statistics(invalid);});
    invalid=ordinary;invalid.file_statistics.at(a.string()).rows+=1;
    rejects([&]{collect_parquet_footer_statistics(invalid);});
    const auto nulls=root/"nulls.parquet";
    db.query("COPY (SELECT NULL::VARCHAR AS text FROM range(4)) TO "+sql_string(nulls.string())+" (FORMAT PARQUET)");
    const auto all_nulls=discover_parquet_table({nulls});
    check(all_nulls.statistics->columns.at(1).distinct_count==0 && all_nulls.statistics->columns.at(1).null_count==4 &&
        !all_nulls.statistics->columns.at(1).average_width);
    TableStatistics merged=*ordinary.statistics;add_statistics(merged,*ordinary.statistics);check(merged.rows==18 && !merged.columns.at(1).distinct_count && merged.columns.at(1).null_count==6 &&
        merged.columns.at(1).minimum==1 && merged.columns.at(1).maximum==3);
    const auto constant=root/"constant.parquet";
    db.query("COPY (SELECT 7::BIGINT k FROM range(4)) TO "+sql_string(constant.string())+" (FORMAT PARQUET)");
    const auto cheap=discover_parquet_table({constant,constant});
    check(cheap.statistics->rows==8 && cheap.statistics->columns.at(1).distinct_count==1 && cheap.statistics->columns.at(1).null_count==0);
    check(cheap.statistics->columns.at(1).minimum==7 && cheap.statistics->columns.at(1).ndv_evidence.origin==StatisticsOrigin::Derived);
    auto preserved=ordinary;auto &provided=*preserved.statistics;
    provided.columns.at(1).distinct_count=3;
    provided.columns.at(1).ndv_evidence.origin=StatisticsOrigin::Provided;
    provided.columns.at(2).average_width=2.0;
    provided.columns.at(2).width_evidence.origin=StatisticsOrigin::Provided;
    collect_parquet_footer_statistics(preserved);
    check(preserved.statistics->columns.at(1).distinct_count==3 && preserved.statistics->columns.at(2).average_width==2.0 &&
        preserved.statistics->columns.at(2).width_evidence.origin==StatisticsOrigin::Provided);
    const auto dates=root/"dates.parquet";
    db.query("COPY (SELECT d FROM (VALUES (DATE '2000-01-01'),(DATE '2000-01-03'),(NULL)) t(d)) TO "+sql_string(dates.string())+" (FORMAT PARQUET)");
    const auto date_stats=discover_parquet_table({dates}).statistics->columns.at(1);
    check(date_stats.minimum==10957 && date_stats.maximum==10959);
    const auto infinite=root/"infinite.parquet";
    db.query("COPY (SELECT d FROM (VALUES (DATE '2000-01-01'),(DATE 'infinity')) t(d)) TO "+sql_string(infinite.string())+" (FORMAT PARQUET)");
    check(!discover_parquet_table({infinite}).statistics->columns.at(1).minimum);
    const auto empty=root/"empty.parquet";
    db.query("COPY (SELECT * FROM read_parquet("+sql_string(a.string())+") WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
    const auto no_rows=discover_parquet_table({empty});
    check(no_rows.statistics->rows==0 && no_rows.statistics->columns.at(1).distinct_count==0 &&
        no_rows.statistics->columns.at(2).null_count==0 && !no_rows.statistics->columns.at(2).average_width);
    for(const auto &file:{nulls,constant,dates,infinite,empty}) {
        const auto local=discover_parquet_table({file,file});
        const auto uri=object_io.canonical_uri(file.string());
        const auto remote=discover_object_parquet_table({uri,uri},object_io);
        check(remote.statistics->rows==local.statistics->rows);
        same_columns(local,remote);
    }
}
// Storage tests consume owned plans; SQL parsing belongs to resident frontend tests.
enum class ScanShape { Rows, SelfJoin, Count, Sum, GroupCount, GroupSum };
NativeQuery scan_query(const TableDefinition &table, ScanShape shape = ScanShape::Rows) {
    auto query=test::scan_query_fixture("orders",table);auto &block=query.native_blocks[0];
    if(shape==ScanShape::Rows)return query;
    const auto key=bind_column(1,"s",table.schema,"user_id");
    block.projections.clear();block.output_schema.clear();
    if(shape==ScanShape::SelfJoin) {
        auto relation=query.relational->relations[0];relation.id=2;relation.alias="r";query.relational->relations.push_back(relation);
        block.inputs.push_back({2,0,"r",table.schema});block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
        block.joins.push_back({0,1,2,NativeJoinKind::Inner,comparison_expression("=",key,bind_column(2,"r",table.schema,"user_id"))});block.join_root=3;
        block.projections={{"user_id",key}};block.output_schema={{1,"user_id",key->type,key->nullable}};
    } else {
        block.aggregation=true;
        if(shape==ScanShape::GroupCount || shape==ScanShape::GroupSum){block.groups={key};block.projections={{"user_id",key}};block.output_schema={{1,"user_id",key->type,key->nullable}};}
        const bool sum=shape==ScanShape::Sum || shape==ScanShape::GroupSum;
        const DataType type=sum?DataType{TypeKind::Decimal,38,0}:DataType{};
        block.aggregates.push_back({sum?"sum":"count_star",type,sum?std::vector<Expression>{bind_column(1,"s",table.schema,"amount")}:std::vector<Expression>{}});
        BoundExpression reference{ExpressionKind::Scalar,type,sum};reference.name="__cspark_native_aggregate";reference.integer=1;
        Expression expression=std::make_shared<const BoundExpression>(reference);
        if(sum)expression=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Cast,type,true,0,0,{},{},0,{expression}});
        const auto name=sum?"total":"n";block.projections.push_back({name,expression});
        block.output_schema.push_back({static_cast<uint32_t>(block.output_schema.size()+1),name,type,sum});
    }
    validate_native_query(query);return query;
}
ExecutionPlan scan_fixture(const TableDefinition &table, ScanShape shape = ScanShape::Rows, uint32_t partitions = 2) {
    return compile_native_query(scan_query(table,shape),{{"orders",table}},partitions);
}

int main(int argc, char **argv) {
    const auto root = fs::temp_directory_path() / ("lemo-scan-test-" + std::to_string(getpid()));
    try {
        footer_source_statistics();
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
        }
        CatalogStore store(root / "catalog.sqlite");
        NetworkServer catalog_server({"127.0.0.1", 0}, "127.0.0.1", root / "catalog");
        CatalogRpcService catalog_rpc(catalog_server,store);
        catalog_server.start(); CatalogClient catalog(catalog_server.endpoint());
        CatalogCommit commit{"initial", id, "orders", 0, initial, raw_schema()}; catalog.commit(commit);
        std::unique_ptr<FileIO> io;
        if (remote) io = std::make_unique<S3FileIO>(); else io = std::make_unique<LocalFileIO>();
        if(remote) {
            const auto uri=lemo::get_environment("LEMO_TEST_S3_NO_STATS");
            check(uri!=nullptr,"missing no-statistics S3 fixture");
            const auto unknown=discover_object_parquet_table({uri,uri},*io);
            const auto &column=unknown.statistics->columns.at(1);
            check(unknown.statistics->rows==6 && !column.minimum && !column.maximum &&
                !column.null_count && !column.distinct_count,"missing remote statistics became known values");
            (void)scan_fixture(unknown); // Unknown facts must still form a legal execution plan.
            const auto known=discover_object_parquet_table({lemo::get_environment("LEMO_TEST_S3_POOL_B")},*io);
            check(known.statistics->rows==4 && known.statistics->columns.at(1).null_count==1 &&
                known.statistics->columns.at(1).minimum==1 && known.statistics->columns.at(1).maximum==2,
                "S3 footer statistics lost exact values or NULL count");
            (void)scan_fixture(discover_object_parquet_table({lemo::get_environment("LEMO_TEST_S3_POOL_B")},*io,0));
        }
        IcebergTableFormat format(argv[2]); ScanPlanner planner(catalog, format, *io);
        const auto initial_scan = planner.plan("orders");
        check(initial_scan.table_snapshot_id == 0 && initial_scan.table.empty_source, "new table should have no snapshot and empty source");
        check(initial_scan.table.statistics && initial_scan.table.statistics->rows == 0 && initial_scan.table.statistics->data_bytes == 0, "initial empty statistics missing");
        const auto initial_plan = scan_fixture(initial_scan.table);
        commit.request_id = "first"; commit.expected_revision = 1; commit.metadata_uri = first; catalog.commit(commit);
        const auto old = planner.plan("orders");
        check(old.table.files.size() + old.table.object_uris.size() == 1 && old.table_snapshot_id > 0, "first snapshot not planned");
        const auto old_plan = scan_fixture(old.table);
        check(old_plan.snapshots.size() == 1 && old_plan.snapshots[0].metadata_uri == first, "plan lost snapshot provenance");
        commit.request_id = "second"; commit.expected_revision = 2; commit.metadata_uri = second; catalog.commit(commit);
        const auto current = planner.plan("orders");
        check(current.table.files.size() + current.table.object_uris.size() == 2 && current.table_snapshot_id != old.table_snapshot_id, "latest snapshot not advanced");
        check(old.table.file_statistics.size() == old.table.files.size() + old.table.object_uris.size(), "fixed scan file metadata missing");
        check(current.table.file_statistics.size() == current.table.files.size() + current.table.object_uris.size(), "new scan file metadata missing");
        check(old.table.statistics && current.table.statistics && old.table.statistics->rows == 4 && current.table.statistics->rows == 5 &&
            current.table.statistics->data_bytes > old.table.statistics->data_bytes, "snapshot statistics incorrect");
        const auto joined = scan_fixture(current.table, ScanShape::SelfJoin);
        check(joined.snapshots.size() == 2 && joined.snapshots[0].snapshot_id == joined.snapshots[1].snapshot_id, "self Join lost fixed snapshots");
        check(planner.plan("orders", 2).table.files == old.table.files, "historical pin changed");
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
            const auto backfilled = catalog.snapshot_reference_index(id, 3);
            check(backfilled && backfilled->roots == collect_iceberg_references(second, id, argv[2], *io) &&
                backfilled->groups.empty(), "S3 backfill index differs");
            check(catalog.load("orders").revision == 3, "backfill changed table head");
            std::cout << "PASS remote historical reachability, deleted entries, invalid graphs and idempotent CLI backfill\n";
        }
        if (!remote) {
            // These graphs come from the PyIceberg fixture; no production writer builds the oracle.
            for (const auto &entry : std::vector<std::pair<std::string, std::string>>{
                     {"format-version", "unsupported format"}, {"history-shape", "invalid reference array"},
                     {"missing-history", ""}, {"missing-statistics-path", "missing reference field"},
                     {"absent-snapshot-ref", "reference points to absent snapshot"}}) {
                const auto metadata = fs::path(argv[1]) / (entry.first + ".metadata.json");
                rejects([&] { collect_iceberg_references(metadata.string(), id, argv[2], *io); }, entry.second);
            }
            const auto statistics_metadata = (fs::path(argv[1]) / "with-statistics.metadata.json").string();
            auto expected_statistics = collect_iceberg_references(first, id, argv[2], *io);
            const auto original = io->canonical_uri(first);
            expected_statistics.erase(std::remove(expected_statistics.begin(), expected_statistics.end(), original),
                                      expected_statistics.end());
            expected_statistics.push_back(io->canonical_uri(statistics_metadata));
            for (const auto &name : {"column-stats.puffin", "partition-stats.parquet"}) {
                const auto path = fs::path(argv[1]) / name;
                check(!fs::exists(path), "statistics leaves should not need to exist");
                expected_statistics.push_back(io->canonical_uri(path.string()));
            }
            std::sort(expected_statistics.begin(), expected_statistics.end());
            const auto statistics_refs = collect_iceberg_references(statistics_metadata, id, argv[2], *io);
            check(statistics_refs == expected_statistics, "statistics reference set differs");
            std::cout << "PASS invalid reference graphs and statistics leaf retention\n";
            AliasedFileIO aliased;
            const auto mapped = format.plan(old.catalog_snapshot, aliased);
            check(aliased.avro_reads >= 2, "manifest list or manifest bypassed FileIO");
            check(aliased.configuration_calls == 1, "scan did not configure its exact FileIO once");
            MetadataOnlyFileIO metadata_only(aliased);
            rejects([&] { format.plan(old.catalog_snapshot, metadata_only); },
                    "FileIO requires an explicit DuckDB scan adapter");
            check(aliased.configuration_calls == 1, "metadata-only wrapper borrowed another provider's configuration");
            AliasedFileIO denied_setup;
            denied_setup.deny_configuration = true;
            rejects([&] { format.plan(old.catalog_snapshot, denied_setup); }, "scan configuration denied by FileIO");
            check(denied_setup.configuration_calls == 1 && denied_setup.avro_reads == 0,
                  "scan performed manifest IO after configuration failed");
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
                    plan_uris.push_back(input.uri);
                }
            check(plan_uris == mapped.table.object_uris, "compiled plan lost durable identity");
            auto expected = collect_iceberg_references(second, id, argv[2], LocalFileIO{});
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
        lemo::test::RegisteredCoordinator old_query(root / "old", {worker.endpoint()});
        check(rows(old_query.execute(old_plan), root / "check-old") == 4, "old plan read new snapshot");
        compare(old, root / "old/result.parquet");
        if (!remote) {
            const auto contract=scan_query(old.table,ScanShape::Sum);
            rejects([&]{compile_native_query(contract,{{"orders",current.table}},2);},"stale native source snapshot");

        }
        lemo::test::RegisteredCoordinator repeated(root / "old-replayed", {worker.endpoint()});
        check(rows(repeated.execute(old_plan), root / "check-replayed") == 4, "reused plan refreshed snapshot");
        lemo::test::RegisteredCoordinator latest(root / "latest", {worker.endpoint()});
        check(rows(latest.execute(scan_fixture(current.table)), root / "check-new") == 5,
              "latest plan missed appended row");
        compare(current, root / "latest/result.parquet");
        const auto overwritten = format.plan(CatalogSnapshot{id, "orders", 3, third, raw_schema()}, *io);
        check(overwritten.table.files.size() + overwritten.table.object_uris.size() == 1, "deleted manifest entries leaked into scan");
        lemo::test::RegisteredCoordinator overwrite_query(root / "overwritten", {worker.endpoint()});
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
            check(planner.plan("orders", 2).table.object_uris == old.table.object_uris, "old object list refreshed");
            RemoteTask request;
            request.spec = plan_task_spec(old_plan,old_plan.stages.front(),old_plan.stages.front().tasks.front(),
                old_query.attempts()[0].identity,root/"audit-output");
            request.files.resize(request.spec.inputs.size());
            request=decode_remote_task(encode_remote_task(request));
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
        lemo::test::RegisteredCoordinator pinned_empty(root / "initial-pinned", {worker.endpoint()});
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
                    lemo::test::RegisteredCoordinator query(job, {worker.endpoint()});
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
        RemoteTask empty_request;
        empty_request.spec=plan_task_spec(initial_plan,initial_plan.stages.front(),initial_plan.stages.front().tasks.front(),
            pinned_empty.attempts()[0].identity,root/"empty-audit-output");
        empty_request.files.resize(empty_request.spec.inputs.size());
        empty_request=decode_remote_task(encode_remote_task(empty_request));
        check(empty_request.spec.inputs[0].empty && empty_request.files[0].key.empty(), "empty source protocol lost marker");
        empty_request.spec.inputs[0].path = "/unexpected.parquet";
        rejects([&] { encode_remote_task(empty_request); }, "invalid native empty input");
        size_t query_index = 0;
        for (const auto &sql : {"SELECT user_id, SUM(amount) AS total FROM orders GROUP BY user_id"}) {
            lemo::test::RegisteredCoordinator query(root / ("shuffle-" + std::to_string(query_index++)), {worker.endpoint()});
            compare(current, query.execute(scan_fixture(current.table, ScanShape::GroupSum, 4)), sql);
        }
        if (remote) {
            const char *gate_environment = lemo::get_environment("LEMO_TEST_S3_GATE");
            check(gate_environment != nullptr, "S3 failure test requires gate fixture");
            const fs::path gate(gate_environment);
            {
                // A pool waiter has no curl transfer of its own to interrupt.
                duckdb::DuckDB pool(nullptr);
                duckdb::Connection holding(pool), waiting(pool);
                auto setup = holding.Query("LOAD httpfs; SET http_client_pool_capacity=1; SET enable_external_file_cache=false; "
                    "CREATE SECRET cancel_pool (TYPE s3, KEY_ID " + sql_string(lemo::get_environment("AWS_ACCESS_KEY_ID")) +
                    ", SECRET " + sql_string(lemo::get_environment("AWS_SECRET_ACCESS_KEY")) + ", ENDPOINT " +
                    sql_string(lemo::get_environment("LEMO_STORAGE_S3_ENDPOINT")) + ", USE_SSL false, URL_STYLE path)");
                check(!setup->HasError(), "pool fixture configuration failed");
                auto &manager = duckdb::DBConfig::GetConfig(*holding.context).GetHTTPTransportManager();
                { std::ofstream selected(gate / "method"); selected << "HEAD"; }
                { std::ofstream armed(gate / "armed"); armed << "arm"; }
                auto query = [&](duckdb::Connection &executor, const char *name) {
                    const auto uri = lemo::get_environment(name);
                    check(uri != nullptr, "missing pool fixture URI");
                    return executor.Query("SELECT count(*) FROM read_parquet(" + sql_string(uri) + ")");
                };
                auto a = std::async(std::launch::async, [&] { return query(holding, "LEMO_TEST_S3_POOL_A"); });
                const auto entered_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
                while (!fs::exists(gate / "entered") && std::chrono::steady_clock::now() < entered_deadline)
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                const bool entered = fs::exists(gate / "entered");
                auto b = std::async(std::launch::async, [&] {
                    auto result = query(waiting, "LEMO_TEST_S3_POOL_B");
                    return result->HasError() && result->GetErrorType() == duckdb::ExceptionType::INTERRUPT;
                });
                const auto admission_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
                while (duckdb::HTTPTransportManagerTestHelper::admission_waiters(manager) != 1 &&
                       std::chrono::steady_clock::now() < admission_deadline)
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                const bool waiting_for_capacity = duckdb::HTTPTransportManagerTestHelper::admission_waiters(manager) == 1 &&
                    !fs::exists(gate / "entered-b.parquet");
                waiting.Interrupt();
                const bool prompt = b.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
                const bool isolated = a.wait_for(std::chrono::milliseconds(0)) == std::future_status::timeout;
                fs::remove(gate / "armed");
                { std::ofstream release(gate / "release"); release << "release"; }
                const bool interrupted = b.get();
                const auto result = a.get();
                check(entered && waiting_for_capacity && prompt && isolated && interrupted && !result->HasError() &&
                      duckdb::HTTPTransportManagerTestHelper::admission_waiters(manager) == 0,
                      "HTTP pool admission cancellation blocked or damaged its capacity holder");
                fs::remove(gate / "method"); fs::remove(gate / "release"); fs::remove(gate / "entered");
            }
            const auto survivor_table = discover_object_parquet_table({lemo::get_environment("LEMO_TEST_S3_POOL_B")}, *io);
            const auto survivor_plan = scan_fixture(survivor_table);
            // A cold Worker shares one DuckDB database between two connections.
            // Keep the backend blocked until after observing cancellation/slot release.
            for (const auto &method : {"HEAD", "GET", "BODY"}) {
                fs::remove(gate / "release"); fs::remove(gate / "entered");
                fs::remove(gate / "entered-cancelled"); fs::remove(gate / "entered-survivor");
                { std::ofstream selected(gate / "method"); selected << method; }
                WorkerProcess cancel_worker(argv[3], root / (std::string("cancel-") + method));
                NetworkClient client(cancel_worker.endpoint());
                const auto incarnation = client.health();
                NetworkOptions options; options.max_attempts = 1; options.task_timeout_ms = 30000;
                lemo::test::RegisteredCoordinator cancelled(root / (std::string("cancelled-") + method), {cancel_worker.endpoint()}, options);
                lemo::test::RegisteredCoordinator survivor(root / (std::string("survivor-") + method), {cancel_worker.endpoint()}, options);
                { std::ofstream armed(gate / "armed"); armed << "arm"; }
                auto a = std::async(std::launch::async, [&] {
                    try { cancelled.execute(old_plan); } catch (const std::exception &) { return true; }
                    return false;
                });
                auto b = std::async(std::launch::async, [&] { return survivor.execute(survivor_plan); });
                const auto full_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
                bool full = false;
                while (std::chrono::steady_clock::now() < full_deadline) {
                    const auto capacity = client.capacity(incarnation);
                    if (capacity.running == 2 && fs::exists(gate / "entered-cancelled") && fs::exists(gate / "entered-survivor")) { full = true; break; }
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                }
                const bool accepted = cancelled.request_cancel();
                const auto cancel_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
                bool released_one = false;
                while (std::chrono::steady_clock::now() < cancel_deadline) {
                    const auto capacity = client.capacity(incarnation);
                    if (capacity.running == 1 && capacity.queued == 0) { released_one = true; break; }
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                }
                const bool survivor_waiting = b.wait_for(std::chrono::milliseconds(0)) == std::future_status::timeout;
                const bool cancelled_ready = a.wait_for(std::chrono::seconds(1)) == std::future_status::ready;
                // Release even on failure so fixture teardown never waits on a stalled server.
                fs::remove(gate / "armed");
                { std::ofstream release(gate / "release"); release << "release"; }
                const bool failed = a.get();
                const auto result = b.get();
                if (!(full && accepted && released_one && survivor_waiting && cancelled_ready && failed))
                    std::cerr << "S3 cancellation method=" << method << " both_reading=" << full
                              << " accepted=" << accepted << " released_one=" << released_one
                              << " survivor_waiting=" << survivor_waiting << " cancelled_ready=" << cancelled_ready
                              << " cancelled_failed=" << failed << '\n';
                check(full && accepted && released_one && survivor_waiting && cancelled_ready && failed,
                      "stalled S3 cancellation retained a slot or cancelled another Task");
                check(!fs::exists(root / (std::string("cancelled-") + method) / "result.parquet"),
                      "cancelled S3 query published a result");
                compare(old, result);
                // Reuse the surviving Worker/database after cancellation.
                lemo::test::RegisteredCoordinator reused(root / (std::string("reused-") + method), {cancel_worker.endpoint()}, options);
                compare(old, reused.execute(old_plan));
                std::cout << "PASS stalled S3 " << method << " cancellation returned one slot; survivor and reuse correct\n";
            }
            fs::remove(gate / "method");
            fs::remove(gate / "release"); fs::remove(gate / "entered");
            // A persistent database may serve the previous immutable object from
            // cache. Use a cold test Worker so the HTTP gate really occupies slots.
            WorkerProcess cold_worker(argv[3], root / "gate-worker");
            auto &worker = cold_worker;
            NetworkClient capacity_client(worker.endpoint());
            const auto session = capacity_client.health();
            check(capacity_client.capacity(session).slots == 2, "unexpected advertised slots");
            NetworkOptions once; once.max_attempts = 1;
            lemo::test::RegisteredCoordinator occupying_a(root / "capacity-a", {worker.endpoint()}, once);
            lemo::test::RegisteredCoordinator occupying_b(root / "capacity-b", {worker.endpoint()}, once);
            lemo::test::RegisteredCoordinator waiting(root / "capacity-wait", {worker.endpoint()}, once);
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
            const auto busy_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
            // The shared scheduler queues work before creating an Attempt.
            // Observe the blocked query, not an obsolete per-Attempt event.
            const bool backpressured = c.wait_until(busy_deadline) == std::future_status::timeout;
            NetworkOptions short_wait; short_wait.max_attempts = 1; short_wait.admission_timeout_ms = 100;
            lemo::test::RegisteredCoordinator admission_failure(root / "capacity-timeout", {worker.endpoint()}, short_wait);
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
            // Both candidates must be cold. Observe the actual reader rather
            // than assuming discovery order determines scheduler placement.
            WorkerProcess recovery_a(argv[3], root / "recovery-worker-a");
            WorkerProcess recovery_b(argv[3], root / "recovery-worker-b");
            NetworkOptions options; options.rpc_timeout_ms = 200; options.task_timeout_ms = 10000;
            lemo::test::RegisteredCoordinator recovery(root / "s3-recovery", {recovery_a.endpoint(), recovery_b.endpoint()}, options);
            { std::ofstream armed(gate / "armed"); armed << "arm"; }
            auto running = std::async(std::launch::async, [&] { return recovery.execute(old_plan); });
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (!fs::exists(gate / "entered") && std::chrono::steady_clock::now() < deadline)
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            const bool reading = fs::exists(gate / "entered");
            const bool published_early = fs::exists(root / "s3-recovery/result.parquet");
            WorkerProcess *interrupted = nullptr;
            for (auto *candidate : {&recovery_a, &recovery_b}) {
                NetworkClient client(candidate->endpoint());
                if (!client.inventory(client.health()).active_attempts.empty()) {
                    check(!interrupted, "single source task ran on both recovery Workers");
                    interrupted = candidate;
                }
            }
            check(reading && !published_early && interrupted, "worker was not interrupted during a real object GET");
            const auto survivor = (interrupted == &recovery_a ? recovery_b.endpoint() : recovery_a.endpoint()).str();
            interrupted->stop();
            fs::remove(gate / "armed");
            { std::ofstream release(gate / "release"); release << "release"; }
            const auto recovered = running.get();
            check(rows(recovered, root / "check-recovery") == 4, "S3 retry refreshed the Catalog snapshot");
            compare(old, recovered);
            check(recovery.attempts().size() >= 2, "S3 worker failure did not retry");
            bool lost = false, selected = false;
            for (const auto &attempt : recovery.attempts()) {
                lost |= attempt.state == "lost";
                selected |= attempt.state == "selected" && attempt.identity.attempt_id > 0 && attempt.worker.str() == survivor;
                check(attempt.stage_round>0,"retry lost live stage generation");
            }
            check(lost && selected, "S3 failure attempt was not replaced on healthy worker");
            auto missing = old.table; missing.object_uris[0] += "-missing";
            lemo::test::RegisteredCoordinator failed(root / "missing-object", {worker.endpoint()});
            rejects([&] { failed.execute(scan_fixture(missing)); }, "remote task error");
            check(!fs::exists(root / "missing-object/result.parquet"), "missing object published result");
        }
        std::cout << "PASS real Iceberg snapshots, remote Catalog, pinned physical plans and schema rejection\n";
        cleanup.success = true; // Cleanup runs after servers stop; failures retain evidence.
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << " artifacts=" << root << '\n'; return 1; }
}
