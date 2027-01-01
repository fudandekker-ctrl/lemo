#include "lemo/storage/file_io_engine.hpp"
#include "lemo/catalog/iceberg_references.hpp"
#include "admin_commands.hpp"
#include "lemo/frontend/duckdb.hpp"
#include "lemo/cli/query_preparation.hpp"
#include "lemo/frontend/spark_sql.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/task_execution.hpp"
#include "cluster.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/protocol/task.hpp"
#include "lemo/master/coordinator.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/master/adaptive_plan_state.hpp"
#include "lemo/plan/native_query.hpp"
#include "lemo/plan/source_binding.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/optimizer.hpp"
#include <set>
#include "lemo/table/parquet.hpp"
#include "lemo/catalog/catalog.hpp"
#include "lemo/catalog/catalog_client.hpp"
#include "lemo/catalog/catalog_rpc_service.hpp"
#include "lemo/transport/client.hpp"
#include "lemo/table/scan.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/transaction/file_publication.hpp"
#include "lemo/storage/s3_write.hpp"

#include <chrono>
#include <cstdlib>
#include <charconv>
#include <algorithm>
#include <map>
#include <fstream>
#include <filesystem>
#include <iostream>
#include <string>
#include <unistd.h>
#include <vector>
#ifdef __APPLE__
#include <mach-o/dyld.h>
#endif

namespace fs = std::filesystem;
using lemo::DuckDBExecutor;
using lemo::sql_string;

namespace {
fs::path executable_path() {
    fs::path executable;
#ifdef __APPLE__
    uint32_t size = 0;
    _NSGetExecutablePath(nullptr, &size);
    std::vector<char> buffer(size);
    if (_NSGetExecutablePath(buffer.data(), &size) != 0)
        throw std::runtime_error("could not locate Lemo executable");
    executable = fs::canonical(buffer.data());
#else
    executable = fs::canonical("/proc/self/exe");
#endif
    return executable;
}

fs::path frontend_script() {
    const auto packaged = executable_path().parent_path().parent_path() / "modules/frontend/postgres/runtime/pg_frontend.py";
    if (fs::is_regular_file(packaged)) return packaged;
    const fs::path source(LEMO_FRONTEND_SCRIPT);
    if (fs::is_regular_file(source)) return source;
    throw std::runtime_error("PostgreSQL frontend management script is missing from the Lemo distribution");
}

std::unique_ptr<lemo::FileIO> read_file_io(const std::string &storage) {
    if (storage == "s3") return std::make_unique<lemo::S3FileIO>();
    if (storage == "hdfs") {
        const auto env = [](const char *name) {
            const auto value = lemo::get_environment(name); return std::string(value ? value : "");
        };
        return std::make_unique<lemo::HdfsFileIO>(env("LEMO_STORAGE_HDFS_WEB_ENDPOINT"),
            env("LEMO_STORAGE_HDFS_AUTHORITY"), env("LEMO_STORAGE_HDFS_USER"));
    }
    return std::make_unique<lemo::LocalFileIO>();
}

} // namespace

int main(int argc, char **argv) {
    try {
        // Native process properties use exact environment keys. This is not a
        // JVM system-property loader or a default SQL Session/namespace.
        lemo::install_native_planning_sql_conf_runtime(lemo::internal::config::SystemProvider(
            [](const std::string &key) { return lemo::internal::config::EnvProvider{}.get(key); }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
#ifdef LEMO_STANDALONE_SCRIPT
        if (argc >= 2 && std::string(argv[1]) == "standalone" &&
            (argc == 2 || std::string(argv[2]).find(':') == std::string::npos)) {
            std::string executable = executable_path().string();
            std::vector<char *> arguments{const_cast<char *>("python3"), const_cast<char *>(LEMO_STANDALONE_SCRIPT),
                executable.data(), const_cast<char *>(LEMO_STANDALONE_PG), const_cast<char *>(LEMO_STANDALONE_METADATA)};
            for (int i = 2; i < argc; ++i) arguments.push_back(argv[i]);
            arguments.push_back(nullptr);
            execvp(arguments.front(), arguments.data());
            throw std::runtime_error("could not launch standalone supervisor");
        }
#endif
        if (argc >= 2 && std::string(argv[1]) == "frontend") {
            if (argc >= 3 && std::string(argv[2]) == "spark-sql")
                return lemo::run_spark_sql(argc - 3, argv + 3);
            if (argc >= 3 && std::string(argv[2]) == "duckdb")
                return lemo::run_duckdb_frontend(argc - 3, argv + 3, lemo::export_bound_projection);
            if (argc < 3 || std::string(argv[2]) != "pg")
                return lemo::run_duckdb_frontend(argc - 2, argv + 2, lemo::export_bound_projection);
            std::vector<char *> arguments;
            auto script = frontend_script().string();
            arguments.push_back(const_cast<char *>("python3"));
            arguments.push_back(script.data());
            for (int i = 3; i < argc; ++i) arguments.push_back(argv[i]);
            arguments.push_back(nullptr);
            execvp(arguments.front(), arguments.data());
            throw std::runtime_error("could not launch PostgreSQL frontend management script");
        }
        if (argc >= 2 && (std::string(argv[1]) == "resume-write" ||
                          std::string(argv[1]) == "reclaim-local" ||
                          std::string(argv[1]) == "reclaim-s3"))
            throw std::invalid_argument("retired Iceberg recovery command; preserve historical logs and objects");
        if (lemo::run_open_table_admin(argc, argv)) return 0;
        if (lemo::run_metadata_cli(argc, argv)) return 0;
        if (run_cluster_cli(argc, argv)) return 0;
        if (argc >= 3 && std::string(argv[1]) == "worker-resources") {
            lemo::NetworkClient client(lemo::Endpoint::parse(argv[2]),3000);
            const auto incarnation=client.health();
            if(argc==3) { std::cout << lemo::encode_worker_resource_status(client.resources(incarnation)) << '\n'; return 0; }
            if(argc!=11) throw std::invalid_argument("usage: worker-resources HOST:PORT REVISION REQUEST_ID MODE SLOTS THREADS MEMORY_BYTES SPILL_BYTES|default PARTIAL_0_OR_1");
            const auto number=[](const char *value) {
                std::string text(value); if(text.empty() || text.find_first_not_of("0123456789")!=std::string::npos)throw std::invalid_argument("invalid resource number");
                size_t used=0;auto result=std::stoull(text,&used);if(used!=text.size())throw std::invalid_argument("invalid resource number");return result;
            };
            lemo::WorkerResourceConfig config;config.mode=argv[5];
            auto slots=number(argv[6]);if(slots>64)throw std::invalid_argument("invalid slots");config.slots=slots;
            config.threads=number(argv[7]);config.memory_bytes=number(argv[8]);
            if(std::string(argv[9])!="default")config.max_temp_bytes=number(argv[9]);
            auto partial=number(argv[10]);if(partial>1)throw std::invalid_argument("invalid partial flag");config.process_partial=partial;
            std::cout << lemo::encode_worker_resource_status(client.configure_resources(incarnation,number(argv[3]),argv[4],config)) << '\n';return 0;
        }
        if (argc == 3 && std::string(argv[1]) == "worker-stats") {
            lemo::NetworkClient client(lemo::Endpoint::parse(argv[2]), 3000);
            const auto incarnation = client.health();
            const auto stats = client.stats();
            if (client.health() != incarnation) throw std::runtime_error("Worker restarted during statistics read");
            std::cout << "{\"incarnation\":" << std::quoted(incarnation)
                      << ",\"files_sent\":" << stats.files_sent << ",\"bytes_sent\":" << stats.bytes_sent
                      << ",\"executions\":" << stats.executions
                      << "}\n";
        } else if (argc == 4 && std::string(argv[1]) == "reclaim-s3-request") {
            lemo::CatalogClient catalog(lemo::Endpoint::parse(argv[2]));
            const auto result = lemo::reclaim_s3_request(catalog, argv[3]);
            std::cout << "removed=" << result.removed << " already_absent=" << result.already_absent
                << " retained_reservations=" << result.retained_reservations << '\n';
        } else if (argc == 7 && std::string(argv[1]) == "catalog-export") {
            lemo::CatalogClient catalog(lemo::Endpoint::parse(argv[2]));
            const std::string storage(argv[4]);
            if (storage != "local" && storage != "s3" && storage != "hdfs")
                throw std::invalid_argument("invalid storage");
            auto io = read_file_io(storage);
            lemo::IcebergTableFormat format(argv[5]);
            lemo::ScanPlanner planner(catalog, format, *io);
            const auto resolved = planner.plan(argv[3]);
            std::cout << lemo::encode_source_binding(lemo::source_binding(argv[6], resolved.table));
        } else if (argc == 6 && std::string(argv[1]) == "catalog-backfill-references") {
            const std::string value(argv[4]); int64_t revision = 0;
            const auto parsed = std::from_chars(value.data(), value.data() + value.size(), revision);
            if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size() || revision <= 0)
                throw std::invalid_argument("backfill requires positive revision");
            lemo::CatalogClient catalog(lemo::Endpoint::parse(argv[2]));
            const auto snapshot = catalog.load(argv[3], revision);
            const auto extensions = fs::absolute(argv[5]).lexically_normal();
            const auto storage = snapshot.metadata_uri.rfind("hdfs://", 0) == 0 ? "hdfs" :
                (snapshot.metadata_uri.rfind("s3://", 0) == 0 ? "s3" : "local");
            auto io = read_file_io(storage);
            const auto refs = lemo::collect_iceberg_references(snapshot.metadata_uri, snapshot.table_id, extensions, *io);
            catalog.backfill_references(snapshot.table_id, snapshot.revision, snapshot.metadata_uri, refs);
            std::cout << "backfilled revision=" << snapshot.revision << " references=" << refs.size() << '\n';
        } else if (argc == 5 && std::string(argv[1]) == "catalog-serve") {
            std::string address = argv[2];
            const bool ephemeral = address.size() >= 2 && address.substr(address.size() - 2) == ":0";
            if (ephemeral) address.back() = '1';
            auto endpoint = lemo::Endpoint::parse(address);
            if (ephemeral) endpoint.port = 0;
            lemo::CatalogStore store(fs::absolute(argv[3]));
            lemo::NetworkServer server(endpoint, endpoint.host, argv[4]);
            lemo::CatalogRpcService catalog_rpc(server,store);
            server.start();
            lemo::write_log_line(std::cout, "catalog=" + server.endpoint().str(), true);
            server.wait();
        } else {
            std::cerr << "DuckDB " << DuckDBExecutor::version() << "\nUsage:\n"
                      << "  lemo catalog-export CATALOG TABLE STORAGE EXTENSIONS SOURCE_NAME\n"
                      << "  lemo catalog-backfill-references CATALOG TABLE REVISION EXTENSIONS\n"
                      << "  lemo worker-resources HOST:PORT [REVISION REQUEST_ID MODE SLOTS THREADS MEMORY_BYTES SPILL_BYTES|default PARTIAL_0_OR_1]\n"
                      << "  lemo worker-stats HOST:PORT\n"
                      << "  lemo reclaim-s3-request CATALOG REQUEST_ID\n"
                      << "  lemo catalog-serve IPV4:PORT DATABASE SESSION_DIRECTORY\n"
                      << "  lemo master HOST:PORT ROOT [OPTIONS]\n"
                      << "  lemo worker MASTER HOST:PORT ROOT [OPTIONS]\n"
#ifdef LEMO_STANDALONE_SCRIPT
                      << "  lemo standalone init|start ROOT [OPTIONS]\n"
                      << "  lemo standalone sql ROOT -e SQL | -f FILE\n"
#endif
                      << "  lemo frontend [duckdb] serve HOST:PORT ROOT --frontend-duckdb-master-endpoint HOST:PORT --frontend-duckdb-role ROLE [--frontend-duckdb-source NAME ... | --frontend-duckdb-managed-schema NAME]\n"
                      << "  lemo frontend [duckdb] -e SQL | -f FILE\n"
                      << "  lemo frontend spark-sql -e SQL | -f FILE (experimental)\n"
                      << "  lemo frontend pg init|start|bootstrap|stop|status|bind [OPTIONS] (experimental)\n"
                      << "  lemo cluster-submit MASTER --query-native-plan-file FILE --query-principal ROLE\n"
                      << "  lemo metadata-rewrite-status|metadata-resume-rewrite ENDPOINT TABLE OPERATION\n"
                      << "  lemo metadata-preview-rewrite ENDPOINT TABLE BIGINT|--automatic\n"
                      << "  lemo cluster-rewrite-files MASTER PRINCIPAL SOURCE OPERATION --preview FILE | [--partition BIGINT] FILE FILE [FILE ...]\n";
            return 2;
        }
        return 0;
    } catch (const std::exception &error) {
        lemo::log_stderr("cli", "main", "ERROR", "command_failed", error.what());
        return 1;
    }
}
