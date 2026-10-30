#include "cspark/cli/internal_execution.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/task_execution.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/master/optimizer_feedback.hpp"
#include "cluster.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/protocol/task.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/frontend/sql.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/plan/native_query.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/native_planning/optimizer.hpp"
#include <set>
#include "cspark/native_planning/adaptive.hpp"
#include "cspark/table/table.hpp"
#include "cspark/catalog/catalog_service.hpp"
#include "cspark/table/scan.hpp"
#include "cspark/transaction/append.hpp"
#include "cspark/cli/metadata_execution.hpp"
#include "cspark/cli/open_table_execution.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/transaction/file_publication.hpp"
#include "cspark/storage/s3_write.hpp"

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

namespace fs = std::filesystem;
using cspark::DuckDBExecutor;
using cspark::sql_string;

namespace {
std::unique_ptr<cspark::FileIO> read_file_io(const std::string &storage, const fs::path &extensions) {
    if (storage == "s3") return std::make_unique<cspark::S3FileIO>(extensions);
    if (storage == "hdfs") {
        const auto env = [](const char *name) {
            const auto value = std::getenv(name); return std::string(value ? value : "");
        };
        return std::make_unique<cspark::HdfsFileIO>(extensions, env("CSPARK_HDFS_ENDPOINT"),
            env("CSPARK_HDFS_AUTHORITY"), env("CSPARK_HDFS_USER"));
    }
    return std::make_unique<cspark::LocalFileIO>();
}


} // namespace

int main(int argc, char **argv) {
    try {
        if (cspark::run_open_table_admin(argc, argv)) return 0;
        if (cspark::run_metadata_cli(argc, argv)) return 0;
        if (cspark::run_internal_cli(argc, argv)) return 0;
        if (run_cluster_cli(argc, argv)) return 0;
        if (argc >= 3 && std::string(argv[1]) == "worker-resources") {
            cspark::NetworkClient client(cspark::Endpoint::parse(argv[2]),3000);
            const auto incarnation=client.health();
            if(argc==3) { std::cout << cspark::encode_worker_resource_status(client.resources(incarnation)) << '\n'; return 0; }
            if(argc!=11) throw std::invalid_argument("usage: worker-resources HOST:PORT REVISION REQUEST_ID MODE SLOTS THREADS MEMORY_BYTES SPILL_BYTES|default PARTIAL_0_OR_1");
            const auto number=[](const char *value) {
                std::string text(value); if(text.empty() || text.find_first_not_of("0123456789")!=std::string::npos)throw std::invalid_argument("invalid resource number");
                size_t used=0;auto result=std::stoull(text,&used);if(used!=text.size())throw std::invalid_argument("invalid resource number");return result;
            };
            cspark::WorkerResourceConfig config;config.mode=argv[5];
            auto slots=number(argv[6]);if(slots>64)throw std::invalid_argument("invalid slots");config.slots=slots;
            config.threads=number(argv[7]);config.memory_bytes=number(argv[8]);
            if(std::string(argv[9])!="default")config.max_temp_bytes=number(argv[9]);
            auto partial=number(argv[10]);if(partial>1)throw std::invalid_argument("invalid partial flag");config.process_partial=partial;
            std::cout << cspark::encode_worker_resource_status(client.configure_resources(incarnation,number(argv[3]),argv[4],config)) << '\n';return 0;
        }
        if (argc == 3 && std::string(argv[1]) == "worker-stats") {
            cspark::NetworkClient client(cspark::Endpoint::parse(argv[2]), 3000);
            const auto incarnation = client.health();
            const auto stats = client.stats();
            const auto timings = client.timings();
            if (client.health() != incarnation) throw std::runtime_error("Worker restarted during statistics read");
            std::cout << "{\"incarnation\":" << std::quoted(incarnation)
                      << ",\"files_sent\":" << stats.files_sent << ",\"bytes_sent\":" << stats.bytes_sent
                      << ",\"executions\":" << stats.executions
                      << ",\"completed_attempts\":" << timings.completed_attempts << ",\"total_ns\":" << timings.total_ns
                      << ",\"input_fetch_ns\":" << timings.input_fetch_ns << ",\"task_execute_ns\":" << timings.task_execute_ns
                      << ",\"publication_ns\":" << timings.publication_ns
                      << ",\"source_fetch_ns\":" << timings.source_fetch_ns << ",\"exchange_fetch_ns\":" << timings.exchange_fetch_ns
                      << ",\"unknown_fetch_ns\":" << timings.unknown_fetch_ns << ",\"source_bytes\":" << timings.source_bytes
                      << ",\"exchange_bytes\":" << timings.exchange_bytes << ",\"unknown_bytes\":" << timings.unknown_bytes
                      << ",\"process_user_ns\":" << timings.process_user_ns << ",\"process_system_ns\":" << timings.process_system_ns
                      << ",\"process_cpu_available\":" << (timings.process_cpu_available ? "true" : "false") << "}\n";
        } else if ((argc == 8 && (std::string(argv[1]) == "release-publication" || std::string(argv[1]) == "reconcile-publication")) ||
                   (argc == 9 && (std::string(argv[1]) == "release-previous-publication" || std::string(argv[1]) == "reconcile-previous-publication"))) {
            const auto index = [](const char *argument) {
                const std::string token(argument); uint32_t value = 0;
                const auto parsed = std::from_chars(token.data(), token.data() + token.size(), value);
                if (parsed.ec != std::errc{} || parsed.ptr != token.data() + token.size())
                    throw std::invalid_argument("publication identity requires unsigned 32-bit indices");
                return value;
            };
            const int shift = argc == 9 ? 1 : 0;
            const cspark::TaskIdentity identity{argv[4 + shift], index(argv[5 + shift]), index(argv[6 + shift]), index(argv[7 + shift])};
            cspark::remote_task_key(identity);
            cspark::NetworkClient worker(cspark::Endpoint::parse(argv[2]), 300000);
            const bool recovering = std::string(argv[1]).rfind("reconcile-", 0) == 0;
            if (recovering) {
                if (shift) worker.reconcile_previous_publication(argv[3], argv[4], identity);
                else worker.reconcile_publication(argv[3], identity);
            } else {
                if (shift) worker.release_previous_publication(argv[3], argv[4], identity);
                else worker.release_publication(argv[3], identity);
            }
            std::cout << (recovering ? "reconciled publication=" : "released publication=") << cspark::remote_task_key(identity) << '\n';
        } else if (argc == 4 && std::string(argv[1]) == "reclaim-s3-request") {
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            const auto result = cspark::reclaim_s3_request(catalog, argv[3]);
            std::cout << "removed=" << result.removed << " already_absent=" << result.already_absent
                << " retained_reservations=" << result.retained_reservations << '\n';
        } else if (argc == 6 && std::string(argv[1]) == "reclaim-s3") {
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            const auto result = cspark::reclaim_s3(catalog, argv[3], fs::absolute(argv[4]).lexically_normal(), argv[5]);
            std::cout << "removed=" << result.removed << " already_absent=" << result.already_absent
                << " retained_reservations=" << result.retained_reservations << '\n';
        } else if (argc == 5 && std::string(argv[1]) == "reclaim-local") {
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            const auto result = cspark::reclaim_local(catalog, argv[3], fs::absolute(argv[4]).lexically_normal());
            std::cout << "removed=" << result.removed << " already_absent=" << result.already_absent
                << " retained_reservations=" << result.retained_reservations << '\n';
        } else if (argc == 7 && std::string(argv[1]) == "catalog-export") {
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            const std::string storage(argv[4]);
            if (storage != "local" && storage != "s3" && storage != "hdfs")
                throw std::invalid_argument("invalid storage");
            auto io = read_file_io(storage, argv[5]);
            cspark::IcebergTableFormat format(argv[5]);
            cspark::ScanPlanner planner(catalog, format, *io);
            const auto resolved = planner.pin(argv[3]);
            std::cout << cspark::encode_source_binding(cspark::source_binding(argv[6], resolved.table));
        } else if (argc == 6 && std::string(argv[1]) == "catalog-backfill-references") {
            const std::string value(argv[4]); int64_t revision = 0;
            const auto parsed = std::from_chars(value.data(), value.data() + value.size(), revision);
            if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size() || revision <= 0)
                throw std::invalid_argument("backfill requires positive revision");
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            const auto snapshot = catalog.load(argv[3], revision);
            const auto extensions = fs::absolute(argv[5]).lexically_normal();
            const auto storage = snapshot.metadata_uri.rfind("hdfs://", 0) == 0 ? "hdfs" :
                (snapshot.metadata_uri.rfind("s3://", 0) == 0 ? "s3" : "local");
            auto io = read_file_io(storage, extensions);
            const auto refs = cspark::collect_iceberg_references(snapshot.metadata_uri, snapshot.table_id, extensions, *io);
            catalog.backfill_references(snapshot.table_id, snapshot.revision, snapshot.metadata_uri, refs);
            std::cout << "backfilled revision=" << snapshot.revision << " references=" << refs.size() << '\n';
        } else if (argc == 5 && std::string(argv[1]) == "resume-write") {
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            const auto result = cspark::resume_table_write(catalog, fs::absolute(argv[3]).lexically_normal(), fs::absolute(argv[4]).lexically_normal());
            std::cout << "committed revision=" << result.revision << " metadata=" << result.metadata_uri << '\n';
        } else if (argc == 5 && std::string(argv[1]) == "catalog-serve") {
            std::string address = argv[2];
            const bool ephemeral = address.size() >= 2 && address.substr(address.size() - 2) == ":0";
            if (ephemeral) address.back() = '1';
            auto endpoint = cspark::Endpoint::parse(address);
            if (ephemeral) endpoint.port = 0;
            cspark::CatalogStore store(fs::absolute(argv[3]));
            cspark::NetworkServer server(endpoint, endpoint.host, argv[4]);
            cspark::CatalogRpcService catalog_rpc(server,store);
            server.start();
            std::cout << "catalog=" << server.endpoint().str() << std::endl;
            server.wait();
        } else {
            std::cerr << "DuckDB " << DuckDBExecutor::version() << "\nUsage:\n"
                      << "  cspark reclaim-local CATALOG REQUEST_ID WRITE_DIRECTORY\n"
                      << "  cspark catalog-export CATALOG TABLE STORAGE EXTENSIONS SOURCE_NAME\n"
                      << "  cspark catalog-backfill-references CATALOG TABLE REVISION EXTENSIONS\n"
                      << "  cspark release-previous-publication WORKER CURRENT_INCARNATION PREVIOUS_INCARNATION QUERY STAGE TASK ATTEMPT\n"
                      << "  cspark worker-resources HOST:PORT [REVISION REQUEST_ID MODE SLOTS THREADS MEMORY_BYTES SPILL_BYTES|default PARTIAL_0_OR_1]\n"
                      << "  cspark worker-stats HOST:PORT\n"
                      << "  cspark reconcile-publication WORKER INCARNATION QUERY STAGE TASK ATTEMPT\n"
                      << "  cspark reconcile-previous-publication WORKER CURRENT_INCARNATION PREVIOUS_INCARNATION QUERY STAGE TASK ATTEMPT\n"
                      << "  cspark release-publication WORKER INCARNATION QUERY STAGE TASK ATTEMPT\n"
                      << "  cspark reclaim-s3-request CATALOG REQUEST_ID\n"
                      << "  cspark reclaim-s3 CATALOG REQUEST_ID RECOVERY_DIRECTORY S3_PREFIX\n"
                      << "  cspark resume-write CATALOG WRITE_DIRECTORY EXTENSIONS\n"
                      << "  cspark catalog-serve IPV4:PORT DATABASE SESSION_DIRECTORY\n"
                      << "  cspark internal-create ENDPOINT WAREHOUSE TABLE OPERATION SCHEMA_FILE\n"
                      << "  cspark internal-resume|internal-status|internal-abort|internal-reclaim ENDPOINT WAREHOUSE OPERATION\n"
                      << "  cspark coordinator-serve HOST:PORT ROOT [OPTIONS]\n"
                      << "  cspark join-worker MASTER HOST:PORT ROOT [OPTIONS]\n"
                      << "  cspark cluster-submit MASTER ID --native-query FILE --principal ROLE\n";
            return 2;
        }
        return 0;
    } catch (const std::exception &error) {
        std::cerr << "cspark: " << error.what() << '\n';
        return 1;
    }
}
