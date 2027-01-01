#include "lemo/common/query_partitions.h"
#include "parameter_spellings.hpp"
#include "result_journal.hpp"
#include "query_observation.hpp"
#include "lemo/storage/file_io_engine.hpp"
#include "lemo/protocol/result_wire.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/common/runtime_sessions.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/cli/metadata_maintenance.hpp"
#include "lemo/cli/metadata_execution.hpp"
#include "lemo/cli/ndv_maintenance.hpp"
#include <mutex>
#include "lemo/client/cluster.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/worker/registration.hpp"
#include "cluster.hpp"
#ifdef LEMO_WITH_STANDALONE_HOST
#include "lemo/catalog/metadata_runtime.hpp"
#include <sys/file.h>
#include <fcntl.h>
#include <unistd.h>
#endif
#include "compaction_process.hpp"
#include "lemo/cli/fixed_sources.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/cli/query_preparation.hpp"
#include "lemo/plan/projection_wire.hpp"
#include "lemo/cli/query_write_preparation.hpp"
#include "lemo/cli/native_read_application.hpp"
#include "lemo/plan/native_query.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/optimizer.hpp"
#include "lemo/native_planning/analysis.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/executor/output_writer.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/table/scan.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include <set>
#include <any>
#include "lemo/storage/immutable_file.hpp"
#include "lemo/storage/storage.hpp"
#include <algorithm>
#include <atomic>
#include <iterator>
#include <tuple>
#include <condition_variable>
#include <random>
#include <charconv>
#include <cstdlib>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <future>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <sstream>
#include <thread>
#include <tuple>
#include <unistd.h>

namespace {
using lemo::application_detail::ParameterSpellings;

namespace fs=std::filesystem;
volatile std::sig_atomic_t stopped=0;
void stop(int) { stopped=1; }
void wait_for_stop() {
    std::signal(SIGINT,stop); std::signal(SIGTERM,stop);
    while (!stopped) std::this_thread::sleep_for(std::chrono::milliseconds(100));
}
void require(bool ok,const std::string &message) { if (!ok) throw std::invalid_argument(message); }
lemo::Endpoint bind_endpoint(const std::string &s) {
    if (s.size()>2 && s.substr(s.size()-2)==":0") {
        auto endpoint=lemo::Endpoint::parse(s.substr(0,s.size()-1)+"1"); endpoint.port=0; return endpoint;
    }
    return lemo::Endpoint::parse(s);
}
std::string qtext(const std::string &s) { std::ostringstream out; out<<std::quoted(s); return out.str(); }
struct Status { std::string state,detail,key,sha256; uint64_t bytes; std::string id; bool sealed_empty; };
Status status(const lemo::Endpoint &coordinator,const std::string &id) {
    const auto value=lemo::ClusterClient(coordinator,3000).query_artifact(id);
    return {value.state(),value.detail(),value.key(),value.sha256(),value.bytes(),id,value.sealed_empty()};
}
void export_result(const lemo::Endpoint &coordinator, const Status &s, const fs::path &destination) {
    require(s.state=="succeeded","query is "+s.state+": "+s.detail);
    require(!fs::exists(destination),"result destination already exists");
    auto pattern = (fs::absolute(destination).parent_path() / ".lemo-export-XXXXXX").string();
    require(::mkdtemp(pattern.data()) != nullptr, "cannot create result export workspace");
    struct Workspace {
        fs::path path;
        ~Workspace() { std::error_code error; fs::remove_all(path, error); }
    } workspace{pattern};
    const auto output = workspace.path / "result.parquet";
    const auto cursor = workspace.path.filename().string().substr(1);
    auto pending = std::async(std::launch::async, [&] {
        lemo::ClusterClient client(coordinator, 65000);
        const lemo::ResultLimits limits;
        try {
            const auto descriptor = client.open_result(s.id, cursor, limits);
            require(descriptor.token == s.key && descriptor.limits.rows == limits.rows &&
                    descriptor.limits.bytes == limits.bytes, "result descriptor changed");
            if (s.sealed_empty)
                require(lemo::fingerprint_bytes("LEMO_EMPTY_RESULT 1\n" + lemo::describe_schema(descriptor.schema)).sha256 == s.sha256,
                        "empty result schema receipt mismatch");
            lemo::DuckDBExecutor db((workspace.path / "spill").string());
            lemo::ParquetOutputWriter writer(db, lemo::scalar_storage_schema(descriptor.schema), {output});
            lemo::protobuf::ResultBatchDecoder decoder;
            for (;;) {
                const auto reply = client.fetch_batch(s.id, cursor, decoder.sequence());
                auto batch = decoder.consume(reply.batch(), limits, descriptor.schema.size());
                if (!batch) continue;
                writer.append_result(*batch);
                if (batch->end) break;
            }
            writer.finish();
            client.close_result(s.id, cursor);
        } catch (...) {
            try { client.close_result(s.id, cursor); } catch (...) {}
            throw;
        }
    });
    // Keep the consumption lease alive even during a slow first read or flush.
    lemo::ClusterClient probe(coordinator, 500);
    while (pending.wait_for(std::chrono::milliseconds(500)) != std::future_status::ready) {
        try { (void)probe.query_status(s.id); }
        catch (const lemo::WorkerBusy &) {}
        catch (const lemo::NetworkError &) {}
    }
    pending.get();
    fs::create_hard_link(output, destination);
    std::cout << "result=" << fs::absolute(destination) << '\n';
}
}

bool run_cluster_cli(int argc,char **argv) {
    if (argc<2) return false;
    const std::string command=argv[1];
    lemo::ProcessScratch scratch;
    const bool compaction_child = command == "compaction";
    const bool standalone = command == "standalone";
#ifndef LEMO_WITH_STANDALONE_HOST
    if(standalone)throw std::invalid_argument("standalone host requires prepare_dev.py --standalone-host with the metadata toolchain");
#endif
    if (command=="master" || compaction_child || standalone) {
        require(argc>=6 && (argc-4)%2==0,"master HOST:PORT ROOT --master-catalog-table NAME=TABLE | --master-internal-table NAME=TABLE --master-metadata-endpoint ENDPOINT [--master-frontend-role ROLE] [--master-ndv-observation-enabled on|off] [--master-auto-ndv-enabled on|off] [--master-auto-ndv-max-rows N] [--master-auto-ndv-max-files N] [--master-auto-ndv-window-ms N] [--master-auto-ndv-queue-capacity N] [--master-auto-ndv-retry-delay-ms N] [--master-managed-namespace PG_SCHEMA=CATALOG.NAMESPACE] [--query-optimizer-rule NAME=on|off] [--query-cbo-enabled on|off] [--query-cbo-join-reorder-enabled on|off] [--query-join-strategy auto|shuffle|broadcast-right] [--query-exchange-reuse-enabled on|off] [--query-hash-partition-reuse-enabled on|off] [--query-state-aggregates-enabled on|off] [--query-source-row-group-splitting-enabled on|off] [--query-source-small-file-packing-enabled on|off] [--query-source-partition-bytes N] [--query-source-file-open-cost-bytes N] [--query-auto-broadcast-enabled on|off] [--query-broadcast-threshold-bytes N] [--query-non-equi-broadcast-max-rows N] [--query-aqe-enabled on|off] [--query-aqe-rule NAME=on|off] [--query-iceberg-scan-planner metadata|master] [--query-iceberg-partition-pruning-enabled on|off] [--query-iceberg-join-partition-pruning-enabled on|off] [--query-dpp-reuse-broadcast-only on|off] [--query-result-retain-concurrency 1..4] [--task-result-metadata-enabled on|off] [--task-definition-reuse-enabled on|off] [--task-broadcast-metadata-reuse-enabled on|off] [--master-auto-rewrite-mode independent|embedded] [--master-auto-rewrite-enabled on|off] [--master-auto-rewrite-target SOURCE,PRINCIPAL] [--master-auto-rewrite-resource-percent N] [--master-auto-rewrite-target-bytes N] [--master-auto-rewrite-bytes-per-second N] [--master-auto-rewrite-min-files N] [--master-auto-rewrite-interval-ms MS]");
        const auto bind=bind_endpoint(argv[2]);std::string advertise=bind.host;
        lemo::NetworkOptions execution_options;int member_lease_ms=60000;
        lemo::NativeOptimizerOptions native_optimizer;
        // Only Master opts in by default. Standalone sessions keep the SQLConf default.
        native_optimizer.cbo_enabled = true;
        native_optimizer.cbo_join_reorder_enabled = true;
        lemo::JoinStrategy strategy=lemo::JoinStrategy::Auto;bool strategy_set=false;bool auto_broadcast=true;bool reuse_hash_partitioning=true;bool exchange_reuse=true;bool state_aggregates=true;
        int64_t auto_broadcast_threshold_bytes=10*1024*1024;
        const lemo::NativePlanningOptions defaults;
        uint64_t non_equi_broadcast_max_rows = defaults.non_equi_broadcast_max_rows;
        lemo::ScopedQueryCompilerOptions::SourceOptions scan_options{
            defaults.source_row_group_splitting, defaults.source_small_file_packing,
            defaults.source_partition_bytes, defaults.source_file_open_cost_bytes};
        std::map<std::string,std::string> catalog_tables,managed_namespaces;
        std::optional<lemo::Endpoint> catalog_endpoint;bool iceberg_metadata=false, master_iceberg_scan=false;
        bool iceberg_partition_pruning=true, iceberg_join_partition_pruning=true;
        bool dpp_reuse_broadcast_only=true;
        std::set<std::string> internal_tables;
        fs::path extensions=".deps/duckdb_extensions";lemo::QueryConsumptionOptions consumption;std::set<std::string> roles;
        lemo::MetadataMaintenanceOptions auto_rewrite;
        bool auto_ndv = false, observe_ndv = false;
        lemo::NdvMaintenanceOptions ndv{"", 128, 1000000, 128, std::chrono::minutes(1), std::chrono::seconds(5)};
        bool embedded_rewrite = standalone;
        ParameterSpellings spellings("master");
        for(int i=4;i<argc;i+=2) {
            const std::string option=spellings.parse(argv[i]);
            std::string value=argv[i+1];
            if (std::string(argv[i]).find("-enabled") != std::string::npos) {
                if (value == "true" || value == "1") value = "on";
                else if (value == "false" || value == "0") value = "off";
            }
            if(option=="--master-advertise-host")advertise=value;

            else if (option == "--master-ndv-observation-enabled") {
                require(value == "on" || value == "off", "--master-ndv-observation-enabled requires on|off");
                observe_ndv = value == "on";
            } else if (option == "--master-auto-ndv-enabled") {
                require(value == "on" || value == "off", "--master-auto-ndv-enabled requires on|off");
                auto_ndv = value == "on";
            } else if (option.rfind("--master-auto-ndv-", 0) == 0) {
                uint64_t number = 0;
                const auto parsed = std::from_chars(value.data(), value.data() + value.size(), number);
                require(parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size() && number > 0,
                        "invalid automatic NDV budget");
                if (option == "--master-auto-ndv-max-rows") ndv.rows_per_window = number;
                else if (option == "--master-auto-ndv-max-files") ndv.files_per_window = number;
                else if (option == "--master-auto-ndv-queue-capacity") {
                    require(number <= 4096, "automatic NDV queue capacity must be 1..4096");
                    ndv.capacity = number;
                } else {
                    require(number <= 86400000, "automatic NDV interval must be 1..86400000 ms");
                    if (option == "--master-auto-ndv-window-ms") ndv.window = std::chrono::milliseconds(number);
                    else if (option == "--master-auto-ndv-retry-delay-ms") ndv.retry_delay = std::chrono::milliseconds(number);
                    else throw std::invalid_argument("unknown automatic NDV option");
                }
            } else if (option == "--master-auto-rewrite-enabled") {
                require(value == "on" || value == "off","--master-auto-rewrite-enabled requires on|off");
                auto_rewrite.enabled = value == "on";
            } else if (option == "--master-auto-rewrite-mode") {
                require(value == "independent" || value == "embedded", "automatic rewrite mode requires independent|embedded");
                embedded_rewrite = value == "embedded";
            } else if (option == "--master-auto-rewrite-target") {
                const auto first = value.find(',');
                const auto last = value.rfind(',');
                require(auto_rewrite.source.empty() && first != value.npos && first > 0 && last + 1 < value.size(),
                    "--master-auto-rewrite-target requires SOURCE,PRINCIPAL");
                if (first != last) {
                    const auto key = std::string_view(value).substr(first + 1,last - first - 1);
                    const auto parsed = std::from_chars(key.data(),key.data()+key.size(),auto_rewrite.partition.emplace());
                    require(parsed.ec == std::errc{} && parsed.ptr == key.data()+key.size(),"invalid legacy automatic rewrite partition");
                }
                auto_rewrite.source = value.substr(0,first);
                auto_rewrite.principal = value.substr(last+1);
            } else if (option == "--master-auto-rewrite-resource-percent" || option == "--master-auto-rewrite-target-bytes" ||
                       option == "--master-auto-rewrite-bytes-per-second") {
                uint64_t number = 0;
                const auto parsed = std::from_chars(value.data(), value.data() + value.size(), number);
                require(parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size(), "invalid automatic rewrite budget");
                if (option == "--master-auto-rewrite-resource-percent") {
                    require(number <= 100, "automatic rewrite percentage must be 0..100");
                    execution_options.automatic_rewrite_percent = static_cast<uint32_t>(number);
                } else if (option == "--master-auto-rewrite-target-bytes") {
                    require(number >= 4 && number <= lemo::metadata_rewrite_byte_limit, "invalid automatic rewrite target size");
                    auto_rewrite.target_bytes = number;
                } else {
                    require(number > 0 && number <= INT64_MAX, "invalid automatic rewrite bytes per second");
                    auto_rewrite.bytes_per_second = number;
                }
            } else if (option == "--master-auto-rewrite-interval-ms" || option == "--master-auto-rewrite-min-files") {
                int number = 0;
                const auto parsed = std::from_chars(value.data(),value.data()+value.size(),number);
                require(parsed.ec == std::errc{} && parsed.ptr == value.data()+value.size(),"invalid automatic rewrite limit");
                if (option == "--master-auto-rewrite-interval-ms") {
                    require(number >= 1000 && number <= 3600000,"automatic rewrite interval must be 1000..3600000 ms");
                    auto_rewrite.interval_ms = number;
                } else {
                    require(number >= 2 && number <= 32,"automatic rewrite minimum must be 2..32 files");
                    auto_rewrite.min_files = number;
                }
            }
            else if(option=="--query-exchange-reuse-enabled") {
                require(value=="on" || value=="off","--query-exchange-reuse-enabled requires on|off");
                exchange_reuse=value=="on";
            }
            else if(option=="--query-hash-partition-reuse-enabled") {
                require(value=="on" || value=="off","--query-hash-partition-reuse-enabled requires on|off");
                reuse_hash_partitioning=value=="on";
            }
            else if (option == "--query-source-row-group-splitting-enabled" ||
                     option == "--query-source-small-file-packing-enabled") {
                require(value == "on" || value == "off", option + " requires on|off");
                if (option == "--query-source-row-group-splitting-enabled")
                    scan_options.row_group_splitting = value == "on";
                else scan_options.small_file_packing = value == "on";
            }
            else if (option == "--query-source-partition-bytes" || option == "--query-source-file-open-cost-bytes") {
                uint64_t bytes = 0;
                const auto end = value.data() + value.size();
                const auto parsed = std::from_chars(value.data(), end, bytes);
                const bool target = option == "--query-source-partition-bytes";
                require(parsed.ec == std::errc{} && parsed.ptr == end && (!target || bytes > 0),
                    option + (target ? " requires a positive byte count" : " requires a nonnegative byte count"));
                if (target) scan_options.partition_bytes = bytes;
                else scan_options.file_open_cost_bytes = bytes;
            }
            else if(option=="--query-state-aggregates-enabled") {
                require(value=="on" || value=="off","--query-state-aggregates-enabled requires on|off");
                state_aggregates=value=="on";
            }
            else if(option=="--query-auto-broadcast-enabled") {
                require(value=="on" || value=="off","--query-auto-broadcast-enabled requires on|off");
                auto_broadcast=value=="on";
            }
            else if(option=="--query-broadcast-threshold-bytes") {
                size_t parsed = 0;
                try {
                    auto_broadcast_threshold_bytes = std::stoll(value, &parsed);
                } catch (const std::invalid_argument &) {
                    parsed = 0;
                } catch (const std::out_of_range &) {
                    parsed = 0;
                }
                require(parsed && parsed == value.size(), "--query-broadcast-threshold-bytes requires an integer byte count");
            }
            else if(option=="--query-non-equi-broadcast-max-rows") {
                const auto end = value.data() + value.size();
                const auto parsed = std::from_chars(value.data(), end, non_equi_broadcast_max_rows);
                require(parsed.ec == std::errc{} && parsed.ptr == end,
                    "--query-non-equi-broadcast-max-rows requires a nonnegative integer");
            }
            else if (option == "--query-cbo-enabled") {
                require(value == "on" || value == "off", "--query-cbo-enabled requires on|off");
                native_optimizer.cbo_enabled = value == "on";
            }
            else if (option == "--query-cbo-join-reorder-enabled") {
                require(value == "on" || value == "off", "--query-cbo-join-reorder-enabled requires on|off");
                native_optimizer.cbo_join_reorder_enabled = value == "on";
            }
            else if(option=="--query-optimizer-rule") {
                const auto equal=value.find('=');require(equal!=std::string::npos,"--query-optimizer-rule requires NAME=on|off");
                const auto state=value.substr(equal+1);require(state=="on" || state=="off","--query-optimizer-rule requires NAME=on|off");
                lemo::set_native_optimizer_rule(native_optimizer,value.substr(0,equal),state=="on");
            }
            else if(option=="--query-join-strategy") {
                require(!strategy_set && (value=="auto" || value=="shuffle" || value=="broadcast-right"),"--query-join-strategy requires auto|shuffle|broadcast-right and may occur once");
                strategy_set=true;strategy=value=="shuffle"?lemo::JoinStrategy::Shuffle:value=="broadcast-right"?lemo::JoinStrategy::BroadcastRight:lemo::JoinStrategy::Auto;
            }
            else if (option == "--query-aqe-rule") {
                const auto equal = value.find('=');
                require(equal != std::string::npos && (value.substr(equal+1) == "on" || value.substr(equal+1) == "off"),
                    "--query-aqe-rule requires NAME=on|off");
                lemo::set_adaptive_rule(execution_options.aqe_rules, value.substr(0, equal), value.substr(equal+1) == "on");
            }
            else if (option == "--query-aqe-enabled") {
                require(value == "on" || value == "off", "--query-aqe-enabled requires on|off");
                execution_options.aqe_enabled = value == "on";
            }
            else if(option=="--master-metadata-endpoint") {
                require(!catalog_endpoint, "duplicate --master-metadata-endpoint");
                catalog_endpoint=lemo::Endpoint::parse(value);iceberg_metadata=true;
            }
            else if(option=="--query-iceberg-scan-planner") {
                require(value=="master" || value=="metadata","--query-iceberg-scan-planner requires master|metadata");
                master_iceberg_scan=value=="master";
            }
            else if(option=="--query-iceberg-partition-pruning-enabled") {
                require(value=="on" || value=="off","--query-iceberg-partition-pruning-enabled requires on|off");
                iceberg_partition_pruning=value=="on";
            }
            else if(option=="--query-iceberg-join-partition-pruning-enabled") {
                require(value=="on" || value=="off","--query-iceberg-join-partition-pruning-enabled requires on|off");
                iceberg_join_partition_pruning=value=="on";
            }
            else if(option=="--query-dpp-reuse-broadcast-only") {
                require(value=="on" || value=="off","--query-dpp-reuse-broadcast-only requires on|off");
                dpp_reuse_broadcast_only=value=="on";
            }
            else if(option=="--master-extension-directory")extensions=fs::absolute(value);
            else if(option=="--task-broadcast-metadata-reuse-enabled") {
                require(value=="on" || value=="off","broadcast metadata reuse must be on|off");execution_options.broadcast_metadata_reuse=value=="on";
            }
            else if(option=="--task-definition-reuse-enabled") {
                require(value=="on" || value=="off","task definition reuse must be on|off");execution_options.task_definition_reuse=value=="on";
            }
            else if(option=="--task-result-metadata-enabled") {
                require(value=="on" || value=="off","task result metadata must be on|off");execution_options.task_result_metadata=value=="on";
            }
            else if(option=="--query-result-retain-concurrency") {
                uint32_t count=0;const auto parsed=std::from_chars(value.data(),value.data()+value.size(),count);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && count>=1 && count<=4,
                    "result retain concurrency must be 1..4");execution_options.result_retention_concurrency=count;
            }
            else if(option=="--task-execution-timeout-ms" || option=="--task-admission-timeout-ms"){
                int timeout=0;const auto parsed=std::from_chars(value.data(),value.data()+value.size(),timeout);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && timeout>=0 && timeout<=3600000,"Coordinator timeout must be 0..3600000 ms (0 disables the fixed bound)");
                if(option=="--task-execution-timeout-ms")execution_options.task_timeout_ms=timeout;else execution_options.admission_timeout_ms=timeout;
            }
            else if(option=="--master-worker-lease-ms") {
                const auto parsed=std::from_chars(value.data(),value.data()+value.size(),member_lease_ms);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && member_lease_ms>=500 && member_lease_ms<=3600000,"member lease must be 500..3600000 ms");
            }
            else if(option=="--query-result-consumer-lease-ms"){int lease=0;const auto parsed=std::from_chars(value.data(),value.data()+value.size(),lease);require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && lease>=2000,"consumer lease must be at least 2000 ms");consumption.lease_ms=lease;}
            else if(option=="--master-managed-namespace"){
                const auto equal=value.find('=');
                require(equal!=std::string::npos && equal>0,"expected PG_SCHEMA=CATALOG.NAMESPACE");
                auto schema=value.substr(0,equal),target=value.substr(equal+1);
                require(schema.size()<64 && schema.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_")==schema.npos &&
                        std::count(target.begin(),target.end(),'.')==1,"invalid managed namespace mapping");
                lemo::resolve_metadata_table(target+".probe");
                for(const auto &entry:managed_namespaces)require(entry.second!=target,"managed namespace already mapped");
                require(managed_namespaces.emplace(schema,target).second,"duplicate PG schema mapping");
            }
            else if(option=="--master-frontend-role"){require(!value.empty(),"empty frontend role");roles.insert(value);}
            else {
                require(option=="--master-catalog-table" || option=="--master-internal-table",
                    "unknown Coordinator option; initialize tables through metastore");
                const auto equal=value.find('=');require(equal!=std::string::npos && equal>0 && equal+1<value.size(),"expected NAME=SOURCE");
                const auto name=value.substr(0,equal),source=value.substr(equal+1);
                require(name.rfind("managed:",0)!=0,"reserved managed source prefix");
                require(catalog_tables.emplace(name,source).second,"duplicate source");
                if(option=="--master-internal-table")internal_tables.insert(name);
            }
        }
        if(roles.empty())roles.insert("postgres");
#ifdef LEMO_WITH_STANDALONE_HOST
        struct SingleInstance {
            int fd = -1;
            ~SingleInstance(){if(fd>=0)::close(fd);}
        } single_instance;
        std::unique_ptr<lemo::metadata::Runtime> metadata_role;
#endif
        require(!catalog_tables.empty() || !managed_namespaces.empty(),"missing registered sources");
        require(iceberg_metadata && catalog_endpoint, "Master requires --master-metadata-endpoint");
        const auto storage = lemo::query_result_storage_root();
        const fs::path instance(argv[3]);
        const auto master_root = standalone ? instance / "master" : instance;
        if (standalone && fs::is_symlink(instance))
            throw std::invalid_argument("unsafe standalone root");
        scratch.open(master_root);
        if (master_iceberg_scan) {
            require(iceberg_metadata, "--query-iceberg-scan-planner master requires --master-metadata-endpoint");
            require(fs::is_regular_file(extensions / "avro.duckdb_extension"),
                    "--query-iceberg-scan-planner master requires the Avro extension");
        }
        require(internal_tables.empty() || iceberg_metadata,"internal tables require --master-metadata-endpoint");
        const auto authorize=[roles](const std::string &principal){require(roles.count(principal),"frontend role not authorized");};
        require(managed_namespaces.empty() || (iceberg_metadata && (catalog_endpoint || standalone)),"managed namespaces require --master-metadata-endpoint");
#ifdef LEMO_WITH_STANDALONE_HOST
        if(standalone) {
            require(catalog_endpoint->port != 0,"standalone requires a fixed metadata port");
            const auto lock=lemo::role_tmp(master_root)/"standalone.lock";
            single_instance.fd=::open(lock.c_str(),O_CREAT|O_RDWR|O_CLOEXEC|O_NOFOLLOW,0600);
            require(single_instance.fd>=0 && ::flock(single_instance.fd,LOCK_EX|LOCK_NB)==0,
                "standalone supports one instance per state root");
            metadata_role=std::make_unique<lemo::metadata::Runtime>(*catalog_endpoint,
                fs::absolute(instance/"catalog").lexically_normal());
            metadata_role->start();
            lemo::write_log_line(std::cout,"metadata="+catalog_endpoint->str(),true);
        }
#endif
        const auto managed_target=[managed_namespaces](const std::string &source)->std::optional<std::string> {
            if(source.rfind("managed:",0)!=0)return std::nullopt;
            const auto colon=source.find(':',8);
            require(colon!=source.npos && colon+1<source.size(),"invalid managed source");
            auto scope=managed_namespaces.find(source.substr(8,colon-8));
            if(scope==managed_namespaces.end())throw lemo::ClusterQueryError("0A000","PG schema has no managed namespace");
            const auto table=source.substr(colon+1);
            require(table.size()<64 && table.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_")==table.npos,
                    "invalid managed table name");
            return scope->second+"."+table;
        };
        const auto internal_target=[internal_tables,catalog_tables,managed_target](const std::string &source) {
            if(auto dynamic=managed_target(source))return lemo::resolve_metadata_table(*dynamic);
            if(!internal_tables.count(source))throw lemo::ClusterQueryError("0A000","target is not a registered internal table");
            return lemo::resolve_metadata_table(catalog_tables.at(source));
        };
        lemo::MetadataRewriteSelector::Targets registered_rewrite_tables;
        if (iceberg_metadata) {
            if (auto_rewrite.source.empty()) {
                auto_rewrite.principal = *roles.begin();
                for (const auto &source : internal_tables)
                    registered_rewrite_tables.emplace(source,internal_target(source));
            } else {
                authorize(auto_rewrite.principal);
                registered_rewrite_tables.emplace(auto_rewrite.source,internal_target(auto_rewrite.source));
            }
        } else {
            require(auto_rewrite.source.empty(),"automatic rewrite requires --master-metadata-endpoint");
        }
        const bool discover_rewrite_namespaces = auto_rewrite.source.empty();
        const lemo::MetadataRewriteSelector::Discover discover_rewrites =
            [registered_rewrite_tables, managed_namespaces, discover_rewrite_namespaces,
             index = size_t{0}](lemo::MetadataClient &metadata) mutable
                -> std::optional<lemo::MetadataRewriteSelector::Targets> {
            if (index == 0) {
                ++index;
                return registered_rewrite_tables;
            }
            if (!discover_rewrite_namespaces || index > managed_namespaces.size()) {
                index = 0;
                return std::nullopt;
            }
            const auto &[alias,name] = *std::next(managed_namespaces.begin(),index++ - 1);
            const auto separator = name.find('.');
            lemo::MetadataRewriteSelector::Targets targets;
            try {
                for (auto &table : metadata.list_tables(name.substr(0,separator),name.substr(separator+1),5000)) {
                    if (table.name.size() < 64 && !table.name.empty() &&
                        table.name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") == std::string::npos) {
                        auto source = "managed:" + alias + ":" + table.name;
                        targets.emplace(std::move(source),std::move(table));
                    }
                }
            } catch (const lemo::MetadataError &error) {
                if (error.code != lemo::MetadataErrorCode::NotFound) lemo::capture_log([&] {
                    lemo::LogRecord record("master","auto_rewrite","WARN","auto_rewrite_discovery_failed");
                    record.field("namespace",name).field("message",error.what());
                    lemo::emit_log(std::clog,std::move(record));
                });
            }
            return targets;
        };
        std::map<std::pair<std::string,std::string>,std::string> rewrite_scopes;
        std::map<std::tuple<std::string,std::string,std::string>,std::string> rewrite_sources;
        for (const auto &[source,table] : registered_rewrite_tables) {
            rewrite_scopes.try_emplace({table.catalog,table.ns},"");
            rewrite_sources.try_emplace(std::make_tuple(table.catalog,table.ns,table.name),source);
        }
        if (discover_rewrite_namespaces) {
            for (const auto &[alias,name] : managed_namespaces) {
                const auto separator = name.find('.');
                auto &prefix = rewrite_scopes[{name.substr(0,separator),name.substr(separator+1)}];
                if (prefix.empty()) prefix = "managed:" + alias + ":";
            }
        }
        std::vector<lemo::MetadataTable> compaction_count_scopes;
        for (const auto &[scope,prefix] : rewrite_scopes)
            if (!prefix.empty()) compaction_count_scopes.push_back({scope.first,scope.second,""});
        for (const auto &[table,source] : rewrite_sources) {
            const auto &[catalog,ns,name] = table;
            if (rewrite_scopes.at({catalog,ns}).empty() || name.size() >= 64 ||
                name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") != std::string::npos)
                compaction_count_scopes.push_back({catalog,ns,name});
        }
        const lemo::MetadataRewriteSelector::NextCheck next_rewrite_check =
            [scopes = std::move(rewrite_scopes), sources = std::move(rewrite_sources),
             cursors = std::map<std::pair<std::string,std::string>,std::string>{},
             index = size_t{0}](lemo::MetadataClient &metadata) mutable
                -> std::optional<std::pair<std::string,lemo::MetadataDataRewriteCheck>> {
            if (scopes.empty()) return std::nullopt;
            auto scope = std::next(scopes.begin(),index);
            index = (index + 1) % scopes.size();
            auto &after = cursors[scope->first];
            const auto &[catalog, ns] = scope->first;
            auto checks = metadata.list_data_rewrite_checks(catalog,ns,after,128);
            for (auto &check : checks) {
                after = check.table.name;
                const auto registered = sources.find({catalog,ns,check.table.name});
                if (registered != sources.end()) return std::make_pair(registered->second,std::move(check));
                if (!scope->second.empty() && check.table.name.size() < 64 &&
                    check.table.name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") == std::string::npos)
                    return std::make_pair(scope->second + check.table.name,std::move(check));
            }
            if (checks.size() < 128) after.clear();
            return std::nullopt;
        };
        if (compaction_child) {
            require(iceberg_metadata && auto_rewrite.enabled && !embedded_rewrite,
                    "compaction requires Master independent mode with managed metadata");
            lemo::MetadataRewriteSelector selector(auto_rewrite,discover_rewrites,next_rewrite_check,
                *catalog_endpoint,lemo::role_tmp(master_root));
            lemo::compaction_process::serve(selector);
            return true;
        }
        auto read_manager=std::make_shared<lemo::MetadataReadManager>(*catalog_endpoint);
        const lemo::FixedSourceResolver resolve({}, catalog_tables, catalog_endpoint, extensions,
            iceberg_metadata, managed_target);
        std::vector<lemo::ClusterCatalogSource> source_catalogs;
        if(iceberg_metadata)for(const auto &entry:catalog_tables)
            source_catalogs.push_back({entry.first,catalog_endpoint->str(),entry.second});
        const lemo::FixedQuerySources fixed_sources(resolve, authorize,
            iceberg_partition_pruning, iceberg_join_partition_pruning);
        auto planning_runtime=lemo::NativePlanningRuntime::create_native_safe();
        auto spark_read_application = lemo::make_native_read_application(planning_runtime);
        const bool adaptive_coalesce = execution_options.aqe_enabled && execution_options.aqe_rules.coalesce;
        const bool source_aqe_enabled = execution_options.aqe_enabled;
        const bool source_coalesce_enabled = execution_options.aqe_rules.coalesce;
        struct Inbox {
            std::mutex mutex;
            lemo::NdvMaintenance *owner = nullptr;
        };
        std::shared_ptr<Inbox> inbox;
        lemo::ScopedQueryCompilerOptions::Observe observe;
        if (auto_ndv) {
            require(iceberg_metadata && state_aggregates, "automatic NDV requires managed metadata and state aggregates");
            inbox = std::make_shared<Inbox>();
            observe = [inbox, authorize, internal_tables, internal_target](const lemo::NativeQuery &query,
                    const lemo::TableCatalog &fixed, const std::string &principal) -> std::function<void()> {
                std::map<std::string, lemo::MetadataTable> bindings;
                for (const auto &[name, source] : fixed)
                    if (source.snapshot && (internal_tables.count(name) || name.rfind("managed:", 0) == 0))
                        bindings.emplace(name, internal_target(name));
                auto demands = lemo::ndv_demands(query, fixed, bindings);
                if (demands.empty()) return {};
                return [inbox, authorize, principal, demands = std::move(demands)]() mutable {
                    authorize(principal);
                    std::lock_guard<std::mutex> guard(inbox->mutex);
                    if (inbox->owner) inbox->owner->offer(std::move(demands));
                };
            };
        }
        decltype(lemo::ScopedQueryCompilerOptions::lookup_stats) lookup_stats;
        if (observe_ndv) require(iceberg_metadata, "NDV observation requires managed metadata");
        if (iceberg_metadata && (observe_ndv || native_optimizer.cbo_enabled)) {
            lookup_stats = [endpoint = *catalog_endpoint, internal_tables, observe_ndv](const auto &plan,
                    const auto &fixed, const auto &reads, const auto &check, lemo::FixedCostCatalog *costs) {
                return lemo::lookup_planning_ndv(endpoint, plan, fixed, reads, internal_tables, check, observe_ndv, costs);
            };
        }
        lemo::ScopedQueryCompilerOptions compiler_options{
             strategy, native_optimizer, auto_broadcast, auto_broadcast_threshold_bytes, non_equi_broadcast_max_rows,
             adaptive_coalesce, source_aqe_enabled, source_coalesce_enabled, exchange_reuse,
             reuse_hash_partitioning, exchange_reuse, state_aggregates, dpp_reuse_broadcast_only,
             execution_options.aqe_rules.broadcast, execution_options.aqe_rules.skew, scan_options,
             std::move(observe), std::move(lookup_stats)};
        // lookup_planning_ndv selects only join keys when observation is off.
        compiler_options.lookup_join_costs_only = !observe_ndv;
        const lemo::ScopedQueryCompiler lower_with_scope(read_manager, catalog_tables, managed_target,
            planning_runtime, spark_read_application, fixed_sources, std::move(compiler_options));
        const auto lower = [lower_with_scope,master_iceberg_scan](const auto &query, uint32_t partitions, const std::string &principal,
            const lemo::PlanningCheck &check_cancelled) {
            return lower_with_scope.compile_master_read(query, partitions, principal, check_cancelled, master_iceberg_scan);
        };
        consumption.journal = lemo::application_detail::result_journal(*catalog_endpoint, "master", storage);
        lemo::ClusterQueryService service(bind,advertise,master_root,execution_options,member_lease_ms,
            lower,consumption,[resolve,authorize](const std::vector<std::string> &names,const std::string &principal,
                    const lemo::PlanningCheck &check) {
                return lemo::describe_source_bindings(resolve,authorize,names,principal,check);
            },std::move(source_catalogs),
            lemo::QueryWritePreparer(lower_with_scope,planning_runtime,authorize,
                catalog_endpoint,iceberg_metadata,internal_target),
            [planning_runtime,fixed_sources](const lemo::NativeAnalysisRequest &request,const std::string &principal,
                    const lemo::PlanningCheck &check) {
                check();
                auto sources=fixed_sources(request.query,principal,lemo::SourceAccess::Describe,check);
                check();
                auto result=lemo::analyze_native_query(request,sources,planning_runtime);
                check();
                return result;
            },lemo::QuerySchemaControl(authorize,internal_target,managed_target,catalog_endpoint,iceberg_metadata),
            lemo::QueryWriteReceiptLookup(authorize,catalog_endpoint,iceberg_metadata),
            [lower_with_scope,master_iceberg_scan](const lemo::NativeQuery &query,uint32_t partitions,
                    const std::string &principal,const lemo::PlanningCheck &check,lemo::PlanningJobExecutor &jobs) {
                return lower_with_scope.compile_master_read(query, partitions, principal, check, master_iceberg_scan, &jobs);
            }, {lemo::projection_wire::configured_key(),
                [lower_with_scope, master_iceberg_scan](uint32_t partitions) {
                    return lower_with_scope.can_receive_projection(partitions, master_iceberg_scan);
                },
                [lower_with_scope, master_iceberg_scan](const lemo::VerifiedProjection &input, uint32_t partitions,
                        const std::string &principal, const lemo::PlanningCheck &check) {
                    return lower_with_scope.compile_master_projection(input, partitions, principal, check, master_iceberg_scan);
                }});
        struct StopReads {std::shared_ptr<lemo::MetadataReadManager> manager;~StopReads(){if(manager)manager->stop();}} stop_reads{read_manager};
        read_manager->activate([&service](const lemo::SchedulingWorker &worker,const std::string &query,std::function<void()> closed) {
            service.watch_query_drain(worker,query,std::move(closed));
        }, service.endpoint().str());
        // Detach foreground callbacks before joining the consumer. The read
        // manager and query registry must both outlive the final drain.
        std::optional<lemo::NdvMaintenance> ndv_scheduler;
        struct Detach {
            std::shared_ptr<Inbox> inbox;
            ~Detach() {
                if (!inbox) return;
                std::lock_guard<std::mutex> guard(inbox->mutex);
                inbox->owner = nullptr;
            }
        } detach{inbox};
        if (auto_ndv) {
            ndv.version = lemo::ndv_engine_version();
            ndv_scheduler.emplace(std::move(ndv), *catalog_endpoint, read_manager,
                [&service] { return service.maintenance_available(); },
                lemo::master_ndv_executor(service, spark_read_application));
            std::lock_guard<std::mutex> guard(inbox->mutex);
            inbox->owner = &*ndv_scheduler;
        }
        std::optional<lemo::MetadataMaintenanceService> rewrite_scheduler;
        if (iceberg_metadata) {
            const bool observe_rewrite = !registered_rewrite_tables.empty() || !managed_namespaces.empty();
            const auto pending = std::make_shared<std::atomic<uint64_t>>(UINT64_MAX);
            const auto pending_tables = [pending]() -> std::optional<uint64_t> {
                const auto count = pending->load();
                if (count == UINT64_MAX) return std::nullopt;
                return count;
            };
            lemo::MetadataMaintenanceService::Sample sample;
            if (observe_rewrite) {
                sample = [pending,scopes = std::move(compaction_count_scopes), next = std::chrono::steady_clock::time_point{}]
                    (lemo::MetadataClient &metadata) mutable {
                    const auto now = std::chrono::steady_clock::now();
                    if (now < next) return;
                    next = now + std::chrono::seconds(15);
                    try {
                        pending->store(metadata.count_data_rewrite_checks(scopes));
                    } catch (const lemo::MetadataError &) {
                        pending->store(UINT64_MAX);
                    }
                };
            }
            lemo::MetadataMaintenanceService::Select select;
            if (embedded_rewrite) {
                if (observe_rewrite) service.configure_compaction_monitor("embedded",auto_rewrite.enabled,{},pending_tables);
                const auto selector = std::make_shared<lemo::MetadataRewriteSelector>(
                    auto_rewrite,discover_rewrites,next_rewrite_check,*catalog_endpoint,lemo::role_tmp(master_root));
                select = [selector] { return selector->select(); };
            } else {
                std::vector<std::string> child_arguments(argv,argv+argc);
                child_arguments[3] = master_root.string();
                std::vector<char *> child_argv;
                for(auto &argument:child_arguments)child_argv.push_back(argument.data());
                const auto child = std::make_shared<lemo::compaction_process::Child>(
                    static_cast<int>(child_argv.size()),child_argv.data());
                if (observe_rewrite) service.configure_compaction_monitor("independent",auto_rewrite.enabled,
                    [selector = std::weak_ptr<lemo::compaction_process::Child>(child)] {
                        const auto process = selector.lock();
                        return process ? process->observed_pid() : uint64_t{0};
                    },pending_tables);
                select = [child] { return child->select(); };
                sample = [child,count_sample = std::move(sample)](lemo::MetadataClient &metadata) {
                    child->reap_exited();
                    if (count_sample) count_sample(metadata);
                };
            }
            rewrite_scheduler.emplace(std::move(auto_rewrite),std::move(select),internal_target,
                std::move(sample),*catalog_endpoint,service,read_manager);
        }
        lemo::write_log_line(std::cout,"coordinator="+service.endpoint().str(),true);
        wait_for_stop(); return true;
    }
    if (command=="worker") {
        require(argc>=5 && (argc-5)%2==0,"worker MASTER HOST:PORT ROOT [--worker-advertise-host HOST] [--worker-heartbeat-interval-ms MS]");
        const auto bind=bind_endpoint(argv[3]);std::string advertise=bind.host;int heartbeat_ms=10000;
        ParameterSpellings spellings("worker");
        for (int i=5;i<argc;i+=2) {
            const std::string option=spellings.parse(argv[i]),value=argv[i+1];
            if (option=="--worker-advertise-host") advertise=value;
            else if (option=="--worker-heartbeat-interval-ms") {
                const auto parsed=std::from_chars(value.data(),value.data()+value.size(),heartbeat_ms);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && heartbeat_ms>=50 && heartbeat_ms<=60000,"heartbeat must be 50..60000 ms");
            } else throw std::invalid_argument("unknown Worker membership option");
        }
        lemo::ResultJournalPtr journal;
        const auto storage = lemo::query_result_storage_root();
        scratch.open(argv[4]);
        {
            auto catalog = lemo::ClusterClient(lemo::Endpoint::parse(argv[2]), 5000)
                .call<lemo::wire::ResultCatalogLocation>(lemo::wire::Empty{}, &lemo::wire::Cluster::Stub::ResultCatalog);
            require(catalog.root_sha256() == lemo::fingerprint_bytes(storage).sha256,
                    "Worker result storage root differs from Master");
            require(!catalog.endpoint().empty(), "Worker requires a Master connected to Catalog");
            journal = lemo::application_detail::result_journal(lemo::Endpoint::parse(catalog.endpoint()), "worker", storage);
        }
        auto worker = std::make_unique<lemo::WorkerServer>(bind, advertise, argv[4], std::move(journal));
        worker->set_upload_registrar([](const auto &table,const auto &worker_identity,const auto &manifest, const std::string &path, uint64_t file_id) {
            const auto &id=manifest.identity;
            try {
                lemo::MetadataClient client(lemo::Endpoint::parse(table.upload_registry));
                const auto root=lemo::table_candidate_uri(table,id);
                if(file_id) {
                    client.bind_attempt_upload_inode(root,worker_identity,path,file_id);
                    return;
                }
                std::vector<lemo::MetadataFile> files;
                for(const auto &file:manifest.outputs)
                    files.push_back({id.query_id,id.stage_id,id.task_id,id.attempt_id,file.uri,file.rows,file.bytes,file.sha256});
                client.register_attempt_uploads(root,worker_identity,files);
            } catch(const lemo::MetadataError &error) {
                if(error.code==lemo::MetadataErrorCode::Unknown || error.code==lemo::MetadataErrorCode::IO)
                    throw lemo::NetworkError(error.what());
                throw;
            }
        });

        worker->set_cluster_registration(""); worker->start();
        lemo::WorkerRegistration registration(lemo::Endpoint::parse(argv[2]),*worker,heartbeat_ms);
        lemo::write_log_line(std::cout,"worker="+worker->endpoint().str()+" id="+worker->worker_id()+" incarnation="+worker->incarnation(),true);
        wait_for_stop(); return true;
    }
    if (command.rfind("cluster-",0)!=0) return false;
    require(argc>=3,"missing Coordinator endpoint"); const auto coordinator=lemo::Endpoint::parse(argv[2]);
    if (command=="cluster-diagnostics") {
        require(argc==3,"cluster-diagnostics COORDINATOR"); std::cout<<lemo::ClusterClient(coordinator,3000).diagnostics()<<'\n';
    } else if (command=="cluster-members") {
        require(argc==3,"cluster-members COORDINATOR");
        auto value=lemo::ClusterClient(coordinator,3000).call<lemo::wire::MembersResponse>(lemo::wire::Empty{},&lemo::wire::Cluster::Stub::Members);
        std::cout<<"LEMO_MEMBERS 1 "<<value.members_size();
        for(const auto &m:value.members())std::cout<<'\n'<<qtext(m.worker_id())<<' '<<qtext(m.incarnation())<<' '<<qtext(m.registration())<<' '
            <<qtext(m.endpoint().host()+":"+std::to_string(m.endpoint().port()))<<' '<<m.state()<<' '<<m.slots()<<' '<<m.threads()<<' '<<m.memory_bytes()<<' '<<m.reserved()<<' '<<m.occupied();
        std::cout<<'\n';
    } else if (command=="cluster-drain" || command=="cluster-resume" || command=="cluster-cancel" || command=="cluster-release") {
        require(argc==4,"expected endpoint and ID");
        lemo::ClusterClient client(coordinator,3000);
        if(command=="cluster-drain" || command=="cluster-resume") {
            lemo::wire::DrainWorkerRequest request;request.set_worker_id(argv[3]);request.set_enabled(command=="cluster-drain");
            std::cout<<client.call<lemo::wire::Ack>(request,&lemo::wire::Cluster::Stub::DrainWorker).state()<<'\n';
        } else if(command=="cluster-release"){client.release_query(argv[3]);std::cout<<"released\n";}
        else std::cout<<(client.cancel_query(argv[3])?"accepted":"terminal")<<'\n';
    } else if (command=="cluster-status") {
        require(argc==4,"cluster-status COORDINATOR QUERY_ID"); auto value=status(coordinator,argv[3]);std::cout<<"LEMO_QUERY 1 "<<value.state<<' '<<qtext(value.detail)<<' '<<qtext(value.key)<<' '<<value.bytes<<' '<<qtext(value.sha256)<<'\n';
    } else if (command=="cluster-result") {
        require(argc==5,"cluster-result COORDINATOR QUERY_ID NEW_FILE"); export_result(coordinator,status(coordinator,argv[3]),argv[4]);
    } else if (command=="cluster-import-files") {
        require(argc >= 8 && argc <= 10007,
            "cluster-import-files MASTER PRINCIPAL TARGET OPERATION QUERY_PARTITIONS [--preserve-file] FILE [FILE ...]");
        uint32_t partitions = 0;
        const std::string count = argv[6];
        const auto parsed = std::from_chars(count.data(),count.data()+count.size(),partitions);
        require(parsed.ec == std::errc{} && parsed.ptr == count.data()+count.size() &&
            lemo::valid_query_partitions(partitions),lemo::query_partitions_error);
        lemo::ClusterClient client(coordinator,3000);
        lemo::StatementPlan importing;
        importing.insert_target = client.read_context(argv[3],{argv[4]}).at(0);
        importing.query = lemo::import_files_query(*importing.insert_target);
        const bool preserve = std::string(argv[7])=="--preserve-file";
        require(!preserve || argc==9,"preserved import requires one file");
        importing.preserve_import_file=preserve;
        importing.import_files.assign(argv+(preserve?8:7),argv+argc);
        const auto id = client.submit_write(argv[5],partitions,argv[3],importing);
        std::cout << "accepted query_id=" << id << std::endl;
        try {
            while (true) {
                const auto current = lemo::application_detail::observe_query(
                    [&] { return client.wait_query(id,1000); });
                if (current.state == "succeeded") break;
                if (current.state == "failed" || current.state == "cancelled")
                    throw std::runtime_error(current.sqlstate+": "+current.message);
            }
            const auto result = client.write_result(id);
            std::cout << "committed metadata=" << result.metadata << " rows=" << result.rows << '\n';
        } catch (...) {
            try { client.release_query(id); } catch (...) {}
            throw;
        }
        client.release_query(id);
    } else if (command=="cluster-rewrite-files") {
        require(argc >= 8, "cluster-rewrite-files MASTER PRINCIPAL SOURCE OPERATION --preview FILE or [--partition BIGINT] FILE FILE [FILE ...]");
        lemo::ClusterClient client(coordinator, 3000);
        lemo::StatementPlan rewrite;
        const std::string mode = argv[6];
        if (mode == "--preview") {
            require(argc == 8 && fs::is_regular_file(argv[7]) && fs::file_size(argv[7]) <= 512 * 1024,
                "rewrite requires one bounded preview file");
            std::ifstream in(argv[7]);
            const auto preview = lemo::metadata_rewrite_preview(in);
            in >> std::ws;
            require(in.eof() && !preview.files.empty(), "preview has no eligible group or contains trailing data");
            rewrite = lemo::make_metadata_rewrite_statement(argv[4],preview);
        } else {
            const int first_file = mode == "--partition" ? 8 : 6;
            require(argc >= first_file + 2 && argc <= first_file + 32, "rewrite requires 2 to 32 files");
            if (mode == "--partition") {
                const std::string value = argv[7];
                const auto parsed = std::from_chars(value.data(), value.data() + value.size(), rewrite.rewrite_partition.emplace());
                require(parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size(), "invalid BIGINT partition value");
            }
            rewrite.insert_target = client.read_context(argv[3], {argv[4]}).at(0);
            rewrite.rewrite_files.assign(argv + first_file, argv + argc);
            rewrite.query = lemo::rewrite_files_query(*rewrite.insert_target);
        }
        const auto id = client.submit_write(argv[5], 1, argv[3], rewrite);
        std::cout << "accepted query_id=" << id << std::endl;
        try {
            while (true) {
                const auto status = lemo::application_detail::observe_query(
                    [&] { return client.wait_query(id,1000); });
                if (status.state == "succeeded") break;
                if (status.state == "failed" || status.state == "cancelled")
                    throw std::runtime_error(status.sqlstate + ": " + status.message);
            }
            const auto result = client.write_result(id);
            std::cout << "committed metadata=" << result.metadata << " rows=" << result.rows << '\n';
        } catch (...) {
            try { client.release_query(id); } catch (...) {}
            throw;
        }
        client.release_query(id);
    } else if (command=="cluster-submit" || command=="cluster-sql") {
        const int first_option=command=="cluster-sql"?4:3;
        require(argc>=first_option+4 && (argc-first_option)%2==0,"cluster-submit COORDINATOR --query-native-plan-file FILE --query-principal ROLE [--query_partitions N]; cluster-sql COORDINATOR NEW_JOB --query-native-plan-file FILE --query-principal ROLE [--query_partitions N]");
        std::string principal; fs::path bound_path; uint32_t partitions=LEMO_QUERY_PARTITIONS_DEFAULT;
        ParameterSpellings spellings("submit");
        for (int i=first_option;i<argc;i+=2) {
            const std::string key=spellings.parse(argv[i]),value=argv[i+1];
            if(key=="--query-native-plan-file" && bound_path.empty()) bound_path=value;
            else if(key=="--query-principal" && principal.empty()) principal=value;
            else if (key=="--query_partitions") {
                const auto p=std::from_chars(value.data(),value.data()+value.size(),partitions);
                require(p.ec==std::errc{} && p.ptr==value.data()+value.size() &&
                    lemo::valid_query_partitions(partitions),lemo::query_partitions_error);
            } else throw std::invalid_argument("unknown query option");
        }
        require(!bound_path.empty() && !principal.empty(),"native query and principal required");
        const auto query=lemo::read_native_query(bound_path);
        fs::path destination;
        if (command=="cluster-sql") {
            const auto job=fs::absolute(argv[3]); require(fs::create_directory(job),"job directory already exists");
            destination=job/"result.parquet";
        }
        lemo::ClusterClient client(coordinator,3000);
        const auto id=client.submit_plan(partitions,principal,query);
        std::cout<<"accepted query_id="<<id<<std::endl;
        if (command=="cluster-sql") {
            using Clock = std::chrono::steady_clock;
            const auto busy_timeout = std::chrono::seconds(10);
            auto busy_deadline = Clock::now() + busy_timeout;
            while (true) {
                lemo::QueryStatus current;
                try {
                    current = client.wait_query(id, 1000);
                } catch (const lemo::WorkerBusy &) {
                    // The query already exists. Retry only its observation.
                    if (Clock::now() >= busy_deadline) throw;
                    std::this_thread::sleep_for(std::chrono::milliseconds(50));
                    continue;
                }
                require(current.id == id, "query status identity mismatch");
                if (current.state=="succeeded") { export_result(coordinator,status(coordinator,id),destination); break; }
                if (current.state=="failed" || current.state=="cancelled") throw std::runtime_error(current.state+": "+current.message);
                busy_deadline = Clock::now() + busy_timeout;
            }
        }
    } else return false;
    return true;
}
