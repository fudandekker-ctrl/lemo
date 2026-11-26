#include "../../query/api/protocol/src/result_wire.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/common/log_record.hpp"
#include "../../foundation/common/src/durable_metadata.hpp"
#include "lemo/client/cluster.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/worker/registration.hpp"
#include "lemo/master/planning.hpp"
#include "cluster.hpp"
#include "../../query/integration/src/fixed_sources.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/cli/sql_execution.hpp"
#include "lemo/cli/query_planning.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/catalyst/plans/logical/hints.hpp"
#include "lemo/plan/native_query.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/optimizer.hpp"
#include "lemo/native_planning/analysis.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/table/table.hpp"
#include "lemo/table/scan.hpp"
#include "lemo/table/internal.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include "lemo/transaction/internal.hpp"
#include "../../query/integration/src/metadata_execution.hpp"
#include <set>
#include <any>
#include "lemo/storage/immutable_file.hpp"
#include "lemo/storage/storage.hpp"
#include <algorithm>
#include <condition_variable>
#include <random>
#include <charconv>
#include <cstdlib>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <sstream>
#include <thread>
#include <tuple>
#include <unistd.h>

namespace {
// Normalize names at the boundary; policy/defaults remain in the existing parser.
class ParameterSpellings {
public:
    explicit ParameterSpellings(std::string role) : role_(std::move(role)) {}
    std::string parse(const std::string &name) {
        for (const auto &entry : lemo::cli_parameter_names) {
            if (role_ != entry.role || (name != entry.name && name != entry.old_name)) continue;
            const std::string old(entry.old_name);
            const bool repeated = old == "--frontend-role" || old == "--shared-table" ||
                old == "--object-table" || old == "--catalog-table" || old == "--internal-table" ||
                old == "--managed-namespace" || old == "--native-optimizer-rule" || old == "--aqe-rule";
            if (!repeated && !seen_.insert(old).second)
                throw std::invalid_argument("duplicate parameter (including deprecated alias): " + std::string(entry.name));
            return old;
        }
        return name;
    }
private:
    std::string role_;
    std::set<std::string> seen_;
};

namespace fs=std::filesystem;
enum class PlanningEngine { DuckDB, Spark };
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
lemo::StatementPlan preview_statement(const std::string &source, const lemo::MetadataRewritePreview &preview) {
    const auto &base = preview.base;
    lemo::SourceBinding target{source,base.schema,
        lemo::SourceSnapshot{base.table_id,base.revision,base.metadata,base.snapshot}};
    lemo::StatementPlan rewrite{lemo::rewrite_files_query(target),std::move(target)};
    rewrite.rewrite_partition = preview.partition;
    for (const auto &file : preview.files) rewrite.rewrite_files.push_back(file.path);
    return rewrite;
}
struct AutoRewriteConfig {
    std::string source, principal;
    std::optional<int64_t> partition;
    bool enabled = true;
    uint64_t target_bytes = lemo::metadata_rewrite_byte_limit;
    uint64_t bytes_per_second = 8 * 1024 * 1024;
    int interval_ms = 10000;
    size_t min_files = 4;
};
bool terminal_rewrite(const std::string &state) {
    return state == "committed" || state == "conflict" || state == "aborted";
}
class AutoRewriteScheduler {
public:
    using Targets = std::map<std::string,lemo::MetadataTable>;
    using Discover = std::function<Targets(lemo::MetadataClient &)>;
    using Resolve = std::function<lemo::MetadataTable(const std::string &)>;
    AutoRewriteScheduler(AutoRewriteConfig config, Discover discover, Resolve resolve,
        const lemo::Endpoint &metadata, lemo::ClusterQueryService &coordinator, const fs::path &root,
        std::shared_ptr<lemo::MetadataReadManager> reads)
        : config_(std::move(config)), discover_(std::move(discover)), resolve_(std::move(resolve)),
          metadata_(metadata), coordinator_(coordinator),
          journal_(fs::absolute(root / "auto-rewrite.pending").lexically_normal()), reads_(std::move(reads)),
          worker_([this] { run(); }) {}
    ~AutoRewriteScheduler() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
        }
        wake_.notify_one();
        worker_.join();
    }

private:
    void report(const char *event, const std::string &operation, const std::string &message) {
        lemo::capture_log([&] {
            lemo::LogRecord record("master","auto_rewrite","INFO",event);
            record.field("operation_id",operation).field("source",active_source_).field("message",message);
            lemo::emit_log(std::clog,std::move(record));
        });
    }
    void step() {
        if (!fs::exists(fs::symlink_status(journal_))) {
            const auto now = std::chrono::steady_clock::now();
            if (!config_.enabled || now < next_rewrite_ || !coordinator_.maintenance_available()) return;
            const auto targets = discover_(metadata_);
            if (targets.empty()) return;
            auto candidate = targets.upper_bound(active_source_);
            if (candidate == targets.end()) candidate = targets.begin();
            const auto &[source, table] = *candidate;
            active_source_ = source;
            const auto preview = config_.partition
                ? metadata_.preview_rewrite(table,config_.partition,5000)
                : metadata_.preview_rewrite(table,std::nullopt,5000,config_.min_files,config_.target_bytes);
            if (preview.files.size() < (config_.partition ? config_.min_files : 2)) return;
            uint64_t bytes = 0;
            for (const auto &file : preview.files) bytes += file.bytes;
            next_rewrite_ = std::chrono::steady_clock::now() + std::chrono::milliseconds(
                (bytes * 1000 + config_.bytes_per_second - 1) / config_.bytes_per_second);
            const auto rewrite = preview_statement(source,preview);
            lemo::validate_statement(rewrite);
            std::random_device random;
            std::ostringstream id;
            id << "auto-rewrite-";
            for (int i = 0; i < 4; ++i) id << std::hex << std::setw(8) << std::setfill('0') << random();
            std::ostringstream payload;
            payload << std::quoted(source) << ' ' << std::quoted(config_.principal) << ' '
                    << std::quoted(id.str()) << '\n';
            lemo::metadata_rewrite_preview(payload,preview);
            lemo::durable_metadata::write(journal_,payload.str());
            query_ = coordinator_.submit_maintenance_rewrite(id.str(),config_.principal,rewrite);
            report("auto_rewrite_submitted",id.str(),query_);
            return;
        }
        std::istringstream input(lemo::durable_metadata::read(journal_));
        std::string source,principal,operation;
        require(bool(input >> std::quoted(source) >> std::quoted(principal) >> std::quoted(operation)),
            "invalid automatic rewrite journal");
        const auto preview = lemo::metadata_rewrite_preview(input);
        input >> std::ws;
        const auto table = resolve_(source);
        require(input.eof() && preview.base.table.catalog == table.catalog &&
            preview.base.table.ns == table.ns && preview.base.table.name == table.name,
            "pending automatic rewrite belongs to a different table mapping");
        active_source_ = source;
        if (!query_.empty()) {
            if (coordinator_.maintenance_query_running(query_)) return;
            query_.clear();
        }
        auto result = metadata_.rewrite_operation(table,operation,false,5000);
        bool no_handoff = false;
        if (result.state == "preparing" || result.state == "unknown") {
            const std::string prefix = "auto-rewrite-";
            require(operation.size() == prefix.size()+32 && operation.rfind(prefix,0)==0 &&
                operation.find_first_not_of("0123456789abcdef",prefix.size())==operation.npos,
                "invalid recovered automatic rewrite identity");
            const auto job = journal_.parent_path() / "metadata-writes" / operation;
            no_handoff = result.state == "unknown" && !fs::exists(fs::symlink_status(job / "metadata-write.txt"));
            if (!no_handoff) {
                const auto write = lemo::read_metadata_write(job);
                std::vector<std::string> paths;
                for (const auto &candidate : preview.files) paths.push_back(candidate.path);
                require(write.operation == operation && write.table.catalog == table.catalog &&
                    write.table.ns == table.ns && write.table.name == table.name &&
                    write.table_id == preview.base.table_id && write.base_metadata == preview.base.metadata &&
                    write.rewrite_partition == preview.partition && write.rewrite_files == paths,
                    "recovered rewrite handoff differs from its pending record");
                if (reads_->query_drained(write.query))
                    result.state = metadata_.abort_unsealed_rewrite(write,5000);
            }
        }
        if (result.state == "ready" || result.state == "committing")
            result = metadata_.rewrite_operation(table,operation,true,10000);
        if (no_handoff || terminal_rewrite(result.state)) {
            lemo::durable_metadata::erase(journal_);
            query_.clear();
            last_message_.clear();
            report("auto_rewrite_finished",operation,no_handoff ? "not_submitted" : result.state);
        } else if (result.state != last_message_) {
            last_message_ = result.state;
            report("auto_rewrite_waiting",operation,result.state);
        }
    }
    void run() {
        std::unique_lock<std::mutex> lock(mutex_);
        while (!wake_.wait_for(lock,std::chrono::milliseconds(config_.interval_ms),[&] { return stopping_; })) {
            lock.unlock();
            try {
                step();
                last_error_.clear();
            } catch (const std::exception &error) {
                if (last_error_ != error.what()) {
                    last_error_ = error.what();
                    report("auto_rewrite_retry",{},last_error_);
                }
            }
            lock.lock();
        }
    }

    AutoRewriteConfig config_;
    Discover discover_;
    Resolve resolve_;
    lemo::MetadataClient metadata_;
    lemo::ClusterQueryService &coordinator_;
    fs::path journal_;
    std::shared_ptr<lemo::MetadataReadManager> reads_;
    std::mutex mutex_;
    std::condition_variable wake_;
    bool stopping_ = false;
    std::string active_source_, query_, last_message_, last_error_;
    std::chrono::steady_clock::time_point next_rewrite_{};
    std::thread worker_;
};
std::string qtext(const std::string &s) { std::ostringstream out; out<<std::quoted(s); return out.str(); }
struct Status { std::string state,detail,key,sha256; uint64_t bytes=0; bool sealed_empty=false; lemo::Schema empty_schema; };
Status status(const lemo::Endpoint &coordinator,const std::string &id) {
    const auto value=lemo::ClusterClient(coordinator,3000).query_artifact(id);
    return {value.state(),value.detail(),value.key(),value.sha256(),value.bytes(),value.sealed_empty(),
        value.sealed_empty()?lemo::protobuf::from_wire(value.empty_result()).schema:lemo::Schema{}};
}
void download(const lemo::Endpoint &coordinator,const Status &s,const fs::path &destination) {
    require(s.state=="succeeded","query is "+s.state+": "+s.detail);
    require(!fs::exists(destination),"result destination already exists");
    if(s.sealed_empty) {
        lemo::validate_schema(s.empty_schema);
        require(lemo::fingerprint_bytes("LEMO_EMPTY_RESULT 1\n"+lemo::describe_schema(s.empty_schema)).sha256==s.sha256,
            "empty result schema receipt mismatch");
        // Explicit final-result export: render the sealed schema, never execute
        // the business query or fabricate a Worker/Attempt payload.
        auto pattern=(fs::temp_directory_path()/"lemo-empty-export-XXXXXX").string();
        require(::mkdtemp(pattern.data())!=nullptr,"cannot create empty-result export workspace");
        struct ExportDirectory {
            fs::path path;
            ~ExportDirectory(){std::error_code error;fs::remove_all(path,error);}
        } workspace{pattern};
        lemo::DuckDBExecutor writer((workspace.path/"spill").string());
        std::string projection;
        for(const auto &field:s.empty_schema) {
            if(!projection.empty())projection+=',';
            projection+="CAST(NULL AS "+lemo::type_sql(field.type)+") AS "+lemo::sql_identifier(field.name);
        }
        writer.query("COPY (SELECT "+projection+" WHERE FALSE) TO "+lemo::sql_string((workspace.path/"result.parquet").string())+" (FORMAT PARQUET)");
        fs::copy_file(workspace.path/"result.parquet",destination);
        std::cout<<"result="<<fs::absolute(destination)<<'\n';return;
    }
    lemo::NetworkClient(coordinator,30000).download(s.key,s.bytes,destination);
    require(lemo::fingerprint_local_file(destination).sha256==s.sha256,"result checksum mismatch");
    std::cout<<"result="<<fs::absolute(destination)<<'\n';
}
}

bool run_cluster_cli(int argc,char **argv) {
    if (argc<2) return false;
    const std::string command=argv[1];
    if (command=="master" || command=="coordinator-serve") {
        (void)lemo::query_result_storage_root();
        require(argc>=6 && (argc-4)%2==0,"master HOST:PORT ROOT --master-shared-table NAME=FILE | --master-object-table NAME=URI | --master-catalog-table NAME=TABLE | --master-internal-table NAME=TABLE --master-legacy-catalog-endpoint ENDPOINT --master-internal-warehouse-directory ROOT [--master-frontend-role ROLE] [--planning-engine spark|duckdb] [--master-managed-namespace PG_SCHEMA=CATALOG.NAMESPACE] [--query-join-strategy auto|shuffle|broadcast-right] [--query-exchange-reuse-enabled on|off] [--query-hash-partition-reuse-enabled on|off] [--query-auto-broadcast-enabled on|off] [--query-broadcast-threshold-bytes N] [--query-non-equi-broadcast-max-rows N] [--query-aqe-enabled on|off] [--query-aqe-rule NAME=on|off] [--query-aqe-non-equi-target-pairs N] [--query-result-retain-concurrency 1..4] [--task-result-metadata-enabled on|off] [--task-definition-reuse-enabled on|off] [--task-broadcast-metadata-reuse-enabled on|off] [--master-auto-rewrite-enabled on|off] [--master-auto-rewrite-target SOURCE,PRINCIPAL] [--master-auto-rewrite-resource-percent N] [--master-auto-rewrite-target-bytes N] [--master-auto-rewrite-bytes-per-second N] [--master-auto-rewrite-min-files N] [--master-auto-rewrite-interval-ms MS]");
        const auto bind=bind_endpoint(argv[2]);std::string advertise=bind.host;
        lemo::NetworkOptions execution_options;int member_lease_ms=60000;
        lemo::NativeOptimizerOptions native_optimizer;
        PlanningEngine planning_engine = PlanningEngine::DuckDB;
        bool planning_engine_set = false;
        lemo::JoinStrategy strategy=lemo::JoinStrategy::Auto;bool strategy_set=false;bool auto_broadcast=true;bool reuse_hash_partitioning=true;bool exchange_reuse=true;bool state_aggregates=true;
        bool source_exchange_reuse=false;
        int64_t auto_broadcast_threshold_bytes=10*1024*1024;
        uint64_t non_equi_broadcast_max_rows=lemo::NativePlanningOptions{}.non_equi_broadcast_max_rows;
        lemo::TableCatalog tables;std::map<std::string,std::string> catalog_tables,managed_namespaces;
        std::map<std::string,std::vector<std::string>> object_tables;
        std::optional<lemo::Endpoint> catalog_endpoint;bool iceberg_metadata=false, master_iceberg_scan=false;
        bool iceberg_partition_pruning=true, iceberg_join_partition_pruning=true;
        std::set<std::string> internal_tables;fs::path internal_warehouse;
        fs::path extensions=".deps/duckdb_extensions";lemo::QueryConsumptionOptions consumption;std::set<std::string> roles;
        AutoRewriteConfig auto_rewrite;
        ParameterSpellings spellings("master");
        for(int i=4;i<argc;i+=2) {
            const std::string option=spellings.parse(argv[i]);
            std::string value=argv[i+1];
            if (std::string(argv[i]).find("-enabled") != std::string::npos) {
                if (value == "true" || value == "1") value = "on";
                else if (value == "false" || value == "0") value = "off";
            }
            if(option=="--advertise-host")advertise=value;
            else if (option == "--planning-engine") {
                require(!planning_engine_set && (value == "spark" || value == "duckdb"),
                    "--planning-engine requires spark|duckdb and may occur once");
                planning_engine_set = true;
                planning_engine = value == "spark" ? PlanningEngine::Spark : PlanningEngine::DuckDB;
            }
            else if (option == "--auto-rewrite-enabled") {
                require(value == "on" || value == "off","--auto-rewrite-enabled requires on|off");
                auto_rewrite.enabled = value == "on";
            } else if (option == "--auto-rewrite") {
                const auto first = value.find(',');
                const auto last = value.rfind(',');
                require(auto_rewrite.source.empty() && first != value.npos && first > 0 && last + 1 < value.size(),
                    "--auto-rewrite requires SOURCE,PRINCIPAL");
                if (first != last) {
                    const auto key = std::string_view(value).substr(first + 1,last - first - 1);
                    const auto parsed = std::from_chars(key.data(),key.data()+key.size(),auto_rewrite.partition.emplace());
                    require(parsed.ec == std::errc{} && parsed.ptr == key.data()+key.size(),"invalid legacy automatic rewrite partition");
                }
                auto_rewrite.source = value.substr(0,first);
                auto_rewrite.principal = value.substr(last+1);
            } else if (option == "--auto-rewrite-resource-percent" || option == "--auto-rewrite-target-bytes" ||
                       option == "--auto-rewrite-bytes-per-second") {
                uint64_t number = 0;
                const auto parsed = std::from_chars(value.data(), value.data() + value.size(), number);
                require(parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size(), "invalid automatic rewrite budget");
                if (option == "--auto-rewrite-resource-percent") {
                    require(number <= 100, "automatic rewrite percentage must be 0..100");
                    execution_options.automatic_rewrite_percent = static_cast<uint32_t>(number);
                } else if (option == "--auto-rewrite-target-bytes") {
                    require(number >= 4 && number <= lemo::metadata_rewrite_byte_limit, "invalid automatic rewrite target size");
                    auto_rewrite.target_bytes = number;
                } else {
                    require(number > 0 && number <= INT64_MAX, "invalid automatic rewrite bytes per second");
                    auto_rewrite.bytes_per_second = number;
                }
            } else if (option == "--auto-rewrite-interval-ms" || option == "--auto-rewrite-min-files") {
                int number = 0;
                const auto parsed = std::from_chars(value.data(),value.data()+value.size(),number);
                require(parsed.ec == std::errc{} && parsed.ptr == value.data()+value.size(),"invalid automatic rewrite limit");
                if (option == "--auto-rewrite-interval-ms") {
                    require(number >= 1000 && number <= 3600000,"automatic rewrite interval must be 1000..3600000 ms");
                    auto_rewrite.interval_ms = number;
                } else {
                    require(number >= 2 && number <= 32,"automatic rewrite minimum must be 2..32 files");
                    auto_rewrite.min_files = number;
                }
            }
            else if(option=="--exchange-reuse") {
                require(value=="on" || value=="off","--exchange-reuse requires on|off");
                exchange_reuse=value=="on";
                source_exchange_reuse=exchange_reuse;
            }
            else if(option=="--reuse-hash-partitioning") {
                require(value=="on" || value=="off","--reuse-hash-partitioning requires on|off");
                reuse_hash_partitioning=value=="on";
            }
            else if(option=="--state-aggregates") {
                require(value=="on" || value=="off","--state-aggregates requires on|off");
                state_aggregates=value=="on";
            }
            else if(option=="--auto-broadcast") {
                require(value=="on" || value=="off","--auto-broadcast requires on|off");
                auto_broadcast=value=="on";
            }
            else if(option=="--auto-broadcast-threshold-bytes") {
                size_t parsed=0;
                auto_broadcast_threshold_bytes=std::stoll(value,&parsed);
                require(parsed==value.size(),"--auto-broadcast-threshold-bytes requires an integer byte count");
            }
            else if(option=="--non-equi-broadcast-max-rows") {
                const auto end = value.data() + value.size();
                const auto parsed = std::from_chars(value.data(), end, non_equi_broadcast_max_rows);
                require(parsed.ec == std::errc{} && parsed.ptr == end,
                    "--non-equi-broadcast-max-rows requires a nonnegative integer");
            }
            else if(option=="--native-optimizer-rule") {
                const auto equal=value.find('=');require(equal!=std::string::npos,"--native-optimizer-rule requires NAME=on|off");
                const auto state=value.substr(equal+1);require(state=="on" || state=="off","--native-optimizer-rule requires NAME=on|off");
                lemo::set_native_optimizer_rule(native_optimizer,value.substr(0,equal),state=="on");
            }
            else if(option=="--join-strategy") {
                require(!strategy_set && (value=="auto" || value=="shuffle" || value=="broadcast-right"),"--join-strategy requires auto|shuffle|broadcast-right and may occur once");
                strategy_set=true;strategy=value=="shuffle"?lemo::JoinStrategy::Shuffle:value=="broadcast-right"?lemo::JoinStrategy::BroadcastRight:lemo::JoinStrategy::Auto;
            }
        else if (option == "--aqe-rule") {
            const auto equal = value.find('=');
            if (equal == std::string::npos || (value.substr(equal+1) != "on" && value.substr(equal+1) != "off"))
                throw std::invalid_argument("--aqe-rule requires NAME=on|off");
            lemo::set_adaptive_rule(execution_options.aqe_rules, value.substr(0,equal), value.substr(equal+1)=="on");
        }
            else if(option=="--aqe-non-equi-target-pairs") {
                auto &target = execution_options.aqe_rules.non_equi_target_pairs;
                const auto end = value.data() + value.size();
                const auto parsed = std::from_chars(value.data(), end, target);
                require(parsed.ec == std::errc{} && parsed.ptr == end && target,
                    "--aqe-non-equi-target-pairs requires a positive integer");
            }
            else if(option=="--aqe"){require(value=="on" || value=="off","--aqe requires on or off");execution_options.aqe_enabled=value=="on";}
            else if(option=="--catalog" || option=="--metadata") {
                require(!catalog_endpoint, "choose exactly one --catalog or --metadata endpoint");
                catalog_endpoint=lemo::Endpoint::parse(value);iceberg_metadata=option=="--metadata";
            }
            else if(option=="--managed-iceberg-scan") {
                require(value=="master" || value=="metadata","--managed-iceberg-scan requires master|metadata");
                master_iceberg_scan=value=="master";
            }
            else if(option=="--iceberg-partition-pruning") {
                require(value=="on" || value=="off","--iceberg-partition-pruning requires on|off");
                iceberg_partition_pruning=value=="on";
            }
            else if(option=="--iceberg-join-partition-pruning") {
                require(value=="on" || value=="off","--iceberg-join-partition-pruning requires on|off");
                iceberg_join_partition_pruning=value=="on";
            }
            else if(option=="--internal-warehouse")internal_warehouse=fs::absolute(value).lexically_normal();
            else if(option=="--extensions")extensions=fs::absolute(value);
            else if(option=="--broadcast-metadata-reuse") {
                require(value=="on" || value=="off","broadcast metadata reuse must be on|off");execution_options.broadcast_metadata_reuse=value=="on";
            }
            else if(option=="--task-definition-reuse") {
                require(value=="on" || value=="off","task definition reuse must be on|off");execution_options.task_definition_reuse=value=="on";
            }
            else if(option=="--task-result-metadata") {
                require(value=="on" || value=="off","task result metadata must be on|off");execution_options.task_result_metadata=value=="on";
            }
            else if(option=="--result-retain-concurrency") {
                uint32_t count=0;const auto parsed=std::from_chars(value.data(),value.data()+value.size(),count);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && count>=1 && count<=4,
                    "result retain concurrency must be 1..4");execution_options.result_retention_concurrency=count;
            }
            else if(option=="--task-timeout-ms" || option=="--admission-timeout-ms"){
                int timeout=0;const auto parsed=std::from_chars(value.data(),value.data()+value.size(),timeout);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && timeout>=0 && timeout<=3600000,"Coordinator timeout must be 0..3600000 ms (0 disables the fixed bound)");
                if(option=="--task-timeout-ms")execution_options.task_timeout_ms=timeout;else execution_options.admission_timeout_ms=timeout;
            }
            else if(option=="--member-lease-ms") {
                const auto parsed=std::from_chars(value.data(),value.data()+value.size(),member_lease_ms);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && member_lease_ms>=500 && member_lease_ms<=3600000,"member lease must be 500..3600000 ms");
            }
            else if(option=="--consumer-lease-ms"){int lease=0;const auto parsed=std::from_chars(value.data(),value.data()+value.size(),lease);require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && lease>=2000,"consumer lease must be at least 2000 ms");consumption.lease_ms=lease;}
            else if(option=="--managed-namespace"){
                const auto equal=value.find('=');
                require(equal!=std::string::npos && equal>0,"expected PG_SCHEMA=CATALOG.NAMESPACE");
                auto schema=value.substr(0,equal),target=value.substr(equal+1);
                require(schema.size()<64 && schema.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_")==schema.npos &&
                        std::count(target.begin(),target.end(),'.')==1,"invalid managed namespace mapping");
                lemo::resolve_metadata_table(target+".probe");
                for(const auto &entry:managed_namespaces)require(entry.second!=target,"managed namespace already mapped");
                require(managed_namespaces.emplace(schema,target).second,"duplicate PG schema mapping");
            }
            else if(option=="--frontend-role"){require(!value.empty(),"empty frontend role");roles.insert(value);}
            else {
                require(option=="--shared-table" || option=="--object-table" || option=="--catalog-table" || option=="--internal-table","unknown Coordinator option; use --shared-table for local files or --object-table for exact remote URIs");
                const auto equal=value.find('=');require(equal!=std::string::npos && equal>0 && equal+1<value.size(),"expected NAME=SOURCE");
                const auto name=value.substr(0,equal),source=value.substr(equal+1);
                require(name.rfind("managed:",0)!=0,"reserved managed source prefix");
                if(option=="--shared-table"){
                    require(!catalog_tables.count(name) && !object_tables.count(name),"duplicate source");
                    tables[name].files.push_back(fs::absolute(source));
                }
                else if(option=="--object-table") {
                    require(!tables.count(name) && !catalog_tables.count(name),"duplicate source");
                    require(source.rfind("s3://",0)==0 || source.rfind("hdfs://",0)==0,"object table requires s3:// or hdfs:// URI");
                    object_tables[name].push_back(source);
                }
                else {require(!tables.count(name) && !object_tables.count(name) && catalog_tables.emplace(name,source).second,"duplicate source");if(option=="--internal-table")internal_tables.insert(name);}
            }
        }
        if(roles.empty())roles.insert("postgres");
        require(!tables.empty() || !catalog_tables.empty() || !object_tables.empty() || !managed_namespaces.empty(),"missing registered sources");
        require(catalog_tables.empty() || bool(catalog_endpoint),"Catalog tables require --catalog");
        if (master_iceberg_scan) {
            require(iceberg_metadata, "--managed-iceberg-scan master requires --metadata");
            require(fs::is_regular_file(extensions / "avro.duckdb_extension"),
                    "--managed-iceberg-scan master requires the Avro extension");
        }
        require(internal_tables.empty() || iceberg_metadata || !internal_warehouse.empty(),"legacy internal tables require --catalog and --internal-warehouse");
        std::shared_ptr<lemo::InternalTransactionCleanup> transaction_cleanup;
        if (!internal_tables.empty() && !iceberg_metadata) transaction_cleanup = std::make_shared<lemo::InternalTransactionCleanup>(*catalog_endpoint, internal_warehouse);
        const auto metadata_writes = fs::absolute(fs::path(argv[3]) / "metadata-writes").lexically_normal();
        for(auto &entry:tables)entry.second=lemo::discover_shared_parquet_table(entry.second.files,entry.first);
        for(const auto &entry:object_tables) {
            const auto &uris=entry.second;
            const bool s3=uris.front().rfind("s3://",0)==0;
            for(const auto &uri:uris)require((uri.rfind("s3://",0)==0)==s3,"mixed storage schemes within object table");
            std::unique_ptr<lemo::FileIO> io;
            if(s3)io=std::make_unique<lemo::S3FileIO>();
            else {
                const auto env=[](const char *key){const auto value=lemo::get_environment(key);return std::string(value?value:"");};
                io=std::make_unique<lemo::HdfsFileIO>(env("LEMO_STORAGE_HDFS_WEB_ENDPOINT"),env("LEMO_STORAGE_HDFS_AUTHORITY"),env("LEMO_STORAGE_HDFS_USER"));
            }
            tables.emplace(entry.first,lemo::discover_object_parquet_table(uris,*io,10000,entry.first));
        }
        const auto authorize=[roles](const std::string &principal){require(roles.count(principal),"frontend role not authorized");};
        std::shared_ptr<lemo::MetadataReadManager> read_manager;
        if(iceberg_metadata)read_manager=std::make_shared<lemo::MetadataReadManager>(*catalog_endpoint,fs::path(argv[3])/"metadata-reads");
        require(managed_namespaces.empty() || (iceberg_metadata && catalog_endpoint),"managed namespaces require --metadata");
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
        AutoRewriteScheduler::Targets registered_rewrite_tables;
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
            require(auto_rewrite.source.empty(),"automatic rewrite requires --metadata");
        }
        const bool discover_rewrite_namespaces = auto_rewrite.source.empty();
        const auto discover_rewrites =
            [registered_rewrite_tables, managed_namespaces, discover_rewrite_namespaces](lemo::MetadataClient &metadata) {
            auto targets = registered_rewrite_tables;
            if (discover_rewrite_namespaces) {
                for (const auto &mapping : managed_namespaces) {
                    const auto &name = mapping.second;
                    const auto separator = name.find('.');
                    try {
                        for (auto &table : metadata.list_tables(name.substr(0,separator),name.substr(separator+1),5000)) {
                            if (table.name.size() < 64 && !table.name.empty() &&
                                table.name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") == table.name.npos) {
                                auto source = "managed:"+mapping.first+":"+table.name;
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
                }
            }
            return targets;
        };
        const lemo::FixedSourceResolver resolve(tables, catalog_tables, catalog_endpoint, extensions,
            iceberg_metadata, internal_tables, managed_target);
        std::vector<lemo::ClusterCatalogSource> source_catalogs;
        if(iceberg_metadata)for(const auto &entry:catalog_tables)
            source_catalogs.push_back({entry.first,catalog_endpoint->str(),entry.second});
        const auto fixed_sources = [resolve,authorize,iceberg_partition_pruning,iceberg_join_partition_pruning](const lemo::NativeQuery &plan,const std::string &principal,lemo::SourceAccess access,const lemo::PlanningCheck &check_cancelled = {},const std::shared_ptr<lemo::MetadataReadScope> &scope = {},
            std::optional<lemo::MetadataIntegerEquality> delete_equality = {}, bool master_scan = false, lemo::PartitionFileSelectors *selectors = nullptr) {
                if(check_cancelled)check_cancelled();
                authorize(principal);
                auto equality = delete_equality;
                const auto per_source = master_scan && iceberg_partition_pruning ? lemo::scan_partition_domains(plan,iceberg_join_partition_pruning) :
                    lemo::ScanDomains{};
                const lemo::IcebergPartitionDomains no_partitions;
                if (!master_scan && !equality && access == lemo::SourceAccess::Read)
                    equality = lemo::fixed_source_integer_equality(plan);
                return lemo::resolve_native_sources(plan,[&](const auto &name,const auto &snapshot) {
                    const auto pruning = per_source.find(name);
                    return resolve(name,snapshot,access,scope,snapshot ? equality : std::nullopt,master_scan,
                                   pruning == per_source.end() ? no_partitions : pruning->second,
                                   iceberg_partition_pruning ? selectors : nullptr,check_cancelled);
                },check_cancelled);
            };
        auto planning_runtime=lemo::NativePlanningRuntime::create_native_safe(native_optimizer);
        std::shared_ptr<lemo::NativeReadPlanningApplication> spark_read_application;
        if (planning_engine == PlanningEngine::Spark) {
            auto context = lemo::NativeSparkContext::create_native_safe(lemo::native_read_stack_call_site_capture(),
                lemo::NativeShuffleHostOptions(false, lemo::NoExternalDriverRegistration{}, {}));
            spark_read_application = std::make_shared<lemo::NativeReadPlanningApplication>(planning_runtime, context);
        }
        const bool adaptive_coalesce = execution_options.aqe_enabled && execution_options.aqe_rules.coalesce;
        const bool source_aqe_enabled = execution_options.aqe_enabled;
        const bool source_coalesce_enabled = execution_options.aqe_rules.coalesce;
        const auto lower_with_scope = [read_manager,catalog_tables,managed_target,planning_runtime,spark_read_application,fixed_sources,strategy,native_optimizer,auto_broadcast,auto_broadcast_threshold_bytes,non_equi_broadcast_max_rows,adaptive_coalesce,source_aqe_enabled,source_coalesce_enabled,source_exchange_reuse,reuse_hash_partitioning,exchange_reuse,state_aggregates](const lemo::NativeQuery &plan,uint32_t partitions,const std::string &principal,const lemo::PlanningCheck &check_cancelled,
            std::optional<lemo::MetadataIntegerEquality> delete_equality,
            const std::vector<std::string> &rewrite_files, bool master_scan, PlanningEngine engine, lemo::PlanningJobExecutor *jobs=nullptr) {
                const auto scope=read_manager?read_manager->create():std::shared_ptr<lemo::MetadataReadScope>{};
                try {
                lemo::PartitionFileSelectors selectors;
                auto fixed=[&] { lemo::StartupTrace timing("master","query.fixed_sources");
                    return fixed_sources(plan,principal,lemo::SourceAccess::Read,check_cancelled,scope,delete_equality,master_scan,
                        engine == PlanningEngine::Spark ? nullptr : &selectors); }();
                if (!rewrite_files.empty())
                    lemo::restrict_rewrite_sources(fixed, rewrite_files);
                auto native_options=lemo::native_entry_options(strategy,native_optimizer);
                if (rewrite_files.empty()) native_options.partition_files = std::move(selectors);
                native_options.single_source_partition = !rewrite_files.empty();
                native_options.runtime=planning_runtime;
                native_options.auto_broadcast=auto_broadcast;
                native_options.state_aggregates=state_aggregates;
                native_options.reuse_hash_partitioning=reuse_hash_partitioning;
                native_options.exchange_reuse=exchange_reuse;
                native_options.adaptive_coalesce=adaptive_coalesce;
                native_options.auto_broadcast_threshold_bytes=auto_broadcast_threshold_bytes;
                native_options.non_equi_broadcast_max_rows=non_equi_broadcast_max_rows;
                check_cancelled();
                auto compiled = [&]() -> lemo::CompiledQuery {
                    if (engine == PlanningEngine::DuckDB)
                        return lemo::compile_native_query(plan, fixed, partitions, native_options);
                    if (!spark_read_application)
                        throw lemo::ClusterQueryError("0A000", "Spark read planning application is unavailable");
                    if (delete_equality || !rewrite_files.empty())
                        throw lemo::ClusterQueryError("0A000", "Spark planning engine is limited to read SELECT requests");
                    auto preparation = lemo::prepare_native_read_query(
                        plan, partitions, native_options, source_aqe_enabled, source_coalesce_enabled, source_exchange_reuse);
                    auto fixed_jobs = lemo::bind_metadata_read_jobs(jobs, read_manager.get(), fixed,
                        [&](const std::string &name) {
                            const auto dynamic = managed_target(name);
                            const auto named = catalog_tables.find(name);
                            require(dynamic || named != catalog_tables.end(),
                                "fixed read has no registered metadata table binding");
                            return lemo::resolve_metadata_table(dynamic ? *dynamic : named->second);
                        });
                    auto lowered = spark_read_application->compile(plan, std::move(fixed), std::move(preparation.conf),
                        std::move(preparation.configure), preparation.identity, preparation.session, check_cancelled,
                        plan.native_blocks.at(plan.native_root - 1).output_schema,fixed_jobs?&*fixed_jobs:nullptr);
                    return std::move(lowered.query);
                }();
                compiled.lifecycle=scope;return compiled;
                } catch(...) {if(scope)try {scope->finish(false);}catch(...) {}throw;}
            };
        const auto lower_duckdb = [lower_with_scope,master_iceberg_scan](const auto &query, uint32_t partitions, const std::string &principal,
            const lemo::PlanningCheck &check_cancelled) {
            return lower_with_scope(query, partitions, principal, check_cancelled, std::nullopt, {},master_iceberg_scan,PlanningEngine::DuckDB);
        };
        const auto lower = [lower_with_scope,master_iceberg_scan,planning_engine](const auto &query, uint32_t partitions, const std::string &principal,
            const lemo::PlanningCheck &check_cancelled) {
            return lower_with_scope(query, partitions, principal, check_cancelled, std::nullopt, {},master_iceberg_scan,planning_engine);
        };
        lemo::ClusterQueryService service(bind,advertise,argv[3],execution_options,member_lease_ms,
            lower,consumption,[resolve,authorize](const std::vector<std::string> &names,const std::string &principal) {
                authorize(principal);std::vector<lemo::SourceBinding> bindings;
                for(const auto &name:names)bindings.push_back(lemo::source_binding(name,resolve(name,{},lemo::SourceAccess::Describe)));
                return bindings;
            },std::move(source_catalogs),
            [lower_duckdb,lower_with_scope,planning_runtime,authorize,internal_tables,catalog_tables,catalog_endpoint,internal_warehouse,transaction_cleanup,iceberg_metadata,metadata_writes,internal_target]
            (const lemo::StatementPlan &statement,uint32_t partitions,const std::string &principal,const std::string &operation,bool pg_receipt,const lemo::PlanningCheck &check_cancelled) {
                check_cancelled();authorize(principal);lemo::validate_statement(statement);
                const auto &target=*statement.insert_target;
                if (!iceberg_metadata && (pg_receipt || statement.cow_delete || !statement.rewrite_files.empty()))
                    throw lemo::ClusterQueryError("0A000", "client write operation requires managed Iceberg");
                if(!iceberg_metadata && (!statement.overwrite_partitions.empty() || statement.overwrite_scope))
                    throw lemo::ClusterQueryError("0A000","partition overwrite requires a managed Iceberg table");
                if(!iceberg_metadata && !internal_tables.count(target.source_name))throw lemo::ClusterQueryError("0A000","INSERT target is not a registered internal table");
                if (iceberg_metadata) {
                    lemo::MetadataClient client(*catalog_endpoint);
                    if (pg_receipt) {
                        lemo::wire::WriteReceiptResponse receipt;
                        require(receipt.ParseFromString(client.lookup_write_receipt(operation)),
                            "invalid metadata write receipt response");
                        if (receipt.state() != "unknown")
                            throw lemo::ClusterQueryError("23505", "write operation already registered");
                    }
                    const auto table = internal_target(target.source_name);
                    const auto target_write = lemo::prepare_managed_iceberg_target(
                        client, table, statement, *planning_runtime, operation, pg_receipt);
                    check_cancelled();
                    auto plan = lower_with_scope(statement.query, statement.rewrite_files.empty() ? partitions : 1,
                        principal, check_cancelled, target_write.delete_equality, statement.rewrite_files,false,PlanningEngine::DuckDB);
                    const auto lifecycle=plan.lifecycle;
                    try {
                    lemo::plan_table_output(plan, target_write.schema, statement.cow_update);
                    for(auto &stage:plan.stages)if(stage.table_output) {
                        stage.table_output->destination=target_write.location + "/data/" + operation;
                        stage.table_output->identity_partition_source=target_write.partition_source;
                        const auto *table_write_backend = lemo::get_environment("LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND");
                        const bool native_table_write = table_write_backend &&
                            std::string_view(table_write_backend) == "native";
                        if ((target_write.partition_source || native_table_write) && target_write.location.rfind("hdfs://", 0) == 0)
                            stage.table_output->upload_registry = catalog_endpoint->str();
                    }
                    check_cancelled();
                    return lemo::make_cluster_metadata_write(
                        std::move(plan), *catalog_endpoint, metadata_writes, operation, target_write.make_write);
                    } catch(...) {if(lifecycle)try {lifecycle->finish(false);}catch(...) {}throw;}
                }
                lemo::CatalogClient catalog(*catalog_endpoint);
                check_cancelled();
                const auto base=catalog.load(catalog_tables.at(target.source_name),target.snapshot->catalog_revision);
                require(base.table_id==target.snapshot->table_id && base.metadata_uri==target.snapshot->metadata_uri &&
                        base.schema==target.source_schema && base.revision==target.snapshot->snapshot_id,"fixed INSERT target changed");
                check_cancelled();
                lemo::InternalTableFormat{}.plan(base,lemo::LocalFileIO{});
                check_cancelled();
                auto plan=lower_duckdb(statement.query,partitions,principal,check_cancelled);
                check_cancelled();
                lemo::plan_table_output(plan,base.schema);
                return lemo::PreparedClusterWrite{std::move(plan),
                    [base,operation,catalog_endpoint,internal_warehouse,transaction_cleanup](const std::vector<lemo::ResultManifest> &selected,const std::string &query) {
                        lemo::CatalogClient client(*catalog_endpoint);lemo::InternalTransaction tx(client,internal_warehouse);
                        lemo::InternalWrite write{operation,query,lemo::InternalWriteMode::Append,base,{}};
                        uint64_t rows=0;
                        for(const auto &m:selected){
                            require(m.outputs.size()==1,"internal INSERT requires one terminal file per Task");const auto &f=m.outputs.front();
                            require(f.rows<=UINT64_MAX-rows,"INSERT row count overflow");rows+=f.rows;
                            const auto digest=lemo::fingerprint_local_file(f.path);require(digest.bytes==f.bytes,"INSERT output changed");
                            write.selected.push_back({m.identity,{f.path.string(),f.rows,digest}});
                        }
                        try {
                            tx.prepare_for_commit(write);
                            lemo::CatalogSnapshot committed;
                            try {committed=tx.commit(operation);}
                            catch(const lemo::NetworkError &){committed=tx.commit(operation);}
                            return lemo::WriteResult{operation,committed.table_id,committed.metadata_uri,rows,committed.revision};
                        } catch(const lemo::CatalogConflict &e){transaction_cleanup->wake();throw lemo::ClusterQueryError("40001",std::string(e.what())+"; operation="+operation);}
                        catch(const std::exception &e){transaction_cleanup->wake();throw lemo::ClusterQueryError("08007",std::string("internal INSERT not confirmed; operation=")+operation+"; "+e.what());}
                    }};
            },[planning_runtime,fixed_sources](const lemo::NativeAnalysisRequest &request,const std::string &principal) {
                return lemo::analyze_native_query(request,fixed_sources(request.query,principal,lemo::SourceAccess::Describe),planning_runtime);
            },[authorize,internal_target,managed_target,catalog_endpoint,iceberg_metadata](const std::string &bytes) {
                lemo::wire::SchemaControlRequest request;require(request.ParseFromString(bytes),"invalid DDL request");authorize(request.principal());
                if(!iceberg_metadata || !catalog_endpoint)throw lemo::ClusterQueryError("0A000","DDL requires Iceberg metadata service");
                const bool drop_recovery=request.drop_table() && (request.action()=="recover" || request.action()=="ack");
                if(request.action()!="list" && !drop_recovery) {
                    if(request.has_create() && !managed_target(request.source()))
                        throw lemo::ClusterQueryError("0A000","CREATE requires a configured managed namespace");
                    auto table=internal_target(request.source());
                    request.mutable_table()->set_catalog(table.catalog);request.mutable_table()->set_ns(table.ns);request.mutable_table()->set_name(table.name);
                }
                try {
                    auto bytes=lemo::MetadataClient(*catalog_endpoint).schema_control(request.SerializeAsString());
                    lemo::wire::SchemaControlResponse response;require(response.ParseFromString(bytes),"invalid metadata DDL response");
                    for(const auto &item:response.items()) {
                        if(request.action()=="list" || (item.has_drop() && drop_recovery))continue;
                        auto table=internal_target(item.source());const auto &fixed=item.base().table();
                        if(table.catalog!=fixed.catalog() || table.ns!=fixed.ns() || table.name!=fixed.name())throw lemo::ClusterQueryError("40001","DDL source target changed");
                    }
                    return bytes;
                }catch(const lemo::MetadataError &error) {
                    const auto state=error.code==lemo::MetadataErrorCode::Conflict?"40001":error.code==lemo::MetadataErrorCode::Unsupported?"0A000":error.code==lemo::MetadataErrorCode::Validation?"22023":"08007";
                    throw lemo::ClusterQueryError(state,std::string(error.what())+"; operation="+request.operation());
                }
            },[authorize,catalog_endpoint,iceberg_metadata](const std::string &operation,const std::string &principal) {
                authorize(principal);
                if (!iceberg_metadata || !catalog_endpoint)
                    throw lemo::ClusterQueryError("0A000", "write receipt lookup requires managed Iceberg");
                return lemo::MetadataClient(*catalog_endpoint).lookup_write_receipt(operation);
            },[lower_with_scope,master_iceberg_scan,planning_engine](const lemo::NativeQuery &query,uint32_t partitions,
                    const std::string &principal,const lemo::PlanningCheck &check,lemo::PlanningJobExecutor &jobs) {
                return lower_with_scope(query,partitions,principal,check,std::nullopt,{},master_iceberg_scan,planning_engine,&jobs);
            });
        struct StopReads {std::shared_ptr<lemo::MetadataReadManager> manager;~StopReads(){if(manager)manager->stop();}} stop_reads{read_manager};
        if(read_manager)read_manager->activate([&service](const lemo::SchedulingWorker &worker,const std::string &query,std::function<void()> closed) {
            service.watch_query_drain(worker,query,std::move(closed));
        });
        std::optional<AutoRewriteScheduler> rewrite_scheduler;
        if (iceberg_metadata)
            rewrite_scheduler.emplace(std::move(auto_rewrite),discover_rewrites,internal_target,
                *catalog_endpoint,service,argv[3],read_manager);
        lemo::write_log_line(std::cout,"coordinator="+service.endpoint().str(),true);
        wait_for_stop(); return true;
    }
    if (command=="worker" || command=="join-worker") {
        require(argc>=5 && (argc-5)%2==0,"worker MASTER HOST:PORT ROOT [--worker-advertise-host HOST] [--worker-heartbeat-interval-ms MS]");
        const auto bind=bind_endpoint(argv[3]);std::string advertise=bind.host;int heartbeat_ms=10000;
        ParameterSpellings spellings("worker");
        for (int i=5;i<argc;i+=2) {
            const std::string option=spellings.parse(argv[i]),value=argv[i+1];
            if (option=="--advertise-host") advertise=value;
            else if (option=="--heartbeat-ms") {
                const auto parsed=std::from_chars(value.data(),value.data()+value.size(),heartbeat_ms);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && heartbeat_ms>=50 && heartbeat_ms<=60000,"heartbeat must be 50..60000 ms");
            } else throw std::invalid_argument("unknown Worker membership option");
        }
        auto worker = std::make_unique<lemo::WorkerServer>(bind,advertise,argv[4]);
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
        require(argc==5,"cluster-result COORDINATOR QUERY_ID NEW_FILE"); download(coordinator,status(coordinator,argv[3]),argv[4]);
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
            rewrite = preview_statement(argv[4],preview);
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
                const auto status = client.wait_query(id, 1000);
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
        require(argc>=first_option+4 && (argc-first_option)%2==0,"cluster-submit COORDINATOR --query-native-plan-file FILE --query-principal ROLE [--query-partitions N]; cluster-sql COORDINATOR NEW_JOB --query-native-plan-file FILE --query-principal ROLE");
        std::string principal; fs::path bound_path; uint32_t partitions=2;
        ParameterSpellings spellings("submit");
        for (int i=first_option;i<argc;i+=2) {
            const std::string key=spellings.parse(argv[i]),value=argv[i+1];
            if(key=="--native-query" && bound_path.empty()) bound_path=value;
            else if(key=="--principal" && principal.empty()) principal=value;
            else if (key=="--partitions") {
                const auto p=std::from_chars(value.data(),value.data()+value.size(),partitions);
                require(p.ec==std::errc{} && p.ptr==value.data()+value.size() && partitions>0 && partitions<=10000,"invalid partitions");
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
            while (true) {
                const auto current=client.wait_query(id,1000);
                if (current.state=="succeeded") { download(coordinator,status(coordinator,id),destination); break; }
                if (current.state=="failed" || current.state=="cancelled") throw std::runtime_error(current.state+": "+current.message);
            }
        }
    } else return false;
    return true;
}
