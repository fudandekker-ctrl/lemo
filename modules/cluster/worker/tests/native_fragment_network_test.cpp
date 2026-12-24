#include <spawn.h>
#include "lemo/common/rpc_trace.hpp"
#include <set>
#include <utility>
#include "../../../../tests/native_fragment_binding_fixture.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/protocol/worker_wire.hpp"
#include "transport.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include "lemo/native_planning/task.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/executor/native_plan.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/worker/task_execution.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/transport/grpc.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/storage/hdfs_writer.hpp"
#include "../../../../tests/rpc_fixture.hpp"
#include <duckdb/parser/parser.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <chrono>
#include <csignal>
#include <cerrno>
#include <cstdlib>
#include <fcntl.h>
#include <fstream>
#include <iostream>
#include <iterator>
#include <sys/wait.h>
#include <sys/resource.h>
#include <thread>
#include <unistd.h>

#ifdef LEMO_TEST_SHUFFLE_BLOOM_COST
#include "lemo/executor/detail/shuffle_experiment.hpp"
namespace lemo::executor_detail {
void validate_shuffle_experiment_trace(const std::string &mode, bool trace) {
    if (trace || (mode!="baseline" && mode!="no-bloom"))
        throw std::invalid_argument("invalid Shuffle Bloom timing mode");
}
}
#endif

extern char **environ;
namespace {
namespace fs=std::filesystem;
using namespace lemo;
using namespace std::chrono_literals;
void require(bool condition,const std::string &message) {if(!condition)throw std::runtime_error(message);}
bool terminal_diagnostic(const std::string &line) {
    return line.find("\"event\":\"attempt_diagnostic\"") != std::string::npos &&
        (line.find("\"state\":\"failed\"") != std::string::npos ||
         line.find("\"state\":\"cancelled\"") != std::string::npos ||
         line.find("\"state\":\"succeeded\"") != std::string::npos);
}
std::string diagnostic_line(const fs::path &root,const TaskIdentity &identity) {
    const auto needle="\"attempt_key\":\""+remote_task_key(identity)+"\"";
    const auto deadline=std::chrono::steady_clock::now()+5s;
    do {
        std::ifstream input(root/"logs"/"worker.log");std::string line;
        while(std::getline(input,line)) {
            if(terminal_diagnostic(line) && line.find(needle)!=std::string::npos)return line;
        }
        std::this_thread::sleep_for(10ms);
    } while(std::chrono::steady_clock::now()<deadline);
    throw std::runtime_error("Worker terminal diagnostic missing");
}
template<class Error,class F> void rejects(F action,const char *expected) {
    try {action();}
    catch(const Error &error) {const std::string message = error.what();
        if (message != expected && message.rfind(std::string(expected) + " [artifact_download ", 0) != 0)
            throw std::runtime_error(std::string("expected: ") + expected + "; actual: " + error.what());return;}
    throw std::runtime_error("invalid action accepted");
}
template<class F> void rejects_rpc(F action,const char *expected) {
    try {action();}
    catch(const RpcStatusError &error) {
        require(error.status.error_code()==grpc::StatusCode::INVALID_ARGUMENT &&
            error.status.error_message()==expected,"RPC rejected for an unexpected reason");return;
    }
    throw std::runtime_error("invalid RPC accepted");
}
StorageSchema columns() {return {{1,"k",{},true},{2,"v",{},true},{3,"unused",{StorageTypeId::Varchar,0,0},true}};}
NativeTaskSource source(std::string identity="source@11") {return {1,std::move(identity),columns()};}
NativeTaskFragment compile(const std::string &sql,const std::vector<NativeTaskSource> &sources,StorageSchema output,
        const std::string &dialect = "", bool null_on_zero = false) {
    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
    if (!dialect.empty()) {
        auto configured=connection.Query("SET SESSION dialect_compatibility_mode="+sql_string(dialect));
        require(configured && !configured->HasError(),"native dialect fixture setup failed");
    }
    if (null_on_zero) {
        auto configured=connection.Query("SET SESSION error_on_division_by_zero=false");
        require(configured && !configured->HasError(),"native division fixture setup failed");
    }
    for(const auto &item:sources) {
        NativeFragmentSource input{item.port,item.identity,{},{}};
        // This fixture uses only BIGINT/VARCHAR. Production conversion is in the bridge.
        for(const auto &field:item.schema) {
            input.names.push_back(field.name);
            input.types.push_back(field.type.kind==StorageTypeId::Varchar?duckdb::LogicalType::VARCHAR:duckdb::LogicalType::BIGINT);
        }
        register_native_fragment_source(connection,input);
    }
    duckdb::Parser parser(*connection.context);parser.ParseQuery(sql);
    auto plan=lemo::test::bind_fragment(connection,std::move(parser.statements.at(0)));
    return native_task_fragment(serialize_native_fragment(connection,plan),sources,std::move(output));
}
struct Worker {
    pid_t pid=-1;
    fs::path root;
    Endpoint endpoint;
    std::string incarnation;
    Worker(const fs::path &executable,fs::path directory,uint64_t memory_bytes=8*1024*1024, bool local_reads=true,
            const std::string &experiment={}):root(std::move(directory)) {
        fs::create_directories(root);
        std::vector<std::string> arguments{executable.string(),"--worker",root.string(),std::to_string(memory_bytes),local_reads?"1":"0"};
        if (!experiment.empty()) arguments.push_back(experiment);
        std::vector<char *> argv;for(auto &argument:arguments)argv.push_back(argument.data());argv.push_back(nullptr);
        posix_spawn_file_actions_t actions;posix_spawn_file_actions_init(&actions);
        posix_spawn_file_actions_addopen(&actions,STDOUT_FILENO,(root/"worker.log").c_str(),O_WRONLY|O_CREAT|O_TRUNC,0600);
        posix_spawn_file_actions_adddup2(&actions,STDOUT_FILENO,STDERR_FILENO);
        const int status=posix_spawn(&pid,executable.c_str(),&actions,nullptr,argv.data(),environ);
        posix_spawn_file_actions_destroy(&actions);
        require(status==0,"cannot start native Worker process");
        try {
            const auto deadline=std::chrono::steady_clock::now()+10s;
            while(std::chrono::steady_clock::now()<deadline) {
                std::ifstream ready(root/"ready");std::string address;
                if(ready>>address>>incarnation) {
                    endpoint=Endpoint::parse(address);
                    if(NetworkClient(endpoint).health()==incarnation)return;
                }
                std::this_thread::sleep_for(10ms);
            }
            throw std::runtime_error("native Worker did not become ready");
        } catch(...) {stop();throw;}
    }
    void stop() {
        if(pid<=0)return;
        kill(pid,SIGKILL);while(waitpid(pid,nullptr,0)<0 && errno==EINTR){}pid=-1;
    }
    ~Worker(){stop();}
};
RemoteTask task(const fs::path &root,std::string query,uint32_t stage,NativeTaskFragment fragment,
    std::vector<TaskInput> inputs,std::vector<RemoteFile> files) {
    RemoteTask result;result.spec.identity={std::move(query),stage,0,0};
    result.spec.native_fragment=std::move(fragment);result.spec.inputs=std::move(inputs);result.files=std::move(files);
    result.spec.output_directory=root/("requested-"+std::to_string(stage));
    TaskInputPort port;port.port=1;
    for(uint32_t i=0;i<result.spec.inputs.size();++i)port.inputs.push_back(i);
    result.spec.input_ports={port};result.spec.output_ports={{0,OutputLayout::Single,1,0,0}};
    return result;
}
RemoteStatus await(const Worker &worker,const TaskIdentity &identity,bool running=false) {
    NetworkClient client(worker.endpoint,1000);
    const auto deadline=std::chrono::steady_clock::now()+15s;
    while(std::chrono::steady_clock::now()<deadline) {
        auto status=client.status(worker.incarnation,identity);
        if(status.state!="queued" && status.state!="running")return status;
        if(running && status.state=="running")return status;
#ifdef LEMO_TEST_SHUFFLE_BLOOM_COST
        std::this_thread::sleep_for(250us);
#else
        std::this_thread::sleep_for(5ms);
#endif
    }
    throw std::runtime_error("native Worker task deadline");
}
ResultManifest success(const Worker &worker,const RemoteTask &request) {
    auto status=await(worker,request.spec.identity);
    require(status.state=="succeeded" && status.result.has_value(),"native task failed: "+status.state+" "+status.detail());
    validate_result_layout(request.spec,*status.result);
    require(status.executions==1,"native attempt executed more than once");
    return *status.result;
}
std::string key(const ResultManifest &result) {
    return remote_task_key(result.identity)+output_suffix(result.outputs.at(0).port,result.outputs.at(0).partition);
}
int64_t scalar(DuckDBExecutor &executor,const std::string &sql) {
    int64_t result=-1;
    executor.query(sql,[&](duckdb_data_chunk chunk) {
        result=reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0,0).GetValue<int64_t>();return true;
    });
    return result;
}
void native_writer_receipts(const fs::path &root, DuckDBExecutor &executor) {
    uint32_t stage = 0;
    for (auto mode : {PartitionWriteMode::Immediate, PartitionWriteMode::Buffered}) {
        for (bool empty : {false, true}) {
            auto fragment = compile("SELECT 42::BIGINT AS k" + std::string(empty ? " WHERE false" : ""),
                {}, {{1,"k",{},false}});
            auto request = task(root,"native-writer-receipt",stage++,std::move(fragment),{},{});
            request.spec.input_ports.clear();
            std::vector<std::string> hashes{"stale receipt"};
            execute_task(request.spec,&executor,mode,&hashes);
            const auto result = accept_result(request.spec);
            require(hashes.size()==result.outputs.size(),"native writer receipt was not propagated");
            for (size_t i=0;i<hashes.size();++i) {
                const auto actual = fingerprint_local_file(result.outputs[i].path);
                require(actual.bytes==result.outputs[i].bytes && actual.sha256==hashes[i],
                    "native writer receipt differs from closed Parquet bytes");
                require(result.outputs[i].rows==(empty ? 0u : 1u),"native receipt fixture row count changed");
            }
        }
    }
}
void managed_integer_writer(const fs::path &root, DuckDBExecutor &executor) {
    const LogicalSchema logical{{1,"tiny",{LogicalTypeId::TinyInt},true},
        {2,"small",{LogicalTypeId::SmallInt},true},{3,"u8",{LogicalTypeId::UTinyInt},true},
        {4,"u16",{LogicalTypeId::USmallInt},true},{5,"u32",{LogicalTypeId::UInteger},true},
        {6,"u64",{LogicalTypeId::UBigInt},true}};
    auto fragment = compile("SELECT a::TINYINT tiny,b::SMALLINT small,c::UTINYINT u8,"
        "d::USMALLINT u16,e::UINTEGER u32,f::UBIGINT u64 FROM (VALUES "
        "(-128,-32768,0,0,0,0),(127,32767,255,65535,4294967295,18446744073709551615),"
        "(NULL,NULL,NULL,NULL,NULL,NULL)) t(a,b,c,d,e,f)", {}, scalar_storage_schema(logical));
    auto request = task(root,"managed-integer-writer",90,std::move(fragment),{},{});
    request.spec.input_ports.clear();
    request.spec.table_output = TableOutput{0,logical,(root/"managed-table/data/op").string()};
    execute_task(request.spec,&executor);
    const auto result = accept_result(request.spec);
    require(result.outputs.size()==1 && result.outputs.front().rows==3,"managed integer writer lost rows");
    const auto &file=result.outputs.front();
    const auto location=file.uri.rfind("file://",0)==0 ? file.uri.substr(7) : file.uri;
    require(scalar(executor,"SELECT count(*) FROM read_parquet("+sql_string(location)+") WHERE "
        "tiny=-128 AND small=-32768 AND u8=0 AND u16=0 AND u32=0 AND u64=0")==1,
        "managed integer writer lost minimum values");
    require(scalar(executor,"SELECT count(*) FROM read_parquet("+sql_string(location)+") WHERE "
        "tiny=127 AND small=32767 AND u8=255 AND u16=65535 AND u32=4294967295 AND "
        "u64=18446744073709551615::DECIMAL(20,0)")==1,"managed integer writer lost maximum values");
    require(scalar(executor,"SELECT count(*) FROM read_parquet("+sql_string(location)+") WHERE "
        "tiny IS NULL AND small IS NULL AND u8 IS NULL AND u16 IS NULL AND u32 IS NULL AND u64 IS NULL")==1,
        "managed integer writer lost NULLs");
    require(scalar(executor,"SELECT count(*) FROM parquet_schema("+sql_string(location)+") WHERE "
        "(name IN ('tiny','small','u8','u16') AND type='INT32') OR (name='u32' AND type='INT64') "
        "OR (name='u64' AND logical_type LIKE '%DecimalType%')")==6,
        "managed integer writer did not use standard storage domains");
}

void preserved_copy_rejections(const fs::path &root,DuckDBExecutor &executor) {
    const auto input=root/"preserved-source.parquet";
    executor.query("COPY (SELECT 1::BIGINT k,2::BIGINT v,'a'::VARCHAR unused) TO "+
        sql_string(input.string())+" (FORMAT PARQUET, FIELD_IDS {k:1,v:2,unused:3})");
    uint32_t stage=91;
    for (const std::string sql : {"SELECT k,v,unused FROM lemo_fragment_input_1() WHERE k>0",
            "SELECT v AS k,k AS v,unused FROM lemo_fragment_input_1()"}) {
        auto fragment=compile(sql,{source()},columns());
        auto request=task(root,"preserved-rejection",stage++,std::move(fragment),
            {{{},0,"file://"+input.string()}},{{}});
        request.spec.inputs.front().parquet_read_schema=columns();
        request.spec.table_output=TableOutput{0,logical_scalar_schema(columns()),(root/"preserved-table/data/op").string()};
        request.spec.table_output->storage_schema=columns();
        request.spec.table_output->preserve_input_file=true;
        bool rejected=false;
        try {execute_task(request.spec,&executor);}
        catch(const std::exception &error) {rejected=std::string(error.what()).find("preserved import cannot")!=std::string::npos;}
        require(rejected,"preserved import skipped a filter or column reorder");
        require(!fs::exists(root/"preserved-table/data/op"),"invalid preserved computation published table bytes");
    }
}

void cancel_before_launch_contract(NetworkClient &client,const Worker &worker,const RemoteTask &produce) {
    auto pre_cancelled=produce;pre_cancelled.spec.identity.stage_id=31;
    require(client.cancel(worker.incarnation,pre_cancelled.spec.identity),"early Task cancellation was dropped");
    client.submit(worker.incarnation,pre_cancelled);
    const auto cancelled_before_launch=await(worker,pre_cancelled.spec.identity);
    require(cancelled_before_launch.state=="cancelled" && cancelled_before_launch.executions==0 && !cancelled_before_launch.result,
        "cancel-before-launch executed or published the Attempt");
}

enum class Probe { Full, Missing, Present, Outside };
#ifdef LEMO_SHUFFLE_READER_DIAGNOSTICS
void check_shuffle_reader(const fs::path &path, bool bloom, Probe probe) {
    const bool missing = probe==Probe::Missing;
    const bool in_range = missing || probe==Probe::Present;
    const bool outside = probe==Probe::Outside;
    std::ifstream log(path);
    uint64_t readers = 0, checks = 0, present = 0, rejected = 0, stats_checks = 0, stats_rejects = 0, dictionaries = 0;
    for (std::string line; std::getline(log,line);) {
        if (line.find("\"event\":\"parquet_reader_timing\"")==line.npos ||
            line.find("\"input_path\":\"lemo-shuffle://")==line.npos) continue;
        const auto count = [&](const std::string &field) {
            const auto key = "\"" + field + "\":";
            const auto offset = line.find(key);
            require(offset!=line.npos, "missing Parquet reader counter " + field);
            return std::stoull(line.substr(offset + key.size()));
        };
        ++readers;
        checks += count("bloom_checks");
        present += count("bloom_present");
        rejected += count("bloom_rejects");
        stats_checks += count("stats_checks");
        stats_rejects += count("stats_rejects");
        dictionaries += count("dictionary_reads");
        std::cout << line << '\n';
    }
    require(readers>0, "missing remote Shuffle reader evidence");
    require(checks==uint64_t(in_range) && present==uint64_t(in_range && bloom) &&
            rejected==uint64_t(missing && bloom), "unexpected Shuffle Bloom probe or exclusion");
    require(stats_checks==uint64_t(in_range) && stats_rejects==0, "unexpected Shuffle statistics pruning");
    require(dictionaries==uint64_t(!outside && !(missing && bloom)), "unexpected Shuffle dictionary read");
}
#endif

// One remote reader per predicate keeps the diagnostic counters attributable
// even when Parquet binds a metadata-only reader before the actual scan.
void shuffle_bloom_contract(const fs::path &executable, const fs::path &root, DuckDBExecutor &oracle) {
    const StorageSchema schema{{1,"k",{},true}};
    const auto source_path = root / "even.parquet";
    const std::string values = "SELECT (i%256)*2 AS k FROM range(8192) t(i)";
    oracle.query("COPY (" + values + ") TO " + sql_string(source_path.string()) + " (FORMAT PARQUET)");
    for (const std::string mode : {"baseline", "no-bloom"}) {
        const auto folder = root / mode;
        Worker writer(executable, folder / "writer", 8*1024*1024, true, mode);
        NetworkClient left(writer.endpoint, 5000);
        RpcTraceContext trace("00-1234567890abcdef1234567890abcdef-1234567890abcdef-01");
        auto map = task(folder, mode, 0, compile("SELECT k FROM lemo_fragment_input_1()",
            {{1,"even@1",schema}},schema), {{{},0,"file://"+source_path.string()}}, {{}});
        map.spec.output_ports = {{0,OutputLayout::Hash,1,0,1}};
        if (mode=="no-bloom") {
            Worker untraced(executable, folder/"untraced", 8*1024*1024, true, "untraced-no-bloom");
            RpcTraceContext off("00-1234567890abcdef1234567890abcdef-1234567890abcdef-00");
            NetworkClient(untraced.endpoint,5000).submit(untraced.incarnation,map);
            const auto refused = await(untraced,map.spec.identity);
            require(refused.state=="failed" && !refused.result &&
                    refused.detail().find("Shuffle Parquet experiment requires query trace")!=std::string::npos,
                    "non-timing Worker accepted untraced experiment: "+refused.detail());
        }
        left.submit(writer.incarnation,map);
        const auto produced = success(writer,map);
        const auto &file = produced.outputs.at(0);
        const auto digest = left.output_hashes(writer.incarnation,produced).at(0);
        const auto block = folder / "block.parquet";
        left.download(key(produced),file.bytes,block);
        const auto path = sql_string(block.string());
        require(scalar(oracle,"SELECT count(*) FROM parquet_metadata("+path+") WHERE dictionary_page_offset IS NOT NULL "
            "AND stats_min_value='0' AND stats_max_value='510' AND row_group_num_rows=8192 AND "
            "bloom_filter_offset IS "+(mode=="baseline"?"NOT NULL":"NULL"))==1,"unexpected Shuffle metadata");
        if (mode=="baseline")
            require(scalar(oracle,"SELECT count(*) FROM parquet_bloom_probe("+path+",'k','201') "
                "WHERE bloom_filter_excludes")==1,"absent in-range key not excluded by stored Bloom");
        uint32_t stage = 0;
        for (auto probe : {Probe::Full, Probe::Missing, Probe::Present, Probe::Outside}) {
            const std::string predicate = probe==Probe::Full ? "" : probe==Probe::Missing ? " WHERE k=201" :
                                          probe==Probe::Present ? " WHERE k=200" : " WHERE k=512";
            const auto dir = folder / std::to_string(++stage);
            Worker reader(executable, dir, 8*1024*1024, false, "baseline");
            NetworkClient right(reader.endpoint,5000);
            auto reduce = task(dir,mode,stage,compile("SELECT k FROM lemo_fragment_input_1()"+predicate,
                {{1,"selected@1",schema}},schema),{{file.path,file.bytes}},
                {{writer.endpoint,key(produced),file.bytes,{},{},InputOrigin::ExchangeOutput}});
            reduce.input_sha256.emplace(0,digest);
            right.submit(reader.incarnation,reduce);
            const auto result = success(reader,reduce);
            const auto output = dir / "result.parquet";
            right.download(key(result),result.outputs.at(0).bytes,output);
            require(scalar(oracle,"WITH expected AS (SELECT * FROM ("+values+") src"+predicate+
                "), actual AS (SELECT * FROM read_parquet("+sql_string(output.string())+
                ")) SELECT count(*) FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL "
                "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) diffs")==0,"Shuffle Bloom result changed");
            std::cout << "SHUFFLE_BLOOM mode=" << mode << " stage=" << stage << " rows=" << result.outputs.at(0).rows << '\n';
#ifdef LEMO_SHUFFLE_READER_DIAGNOSTICS
            check_shuffle_reader(dir/"worker.log", mode=="baseline", probe);
#endif
        }
    }
}

#ifdef LEMO_TEST_SHUFFLE_BLOOM_COST
#include "shuffle_bloom_cost.inc"
#endif

void run(const fs::path &executable,const fs::path &root,bool cancel_only) {
    if (cancel_only) {
        Worker worker(executable,root/"worker");
        NetworkClient client(worker.endpoint,1000);
        auto fragment=compile("SELECT 42::BIGINT AS k",{},{{1,"k",{},false}});
        auto request=task(root,"cancel-before-launch",31,std::move(fragment),{},{});
        request.spec.input_ports.clear();
        cancel_before_launch_contract(client,worker,request);
        auto healthy=request;
        healthy.spec.identity.stage_id=32;
        client.submit(worker.incarnation,healthy);
        const auto result=success(worker,healthy);
        require(result.outputs.size()==1 && result.outputs.front().rows==1,
            "pre-cancellation damaged an unrelated runnable Attempt");
        const auto deadline=std::chrono::steady_clock::now()+5s;
        while(!client.close_query(worker.incarnation,request.spec.identity.query_id)) {
            require(std::chrono::steady_clock::now()<deadline,"pre-cancelled query did not close/drain");
            std::this_thread::sleep_for(10ms);
        }
        bool closed=false;
        try {client.submit(worker.incarnation,request);}
        catch(const RpcStatusError &error) {
            closed=error.status.error_code()==grpc::StatusCode::INVALID_ARGUMENT &&
                error.status.error_message()=="network protocol: query is closed";
        }
        require(closed,"closed query did not reject submission with its query fence");
        require(client.health()==worker.incarnation,"Worker became unavailable after query close");
        return;
    }
    DuckDBExecutor oracle((root/"oracle-spill").string());
    native_writer_receipts(root,oracle);
    managed_integer_writer(root,oracle);
    preserved_copy_rejections(root,oracle);
    const auto a=root/"source-a.parquet",b=root/"source-b.parquet";
    for(size_t i=0;i<2;++i) {
        const auto path=i?b:a;
        oracle.query("COPY (SELECT CASE WHEN i%13=0 THEN NULL ELSE i END::BIGINT k,"
            "CASE WHEN i%11=0 THEN NULL ELSE i*3 END::BIGINT v,'row-'||i::VARCHAR AS unused "
            "FROM range("+std::to_string(i*6000)+","+std::to_string((i+1)*6000)+") t(i) "
            "UNION ALL SELECT 2::BIGINT,6::BIGINT,'row-2') TO "+sql_string(path.string())+" (FORMAT PARQUET)");
    }
    Worker first(executable,root/"first"),second(executable,root/"second",8*1024*1024,false);
    NetworkClient left(first.endpoint,1000),right(second.endpoint,1000);
    require(left.inventory(first.incarnation).task_protocol==WorkerInventory{}.task_protocol && right.inventory(second.incarnation).task_protocol==WorkerInventory{}.task_protocol,
        "native capability missing");
    auto producer=compile("SELECT k,v+1 AS v,upper(unused) AS unused FROM lemo_fragment_input_1() WHERE k%2=0 OR k IS NULL",
        {source()},columns());
    {
        auto metrics=std::make_shared<NativeFilePreparation>();
        NativeFileInput input{1,{a.string(),b.string()},false,{}};input.preparation=metrics;
        uint64_t rows=0;
        oracle.query(DuckDBPlan{[&](duckdb::Connection &connection) {
            return restore_native_task(connection,producer,{input});
        }},[&](duckdb_data_chunk batch){rows+=duckdb_data_chunk_get_size(batch);return true;});
        require(rows>0 && metrics->binds==1 && metrics->schema_reads==2,
            "ordinary collection rebound files or skipped full-schema checks");
        std::cout<<"MEASURE ordinary_prepare logical_files=2 binds="<<metrics->binds<<" schema_reads="<<metrics->schema_reads<<'\n';
    }
    {
        const auto ordered = root / "repeated-port.parquet";
        oracle.query("COPY (SELECT i AS k, i * 3 AS v, 'row-' || i::VARCHAR AS unused "
            "FROM range(5) t(i) ORDER BY i) TO " + sql_string(ordered.string()) + " (FORMAT PARQUET)");
        auto repeated = compile("SELECT a.k AS ak, b.k AS bk FROM lemo_fragment_input_1() a "
            "CROSS JOIN lemo_fragment_input_1() b", {source()}, {{1,"ak",{},true},{2,"bk",{},true}});
        NativeFileInput input{1, {ordered.string()}, false, {ParquetReadRange{1,4}}};
        input.preparation = std::make_shared<NativeFilePreparation>();
        std::multiset<std::pair<int64_t, int64_t>> actual, expected;
        for (int64_t left_key = 1; left_key <= 3; ++left_key)
            for (int64_t right_key = 1; right_key <= 3; ++right_key)
                expected.emplace(left_key, right_key);
        oracle.query(DuckDBPlan{[&](duckdb::Connection &connection) {
            return restore_native_task(connection, repeated, {input});
        }}, [&](duckdb_data_chunk batch) {
            auto &chunk = *reinterpret_cast<duckdb::DataChunk *>(batch);
            for (idx_t row = 0; row < chunk.size(); ++row)
                actual.emplace(chunk.GetValue(0, row).GetValue<int64_t>(), chunk.GetValue(1, row).GetValue<int64_t>());
            return true;
        });
        require(actual == expected && input.preparation->binds == 1,
            "repeated file port lost independent range scans or rebound the input");
    }
    auto produce=task(root,"native-network",0,producer,{{{},0,"file://"+a.string()},{ {},0,"file://"+b.string()}},{{},{}});
    if (!native_hdfs_writer_available()) {
        auto write = produce;
        write.spec.identity.query_id = "no-native-hdfs-writer";
        write.spec.table_output = TableOutput{0, logical_scalar_schema(columns()), "hdfs://warehouse/tables/example/data/op-1",
            0, "127.0.0.1:1"};
        bool rejected = false;
        try {
            left.submit(first.incarnation, write);
        } catch (const std::exception &error) {
            rejected = std::string_view(error.what()) == "native HDFS table writer is not built";
        }
        require(rejected, "Worker must reject missing writer capability at submission");
        require(left.inventory(first.incarnation).active_attempts.empty(),
            "missing native HDFS writer created an active Attempt");
    }
    for (uint32_t old_protocol : {5u,6u}) {
        NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-worker");
        WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
            require(command==worker_rpc::inventory_command,"native task sent to an old Worker");
            return RpcResponse{0,"LEMO_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" "+std::to_string(old_protocol)+" 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
        });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");
        bool rejected=false;
        try {validate_task_spec(produce.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),produce);}
        catch(const WorkerCapabilityError &){rejected=true;}
        require(rejected,"old Worker accepted a native fragment");
        std::atomic<unsigned> completed{0}, acquired{0};
        auto pending = NetworkClient(old.endpoint()).submit_async(old.incarnation(), produce,
            [&] { ++acquired; return std::make_shared<int>(1); }, [&] { ++completed; });
        rejected = false;
        try { (void)pending.get(); } catch (const WorkerCapabilityError &) { rejected = true; }
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!completed && std::chrono::steady_clock::now() < deadline) std::this_thread::yield();
        require(rejected && completed == 1 && acquired == 0,
            "async native capability rejection lost completion or acquired dispatch");
    }
    {
        NetworkServer busy({"127.0.0.1",0},"127.0.0.1",root/"inventory-busy-worker");
        WorkerFixture busy_rpc(busy,[](uint8_t command,const std::string &) {
            require(command==worker_rpc::inventory_command,"busy Inventory dispatched native SubmitTask");
            return RpcResponse{3,"inventory temporarily busy"};
        });
        busy.start();
        std::atomic<unsigned> completed{0}, acquired{0};
        auto pending = NetworkClient(busy.endpoint()).submit_async(busy.incarnation(), produce,
            [&] { ++acquired; return std::make_shared<int>(1); }, [&] { ++completed; });
        const auto outcome = pending.get();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!completed && std::chrono::steady_clock::now() < deadline) std::this_thread::yield();
        require(outcome == 1 && completed == 1 && acquired == 0,
            "busy native Inventory lost retryable outcome or acquired dispatch");
    }
    left.submit(first.incarnation,produce);left.submit(first.incarnation,produce);
    auto forged=produce;forged.spec.identity.stage_id=8;
    forged.spec.native_fragment->partitioning.scope=NativePartitionScope::Single;
    left.submit(first.incarnation,forged);
    auto rejected_contract=await(first,forged.spec.identity);
    require(rejected_contract.state=="failed" && !rejected_contract.result,
        "Worker accepted partition metadata inconsistent with native payload");
    auto produced=success(first,produce);
    require(produced.outputs[0].rows>2048,"native producer did not cross chunk boundaries");
    auto conflicting=produce;conflicting.spec.native_fragment->sources[0].identity="another-identity";
    rejects_rpc([&]{left.submit(first.incarnation,conflicting);},"network protocol: same attempt submitted with different payload");
    {
        auto regional=produce;regional.spec.identity.stage_id=70;
        const auto leaf=*regional.spec.native_fragment;
        NativeExecutionRegionNode node;node.identity=1;node.fragment=leaf;
        for(const auto &input:leaf.sources)node.inputs.push_back({input.port,0,input.port,{}});
        regional.spec.native_fragment=make_native_region_base({{node},{{0,1}}},leaf.sources)->fragment();
        // Bypass client validation to exercise the actual Worker ingress fence.
        auto stub=wire::Worker::NewStub(grpc::CreateChannel(first.endpoint.str(),grpc::InsecureChannelCredentials()));
        for(unsigned version:{0u,1u,2u}) {
            auto rejected=regional;rejected.spec.identity.query_id="invalid-region-version-"+std::to_string(version);
            wire::SubmitTaskRequest request;request.set_incarnation(first.incarnation);
            *request.mutable_task()=protobuf::to_wire(rejected);
            request.mutable_task()->mutable_spec()->mutable_native_fragment()->set_payload(
                "LEMO_REGION "+std::to_string(version)+"\n");
            grpc::ClientContext context;context.set_deadline(std::chrono::system_clock::now()+std::chrono::seconds(2));
            wire::Ack reply;const auto status=stub->SubmitTask(&context,request,&reply);
            require(status.error_code()==grpc::StatusCode::INVALID_ARGUMENT &&
                status.error_message().find("Region version")!=std::string::npos,
                "Worker admitted an invalid Region version");
            require(left.inventory(first.incarnation).active_attempts.empty(),"invalid Region version created an active Attempt");
        }
        regional.spec.sparse_shuffle=true;
        left.submit(first.incarnation,regional);
        const auto result=success(first,regional);
        const auto original_file=root/"admission-original.parquet",wrapped_file=root/"admission-region.parquet";
        left.download(key(produced),produced.outputs[0].bytes,original_file);
        left.download(key(result),result.outputs[0].bytes,wrapped_file);
        const auto original="SELECT * FROM read_parquet("+sql_string(original_file.string())+")";
        const auto wrapped="SELECT * FROM read_parquet("+sql_string(wrapped_file.string())+")";
        int64_t differences=-1;
        oracle.query("SELECT count(*) FROM (("+original+" EXCEPT ALL "+wrapped+") UNION ALL ("+
            wrapped+" EXCEPT ALL "+original+")) d",[&](duckdb_data_chunk batch) {
            differences=*static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(batch,0)));return true;
        });
        require(differences==0,"admission base changed region result bag/NULLs/duplicates");
        auto shared=regional;shared.spec.computation_base=make_task_computation_base(*shared.spec.native_fragment);
        shared.spec.native_fragment.reset();
        left.submit(first.incarnation,shared);success(first,shared);
        auto changed=regional;changed.spec.inputs.front().uri="file://"+b.string();
        rejects_rpc([&]{left.submit(first.incarnation,changed);},"network protocol: same attempt submitted with different payload");
        auto invalid=regional;invalid.spec.identity.stage_id=71;invalid.spec.input_ports[0].inputs.push_back(10000);
        rejects<std::runtime_error>([&]{left.submit(first.incarnation,invalid);},"task protocol: native input coverage/overlap");
        const auto replay=left.status(first.incarnation,regional.spec.identity);
        require(replay.state=="succeeded" && replay.executions==1,"region replay or rejection restarted the Attempt");
    }
    auto intermediate=source("selected-stage-0@attempt-0");
    const StorageSchema output{{1,"renamed",{},true},{2,"v",{},true},{3,"unused",{StorageTypeId::Varchar,0,0},true}};
    auto consumer=compile("SELECT k AS renamed,v,unused FROM lemo_fragment_input_1() WHERE v IS NOT NULL ORDER BY renamed NULLS FIRST",
        {intermediate},output);
    const auto &file=produced.outputs[0];
    auto consume=task(root,"native-network",1,consumer,{{file.path,file.bytes}},
        {{first.endpoint,key(produced),file.bytes,{},{},InputOrigin::ExchangeOutput}});
    const auto produced_hashes=left.output_hashes(first.incarnation,produced);
    require(produced_hashes.size()==produced.outputs.size() && produced.outputs.size()==1,
        "selected native producer metadata coverage mismatch");
    consume.input_sha256.emplace(0,produced_hashes[0]);
    auto local_consume=consume;local_consume.spec.identity.stage_id=29;
    const auto before_local=left.stats().files_sent;
    left.submit(first.incarnation,local_consume);auto local_result=success(first,local_consume);
    require(left.stats().files_sent==before_local,"same-Worker Shuffle input went through artifact Download");
    right.submit(second.incarnation,consume);auto consumed=success(second,consume);
    require(local_result.outputs[0].rows==consumed.outputs[0].rows,"local and remote Shuffle row counts differ");
    const auto local_file=root/"local-result.parquet";
    left.download(key(local_result),local_result.outputs[0].bytes,local_file);
    auto wrong=consumed;wrong.identity.attempt_id++;
    rejects<std::runtime_error>([&]{validate_result_layout(consume.spec,wrong);},"task protocol: result identity mismatch");
    const auto downloaded=root/"result.parquet";
    right.download(key(consumed),consumed.outputs[0].bytes,downloaded);
    const auto input="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"])";
    const auto expected="SELECT k AS renamed,v+1 AS v,upper(unused) AS unused FROM "+input+
        " WHERE (k%2=0 OR k IS NULL) AND v IS NOT NULL";
    require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+sql_string(downloaded.string())+")) "
        "SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL "
        "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,"cross-Worker bag/schema result mismatch");
    require(scalar(oracle,"SELECT count(*)::BIGINT FROM ((SELECT * FROM read_parquet("+sql_string(local_file.string())+
        ") EXCEPT ALL SELECT * FROM read_parquet("+sql_string(downloaded.string())+")) UNION ALL (SELECT * FROM read_parquet("+
        sql_string(downloaded.string())+") EXCEPT ALL SELECT * FROM read_parquet("+sql_string(local_file.string())+"))) differences")==0,
        "local and remote memory Shuffle inputs changed row values");
    // Give the second Worker its own output. With local borrowing disabled it
    // must fetch the block through the transport even when it owns the file.
    auto peer_produce = produce;
    peer_produce.spec.identity.stage_id = 74;
    right.submit(second.incarnation, peer_produce);
    const auto peer_output = success(second, peer_produce);
    const auto &peer_file = peer_output.outputs.at(0);
    auto loopback = task(root, "native-network", 75, consumer, {{peer_file.path, peer_file.bytes}},
        {{second.endpoint, key(peer_output), peer_file.bytes, {}, {}, InputOrigin::ExchangeOutput}});
    loopback.input_sha256.emplace(0, right.output_hashes(second.incarnation, peer_output).at(0));
    const auto before_loopback = right.stats().files_sent;
    right.submit(second.incarnation, loopback);
    const auto loopback_result = success(second, loopback);
    require(right.stats().files_sent == before_loopback + 1, "disabled local read did not fetch exactly one block");
    const auto loopback_file = root / "loopback-result.parquet";
    right.download(key(loopback_result), loopback_result.outputs.at(0).bytes, loopback_file);
    const auto actual = "SELECT * FROM read_parquet(" + sql_string(loopback_file.string()) + ")";
    require(scalar(oracle, "SELECT count(*) FROM ((" + expected + " EXCEPT ALL " + actual +
        ") UNION ALL (" + actual + " EXCEPT ALL " + expected + ")) d") == 0,
        "disabled local read changed rows, duplicates or NULLs");
    for(const auto &path:{downloaded,local_file,loopback_file}) {
        require(scalar(oracle,"SELECT count(*) FROM (SELECT renamed,lag(renamed) OVER(ORDER BY file_row_number) previous "
            "FROM read_parquet("+sql_string(path.string())+",file_row_number=true)) ordered "
            "WHERE previous IS NOT NULL AND (renamed IS NULL OR renamed<previous)")==0,
            "native consumer lost ORDER BY renamed NULLS FIRST");
    }
    {
        // Two distinct selected artifacts (plus a repeated logical input) pass
        // through actual multi-file binding, footer validation and native scan.
        auto another=produce;another.spec.identity.stage_id=72;
        left.submit(first.incarnation,another);const auto another_result=success(first,another);
        const auto another_hashes=left.output_hashes(first.incarnation,another_result);
        const auto configured=lemo::get_environment("LEMO_WORKER_SHUFFLE_INPUT_STAGING_BYTES");
        const auto saved=configured?std::optional<std::string>{configured}:std::nullopt;
        setenv("LEMO_WORKER_SHUFFLE_INPUT_STAGING_BYTES",std::to_string(file.bytes+another_result.outputs[0].bytes).c_str(),1);
        Worker resident_worker(executable,root/"resident-input",0);NetworkClient resident(resident_worker.endpoint,1000);
        if(saved)setenv("LEMO_WORKER_SHUFFLE_INPUT_STAGING_BYTES",saved->c_str(),1);else unsetenv("LEMO_WORKER_SHUFFLE_INPUT_STAGING_BYTES");
        auto selected=consume;selected.spec.identity.stage_id=73;
        selected.spec.inputs={consume.spec.inputs[0],{another_result.outputs[0].path,another_result.outputs[0].bytes},consume.spec.inputs[0]};
        selected.files={consume.files[0],{first.endpoint,key(another_result),another_result.outputs[0].bytes,{},{},InputOrigin::ExchangeOutput},consume.files[0]};
        selected.spec.input_ports.front().inputs={0,1,2};
        selected.input_sha256={{0,produced_hashes[0]},{1,another_hashes[0]},{2,produced_hashes[0]}};
        const auto before=left.stats().files_sent;
        resident.submit(resident_worker.incarnation,selected);const auto result=success(resident_worker,selected);
        require(left.stats().files_sent==before+2,"complete Task residency fetched a physical block more than once");
        const auto actual=root/"resident-result.parquet";
        resident.download(key(result),result.outputs[0].bytes,actual);
        const auto expected_bag="SELECT * FROM read_parquet(["+sql_string(downloaded.string())+","+
            sql_string(downloaded.string())+","+sql_string(downloaded.string())+"])";
        const auto actual_bag="SELECT * FROM read_parquet("+sql_string(actual.string())+")";
        require(scalar(oracle,"SELECT count(*)::BIGINT FROM (("+expected_bag+" EXCEPT ALL "+actual_bag+
            ") UNION ALL ("+actual_bag+" EXCEPT ALL "+expected_bag+")) d")==0,
            "complete residency changed multi-file bag/NULLs/duplicates");
        const auto deadline=std::chrono::steady_clock::now()+5s;
        while(!resident.close_query(resident_worker.incarnation,"native-network")) {
            require(std::chrono::steady_clock::now()<deadline,"complete-residency cleanup retained a Task");
            std::this_thread::sleep_for(10ms);
        }
    }
    {
        const auto configured=lemo::get_environment("LEMO_WORKER_SHUFFLE_INPUT_STAGING_BYTES");
        const auto saved=configured?std::optional<std::string>{configured}:std::nullopt;
        setenv("LEMO_WORKER_SHUFFLE_INPUT_STAGING_BYTES",std::to_string(file.bytes).c_str(),1);
        Worker disk_worker(executable,root/"disk-input",0);NetworkClient disk(disk_worker.endpoint,1000);
        if(saved)setenv("LEMO_WORKER_SHUFFLE_INPUT_STAGING_BYTES",saved->c_str(),1);else unsetenv("LEMO_WORKER_SHUFFLE_INPUT_STAGING_BYTES");
        auto disk_consume=consume;disk_consume.spec.identity.stage_id=28;
        disk.submit(disk_worker.incarnation,disk_consume);auto disk_result=success(disk_worker,disk_consume);
        const auto path=root/"disk-result.parquet";disk.download(key(disk_result),disk_result.outputs[0].bytes,path);
        require(scalar(oracle,"SELECT count(*)::BIGINT FROM ((SELECT * FROM read_parquet("+sql_string(path.string())+
            ") EXCEPT ALL SELECT * FROM read_parquet("+sql_string(downloaded.string())+")) UNION ALL (SELECT * FROM read_parquet("+
            sql_string(downloaded.string())+") EXCEPT ALL SELECT * FROM read_parquet("+sql_string(path.string())+"))) differences")==0,
            "disk fallback changed Shuffle rows");
        auto windowed=disk_consume;windowed.spec.identity.stage_id=27;
        windowed.spec.inputs.assign(3,disk_consume.spec.inputs.front());windowed.files.assign(3,disk_consume.files.front());
        windowed.spec.input_ports.front().inputs={0,1,2};
        windowed.input_sha256={{0,produced_hashes[0]},{1,produced_hashes[0]},{2,produced_hashes[0]}};
        const auto before_shared=left.stats().files_sent;
        disk.submit(disk_worker.incarnation,windowed);const auto windowed_result=success(disk_worker,windowed);
        require(left.stats().files_sent==before_shared+1,"disk aliases downloaded the same selected block more than once");
        auto memory_shared=windowed;memory_shared.spec.identity.stage_id=26;
        const auto before_memory=left.stats().files_sent;
        right.submit(second.incarnation,memory_shared);const auto memory_shared_result=success(second,memory_shared);
        require(memory_shared_result.outputs[0].rows==3*consumed.outputs[0].rows &&
            left.stats().files_sent==before_memory+1,"memory aliases lost multiplicity or repeated the download");
        require(windowed_result.outputs[0].rows==3*consumed.outputs[0].rows,
            "disk window rejected an input set larger than its budget or lost repeated inputs");
        const auto windowed_file=root/"windowed-result.parquet";
        disk.download(key(windowed_result),windowed_result.outputs[0].bytes,windowed_file);
        const auto repeated="read_parquet(["+sql_string(downloaded.string())+","+sql_string(downloaded.string())+","+sql_string(downloaded.string())+"])";
        const auto memory_file=root/"memory-shared-result.parquet";
        right.download(key(memory_shared_result),memory_shared_result.outputs[0].bytes,memory_file);
        require(scalar(oracle,"SELECT count(*)::BIGINT FROM ((SELECT * FROM read_parquet("+sql_string(memory_file.string())+
            ") EXCEPT ALL SELECT * FROM "+repeated+") UNION ALL (SELECT * FROM "+repeated+
            " EXCEPT ALL SELECT * FROM read_parquet("+sql_string(memory_file.string())+"))) differences")==0,
            "memory aliases changed repeated values, NULLs or duplicates");
        require(scalar(oracle,"SELECT count(*)::BIGINT FROM ((SELECT * FROM read_parquet("+sql_string(windowed_file.string())+
            ") EXCEPT ALL SELECT * FROM "+repeated+") UNION ALL (SELECT * FROM "+repeated+
            " EXCEPT ALL SELECT * FROM read_parquet("+sql_string(windowed_file.string())+"))) differences")==0,
            "bounded disk window changed the repeated input bag");
        const auto close_deadline=std::chrono::steady_clock::now()+5s;
        while(!disk.close_query(disk_worker.incarnation,"native-network")) {
            require(std::chrono::steady_clock::now()<close_deadline,"disk fallback query did not drain");std::this_thread::sleep_for(10ms);
        }
    }

    // Invalid native payload passes value-level framing, fails at Worker restore and publishes nothing.
    auto bad=produce;bad.spec.identity.stage_id=2;bad.spec.native_fragment->payload.resize(bad.spec.native_fragment->payload.size()/2);
    bad.log_context={"native-logged-request",17};
    bad.registration="unmanaged-registration";
    right.submit(second.incarnation,bad);auto failed=await(second,bad.spec.identity);
    require(failed.state=="failed" && !failed.result,"bad native payload published a result");
    rejects<NetworkError>([&]{right.download(remote_task_key(bad.spec.identity)+"-port-0-part-0",1,root/"bad-result");},"unknown or retired artifact");
    const auto failed_key=remote_task_key(bad.spec.identity);
    const auto session_root=second.root/("session-"+second.incarnation);
    const auto cleanup_deadline=std::chrono::steady_clock::now()+5s;
    std::string diagnostics;
    do {
        std::ifstream log(second.root/"logs"/"worker.log");
        diagnostics.assign(std::istreambuf_iterator<char>(log),std::istreambuf_iterator<char>());
        if(!fs::exists(session_root/"tasks"/failed_key) && diagnostics.find(failed_key)!=std::string::npos)break;
        std::this_thread::sleep_for(10ms);
    } while(std::chrono::steady_clock::now()<cleanup_deadline);
    require(!fs::exists(session_root/"tasks"/failed_key) && diagnostics.find(failed_key)!=std::string::npos,
        "failed Attempt retained private files or lost error diagnostics before query close");
    require(diagnostics.find("\"log_version\":1")!=std::string::npos &&
        diagnostics.find("\"role\":\"worker\"")!=std::string::npos &&
        diagnostics.find("\"attempt_key\":")!=std::string::npos,
        "Worker diagnostics lost structured event fields");
    require(diagnostics.find("\"request_id\":\"native-logged-request\"")!=std::string::npos &&
        diagnostics.find("\"stage_round\":17")!=std::string::npos &&
        diagnostics.find("\"query_id\":\""+bad.spec.identity.query_id+"\"")!=std::string::npos &&
        diagnostics.find("\"incarnation\":\""+second.incarnation+"\"")!=std::string::npos,
        "failed native Attempt lost typed correlation context");
    require(diagnostics.find("\"registration\":")==std::string::npos,
        "standalone Worker claimed an unverified cluster registration");
    const auto preparation=diagnostic_line(second.root,bad.spec.identity);
    require(preparation.find("\"engine_phase\":\"prepare\"")!=std::string::npos &&
        preparation.find("\"engine_error_code\":"+std::to_string(DUCKDB_ERROR_SERIALIZATION))!=std::string::npos,
        "Worker lost native deserialization phase/type");
    bad.log_context={"replayed-request",99}; // Advisory changes cannot make a duplicate a new execution.
    right.submit(second.incarnation,bad);
    const auto replayed=right.status(second.incarnation,bad.spec.identity);
    require(replayed.state=="failed" && replayed.executions==1 && replayed.detail()==failed.detail(),
        "cleanup lost terminal error or restarted a delayed duplicate");
    // Resource diagnostics can fail independently of output/storage writes.
    auto diagnostic_failure=produce;diagnostic_failure.spec.identity.stage_id=30;
    fs::create_directories(session_root/"tasks"/remote_task_key(diagnostic_failure.spec.identity)/"resources.txt");
    right.submit(second.incarnation,diagnostic_failure);
    const auto diagnostic_result=success(second,diagnostic_failure);
    require(!diagnostic_result.outputs.empty(),"resource diagnostic failure prevented Task publication");
    auto retry=produce;retry.spec.identity.stage_id=2;retry.spec.identity.attempt_id=1;
    right.submit(second.incarnation,retry);success(second,retry);
    auto schema_failure=produce;schema_failure.spec.identity.stage_id=7;
    schema_failure.spec.native_fragment->sources[0].schema[1].type={StorageTypeId::Varchar,0,0};
    right.submit(second.incarnation,schema_failure);
    auto wrong_schema=await(second,schema_failure.spec.identity);
    require(wrong_schema.state=="failed" && !wrong_schema.result,"native schema mismatch published a result");
    const auto unscoped_key=remote_task_key(schema_failure.spec.identity);
    bool unscoped_seen=false;
    const auto unscoped_deadline=std::chrono::steady_clock::now()+5s;
    while(!unscoped_seen && std::chrono::steady_clock::now()<unscoped_deadline) {
        std::ifstream input(session_root.parent_path()/"logs"/"worker.log");std::string line;
        while(std::getline(input,line))if(line.find("\"attempt_key\":\""+unscoped_key+"\"")!=std::string::npos) {
            require(line.find("request_id")==std::string::npos && line.find("stage_round")==std::string::npos,
                "reused Worker thread leaked another Attempt's advisory identity");
            unscoped_seen=true;
        }
        if(!unscoped_seen)std::this_thread::sleep_for(10ms);
    }
    require(unscoped_seen,"legacy sender failed Attempt diagnostic missing");
    auto conversion=produce;conversion.spec.identity.stage_id=32;
    conversion.spec.native_fragment=compile("SELECT CAST(CASE WHEN k=2 THEN 'invalid' ELSE '3' END AS BIGINT) AS k,"
        "v,unused FROM lemo_fragment_input_1()",{source()},columns());
    right.submit(second.incarnation,conversion);
    const auto converted=await(second,conversion.spec.identity);
    require(converted.state=="failed" && !converted.result,"native conversion error published output");
    require(converted.failure && converted.failure->category==TaskFailureCategory::Execution && converted.failure->engine &&
        converted.failure->engine->engine=="duckdb" && converted.failure->engine->version==DuckDBExecutor::version() &&
        converted.failure->engine->phase==EngineErrorPhase::Fetch && converted.failure->engine->code==DUCKDB_ERROR_CONVERSION,
        "Worker TaskStatus lost structured native error");
    const auto asynchronous=right.status_async(second.incarnation,conversion.spec.identity,{}).get();
    require(asynchronous.failure && asynchronous.failure->engine && asynchronous.failure->engine->code==converted.failure->engine->code &&
        asynchronous.detail()==converted.detail(),"async TaskStatus changed structured failure");
    const auto typed=diagnostic_line(second.root,conversion.spec.identity);
    require(typed.find("\"engine_phase\":\"fetch\"")!=std::string::npos &&
        typed.find("\"engine_error_code\":"+std::to_string(DUCKDB_ERROR_CONVERSION))!=std::string::npos,
        "Worker lost native conversion phase/type");
    right.submit(second.incarnation,conversion);
    const auto conversion_replay=right.status(second.incarnation,conversion.spec.identity);
    require(conversion_replay.state=="failed" && conversion_replay.executions==1 && conversion_replay.detail()==converted.detail(),
        "structured diagnostic changed terminal replay");
    const auto reordered=root/"reordered.parquet";
    oracle.query("COPY (SELECT v,k,unused FROM read_parquet("+sql_string(a.string())+")) TO "+
        sql_string(reordered.string())+" (FORMAT PARQUET)");
    auto wrong_fields=produce;wrong_fields.spec.identity.stage_id=9;
    wrong_fields.spec.inputs={{{},0,"file://"+reordered.string()}};wrong_fields.spec.input_ports={{1,{0}}};
    wrong_fields.files={{}};
    right.submit(second.incarnation,wrong_fields);
    const auto mismapped=await(second,wrong_fields.spec.identity);
    require(mismapped.state=="failed" && !mismapped.result && mismapped.detail().find("physical schema mismatch")!=std::string::npos,
        "same-type reordered field rejection mismatch: state="+mismapped.state+" detail="+mismapped.detail());
    require(diagnostic_line(second.root,wrong_fields.spec.identity).find("engine_error_code")==std::string::npos,
        "adapter failure inherited the previous native engine error type");
    auto empty=produce;empty.spec.identity.stage_id=8;
    empty.spec.inputs={TaskInput{{},0,{},true}};empty.spec.input_ports={{1,{0}}};empty.files={RemoteFile{}};
    right.submit(second.incarnation,empty);
    require(success(second,empty).outputs[0].rows==0,"native empty input produced a row");

    // Like Spark killMarks, cancellation arriving before launch must survive
    // until the matching Attempt is admitted, without running its computation.
    cancel_before_launch_contract(right,second,produce);

    // Completed receipts must not exhaust execution admission. Pre-cancelled
    // tasks exercise the real replay/status paths without executing thousands
    // of DuckDB queries or retaining thousands of output files.
    auto receipt=produce;receipt.spec.identity.query_id="receipt-lifecycle";
    receipt.spec.identity.stage_id=0;
    for (uint32_t task_id=0;task_id<4097;++task_id) {
        receipt.spec.identity.task_id=task_id;
        require(right.cancel(second.incarnation,receipt.spec.identity),"receipt cancellation was dropped");
        right.submit(second.incarnation,receipt);
    }
    const auto idle_deadline=std::chrono::steady_clock::now()+5s;
    while (!right.inventory(second.incarnation).active_attempts.empty()) {
        require(std::chrono::steady_clock::now()<idle_deadline,"terminal receipts retained running Attempts");
        std::this_thread::sleep_for(5ms);
    }
    receipt.spec.identity.task_id=0;
    right.submit(second.incarnation,receipt);
    const auto old_receipt=right.status(second.incarnation,receipt.spec.identity);
    require(old_receipt.state=="cancelled" && old_receipt.executions==0 && !old_receipt.result,
        "artifact cleanup lost replay receipt or restarted an old Attempt");
    auto changed_receipt=receipt;changed_receipt.spec.output_directory=root/"changed-receipt";
    rejects_rpc([&]{right.submit(second.incarnation,changed_receipt);},"network protocol: same attempt submitted with different payload");
    right.submit(second.incarnation,consume);
    const auto old_success=right.status(second.incarnation,consume.spec.identity);
    require(old_success.state=="succeeded" && old_success.executions==1 && old_success.result &&
        right.output_hashes(second.incarnation,consumed).size()==consumed.outputs.size(),
        "execution retirement lost successful replay or retained output");
    // This new computation must still be admitted while >4096 receipts exist.
    auto fresh=produce;fresh.spec.identity.query_id="receipt-lifecycle";
    fresh.spec.identity.stage_id=1;
    right.submit(second.incarnation,fresh);success(second,fresh);
    const auto receipt_close_deadline=std::chrono::steady_clock::now()+5s;
    while (!right.close_query(second.incarnation,"receipt-lifecycle")) {
        require(std::chrono::steady_clock::now()<receipt_close_deadline,"receipt query did not drain");
        std::this_thread::sleep_for(10ms);
    }
    rejects<NetworkError>([&]{right.status(second.incarnation,receipt.spec.identity);},"unknown task attempt");
    rejects_rpc([&]{right.submit(second.incarnation,receipt);},"network protocol: query is closed");

    // Same port, different source identities, same shared Worker database and concurrent task connections.
    auto another_source=source("other-source@19");
    auto other=compile("SELECT k,v,unused FROM lemo_fragment_input_1()",{another_source},columns());
    auto one=produce;one.spec.identity.stage_id=3;
    auto two=produce;two.spec.identity.stage_id=4;two.spec.native_fragment=std::move(other);
    right.submit(second.incarnation,one);right.submit(second.incarnation,two);
    success(second,one);auto two_result=success(second,two);
    require(two_result.outputs[0].rows==12002,"concurrent connection source contracts interfered");
    const auto second_source_file=root/"second-source-result.parquet";
    right.download(key(two_result),two_result.outputs[0].bytes,second_source_file);
    const auto second_source_actual="SELECT * FROM read_parquet("+sql_string(second_source_file.string())+")";
    const auto second_source_expected="SELECT * FROM "+input;
    require(scalar(oracle,"SELECT count(*)::BIGINT FROM (("+second_source_actual+" EXCEPT ALL "+second_source_expected+
        ") UNION ALL ("+second_source_expected+" EXCEPT ALL "+second_source_actual+")) differences")==0,
        "concurrent source identity changed complete values, NULLs or duplicates");

    // DuckDB 2.0.0 LambdaExecuteInfo reads the execution ClientContext: the
    // same input-dependent lambda index is zero in SPARK and one in NONE.
    // Region execution must carry it from the restoring helper to the actual
    // execution connection, without changing the shared database's defaults.
    const std::string lambda_sql="SELECT list_extract(list_transform([k],lambda x,i:x+i),1)::BIGINT AS k "
        "FROM lemo_fragment_input_1() WHERE k=2";
    const StorageSchema lambda_schema{{1,"k",{},true}};
    auto spark_code=compile(lambda_sql,{source()},lambda_schema,"SPARK");
    auto default_code=compile(lambda_sql,{source()},lambda_schema,"NONE");
    NativeExecutionRegionNode lambda_node;lambda_node.identity=1;lambda_node.fragment=spark_code;
    lambda_node.inputs.push_back({1,0,1,{}});
    auto spark_request=produce;spark_request.spec.identity={"semantic-environment",80,0,0};
    spark_request.spec.native_fragment=make_native_region_base({{lambda_node},{{0,1}}},spark_code.sources)->fragment();
    auto default_request=produce;default_request.spec.identity={"semantic-environment",81,0,0};
    default_request.spec.native_fragment=default_code;
    right.submit(second.incarnation,spark_request);right.submit(second.incarnation,default_request);
    const auto check_semantic_result=[&](const Worker &worker,NetworkClient &client,const RemoteTask &request,int64_t expected,
            const std::string &name) {
        const auto result=success(worker,request);
        const auto path=root/(name+".parquet");
        client.download(key(result),result.outputs.at(0).bytes,path);
        require(scalar(oracle,"SELECT count(*) FROM read_parquet("+sql_string(path.string())+")")==3 &&
            scalar(oracle,"SELECT count(*) FROM read_parquet("+sql_string(path.string())+") WHERE k IS NULL OR k<>"+
                std::to_string(expected))==0,"Worker changed the fixed expression environment");
    };
    check_semantic_result(second,right,spark_request,2,"spark-environment");
    check_semantic_result(second,right,default_request,3,"default-environment");
    // Attempt retry on another physical Worker process retains the same bytes.
    auto retried=spark_request;retried.spec.identity.attempt_id=1;
    left.submit(first.incarnation,retried);
    check_semantic_result(first,left,retried,2,"retried-environment");

    // Use a row-dependent divisor so the setting must survive fragment
    // deserialization on the Worker even when the producer is gone.
    auto modulo=produce;
    modulo.spec.identity={"semantic-environment",82,0,0};
    modulo.spec.native_fragment=compile(
        "SELECT coalesce(7::BIGINT % (k-2), 41::BIGINT) AS k FROM lemo_fragment_input_1() WHERE k=2",
        {source()},lambda_schema,"",true);
    right.submit(second.incarnation,modulo);
    check_semantic_result(second,right,modulo,41,"nullable-modulo");
    modulo.spec.identity.attempt_id=1;
    left.submit(first.incarnation,modulo);
    check_semantic_result(first,left,modulo,41,"retried-nullable-modulo");

    auto cancelled=produce;cancelled.spec.identity.stage_id=5;
    cancelled.spec.native_fragment=compile("SELECT a.k FROM lemo_fragment_input_1() a CROSS JOIN lemo_fragment_input_1() b CROSS JOIN lemo_fragment_input_1() c",
        {source()},{{1,"k",{},true}});
    right.submit(second.incarnation,cancelled);
    require(await(second,cancelled.spec.identity,true).state=="running","cancellation fixture was not running");
    right.cancel(second.incarnation,cancelled.spec.identity);
    const auto stopped=await(second,cancelled.spec.identity);
    require(stopped.state=="cancelled" && !stopped.result,"cancelled native attempt published a result");
    require(!stopped.failure,"cancelled TaskStatus carries engine failure");
    const auto cancellation_log=diagnostic_line(second.root,cancelled.spec.identity);
    require(cancellation_log.find("engine_phase")==std::string::npos && cancellation_log.find("engine_error_code")==std::string::npos,
        "cancellation was diagnosed as a native engine failure");
    auto after=produce;after.spec.identity.stage_id=6;
    right.submit(second.incarnation,after);success(second,after);
    const auto success_log=diagnostic_line(second.root,after.spec.identity);
    require(success_log.find("\"state\":\"succeeded\"")!=std::string::npos &&
        success_log.find("\"duration_ns\":")!=std::string::npos &&
        success_log.find("\"output_bytes\":")!=std::string::npos,
        "successful Attempt lost its terminal timing or output totals");
    {
        std::ifstream log(second.root/"logs"/"worker.log");std::string line;unsigned count=0;
        const auto needle="\"attempt_key\":\""+remote_task_key(conversion.spec.identity)+"\"";
        while(std::getline(log,line))if(terminal_diagnostic(line) && line.find(needle)!=std::string::npos)++count;
        require(count==1,"terminal replay or maintenance duplicated the native error diagnostic");
    }
    const auto closing_deadline=std::chrono::steady_clock::now()+5s;
    while(!left.close_query(first.incarnation,"native-network") || !right.close_query(second.incarnation,"native-network")) {
        require(std::chrono::steady_clock::now()<closing_deadline,"native query did not close/drain");
        std::this_thread::sleep_for(10ms);
    }
    rejects_rpc([&]{left.submit(first.incarnation,produce);},"network protocol: query is closed");
    rejects<NetworkError>([&]{right.download(key(consumed),consumed.outputs[0].bytes,root/"closed-result");},"unknown or retired artifact");
    rejects_rpc([&]{right.submit(second.incarnation,produce);},"network protocol: query is closed");
    require(left.health()==first.incarnation && right.health()==second.incarnation,
        "query rejection or cleanup made a Worker unavailable");
    std::cout<<"PASS two native Worker processes, exchange files, deduplication, failure/retry, connection isolation and cancel\n";
}
} // namespace
int main(int argc,char **argv) {
    if((argc==5 || argc==6) && std::string(argv[1])=="--worker") {
        try {
            if (argc==6) {
#ifdef LEMO_TEST_SHUFFLE_BLOOM_COST
                const bool untraced = true;
#else
                const bool untraced = std::string(argv[5])=="untraced-no-bloom";
#endif
                require(setenv("LEMO_QUERY_TRACE_ENABLED",untraced?"0":"1",1)==0,"cannot configure trace");
                const auto *mode = std::string(argv[5])=="untraced-no-bloom" ? "no-bloom" : argv[5];
                require(setenv("LEMO_WORKER_SHUFFLE_PARQUET_EXPERIMENT",mode,1)==0,"cannot set writer mode");
            }
            require(setenv("LEMO_WORKER_SHUFFLE_INPUT_MEMORY_BYTES",argv[3],1)==0,"cannot configure Shuffle input memory");
            require(setenv("LEMO_WORKER_SHUFFLE_LOCAL_READ_ENABLED",argv[4],1)==0,"cannot configure local Shuffle reads");
            fs::path root=argv[2];WorkerServer server({"127.0.0.1",0},"127.0.0.1",root);server.start();
            {std::ofstream ready(root/"ready");ready<<server.endpoint().str()<<' '<<server.incarnation()<<'\n';}
            server.wait();return 0;
        } catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
    }
    fs::path root;
    try {
        const bool cancel_only=argc==2 && std::string(argv[1])=="--cancel-before-launch";
        const bool bloom_only=argc==2 && std::string(argv[1])=="--shuffle-bloom";
#ifdef LEMO_TEST_SHUFFLE_BLOOM_COST
        require(argc==2 && std::string(argv[1])=="--shuffle-bloom-cost","expected Bloom cost fixture");
#else
        require(argc==1 || cancel_only || bloom_only,"unknown native Worker contract arguments");
#endif
        auto pattern=(fs::temp_directory_path()/"lemo-native-network-XXXXXX").string();
        const auto created=::mkdtemp(pattern.data());
        require(created!=nullptr,"cannot create native Worker contract directory");
        root=created;
#ifdef LEMO_TEST_SHUFFLE_BLOOM_COST
        require(setenv("LEMO_QUERY_TRACE_ENABLED","0",1)==0,"cannot disable driver tracing");
        shuffle_bloom_cost(fs::canonical(argv[0]), root);
#else
        if (bloom_only) {
            DuckDBExecutor oracle((root/"oracle-spill").string());
            shuffle_bloom_contract(fs::canonical(argv[0]),root,oracle);
        } else run(fs::canonical(argv[0]),root,cancel_only);
#endif
        fs::remove_all(root);return 0;
    } catch(const std::exception &error){std::cerr<<error.what()<<"; evidence: "<<root<<'\n';return 1;}
}
