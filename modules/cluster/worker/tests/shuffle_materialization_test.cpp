#include "lemo/common/environment.hpp"
#include "lemo/common/query_trace.h"
#include "log_capture.hpp"
#include <spawn.h>
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../tests/native_task_plan_fixture.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "lemo/master/coordinator.hpp"
#include <cstdlib>
#include "lemo/executor/executor.hpp"
#include "lemo/worker/task_execution.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/worker.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <algorithm>
#include <chrono>
#include <cerrno>
#include <fstream>
#include <iostream>
#include <optional>
#include <set>
#include <sstream>
#include <sys/resource.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

extern char **environ;
using namespace lemo;
namespace fs = std::filesystem;
namespace {
using Clock = std::chrono::steady_clock;
void require(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
double seconds(Clock::time_point start) { return std::chrono::duration<double>(Clock::now()-start).count(); }
double cpu(const rusage &usage) {
    return usage.ru_utime.tv_sec + usage.ru_utime.tv_usec/1e6 + usage.ru_stime.tv_sec + usage.ru_stime.tv_usec/1e6;
}
std::string scan(const std::vector<fs::path> &files) {
    std::string result = "read_parquet([";
    for (size_t i = 0; i < files.size(); ++i) {
        if (i) result += ',';
        result += sql_string(files[i].string());
    }
    return result + "])";
}
void sample(const fs::path &root, const std::string &mode, uint32_t buckets, uint32_t width, bool skew, bool buffered) {
    const auto policy = parse_materialized_shuffle_mode(mode);
    require(fs::create_directory(root), "sample requires a new private directory");
    DuckDBExecutor executor((root/"spill").string(),ExecutorResources{2,256000000,{}});
    constexpr uint64_t rows = 32768;
    const auto input = root/"input.parquet";
    const auto key = skew ? "CASE WHEN i%16<>0 THEN 1 ELSE i%997 END" : "i%997";
    executor.query("COPY (SELECT CASE WHEN i%17=0 THEN NULL ELSE ("+std::string(key)+") END::BIGINT k,"
        "(i%101)::BIGINT v,CASE WHEN i%19=0 THEN NULL ELSE repeat(md5((i%31)::VARCHAR),"+
        std::to_string(width)+") END s FROM range("+std::to_string(rows)+") t(i)) TO "+sql_string(input.string())+" (FORMAT PARQUET)");
    const StorageSchema schema{{1,"k",{},true},{2,"v",{},false},{3,"s",{StorageTypeId::Varchar},true}};
    const TableDefinition source({input},logical_scalar_schema(schema));
    const auto query=test::scan_query_fixture("shuffle_input",source);
    TaskSpec spec; spec.identity={"shuffle-comparison",0,0,0};
    spec.native_fragment=test::fixed_task_fragment(query,{{"shuffle_input",source}});
    spec.inputs={{input,fs::file_size(input)}}; spec.input_ports={{spec.native_fragment->sources.at(0).port,{0}}};
    spec.output_ports={{0,OutputLayout::Hash,buckets,0,1}}; spec.output_directory=root/"output";
    NetworkServer depot({"127.0.0.1",0},"127.0.0.1",root/"depot"); depot.start();
    rusage before{},after{}; getrusage(RUSAGE_SELF,&before);
    std::vector<std::string> written_hashes;std::vector<MaterializedShuffleBlock> written_blocks;
    const auto write_start=Clock::now();
    execute_task(spec,&executor,buffered ? PartitionWriteMode::Buffered : PartitionWriteMode::Immediate,
        &written_hashes,{}, {},policy==MaterializedShuffleMode::Consolidated,&written_blocks);
    const auto manifest=read_result_manifest(spec.output_directory/"manifest.txt");
    validate_result_layout(spec,manifest);const auto write_seconds=seconds(write_start);
    const auto publication_start=Clock::now();
    const auto *receipt_storage = written_blocks.data();
    const auto blocks=materialize_shuffle_outputs(spec,manifest,[] {},policy,written_hashes,std::move(written_blocks));
    require(blocks.data() == receipt_storage, "publication copied the consumed Writer receipt storage");
    // Publication requires complete Writer receipts in either storage mode.
    bool missing_receipts_rejected = false;
    try { (void)materialize_shuffle_outputs(spec,manifest,[] {},policy,written_hashes,{}); }
    catch (const std::exception &) { missing_receipts_rejected = true; }
    require(missing_receipts_rejected,"publication reconstructed missing Writer receipts");
    if(policy==MaterializedShuffleMode::Consolidated) {
        for(const auto &output:manifest.outputs)require(!fs::exists(output.path),"Consolidated wrote duplicate bucket files");
        const auto rejects_receipts=[&](std::vector<MaterializedShuffleBlock> invalid) {
            bool rejected=false;
            try {(void)materialize_shuffle_outputs(spec,manifest,[] {},policy,written_hashes,std::move(invalid));}
            catch(const std::exception &) {rejected=true;}
            require(rejected,"invalid container receipt accepted");
        };
        auto gap=blocks;gap.back().offset+=1;rejects_receipts(std::move(gap));
        auto truncated=blocks;truncated.pop_back();rejects_receipts(std::move(truncated));
        auto changed=blocks;changed.front().sha256=std::string(64,'0');rejects_receipts(std::move(changed));
    }
    std::ostringstream identities; uint64_t bytes=0; std::set<fs::path> files;
    std::vector<std::string> hashes;
    for (size_t i=0;i<blocks.size();++i) {
        const auto &block=blocks[i]; const auto &output=manifest.outputs[i];
        const auto digest=block.segments ? fingerprint_local_segments(block.file,*block.segments) :
            block.segmented ? fingerprint_local_segment(block.file,block.offset,block.bytes) : fingerprint_local_file(block.file);
        require(block.sha256==digest.sha256,"materialized block fingerprint receipt mismatch");
        hashes.push_back(digest.sha256);
        identities<<output.partition<<':'<<output.rows<<':'<<block.bytes<<':'<<digest.sha256<<';';
        const auto key="block-"+std::to_string(i);
        if(block.segmented)depot.publish_segments({{key,block.file,block.offset,block.bytes,{}, {},block.segments}});
        else depot.publish(key,block.file);
        bytes+=block.bytes; files.insert(block.file);
    }
    const auto publication_seconds=seconds(publication_start);
    // Cancellation must still reject before publication; consuming receipts
    // does not authorize deleting the caller-owned Task directory.
    bool cancelled = false;
    try { (void)materialize_shuffle_outputs(spec,manifest,[] { throw Cancelled(); },policy,written_hashes,blocks); }
    catch (const Cancelled &) { cancelled = true; }
    require(cancelled && fs::exists(spec.output_directory / "manifest.txt"),
        "cancelled receipt validation changed Task-directory ownership");
    require(files.size()==(policy==MaterializedShuffleMode::Direct ? buckets : 1),"incorrect physical file count");
    fs::create_directory(root/"download");
    ShuffleReadBudget reads(std::max<uint64_t>(bytes,1),1,1);
    const auto fetch_start=Clock::now(); std::string locations="[";
    for (size_t i=0;i<blocks.size();++i) {
        const auto path=root/"download"/(std::to_string(i)+".parquet");
        RemoteFile source{depot.endpoint(),"block-"+std::to_string(i),blocks[i].bytes,{},{},InputOrigin::ExchangeOutput};
        ShuffleReader{}.fetch(static_cast<uint32_t>(i),source,path,[] {},reads,hashes[i]);
        if(i)locations+=','; locations+=sql_string(path.string());
    }
    locations+=']'; const auto fetch_seconds=seconds(fetch_start);
    const auto scan_start=Clock::now();
    require(executor.query("SELECT * FROM read_parquet("+locations+")").rows==rows,"downloaded shuffle row count");
    const auto scan_seconds=seconds(scan_start); getrusage(RUSAGE_SELF,&after);
    const auto source_scan="SELECT * FROM read_parquet("+sql_string(input.string())+")";
    const auto output_scan="SELECT * FROM read_parquet("+locations+")";
    require(executor.query("WITH e AS MATERIALIZED ("+source_scan+"),a AS MATERIALIZED ("+output_scan+") "
        "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
        "Shuffle comparison changed duplicates, NULLs, types or values");
    for(size_t i=0;i<manifest.outputs.size();++i) {
        const auto path=root/"download"/(std::to_string(i)+".parquet");
        require(executor.query("SELECT * FROM read_parquet("+sql_string(path.string())+") WHERE hash(k)%"+
            std::to_string(buckets)+"<>"+std::to_string(manifest.outputs[i].partition)).rows==0,"Shuffle bucket assignment changed");
    }
    uint64_t rss=after.ru_maxrss;
#ifndef __APPLE__
    rss*=1024;
#endif
    const auto payload_digest=fingerprint_bytes(identities.str()).sha256;
    std::ofstream summary(root/"summary.txt");
    summary<<bytes<<' '<<payload_digest<<' '<<write_seconds<<' '<<publication_seconds<<' '<<fetch_seconds<<' '<<scan_seconds<<'\n';
    require(bool(summary),"cannot write comparison summary");
    std::ostringstream json;
    json<<"{\"internal_mode_argument\":\""<<(buffered?"partitioned":"immediate")<<"\",\"mode\":\""<<mode<<"\",\"rows\":"<<rows<<",\"buckets\":"<<buckets<<",\"string_repeat\":"<<width
        <<",\"skew\":"<<(skew?"true":"false")<<",\"write_seconds\":"<<write_seconds
        <<",\"publication_seconds\":"<<publication_seconds<<",\"fetch_seconds\":"<<fetch_seconds
        <<",\"scan_seconds\":"<<scan_seconds<<",\"process_cpu_seconds\":"<<cpu(after)-cpu(before)
        <<",\"process_peak_rss_bytes\":"<<rss<<",\"payload_bytes\":"<<bytes<<",\"physical_output_files\":"<<files.size()
        // Keep the historical sample field for report consumers.
        <<",\"consolidation_copy_bytes\":0,\"ru_inblock\":"<<after.ru_inblock-before.ru_inblock
        <<",\"ru_oublock\":"<<after.ru_oublock-before.ru_oublock<<",\"payload_sha256\":\""<<payload_digest<<"\"}";
    { std::ofstream out(root/"sample.json"); out<<json.str()<<'\n'; require(bool(out),"cannot write comparison measurements"); }
    std::cout<<json.str()<<std::endl;
}
void child(const std::string &executable, std::vector<std::string> args) {
    args.insert(args.begin(),executable); std::vector<char *> argv;
    for(auto &arg:args)argv.push_back(arg.data()); argv.push_back(nullptr);
    pid_t pid=-1; require(posix_spawn(&pid,executable.c_str(),nullptr,nullptr,argv.data(),environ)==0,"cannot launch comparison child");
    int status=0; pid_t result;
    do {result=waitpid(pid,&status,0);} while(result<0 && errno==EINTR);
    require(result==pid && WIFEXITED(status) && WEXITSTATUS(status)==0,"comparison child failed; preserve fixture");
}
// Optional deployment acceptance: all endpoints must be exclusive test Workers.
void external_cluster_contract(const fs::path &diagnostics) {
    const auto configured = lemo::get_environment("LEMO_TEST_SHUFFLE_WORKERS");
    if (!configured) return;
    const auto shared = lemo::get_environment("LEMO_TEST_SHUFFLE_SHARED_ROOT");
    require(shared && fs::path(shared).is_absolute() && fs::is_directory(shared),
        "external Workers require an explicitly mounted shared storage root");
    const auto root=fs::path(shared)/("lemo-shuffle-"+std::to_string(getpid()));
    fs::create_directories(diagnostics);
    {std::ofstream out(diagnostics/"storage-path.txt");out<<root.string()<<'\n';}
    std::vector<Endpoint> workers;
    std::istringstream endpoints(configured); std::string endpoint;
    while (std::getline(endpoints,endpoint,',')) workers.push_back(Endpoint::parse(endpoint));
    require(workers.size()==3,"external acceptance requires three exclusive Workers");
    std::set<std::string> hosts; std::vector<std::string> sessions;
    uint64_t before_bytes=0;
    for (const auto &worker:workers) {
        require(hosts.insert(worker.host).second,"external Workers must be on distinct hosts");
        NetworkClient client(worker,3000); const auto session=client.health();
        require(client.inventory(session).active_attempts.empty(),"external Worker already has active attempts");
        sessions.push_back(session); before_bytes+=client.stats().bytes_sent;
    }
    require(fs::create_directory(root),"external fixture exists");
    DuckDBExecutor executor((root/"spill").string());
    std::vector<fs::path> left,right;
    for(unsigned file=0;file<6;++file) {
        const auto path=root/("source-"+std::to_string(file)+".parquet");
        executor.query("COPY (SELECT CASE WHEN i%19=0 THEN NULL ELSE i%97 END::BIGINT user_id,"
            "CASE WHEN i%23=0 THEN NULL ELSE i%101-50 END::BIGINT amount FROM range("+
            std::to_string(file<3?10000:100)+") t(i)) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
        (file<3?left:right).push_back(path);
    }
    NetworkOptions options;options.rpc_timeout_ms=3000;
    std::set<std::string> used; uint64_t selected=0;
    for(bool empty_input:{false,true}) {
        const auto name=empty_input?"empty-join":"join";
        auto inputs=left;
        if(empty_input){
            const auto empty=root/"empty.parquet";
            executor.query("COPY (SELECT 1::BIGINT user_id,1::BIGINT amount WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
            inputs={empty};
        }
        const auto plan=test::native_join_tasks(inputs,right,6);
        bool hash=false;
        for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)
            for(const auto &port:task.output_ports)hash|=port.layout==OutputLayout::Hash;
        require(hash,"external fixture did not exercise typed Hash Shuffle");
        const auto started=Clock::now();
        lemo::test::RegisteredCoordinator query(root/name,workers,options);
        const auto output=query.execute(plan); const auto elapsed=seconds(started);
        const auto expected="SELECT l.user_id,l.amount left_amount,r.amount right_amount FROM "+scan(inputs)+" l JOIN "+scan(right)+" r ON l.user_id=r.user_id";
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        require(executor.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "external Shuffle changed NULLs, values or multiplicity");
        for(const auto &attempt:query.attempts()) {
            require(attempt.identity.attempt_id==0,"external query required retry");
            if(attempt.state=="selected"){used.insert(attempt.worker.host);++selected;}
        }
        std::cout<<"PASS external "<<name<<" seconds="<<elapsed<<" rows="<<executor.query(actual).rows<<std::endl;
    }
    require(used==hosts,"external queries did not use all three hosts");
    uint64_t after_bytes=0;
    for(size_t i=0;i<workers.size();++i) {
        NetworkClient client(workers[i],3000);
        require(client.health()==sessions[i],"external Worker restarted");
        require(client.inventory(sessions[i]).active_attempts.empty(),"external query retained active attempts");
        after_bytes+=client.stats().bytes_sent;
    }
    require(after_bytes>before_bytes,"external queries transferred no Shuffle data");
    std::ofstream summary(diagnostics/"cluster-summary.json");
    summary<<"{\"hosts\":3,\"queries\":2,\"selected_attempts\":"<<selected
        <<",\"transport_bytes\":"<<after_bytes-before_bytes<<"}\n";
    require(bool(summary),"cannot save external acceptance summary");
    summary.close();fs::remove_all(root);
    std::cout<<"PASS external three-host Shuffle transport_bytes="<<after_bytes-before_bytes<<std::endl;
}
// Exercise the same fixed Join DAG locally when no external deployment is configured.
void native_join_contract(const fs::path &root,bool consolidated=false) {
    require(fs::create_directory(root), "native Join fixture exists");
    DuckDBExecutor executor((root/"spill").string());
    std::vector<fs::path> left, right;
    for (unsigned file = 0; file < 6; ++file) {
        const auto path = root/("input-"+std::to_string(file)+".parquet");
        executor.query("COPY (SELECT k::BIGINT user_id,v::BIGINT amount FROM "
            "(VALUES (1,10),(1,20),(NULL,NULL),(2,-5)) t(k,v)) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
        (file < 3 ? left : right).push_back(path);
    }
    const auto configured=lemo::get_environment("LEMO_WORKER_SHUFFLE_STORAGE_MODE");
    const auto saved=configured?std::optional<std::string>{configured}:std::nullopt;
    setenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE",consolidated?"consolidated":"direct",1);
    WorkerServer server({"127.0.0.1",0},"127.0.0.1",root/"worker");server.start();
    if(saved)setenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE",saved->c_str(),1);else unsetenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE");
    for (bool empty : {false, true}) {
        auto inputs = left;
        if (empty) {
            const auto path = root/"empty.parquet";
            executor.query("COPY (SELECT 1::BIGINT user_id,1::BIGINT amount WHERE false) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
            inputs = {path};
        }
        const auto plan = test::native_join_tasks(inputs,right,6);
        require(plan.stages.size()==3 && plan.stages[0].tasks.size()==inputs.size() &&
            plan.stages[1].tasks.size()==3 && plan.stages[2].tasks.size()==6,
            "native Join changed scan/Join topology");
        test::RegisteredCoordinator query(root/(empty ? "empty-query" : "query"),{server.endpoint()});
        const auto output = query.execute(plan);
        const auto expected = "SELECT l.user_id,l.amount left_amount,r.amount right_amount FROM "+scan(inputs)+
            " l JOIN "+scan(right)+" r ON l.user_id=r.user_id";
        const auto actual = "SELECT * FROM read_parquet("+sql_string(output.string())+")";
        require(executor.query("("+expected+" EXCEPT ALL "+actual+") UNION ALL ("+actual+" EXCEPT ALL "+expected+")").rows==0,
            "native Join changed NULLs, duplicate rows or values");
        unsigned selected = 0;
        for (const auto &attempt : query.attempts()) {
            require(attempt.identity.attempt_id==0,"native Join unexpectedly retried");
            if (attempt.state=="selected") ++selected;
        }
        require(selected==inputs.size()+right.size()+6,"native Join did not select all scan/Join tasks");
    }
    const auto dependency = test::native_shuffle_tasks(left,6);
    require(dependency.stages.size()==2 && dependency.stages[0].tasks.size()==3 && dependency.stages[1].tasks.size()==6,
        "native dependency fixture changed task/bucket counts");
    test::RegisteredCoordinator query(root/"dependency-query",{server.endpoint()});
    const auto output = query.execute(dependency);
    const auto expected = "SELECT * FROM "+scan(left);
    const auto actual = "SELECT * FROM read_parquet("+sql_string(output.string())+")";
    require(executor.query("("+expected+" EXCEPT ALL "+actual+") UNION ALL ("+actual+" EXCEPT ALL "+expected+")").rows==0,
        "native dependency fixture changed the input bag");

}
void worker_policy_contract(const fs::path &root, bool file_backed) {
    struct Environment {
        const std::vector<const char *> names{"LEMO_WORKER_SHUFFLE_STORAGE_MODE", "LEMO_WORKER_SHUFFLE_BUFFERING_MODE", "LEMO_SHUFFLE_BUFFERING", "LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES", "LEMO_WORKER_DISK_CACHE_BYTES",
            "LEMO_WORKER_SHUFFLE_INPUT_STAGING_BYTES", "LEMO_WORKER_SHUFFLE_OUTPUT_DISK_BYTES",
            "LEMO_WORKER_BROADCAST_CACHE_BYTES", "LEMO_WORKER_SHUFFLE_INPUT_MEMORY_BYTES"};
        std::vector<std::optional<std::string>> saved;
        Environment() {
            for (const auto name : names) {
                const auto value = lemo::get_environment(name);
                saved.push_back(value ? std::optional<std::string>(value) : std::nullopt);
            }
        }
        ~Environment() {
            for (size_t i=0;i<names.size();++i) {
                if (saved[i]) ::setenv(names[i],saved[i]->c_str(),1);
                else ::unsetenv(names[i]);
            }
        }
    } environment;
    require(::setenv("LEMO_WORKER_DISK_CACHE_BYTES","1048576",1)==0,"cannot set fixture cache quota");
    if (file_backed) require(::setenv("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES","0",1)==0,"cannot configure file output fixture");
    else require(::unsetenv("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES")==0,"cannot configure default managed output fixture");
    require(fs::create_directory(root), "policy fixture exists");
    setenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE","invalid",1);
    bool rejected=false;
    try { WorkerServer invalid({"127.0.0.1",0},"127.0.0.1",root/"invalid-worker"); }
    catch(const std::invalid_argument &) {rejected=true;}
    require(rejected,"Worker accepted invalid storage policy");
    unsetenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE");
    require(setenv("LEMO_WORKER_SHUFFLE_INPUT_STAGING_BYTES","0",1)==0,"cannot set zero staging budget");
    rejected=false;
    try { WorkerServer invalid({"127.0.0.1",0},"127.0.0.1",root/"invalid-staging"); }
    catch(const std::exception &error) {
        rejected=std::string(error.what()).find("Shuffle staging budget must be positive")!=std::string::npos;
    }
    require(rejected,"Worker accepted zero staging budget");
    unsetenv("LEMO_WORKER_SHUFFLE_INPUT_STAGING_BYTES");
    for (const auto *name : {"LEMO_SHUFFLE_BUFFERING", "LEMO_WORKER_SHUFFLE_BUFFERING_MODE"}) {
        for (const auto *value : {"immediate", "partitioned", ""}) {
            require(setenv(name,value,1)==0,"cannot set retired buffering policy");
            rejected=false;
            try { WorkerServer invalid({"127.0.0.1",0},"127.0.0.1",root/"invalid-buffering"); }
            catch(const std::invalid_argument &error) {
                rejected=std::string(error.what())==std::string("retired environment setting ")+name+"; remove it";
            }
            require(rejected,"Worker accepted retired buffering policy");
            unsetenv(name);
        }
    }
    require(setenv("LEMO_WORKER_BROADCAST_CACHE_BYTES","2097152",1)==0 &&
            setenv("LEMO_WORKER_SHUFFLE_OUTPUT_DISK_BYTES","16777216",1)==0 &&
            setenv("LEMO_WORKER_SHUFFLE_INPUT_MEMORY_BYTES","8388608",1)==0,
        "cannot set independent shuffle budgets");
    test::WorkerLogCapture logs;
    const auto previous_trace = lemo_query_trace_exchange(1);
    WorkerServer server({"127.0.0.1",0},"127.0.0.1",root/"default-worker");
    lemo_query_trace_exchange(previous_trace);
    const auto policy = logs.text();
    require(policy.find(R"("worker_shuffle_storage_mode":"direct")") != std::string::npos &&
            policy.find(R"("worker_shuffle_input_memory_bytes":8388608)") != std::string::npos &&
            policy.find(R"("worker_shuffle_input_staging_bytes":8589934592)") != std::string::npos &&
            policy.find(R"("worker_broadcast_cache_bytes":2097152)") != std::string::npos &&
            policy.find(file_backed ? R"("worker_shuffle_output_memory_bytes":0)" :
                                      R"("worker_shuffle_output_memory_bytes":536870912)") != std::string::npos &&
            policy.find(file_backed ? R"("worker_shuffle_output_disk_bytes":0)" :
                                      R"("worker_shuffle_output_disk_bytes":16777216)") != std::string::npos,
        "shuffle policy log differs from initialized budgets");
    // The existing Worker retains both layout and media chosen at construction.
    require(::setenv("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES",file_backed ? "536870912" : "0",1)==0,
        "cannot change output fixture environment");
    setenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE","consolidated",1);
    server.start();
    DuckDBExecutor executor((root/"policy-spill").string());
    const auto input=root/"policy.parquet";
    executor.query("COPY (SELECT 0::BIGINT k FROM range(8192) t(i)) TO "+sql_string(input.string())+" (FORMAT PARQUET)");
    const StorageSchema schema{{1,"k",{},false}};
    const TableDefinition source({input},logical_scalar_schema(schema));
    const auto query=test::scan_query_fixture("storage_input",source);
    RemoteTask task;task.spec.identity={"default-storage",0,0,0};
    task.spec.native_fragment=test::fixed_task_fragment(query,{{"storage_input",source}});
    task.spec.output_directory="/remote/output";
    task.spec.inputs={{{},0,"file://"+input.string()}};
    task.spec.input_ports={{task.spec.native_fragment->sources.at(0).port,{0}}};
    task.spec.output_ports={{0,OutputLayout::Hash,4,0,1}};
    task.files={{}};
    NetworkClient client(server.endpoint(),3000);client.submit(server.incarnation(),task);
    const auto deadline=Clock::now()+std::chrono::seconds(10);
    RemoteStatus status;
    do {
        status=client.status(server.incarnation(),task.spec.identity);
        require(status.state=="queued" || status.state=="running" || status.state=="succeeded",status.detail().c_str());
        require(Clock::now()<deadline,"default storage Worker deadline");
        if(status.state!="succeeded")std::this_thread::sleep_for(std::chrono::milliseconds(5));
    } while(status.state!="succeeded");
    const auto folder=root/"default-worker"/ "tmp" / ("session-" +server.incarnation())/"tasks"/remote_task_key(task.spec.identity);
    require(!fs::exists(folder/"shuffle"),"default Worker consolidated despite startup policy");
    if (file_backed) for(const auto &output:status.result->outputs)
        require(fs::is_regular_file(folder/"output"/output_file_name(output.port,output.partition)),
            "file-backed Worker removed direct output");
    const auto hashes=client.output_hashes(server.incarnation(),*status.result);
    const auto found=std::find_if(status.result->outputs.begin(),status.result->outputs.end(),[](const auto &f){return f.rows>0;});
    require(found!=status.result->outputs.end(),"policy Worker lost rows");
    const auto position=static_cast<uint32_t>(found-status.result->outputs.begin());
    const auto &file=*found;
    const auto physical=folder/"output"/output_file_name(file.port,file.partition);
    if (!file_backed) require(!fs::exists(physical),"default managed Worker unexpectedly wrote this small payload to a file");
    const auto local=file_backed ? physical : root/"managed-output.parquet";
    if (!file_backed) {
        client.download(file.path.filename().string(),file.bytes,local);
        require(fingerprint_local_file(local).sha256==hashes[position],"managed result download changed payload");
    }
    const auto row_groups=executor.query("SELECT DISTINCT row_group_id FROM parquet_metadata("+sql_string(local.string())+")").rows;
    require(row_groups==1,"Writer split one native row group into vector-sized groups");
    const auto held=client.retain_result(server.incarnation(),*status.result,position,hashes[position],30000);
    CacheControlRequest cache{CacheControlAction::Register};
    cache.cache_id=1;
    cache.partition_count=1;
    cache.bytes=file.bytes;
    CacheControlReply cached, registration_cache;
    if (file_backed) {
        const auto registered=client.control_cache(server.incarnation(),cache);
        require(registered.state=="registered" && registered.registration_epoch &&
            client.control_cache(server.incarnation(),cache).registration_epoch==registered.registration_epoch,
            "cache registration did not replay");
        cache.registration_epoch=registered.registration_epoch;
        cache.action=CacheControlAction::Publish;
        cache.partition_version=1;
        cache.attempt=task.spec.identity;
        cache.output_port=file.port+1;
        cache.output_partition=file.partition;
        cache.sha256=hashes[position];
        require(client.control_cache(server.incarnation(),cache).state=="missing","wrong output port cached");
        cache.output_port=file.port;
        cache.sha256=std::string(64,'0');
        require(client.control_cache(server.incarnation(),cache).state=="missing","wrong selected receipt cached");
        cache.sha256=hashes[position];
        cached=client.control_cache(server.incarnation(),cache);
        require(cached.state=="published" &&
            client.control_cache(server.incarnation(),cache).artifact_key==cached.artifact_key,
            "selected cache publication did not replay");
        auto duplicate=cache;
        duplicate.cache_id=2;
        duplicate.action=CacheControlAction::Register;
        require(client.control_cache(server.incarnation(),duplicate).state=="registered","second cache registration failed");
        duplicate.action=CacheControlAction::Publish;
        registration_cache=client.control_cache(server.incarnation(),duplicate);
        require(registration_cache.state=="published","registration fence fixture did not publish");
        auto quota=duplicate;
        quota.action=CacheControlAction::Register;
        quota.cache_id=3;
        quota.bytes=1048576-2*file.bytes;
        require(client.control_cache(server.incarnation(),quota).state=="registered","cache quota fixture did not register");
        auto denied=quota;
        denied.cache_id=4;
        denied.bytes=file.bytes;
        require(client.control_cache(server.incarnation(),denied).state=="rejected","exhausted cache quota admitted registration");
        quota.action=CacheControlAction::Release;
        require(client.control_cache(server.incarnation(),quota).state=="closed","cache quota fixture did not release");
        require(client.control_cache(server.incarnation(),denied).state=="rejected","delayed registration resurrected after quota freed");
    }
    while(!client.close_query(server.incarnation(),task.spec.identity.query_id)) {
        require(Clock::now()<deadline,"default storage query cleanup");
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    const auto downloaded=root/"held-direct.parquet";
    client.download(held,file.bytes,downloaded);
    require(fingerprint_local_file(downloaded).sha256==hashes[position],"direct result retention changed payload");
    require(client.release_result(server.incarnation(),held),"direct result retention cleanup");
    if (file_backed) {
        const auto cold_source_removed=root/"cached-after-query-close.parquet";
        client.download(cached.artifact_key,file.bytes,cold_source_removed);
        require(fingerprint_local_file(cold_source_removed).sha256==hashes[position],
            "ordinary query cleanup revoked the independent disk cache");
        cache.action=CacheControlAction::Invalidate;
        require(client.control_cache(server.incarnation(),cache).state=="closed","cache invalidation did not drain");
        cache.action=CacheControlAction::Publish;
        require(client.control_cache(server.incarnation(),cache).state=="missing","late publish resurrected invalidated cache");
        cache.action=CacheControlAction::Release;
        require(client.control_cache(server.incarnation(),cache).state=="closed","cache release did not drain");
        cache.action=CacheControlAction::Register;
        require(client.control_cache(server.incarnation(),cache).state=="rejected","released cache id reopened");
        server.set_cluster_registration("cache-registration");
        const auto changed = client.inventory(server.incarnation());
        require(changed.registration_protocol && changed.installed_registration=="cache-registration" &&
            client.control_cache(server.incarnation(),cache).state=="missing",
            "replacement registration must fence an ambiguous retry under the old registration");
        bool rejected_read=false;
        try { client.download(registration_cache.artifact_key,file.bytes,root/"old-registration.parquet"); }
        catch (const NetworkError &) { rejected_read=true; }
        require(rejected_read,"registration transition allowed a new old-cache download");
        cache.registration="cache-registration";
        const auto current=client.control_cache(server.incarnation(),cache);
        require(current.state=="registered" && current.registration_epoch!=cache.registration_epoch,
            "new Worker registration reused the old cache epoch");
        cache.action=CacheControlAction::Release;
        require(client.control_cache(server.incarnation(),cache).state=="missing","old epoch closed the new cache");
        cache.registration_epoch=current.registration_epoch;
        require(client.control_cache(server.incarnation(),cache).state=="closed","new registration cache did not release");
    }
    unsetenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE");
}
}
int main(int argc,char **argv) {
    const auto root=fs::temp_directory_path()/("lemo-shuffle-comparison-"+std::to_string(getpid()));
    try {
        if(argc==8 && std::string(argv[1])=="--sample") {
            sample(argv[2],argv[3],static_cast<uint32_t>(std::stoul(argv[4])),static_cast<uint32_t>(std::stoul(argv[5])),std::string(argv[6])=="skew",std::string(argv[7])=="partitioned");
            return 0;
        }
        require(argc==1,"invalid comparison arguments");
        require(parse_materialized_shuffle_mode("direct")==MaterializedShuffleMode::Direct &&
            parse_materialized_shuffle_mode("consolidated")==MaterializedShuffleMode::Consolidated,"storage mode parser");
        for(const auto &bad:{"", "auto", "Direct", "consolidated "}) {
            bool rejected=false; try {parse_materialized_shuffle_mode(bad);}catch(const std::invalid_argument &){rejected=true;}
            require(rejected,"invalid storage mode accepted");
        }
        require(fs::create_directory(root),"comparison root exists");
        struct Scenario {uint32_t buckets,width; bool skew;};
        const std::vector<Scenario> scenarios{{8,1,false},{128,1,false},{128,32,true}};
        for(size_t i=0;i<scenarios.size();++i) {
            const auto &scenario=scenarios[i];
            // Both internal mode arguments must keep the mandatory managed batch path.
            std::string buffered_identity;
            for(const auto &buffering : {"immediate", "partitioned"}) {
                for(unsigned round=0;round<2;++round) {
                    const std::vector<std::string> modes=round ? std::vector<std::string>{"consolidated","direct"} :
                        std::vector<std::string>{"direct","consolidated"};
                    for(const auto &mode:modes) {
                        const auto directory=root/(std::to_string(i)+"-"+std::to_string(round)+"-"+buffering+"-"+mode);
                        child(fs::absolute(argv[0]).string(),{"--sample",directory.string(),mode,std::to_string(scenario.buckets),
                            std::to_string(scenario.width),scenario.skew?"skew":"uniform",buffering});
                        uint64_t bytes=0; std::string digest; std::ifstream in(directory/"summary.txt");
                        require(bool(in>>bytes>>digest) && bytes>0,"comparison summary missing");
                        const auto identity=std::to_string(bytes)+":"+digest;
                        if(buffered_identity.empty())buffered_identity=identity;
                        require(buffered_identity==identity,"internal mode or layout changed Shuffle payloads");
                    }
                }
            }
        }
        for (bool file_backed : {false,true})
            worker_policy_contract(root/(file_backed ? "policy-file" : "policy-managed"),file_backed);
        native_join_contract(root/"native-join");
        native_join_contract(root/"native-join-consolidated",true);
        external_cluster_contract(root/"external-cluster");
        // Keep compact measurements after all child processes and Worker scopes exit.
        const auto evidence=root/"evidence";
        std::vector<fs::path> measurements, generated;
        for(const auto &entry:fs::recursive_directory_iterator(root))
            if(entry.is_regular_file() && (entry.path().filename()=="summary.txt" ||
                entry.path().filename()=="sample.json" || entry.path().filename()=="cluster-summary.json"))
                measurements.push_back(entry.path());
        for(const auto &file:measurements) {
            const auto target=evidence/fs::relative(file,root);
            fs::create_directories(target.parent_path());fs::copy_file(file,target);
        }
        for(const auto &entry:fs::directory_iterator(root)) if(entry.path()!=evidence) generated.push_back(entry.path());
        for(const auto &path:generated) fs::remove_all(path);
        std::cout<<"PASS direct/consolidated Shuffle equivalence and measurements; artifacts="<<root<<'\n';
    } catch(const std::exception &error) {std::cerr<<error.what()<<" artifacts="<<root<<'\n';return 1;}
}
