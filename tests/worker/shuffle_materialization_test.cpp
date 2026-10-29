#include "cspark/worker/shuffle_io.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/worker/task_execution.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <chrono>
#include <cerrno>
#include <fstream>
#include <iostream>
#include <set>
#include <spawn.h>
#include <sstream>
#include <sys/resource.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

extern char **environ;
using namespace cspark;
namespace fs = std::filesystem;
namespace {
using Clock = std::chrono::steady_clock;
void require(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
double seconds(Clock::time_point start) { return std::chrono::duration<double>(Clock::now()-start).count(); }
double cpu(const rusage &usage) {
    return usage.ru_utime.tv_sec + usage.ru_utime.tv_usec/1e6 + usage.ru_stime.tv_sec + usage.ru_stime.tv_usec/1e6;
}
void sample(const fs::path &root, const std::string &mode, uint32_t buckets, uint32_t width, bool skew) {
    const auto policy = parse_materialized_shuffle_mode(mode);
    require(fs::create_directory(root), "sample requires a new private directory");
    DuckDBExecutor executor((root/"spill").string(),ExecutorResources{2,256000000,{}});
    constexpr uint64_t rows = 32768;
    const auto input = root/"input.parquet";
    const auto key = skew ? "CASE WHEN i%16<>0 THEN 1 ELSE i%997 END" : "i%997";
    executor.query("COPY (SELECT CASE WHEN i%17=0 THEN NULL ELSE ("+std::string(key)+") END::BIGINT k,"
        "(i%101)::BIGINT v,CASE WHEN i%19=0 THEN NULL ELSE repeat(md5((i%31)::VARCHAR),"+
        std::to_string(width)+") END s FROM range("+std::to_string(rows)+") t(i)) TO "+sql_string(input.string())+" (FORMAT PARQUET)");
    const Schema schema{{1,"k",{},true},{2,"v",{},false},{3,"s",{TypeKind::Varchar},true}};
    LocalPlan plan; plan.inputs={{0,schema}};
    LocalPlanNode scan; scan.schema=schema; plan.nodes={scan}; plan.outputs={{0,0,true}};
    TaskSpec spec; spec.identity={"shuffle-comparison",0,0,0}; spec.operation=TaskOperation::LocalPlan;
    spec.local_plan=plan; spec.inputs={{input,fs::file_size(input)}}; spec.input_ports={{0,{0}}};
    spec.output_ports={{0,OutputLayout::Hash,buckets,0,1}}; spec.output_directory=root/"output";
    NetworkServer depot({"127.0.0.1",0},"127.0.0.1",root/"depot"); depot.start();
    rusage before{},after{}; getrusage(RUSAGE_SELF,&before);
    const auto write_start=Clock::now(); execute_task(spec,&executor);
    const auto manifest=accept_result(spec); const auto write_seconds=seconds(write_start);
    ShuffleMaterializationMetrics metrics;
    const auto publication_start=Clock::now();
    const auto blocks=materialize_shuffle_outputs(spec,manifest,[] {},policy,&metrics);
    std::ostringstream identities; uint64_t bytes=0; std::set<fs::path> files;
    std::vector<std::string> hashes;
    for (size_t i=0;i<blocks.size();++i) {
        const auto &block=blocks[i]; const auto &output=manifest.outputs[i];
        const auto digest=block.segmented ? fingerprint_local_segment(block.file,block.offset,block.bytes) : fingerprint_local_file(block.file);
        hashes.push_back(digest.sha256);
        identities<<output.partition<<':'<<output.rows<<':'<<block.bytes<<':'<<digest.sha256<<';';
        const auto key="block-"+std::to_string(i);
        if(block.segmented) depot.publish_segment(key,block.file,block.offset,block.bytes);
        else depot.publish(key,block.file);
        bytes+=block.bytes; files.insert(block.file);
    }
    const auto publication_seconds=seconds(publication_start);
    require(files.size()==(policy==MaterializedShuffleMode::Direct ? buckets : 1),"incorrect physical file count");
    require(metrics.copied_bytes==(policy==MaterializedShuffleMode::Direct ? 0 : bytes),"incorrect consolidation copy accounting");
    fs::create_directory(root/"download");
    const auto fetch_start=Clock::now(); std::string locations="[";
    for (size_t i=0;i<blocks.size();++i) {
        const auto path=root/"download"/(std::to_string(i)+".parquet");
        RemoteFile source{depot.endpoint(),"block-"+std::to_string(i),blocks[i].bytes,{},{},InputOrigin::ExchangeOutput};
        ShuffleReader{}.fetch(static_cast<uint32_t>(i),source,path,[] {},nullptr,hashes[i]);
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
    json<<"{\"mode\":\""<<mode<<"\",\"rows\":"<<rows<<",\"buckets\":"<<buckets<<",\"string_repeat\":"<<width
        <<",\"skew\":"<<(skew?"true":"false")<<",\"write_seconds\":"<<write_seconds
        <<",\"publication_seconds\":"<<publication_seconds<<",\"fetch_seconds\":"<<fetch_seconds
        <<",\"scan_seconds\":"<<scan_seconds<<",\"process_cpu_seconds\":"<<cpu(after)-cpu(before)
        <<",\"process_peak_rss_bytes\":"<<rss<<",\"payload_bytes\":"<<bytes<<",\"physical_output_files\":"<<files.size()
        <<",\"consolidation_copy_bytes\":"<<metrics.copied_bytes<<",\"ru_inblock\":"<<after.ru_inblock-before.ru_inblock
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
void worker_policy_contract(const fs::path &root) {
    setenv("CSPARK_SHUFFLE_STORAGE","invalid",1);
    bool rejected=false;
    try { WorkerServer invalid({"127.0.0.1",0},"127.0.0.1",root/"invalid-worker"); }
    catch(const std::invalid_argument &) {rejected=true;}
    require(rejected,"Worker accepted invalid storage policy");
    unsetenv("CSPARK_SHUFFLE_STORAGE");
    WorkerServer server({"127.0.0.1",0},"127.0.0.1",root/"default-worker");
    // The existing Worker must retain its default even if the process setting changes.
    setenv("CSPARK_SHUFFLE_STORAGE","consolidated",1);
    server.start();
    DuckDBExecutor executor((root/"policy-spill").string());
    const auto input=root/"policy.parquet";
    executor.query("COPY (SELECT i::BIGINT k FROM range(17) t(i)) TO "+sql_string(input.string())+" (FORMAT PARQUET)");
    const Schema schema{{1,"k",{},false}};
    LocalPlan plan; plan.inputs={{0,schema}}; LocalPlanNode scan;scan.schema=schema;
    plan.nodes={scan};plan.outputs={{0,0,true}};
    RemoteTask task;task.spec.identity={"default-storage",0,0,0};task.spec.operation=TaskOperation::LocalPlan;
    task.spec.local_plan=plan;task.spec.output_directory="/remote/output";
    task.spec.inputs={{"/remote/source",fs::file_size(input)}}; task.spec.input_ports={{0,{0}}};
    task.spec.output_ports={{0,OutputLayout::Hash,4,0,1}};
    server.publish("source",input);
    task.files={{server.endpoint(),"source",fs::file_size(input),{},{},InputOrigin::CoordinatorSource}};
    NetworkClient client(server.endpoint(),3000);client.submit(server.incarnation(),task);
    const auto deadline=Clock::now()+std::chrono::seconds(10);
    RemoteStatus status;
    do {
        status=client.status(server.incarnation(),task.spec.identity);
        require(status.state=="queued" || status.state=="running" || status.state=="succeeded",status.detail.c_str());
        require(Clock::now()<deadline,"default storage Worker deadline");
        if(status.state!="succeeded")std::this_thread::sleep_for(std::chrono::milliseconds(5));
    } while(status.state!="succeeded");
    const auto folder=root/"default-worker"/("session-"+server.incarnation())/"tasks"/remote_task_key(task.spec.identity);
    require(!fs::exists(folder/"shuffle"),"default Worker consolidated despite startup policy");
    for(const auto &output:status.result->outputs)
        require(fs::is_regular_file(folder/"output"/output_file_name(TaskOperation::LocalPlan,output.port,output.partition)),
            "default Worker removed direct output");
    const auto hashes=client.output_hashes(server.incarnation(),*status.result);
    const auto &file=status.result->outputs.front();
    const auto held=client.retain_result(server.incarnation(),*status.result,0,hashes[0],30000);
    while(!client.close_query(server.incarnation(),task.spec.identity.query_id)) {
        require(Clock::now()<deadline,"default storage query cleanup");
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    const auto downloaded=root/"held-direct.parquet";
    client.download(held,file.bytes,downloaded);
    require(fingerprint_local_file(downloaded).sha256==hashes[0],"direct result retention changed payload");
    require(client.release_result(server.incarnation(),held),"direct result retention cleanup");
    unsetenv("CSPARK_SHUFFLE_STORAGE");
}
}
int main(int argc,char **argv) {
    const auto root=fs::temp_directory_path()/("cspark-shuffle-comparison-"+std::to_string(getpid()));
    try {
        if(argc==7 && std::string(argv[1])=="--sample") {
            sample(argv[2],argv[3],static_cast<uint32_t>(std::stoul(argv[4])),static_cast<uint32_t>(std::stoul(argv[5])),std::string(argv[6])=="skew");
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
            const auto &scenario=scenarios[i]; std::string expected;
            for(unsigned round=0;round<2;++round) {
                const std::vector<std::string> modes=round ? std::vector<std::string>{"consolidated","direct"} :
                    std::vector<std::string>{"direct","consolidated"};
                for(const auto &mode:modes) {
                    const auto directory=root/(std::to_string(i)+"-"+std::to_string(round)+"-"+mode);
                    child(fs::absolute(argv[0]).string(),{"--sample",directory.string(),mode,std::to_string(scenario.buckets),
                        std::to_string(scenario.width),scenario.skew?"skew":"uniform"});
                    uint64_t bytes=0; std::string digest; std::ifstream in(directory/"summary.txt");
                    require(bool(in>>bytes>>digest) && bytes>0,"comparison summary missing");
                    const auto identity=std::to_string(bytes)+":"+digest;
                    if(expected.empty())expected=identity;
                    require(expected==identity,"storage modes produced different bucket payloads");
                }
            }
        }
        worker_policy_contract(root);
        // Keep measurements and fixtures for inspection; they belong to this run.
        std::cout<<"PASS direct/consolidated Shuffle equivalence and measurements; artifacts="<<root<<'\n';
    } catch(const std::exception &error) {std::cerr<<error.what()<<" artifacts="<<root<<'\n';return 1;}
}
