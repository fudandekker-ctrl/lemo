#include "cspark/worker/hdfs_results.hpp"
#include "cspark/executor/output_writer.hpp"
#include "cspark/common/fingerprint.hpp"
#include "cspark/worker/worker.hpp"
#include "cspark/worker/shuffle_io.hpp"
#include "../native_task_fragment_fixture.hpp"
#include "../native_query_fixture.hpp"
#include "../native_resource_fixture.hpp"
#include "../registered_cluster_fixture.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/worker/server.hpp"
#include "../../src/protocol/result_wire.hpp"
#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <mutex>
#include <thread>
#include <unistd.h>

// Test worker implementation of the native bridge. Production uses the pinned
// Rust library. All faults live here, never in the engine or SDK configuration.
namespace fs=std::filesystem;
struct CsparkWriter {
    std::mutex mutex;
    std::condition_variable changed;
    fs::path file;
    std::ofstream output;
    std::atomic<bool> owned{false},drained{false},uncertain{false};
    bool cancelled=false,stall=false,write_stall=false,close_stall=false,close_failure=false;
    std::atomic<bool> close_entered{false};
    std::string error;
};
std::mutex registry_mutex;
std::vector<CsparkWriter *> writers;
extern "C" {
CsparkWriter *cspark_hdfs_new(const char *,const char *,const char *,const char *path) {
    auto *result=new CsparkWriter;
    result->file=fs::path(std::getenv("CSPARK_TEST_HDFS_ROOT"))/fs::path(path).relative_path();
    result->stall=result->file.string().find("stall")!=std::string::npos;
    result->write_stall=result->file.string().find("writepause")!=std::string::npos;
    result->close_stall=result->file.string().find("closepause")!=std::string::npos;
    result->close_failure=result->file.string().find("closefail")!=std::string::npos;
    fs::create_directories(result->file.parent_path());
    if(fs::exists(result->file)){result->error="already exists";result->drained=true;}
    else {result->owned=true;result->output.open(result->file,std::ios::binary);}
    if(result->file.string().find("unknown-create")!=std::string::npos) {
        result->owned=false;result->uncertain=true;result->drained=true;result->error="CREATE reply lost after remote creation";
    }
    std::lock_guard<std::mutex> lock(registry_mutex);writers.push_back(result);return result;
}
int cspark_hdfs_ready(CsparkWriter *writer) {
    std::unique_lock<std::mutex> lock(writer->mutex);
    while(writer->stall && !writer->cancelled)writer->changed.wait(lock);
    if(writer->cancelled){writer->error="cancelled";return -1;}
    return writer->error.empty()?0:-1;
}
int cspark_hdfs_write(CsparkWriter *writer,const unsigned char *data,size_t bytes) {
    std::unique_lock<std::mutex> lock(writer->mutex);
    while(writer->write_stall && !writer->cancelled)writer->changed.wait(lock);
    if(writer->cancelled){writer->error="cancelled write";return -1;}
    writer->output.write(reinterpret_cast<const char *>(data),bytes);return writer->output?0:-1;
}
int cspark_hdfs_close(CsparkWriter *writer) {
    std::unique_lock<std::mutex> lock(writer->mutex);writer->close_entered=true;
    while(writer->close_stall && !writer->cancelled)writer->changed.wait(lock);
    if(writer->cancelled){writer->error="cancelled close; native completion pending";return -1;}
    writer->output.close();writer->drained=true;
    if(writer->close_failure){writer->error="Failed to complete file in time";return -1;}
    return 0;
}
void cspark_hdfs_cancel(CsparkWriter *writer) {
    std::lock_guard<std::mutex> lock(writer->mutex);writer->cancelled=true;writer->changed.notify_all();
    if(!writer->stall && !writer->write_stall && !writer->close_stall){writer->output.close();writer->drained=true;}
}
const char *cspark_hdfs_error(const CsparkWriter *writer){return writer->error.c_str();}
bool cspark_hdfs_drained(const CsparkWriter *writer){return writer->drained;}
bool cspark_hdfs_owned(const CsparkWriter *writer){return writer->owned;}
bool cspark_hdfs_uncertain(const CsparkWriter *writer){return writer->uncertain;}
void cspark_hdfs_free(CsparkWriter *writer){
    std::lock_guard<std::mutex> lock(registry_mutex);
    writers.erase(std::remove(writers.begin(),writers.end(),writer),writers.end());delete writer;
}
}
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
void drain_stalled() {
    std::lock_guard<std::mutex> lock(registry_mutex);
    for(auto *writer:writers)if(writer->stall || writer->write_stall || writer->close_stall) {std::lock_guard<std::mutex> guard(writer->mutex);writer->output.close();writer->drained=true;}
}
int main(int argc,char **argv) {
    try {
        check(argc==3,"expected root and endpoint");const fs::path root=argv[1];
        setenv("CSPARK_TEST_HDFS_ROOT",(root/"remote").c_str(),1);
        setenv("CSPARK_HDFS_ENDPOINT",argv[2],1);setenv("CSPARK_HDFS_AUTHORITY","contract",1);
        cspark::HdfsResultStore store("hdfs://contract/results","session",1024*1024);
        auto factory=store.scoped("q","healthy",7,[]{});
        auto sink=factory->create("port-7-part-0.parquet");sink->append("abc",3);
        auto payload=sink->seal();sink.reset();store.reap();
        check(store.charged_bytes()==3 && !store.query_drained("q"),"held candidate lost charge or query drain fence");
        char data[3]{};payload->read(0,data,3);check(std::string(data,3)=="abc","candidate positional read changed bytes");
        auto native=std::dynamic_pointer_cast<const cspark::HdfsResultBuffer>(payload);
        auto entry=native->entry();cspark::promote_hdfs_result(*entry);
        check(store.query_drained("q"),"delivered independent lease blocked Query close");
        auto reader=payload;payload.reset();native.reset();store.reap();
        check(store.charged_bytes()==3 && !cspark::hdfs_result_deleted(*entry),"reader did not pin candidate");
        std::ofstream(root/"delete-fail")<<"fail";
        reader.reset();bool delete_failed=false;try{store.reap();}catch(const std::exception &){delete_failed=true;}
        check(delete_failed && store.charged_bytes()==3,"failed delete returned quota or lost failure");
        fs::remove(root/"delete-fail");store.reap();
        check(store.charged_bytes()==0 && cspark::hdfs_result_deleted(*entry),"delete retry did not return quota");
        // Cancellation must return while its native operation is still pending.
        auto stalled=store.scoped("cancel","stall",0,[]{});
        auto pending=std::async(std::launch::async,[&]{try{auto output=stalled->create("port-0-part-0.parquet");return false;}catch(const std::exception &){return true;}});
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(2);
        for(;;){
            bool entered=false;{std::lock_guard<std::mutex> lock(registry_mutex);for(auto *writer:writers)entered=entered || writer->stall;}
            if(entered)break;
            check(std::chrono::steady_clock::now()<deadline,"stalled CREATE did not enter");std::this_thread::yield();
        }
        stalled->request_stop();
        check(pending.wait_for(std::chrono::seconds(2))==std::future_status::ready && pending.get(),"cancel waited for native drain");
        store.reap();check(!store.query_drained("cancel"),"unknown CREATE lost its owner");
        auto healthy=store.scoped("other","other",0,[]{});auto healthy_sink=healthy->create("port-0-part-0.parquet");
        healthy_sink->append("ok",2);auto healthy_payload=healthy_sink->seal();healthy_sink.reset();
        check(healthy_payload->size()==2,"cancelling one Task stopped its peer");
        drain_stalled();store.reap();check(store.query_drained("cancel"),"late CREATE did not drain");
        healthy_payload.reset();store.reap();check(store.charged_bytes()==0,"peer leaked charge");
        auto writing=store.scoped("write-cancel","writepause",0,[]{});
        auto write_sink=writing->create("port-0-part-0.parquet");
        auto pending_write=std::async(std::launch::async,[sink=std::move(write_sink)]() mutable {
            try{sink->append("abc",3);return false;}catch(const std::exception &){sink.reset();return true;}
        });
        const auto write_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(2);
        while(store.charged_bytes()!=3) {
            check(std::chrono::steady_clock::now()<write_deadline,"stalled write did not enter");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        writing->request_stop();
        check(pending_write.wait_for(std::chrono::seconds(2))==std::future_status::ready && pending_write.get(),"write cancellation waited for remote drain");
        store.reap();check(store.charged_bytes()==3 && !store.query_drained("write-cancel"),"pending write returned its charge");
        drain_stalled();store.reap();check(store.charged_bytes()==0,"drained cancelled write retained charge");
        auto closing=store.scoped("close-cancel","closepause",0,[]{});
        auto close_sink=closing->create("port-0-part-0.parquet");close_sink->append("abc",3);
        auto pending_close=std::async(std::launch::async,[sink=std::move(close_sink)]() mutable {
            try{auto output=sink->seal();return false;}catch(const std::exception &){sink.reset();return true;}
        });
        const auto close_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(2);
        for(;;) {
            bool entered=false;{std::lock_guard<std::mutex> lock(registry_mutex);for(auto *writer:writers)entered=entered || (writer->close_stall && writer->close_entered);}
            if(entered)break;
            check(std::chrono::steady_clock::now()<close_deadline,"stalled completion did not enter");std::this_thread::yield();
        }
        check(pending_close.wait_for(std::chrono::milliseconds(0))!=std::future_status::ready,"unconfirmed output became publishable");
        closing->request_stop();
        check(pending_close.wait_for(std::chrono::seconds(2))==std::future_status::ready && pending_close.get(),"close cancellation waited for native completion");
        store.reap();check(store.charged_bytes()==3 && !store.query_drained("close-cancel"),"pending completion returned its charge or owner");
        auto close_peer=store.scoped("close-peer","close-peer",0,[]{});auto peer_sink=close_peer->create("port-0-part-0.parquet");
        peer_sink->append("ok",2);auto peer_output=peer_sink->seal();peer_sink.reset();check(peer_output->size()==2,"cancelled completion stopped a peer");
        peer_output.reset();store.reap();check(store.charged_bytes()==3,"completion peer retained charge");
        drain_stalled();store.reap();check(store.charged_bytes()==0 && store.query_drained("close-cancel"),"drained completion failed to clean up");
        auto failing_close=store.scoped("close-failure","closefail",0,[]{});
        auto failed_sink=failing_close->create("port-0-part-0.parquet");failed_sink->append("abc",3);
        bool failed_completion=false;try{auto output=failed_sink->seal();}catch(const std::exception &){failed_completion=true;}
        check(failed_completion,"failed completion produced a publishable buffer");failed_sink.reset();
        std::ofstream(root/"delete-fail")<<"fail";
        try{store.reap();}catch(const std::exception &){}
        check(store.charged_bytes()==3 && !store.query_drained("close-failure"),"failed completion lost charge before deletion");
        fs::remove(root/"delete-fail");store.reap();
        check(store.charged_bytes()==0 && store.query_drained("close-failure"),"failed completion cleanup did not return charge");
        const auto preexisting=root/"remote/results/session/candidate-conflict-port-0-part-0.parquet";
        {std::ofstream out(preexisting);out<<"keep";}
        auto conflict=store.scoped("conflict","conflict",0,[]{});bool rejected=false;
        try{auto output=conflict->create("port-0-part-0.parquet");}catch(const std::exception &){rejected=true;}
        store.reap();check(rejected && fs::file_size(preexisting)==4,"preexisting result was overwritten or deleted");
        cspark::HdfsResultStore quota("hdfs://contract/results","quota",3);
        auto limited=quota.scoped("quota","quota",0,[]{});auto limited_sink=limited->create("port-0-part-0.parquet");
        limited_sink->append("abc",3);rejected=false;
        try{limited_sink->append("d",1);}catch(const std::exception &){rejected=true;}
        limited_sink.reset();check(rejected && quota.charged_bytes()==3,"candidate quota was bypassed or returned before deletion");
        quota.reap();check(quota.charged_bytes()==0,"deleted quota candidate retained charge");
        cspark::HdfsResultStore unknown("hdfs://contract/results","unknown",3);
        auto uncertain=unknown.scoped("unknown","unknown-create",0,[]{});rejected=false;
        try{auto output=uncertain->create("port-0-part-0.parquet");}catch(const std::exception &){rejected=true;}
        bool cleanup_unknown=false;try{unknown.reap();}catch(const std::exception &){cleanup_unknown=true;}
        check(rejected && cleanup_unknown && unknown.pending_candidates()==1 && !unknown.query_drained("unknown"),"unknown CREATE lost its ownership record");
        // Drive the real DuckDB Parquet callbacks into the candidate sink.
        cspark::DuckDBExecutor executor((root/"spill").string());
        auto output_store=store.scoped("sql","sql",0,[&]{executor.check_stopped();});
        setenv("CSPARK_STORAGE_MODE","cluster",1);setenv("CSPARK_RESULT_ROOT","hdfs://contract/results",1);
        setenv("CSPARK_HDFS_RESULT_WRITE","native",1);
        setenv("CSPARK_SHUFFLE_OUTPUT_MEMORY_BYTES","0",1);
        cspark::WorkerNode node(root/"node",cspark::ExecutorResources{1,128ULL*1024*1024});
        cspark::TaskSpec spec;spec.identity={"select-result",1,0,0};spec.output_directory=root/"output";
        spec.output_ports={{0,cspark::OutputLayout::Single,1,0,0}};spec.result_port=0;
        spec.native_fragment=cspark::test::fixed_task_fragment(cspark::test::resource_query_fixture(),{});
        auto task_executor=node.open_task();std::vector<std::string> hashes;std::vector<cspark::MaterializedShuffleBlock> blocks;
        node.execute(spec,*task_executor,cspark::PartitionWriteMode::Immediate,&hashes,{}, {},false,&blocks);
        check(blocks.size()==1 && blocks[0].buffer && blocks[0].file.empty(),"SELECT result was materialized locally");
        check(!fs::exists(spec.output_directory/cspark::output_file_name(0,0)),"SELECT result has a local Parquet copy");
        auto result=std::dynamic_pointer_cast<const cspark::HdfsResultBuffer>(blocks[0].buffer);
        check(bool(result),"SELECT result did not use HDFS candidate writer");
        const auto uri=cspark::hdfs_result_uri(*result->entry());
        const auto remote=root/"remote"/fs::path(uri.substr(uri.find('/',7))).relative_path();
        const auto fingerprint=cspark::fingerprint_local_file(remote);
        check(fingerprint.bytes==blocks[0].bytes && fingerprint.sha256==hashes[0],"streamed SELECT receipt differs");
        int64_t value=0;
        executor.query("SELECT value::BIGINT FROM read_parquet("+cspark::sql_string(remote.string())+")",[&](duckdb_data_chunk chunk){
            value=*static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)));return true;
        });
        check(value==42,"DuckDB SELECT Parquet result changed");
        result.reset();blocks.clear();node.reap_remote_results();
        check(!fs::exists(remote),"unselected SELECT candidate was not reclaimed");
        auto intermediate=spec;intermediate.result_port.reset();intermediate.identity.query_id="shuffle-local";intermediate.output_directory=root/"shuffle-local";
        node.execute(intermediate,*task_executor,cspark::PartitionWriteMode::Immediate,&hashes,{}, {},false,&blocks);
        check(blocks.size()==1 && !blocks[0].buffer && fs::is_regular_file(blocks[0].file),"ordinary Shuffle was routed to HDFS or requires the optional memory store");
        blocks.clear();
        // Cross the real Master selection -> Worker independent lease boundary.
        cspark::WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"rpc-worker");worker.start();
        const auto query=cspark::test::resource_query_fixture();
        const auto plan=cspark::compile_native_query(query,{},1);
        cspark::NetworkOptions options;options.task_timeout_ms=10000;
        cspark::test::RegisteredCoordinator coordinator(root/"master",{worker.endpoint()},options);
        const auto delivered=coordinator.execute_result(plan,cspark::QueryResultDelivery::RemotePartitions);
        check(delivered.artifact.empty() && delivered.remote_files.size()==1,"Master materialized the SELECT result locally");
        const auto &file=delivered.remote_files.front();cspark::NetworkClient client(file.owner,5000);
        cspark::ResultDescriptor descriptor{file.key,query.native_blocks.front().output_schema,{2,1024}};
        const auto batch=cspark::protobuf::from_wire(*client.read_result(file.incarnation,file.key,"reader",0,descriptor),descriptor.limits);
        check(batch.rows==std::vector<cspark::ResultRow>{{"42"}},"selected HDFS SELECT result changed");
        client.close_result(file.incarnation,file.key,"reader");
        const auto release_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while(!client.release_result(file.incarnation,file.key)) {
            check(std::chrono::steady_clock::now()<release_deadline,"selected HDFS result did not release");
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        for(const auto &path:fs::recursive_directory_iterator(root/"rpc-worker"))
            check(path.path().extension()!=".parquet","RPC Worker retained a local SELECT Parquet copy");
        std::cout<<"HDFS result lifecycle contracts passed\n";
        return 0;
    } catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
