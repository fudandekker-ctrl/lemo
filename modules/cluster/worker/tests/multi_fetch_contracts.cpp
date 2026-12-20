#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/common/cancellation.hpp"
#include "../src/shuffle_inputs.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <ctime>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <set>
#include <thread>
#include <future>
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
namespace fs=std::filesystem;
using namespace lemo;
namespace {
void check(bool ok,const char *text){if(!ok)throw std::runtime_error(text);}
}
void multi_fetch_contracts(const fs::path &root,bool shared_readers_required,bool measure) {
    // This fixture deliberately blocks one callback on every execution lane.
    // Keep its original single-artifact/context assertions and measurements;
    // a batch stream calls consecutive block notifications on the same lane.
    struct SingleArtifactMode {
        bool present;std::string previous;
        SingleArtifactMode():present(lemo::get_environment("LEMO_WORKER_SHUFFLE_BATCH_FETCH_ENABLED")!=nullptr),
            previous(present?lemo::get_environment("LEMO_WORKER_SHUFFLE_BATCH_FETCH_ENABLED"):"") {setenv("LEMO_WORKER_SHUFFLE_BATCH_FETCH_ENABLED","0",1);}
        ~SingleArtifactMode(){if(present)setenv("LEMO_WORKER_SHUFFLE_BATCH_FETCH_ENABLED",previous.c_str(),1);else unsetenv("LEMO_WORKER_SHUFFLE_BATCH_FETCH_ENABLED");}
    } single_artifact_mode;
    fs::create_directories(root);
    const auto source=root/"source";{std::ofstream out(source);out<<"ready";}
    NetworkServer server({"127.0.0.1",0},"127.0.0.1",root/"server");server.publish("block",source);server.start();
    const auto digest=fingerprint_local_file(source).sha256;
    for(unsigned count:{2u,4u,8u})for(bool memory:{false,true}) {
        const auto destination=root/(std::to_string(count)+(memory?"-memory":"-file"));
        ShuffleReadBudget budget(100,4,4);
        auto store=std::make_shared<worker_detail::ShuffleInputStore>(100,"multi-fetch");
        const auto requests_for=[&] {
            if(!memory)fs::create_directories(destination);
            std::vector<ShuffleReadRequest> requests;
            for(unsigned i=0;i<count;++i) {
                ShuffleReadRequest request{100+i,{server.endpoint(),"block",5},destination/std::to_string(i),digest};
                if(memory){request.destination.clear();request.memory=store->allocate(5);check(bool(request.memory),"multi fetch allocation failed");}
                requests.push_back(std::move(request));
            }
            return requests;
        };
        const auto verify=[&](const auto &requests) {
            for(const auto &request:requests) {
                if(memory)check(std::string(request.memory->memory.get(),5)=="ready","multi fetch changed memory payload");
                else check(fingerprint_local_file(request.destination).sha256==digest,"multi fetch changed file payload");
            }
        };
        const auto caller=std::this_thread::get_id();
        std::mutex mutex;std::condition_variable changed;std::set<std::thread::id> contexts;
        std::set<uint32_t> completed;
        auto requests=requests_for();
        // The first callback on each execution context waits for its peers.
        // One fast worker cannot consume the whole queue and hide other lanes.
        ShuffleReader{}.fetch_many(requests,budget,[]{},[&](uint32_t input,bool success) {
            check(input>=100 && input<100+count,"multi fetch changed completion identity");
            if(!success)return; // Preserve the original fetch error instead of masking it in the observer.
            std::unique_lock<std::mutex> lock(mutex);
            check(completed.insert(input).second,"duplicate multi fetch completion");
            contexts.insert(std::this_thread::get_id());changed.notify_all();
            check(changed.wait_for(lock,std::chrono::seconds(3),[&]{return contexts.size()==std::min(4u,count);}),
                "multi fetch lost parallel execution lanes");
        });
        verify(requests);
        check(completed.size()==count,"multi fetch lost completion");
        if(shared_readers_required)check(contexts.count(caller)==0 && budget.execution_stats().threads==4,
            "multi fetch bypassed the Worker shared readers");
        std::cout<<"MULTI_FETCH_CONTEXT requests="<<count<<" memory="<<memory<<" lanes="<<contexts.size()
            <<" child_contexts="<<contexts.size()-contexts.count(caller)<<" caller="<<contexts.count(caller)<<'\n';
        requests.clear();fs::remove_all(destination);check(store->used()==0,"multi fetch retained memory after reader exit");
        if(measure)for(unsigned sample=0;sample<6;++sample) {
            const auto begin=std::chrono::steady_clock::now();const auto cpu=std::clock();
            for(unsigned group=0;group<16;++group) {
                auto batch=requests_for();ShuffleReader{}.fetch_many(batch,budget,[]{},{});verify(batch);
                batch.clear();fs::remove_all(destination);
            }
            const auto elapsed=std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-begin).count();
            const auto cpu_us=1000000.0*(std::clock()-cpu)/CLOCKS_PER_SEC;
            std::cout<<"MULTI_FETCH_COST requests="<<count<<" memory="<<memory<<" groups=16 warmup="<<(sample==0)
                <<" sample="<<sample<<" wall_us="<<elapsed<<" process_cpu_us="<<cpu_us<<'\n';
        }
        if(!measure) {
            auto batch=requests_for();std::atomic<unsigned> cancelled_callbacks{0};bool cancelled=false;
            try {ShuffleReader{}.fetch_many(batch,budget,[]{throw Cancelled();},[&](uint32_t,bool){++cancelled_callbacks;});}
            catch(const Cancelled &){cancelled=true;}
            check(cancelled && !cancelled_callbacks,"cancelled multi fetch reported completion");
            bool callback_failure=false;
            try {ShuffleReader{}.fetch_many(batch,budget,[]{},[](uint32_t,bool){throw std::runtime_error("multi callback failure");});}
            catch(const std::runtime_error &error){callback_failure=std::string(error.what())=="multi callback failure";}
            check(callback_failure,"multi fetch swallowed completion failure");
            std::vector<std::shared_ptr<void>> permits;
            const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(2);
            for(unsigned i=0;i<4;++i)permits.push_back(budget.reserve_read(server.endpoint(),[&]{check(std::chrono::steady_clock::now()<until,"multi fetch leaked read quota");}));
            batch.clear();check(store->used()==0,"failed multi fetch retained memory");
        }
    }
    server.stop();server.join();
}

namespace {
class BusyArtifacts final : public wire::Transport::Service {
public:
    bool transient_io = false;
    std::mutex mutex;
    std::map<std::string,unsigned> calls;
    unsigned count(const std::string &key) {std::lock_guard<std::mutex> lock(mutex);return calls[key];}
    grpc::Status DownloadBatch(grpc::ServerContext *,const wire::ArtifactBatchRequest *request,
        grpc::ServerWriter<wire::ArtifactBatchChunk> *writer) override {
        if (request->artifacts_size()!=2 || request->artifacts(0).key().find("qualification-batch-")!=0)
            return {grpc::StatusCode::UNIMPLEMENTED,"fixture has no general batching"};
        for (unsigned slot=0;slot<2;++slot) {
            {std::lock_guard<std::mutex> lock(mutex);++calls[request->artifacts(slot).key()];}
            wire::ArtifactBatchChunk chunk; chunk.set_slot(slot); chunk.set_data(slot ? "re" : "ready");
            if (!writer->Write(chunk)) return grpc::Status::CANCELLED;
            chunk.clear_data(); chunk.set_end(true);
            if (slot) {chunk.set_status_code(grpc::StatusCode::UNAVAILABLE);chunk.set_error("temporary failure");}
            if (!writer->Write(chunk)) return grpc::Status::CANCELLED;
        }
        return grpc::Status::OK;
    }
    grpc::Status Download(grpc::ServerContext *context,const wire::ArtifactRequest *request,
        grpc::ServerWriter<wire::ArtifactChunk> *writer) override {
        unsigned call;
        {std::lock_guard<std::mutex> lock(mutex);call=++calls[request->key()];}
        if(request->key()=="missing")return {grpc::StatusCode::NOT_FOUND,"missing selected output"};
        wire::ArtifactChunk chunk;
        if(transient_io && request->key()=="watchdog-once" && call==1) {
            chunk.set_data("re");writer->Write(chunk);
            const auto end=std::chrono::steady_clock::now()+std::chrono::seconds(5);
            while(!context->IsCancelled() && std::chrono::steady_clock::now()<end)
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            return grpc::Status::CANCELLED;
        }
        if(request->key()=="always" || request->key()=="always-fallback" ||
           (request->key().find("once")==0 && call==1)) {
            // Exercise whole-block restart after a partial transfer too.
            chunk.set_data(transient_io && request->key()=="once-memory"?"ready":"re");writer->Write(chunk);
            return {transient_io?(request->key()=="once-memory"?grpc::StatusCode::DEADLINE_EXCEEDED:grpc::StatusCode::UNAVAILABLE):grpc::StatusCode::RESOURCE_EXHAUSTED,"artifact transfer temporarily unavailable"};
        }
        chunk.set_data(request->key()=="corrupt"?"wrong":"ready");writer->Write(chunk);
        return grpc::Status::OK;
    }
};
}
void shuffle_busy_contracts(const fs::path &root,bool transient_io) {
    fs::create_directories(root);
    BusyArtifacts service;service.transient_io=transient_io;grpc::ServerBuilder builder;int port=0;
    builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
    builder.RegisterService(&service);auto server=builder.BuildAndStart();
    check(server && port,"busy fixture did not start");
    struct Stop {grpc::Server *server;~Stop(){server->Shutdown();server->Wait();}} stop{server.get()};
    const Endpoint busy{"127.0.0.1",static_cast<uint16_t>(port)};
    const auto file=root/"source";{std::ofstream out(file);out<<"ready";}
    NetworkServer healthy({"127.0.0.1",0},"127.0.0.1",root/"healthy");healthy.publish("block",file);healthy.start();
    const auto digest=fingerprint_local_file(file).sha256;
    const auto wait=[&](auto condition) {
        const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(2);
        while(!condition()) {check(std::chrono::steady_clock::now()<until,"busy fixture progress timed out");std::this_thread::sleep_for(std::chrono::milliseconds(5));}
    };
    const auto check_drained = [&](ShuffleReadBudget &budget, unsigned retries) {
        const auto stats = budget.execution_stats();
        check(stats.threads == 1 && stats.running == 0 && stats.batches == 0 && stats.queued == 0,
            "busy retry retained work or exceeded one reader lane");
        check(stats.busy_retries == (transient_io ? 0u : retries), "wrong retry classification");
    };
    {
        // Distinct batches have independent backoff deadlines, even on one reader.
        ShuffleReadBudget budget(100,1,1);
        const auto retry_once = [&](bool memory, std::promise<void> healthy_read) {
            worker_detail::ShuffleInputStore store(100, "busy-inputs");
            const std::string key = memory ? "once-memory" : "once-file";
            const uint32_t retry_input = memory ? 19 : 17;
            const uint32_t healthy_input = retry_input + 1;
            ShuffleReadRequest request{retry_input, {busy,key,5}, root/key, digest};
            if (memory) {
                request.destination.clear();
                request.memory = store.allocate(5);
                check(bool(request.memory), "busy retry allocation failed");
            }
            ShuffleReadRequest other{healthy_input, {healthy.endpoint(),"block",5}, root/(key+"-healthy"), digest};
            unsigned completed = 0;
            ShuffleReader{}.fetch_many({request,other}, budget, []{}, [&](uint32_t input, bool success) {
                check(success && (input == retry_input || input == healthy_input),
                    "retry emitted a failed or foreign completion");
                ++completed;
                if (input == healthy_input) {
                    check(service.count(key) == 1, "healthy read did not complete during its batch's backoff");
                    healthy_read.set_value();
                }
            });
            check(completed == 2 && service.count(key) == 2,
                "busy completion was duplicated or request was lost");
            check(memory ? std::string(request.memory->memory.get(),5) == "ready"
                         : fingerprint_local_file(request.destination).sha256 == digest,
                "partial busy retry changed selected block bytes");
        };
        const auto start_deferred_read = [&](bool memory) {
            std::promise<void> progress;
            auto ready = progress.get_future();
            auto work = std::async(std::launch::async, retry_once, memory, std::move(progress));
            check(ready.wait_for(std::chrono::seconds(2)) == std::future_status::ready,
                "healthy source did not make progress during backoff");
            ready.get();
            check(work.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready,
                "busy retry did not defer the source");
            return work;
        };
        // If both batches arrive together the owner limit can let the second
        // healthy read run before its first busy request. Gate only that first turn.
        auto file_read = start_deferred_read(false);
        auto memory_read = start_deferred_read(true);
        file_read.get();
        memory_read.get();
        check_drained(budget, 2);
    }
    {
        ShuffleReadBudget budget(100,1,1);CancellationSource cancel;std::atomic<unsigned> callbacks{0};
        ShuffleReadRequest request{21,{busy,"always",5},root/"cancel",digest};
        auto work=std::async(std::launch::async,[&] {
            try {ShuffleReader{}.fetch_many({request},budget,CancellationContext{}.with(cancel.token()),[&](uint32_t,bool){++callbacks;});}
            catch(const Cancelled &){return true;}return false;
        });
        struct CancelReadOnExit {
            CancellationSource &source;
            ~CancelReadOnExit(){source.cancel();}
        } cancel_on_exit{cancel};
        // Observe the retry wait, rather than racing cancellation against the
        // first in-flight RPC and its completion callback.
        wait([&]{return service.count("always")==1 && budget.execution_stats().running==0;});
        check(work.wait_for(std::chrono::milliseconds(0))!=std::future_status::ready,"busy fixture did not enter retry wait");
        cancel.cancel();
        check(work.wait_for(std::chrono::seconds(1))==std::future_status::ready && work.get(),"busy backoff ignored cancellation");
        check(callbacks==0 && budget.execution_stats().running==0 && !fs::exists(request.destination),"cancelled busy read retained work");
    }
    {
        ShuffleReadBudget budget(100,1,1);
        // Distinct artifact keys keep the two primary attempt counts observable.
        const auto before = service.count("always");
        auto exhausted = std::async(std::launch::async, [&] {
            ShuffleReadRequest request{31,{busy,"always",5},root/"exhausted",digest};
            unsigned callbacks = 0;
            bool failed = false;
            try {
                ShuffleReader{}.fetch_many({request}, budget, []{}, [&](uint32_t input, bool success) {
                    check(input == 31 && !success, "wrong final busy completion");
                    ++callbacks;
                });
            } catch (const ShuffleFetchFailure &error) {
                failed = error.input == 31;
            }
            check(failed && callbacks == 1 && service.count("always") == before + 4,
                "persistent busy did not exhaust its bounded fetch retries");
            check(!fs::exists(request.destination), "busy exhaustion published partial data");
        });
        ShuffleReadRequest request{61,{busy,"always-fallback",5},root/"fallback",digest};
        request.source.fallback = healthy.endpoint();
        request.source.fallback_key = "block";
        ShuffleReader{}.fetch_many({request}, budget, []{}, {});
        exhausted.get();
        check(service.count("always-fallback") == 4 && fingerprint_local_file(request.destination).sha256 == digest,
            "busy exhaustion lost the selected fallback output");
        check_drained(budget, 6);
    }
    {
        ShuffleReadBudget budget(100,1,1);
        auto lease=ShuffleReader{}.fetch(51,{busy,"once-single",5},root/"single",[]{},budget,digest);
        check(bool(lease) && fingerprint_local_file(root/"single").sha256==digest &&
            budget.execution_stats().busy_retries==(transient_io?0u:1u) && service.count("once-single")==2,
            "single window read did not preserve its successful read lease after busy retry");
        lease.reset();
    }
    for(const auto &key:{"missing","corrupt"}) {
        ShuffleReadBudget budget(100,1,1);ShuffleReadRequest request{41,{busy,key,5},root/key,digest};bool failed=false;
        try {ShuffleReader{}.fetch_many({request},budget,[]{},{});}
        catch(const ShuffleFetchFailure &error) {
            const std::string expected=std::string(key)=="missing" ? "missing selected output" :
                "Shuffle input digest differs from selected output";
            const std::string message = error.what();
            failed=error.input==41 && (message==expected || message.rfind(expected + " [artifact_download ", 0)==0);
            if (!failed) std::cerr << "permanent fetch: expected=" << expected << " actual=" << error.what() << " input=" << error.input << '\n';
        }
        check(failed && service.count(key)==1 && budget.execution_stats().busy_retries==0 &&
            !fs::exists(request.destination),"permanent fetch error lost its cause or published partial data");
    }
    if(transient_io) {
        ShuffleReadBudget budget(100,1,1);
        ShuffleReadRequest request{71,{busy,"watchdog-once",5},root/"watchdog-once",digest};
        unsigned completed=0;
        ShuffleReader{}.fetch_many({request},budget,[]{},[&](uint32_t,bool success){check(success,"watchdog retry reported interim failure");++completed;});
        check(completed==1 && service.count("watchdog-once")==2 &&
            fingerprint_local_file(request.destination).sha256==digest,"watchdog timeout did not restart and verify the same block");
    }
    healthy.stop();healthy.join();
}

// Fault-side service supplies only the Master's qualification reply; real
// production ShuffleReader owns transfer, classification, retry and cleanup.
void shuffle_output_check_contracts(const fs::path &root) {
    fs::create_directories(root);
    class Qualification final : public wire::Cluster::Service {
    public:
        std::atomic<unsigned> calls{0};
        ShuffleOutputState state = ShuffleOutputState::Unknown;
        bool unavailable = false;
        bool unsupported = false;
        grpc::Status CheckShuffleOutput(grpc::ServerContext *, const wire::ShuffleBlockIdentity *request,
            wire::ShuffleOutputStatus *response) override {
            ++calls;
            check(request->producer().query_id()=="qualification" && request->incarnation()=="original",
                "qualification lost exact producer identity");
            if (unsupported) return {grpc::StatusCode::UNIMPLEMENTED,"old Master"};
            if (unavailable) return {grpc::StatusCode::UNAVAILABLE,"qualification unavailable"};
            response->set_state(static_cast<unsigned>(state)); return grpc::Status::OK;
        }
    } qualification;
    BusyArtifacts artifacts; artifacts.transient_io = true;
    grpc::ServerBuilder builder; int port = 0;
    builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
    builder.RegisterService(&artifacts); builder.RegisterService(&qualification);
    auto server = builder.BuildAndStart(); check(server && port,"qualification server did not start");
    struct Stop {grpc::Server *server; ~Stop(){server->Shutdown();server->Wait();}} stop{server.get()};
    const Endpoint endpoint{"127.0.0.1",static_cast<uint16_t>(port)};
    const ShuffleOutputCheck proof{endpoint,{{"qualification",1,2,3},"original",0,0,{}}};
    const auto digest = fingerprint_bytes("ready").sha256;
    // Both disk and memory paths terminate at one failed transfer only when
    // the precise selection is positively revoked. Successful reads never probe.
    for (bool memory : {false,true}) {
        qualification.state = ShuffleOutputState::Revoked;
        ShuffleReadBudget budget(100,1,1);
        worker_detail::ShuffleInputStore store(100,"qualification-input");
        const std::string key = memory ? "once-revoked-memory" : "once-revoked-file";
        ShuffleReadRequest request{7,{endpoint,key,5},root/key,digest}; request.output_check = proof;
        if (memory) {request.destination.clear(); request.memory=store.allocate(5);}
        unsigned completed = 0; bool failed = false;
        try {ShuffleReader{}.fetch_many({request},budget,[]{},[&](auto input,bool success) {
            check(input==7 && !success,"revoked transfer was reported successful"); ++completed;
        });} catch (const ShuffleFetchFailure &error) {failed = error.input==7;}
        check(failed && completed==1 && artifacts.count(key)==1 && budget.execution_stats().running==0,
            "revoked input retried, lost failure identity or retained a read slot");
        if (!memory) check(!fs::exists(request.destination),"revoked partial file survived");
    }
    for (unsigned scenario=0;scenario<4;++scenario) {
        qualification.state = scenario==0 ? ShuffleOutputState::Selected : ShuffleOutputState::Unknown;
        qualification.unavailable = scenario==2;
        qualification.unsupported = scenario==3;
        ShuffleReadBudget budget(100,1,1);
        const auto key = "once-conservative-"+std::to_string(scenario);
        ShuffleReadRequest request{8,{endpoint,key,5},root/key,digest}; request.output_check=proof;
        unsigned completed = 0;
        ShuffleReader{}.fetch_many({request},budget,[]{},[&](auto input,bool success) {
            check(input==8 && success,"uncertain qualification stopped ordinary recovery");++completed;
        });
        check(completed==1 && artifacts.count(key)==2 && budget.execution_stats().running==0 &&
            fingerprint_local_file(request.destination).sha256==digest,"ordinary retry did not verify result");
    }
    qualification.unavailable=false; qualification.unsupported=false;
    qualification.state=ShuffleOutputState::Revoked;
    for (bool memory : {false,true}) {
        ShuffleReadBudget budget(100,2,2);
        worker_detail::ShuffleInputStore store(100,"batch-qualified");
        const auto prefix=std::string("qualification-batch-")+(memory?"memory":"file");
        std::vector<ShuffleReadRequest> reads{{10,{endpoint,prefix+"-good",5},root/(prefix+"-good"),digest},
            {11,{endpoint,prefix+"-revoked",5},root/(prefix+"-revoked"),digest}};
        for (auto &read : reads) {read.output_check=proof;if(memory){read.destination.clear();read.memory=store.allocate(5);}}
        unsigned successes=0,failures=0;bool failed=false;
        const auto calls=qualification.calls.load();
        try {ShuffleReader{}.fetch_many(reads,budget,[]{},[&](auto input,bool success) {
            if(success){check(input==10,"batch success lost its input");++successes;}
            else{check(input==11,"batch failure lost its input");++failures;}
        });} catch(const ShuffleFetchFailure &error) {failed=error.input==11;}
        check(failed && successes==1 && failures==1 && qualification.calls==calls+1 &&
            artifacts.count(prefix+"-good")==1 && artifacts.count(prefix+"-revoked")==1 &&
            budget.execution_stats().running==0,"batch revocation changed successful slot or retried revoked slot");
        if(!memory)check(!fs::exists(reads[1].destination) &&
            fingerprint_local_file(reads[0].destination).sha256==digest,"batch cleanup lost good output or retained partial output");
    }
    // A disk window must forward the complete request, not rebuild it without its proof.
    {
        ShuffleReadBudget budget(100,1,1);
        ShuffleReadRequest read{12,{endpoint,"once-window-revoked",5},root/"window",digest};read.output_check=proof;
        worker_detail::ShuffleReadWindow window({read},budget,5,[]{});
        bool failed=false;
        try {window.wait(12);}catch(const ShuffleFetchFailure &error){failed=error.input==12;}
        check(failed && artifacts.count("once-window-revoked")==1,"disk window lost Shuffle revocation qualification");
    }

    const auto before=qualification.calls.load();
    ShuffleReadBudget budget(100,1,1);
    ShuffleReadRequest success{9,{endpoint,"healthy-qualified",5},root/"healthy",digest};success.output_check=proof;
    ShuffleReader{}.fetch_many({success},budget,[]{},{});
    check(qualification.calls==before,"successful input performed qualification RPC");
}
