#include "cspark/worker/shuffle_io.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/common/cancellation.hpp"
#include "../../src/worker/shuffle_inputs.hpp"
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
namespace fs=std::filesystem;
using namespace cspark;
namespace {
void check(bool ok,const char *text){if(!ok)throw std::runtime_error(text);}
}
void multi_fetch_contracts(const fs::path &root,bool shared_readers_required,bool measure) {
    // This fixture deliberately blocks one callback on every execution lane.
    // Keep its original single-artifact/context assertions and measurements;
    // a batch stream calls consecutive block notifications on the same lane.
    struct SingleArtifactMode {
        bool present;std::string previous;
        SingleArtifactMode():present(std::getenv("CSPARK_SHUFFLE_BATCH_FETCH")!=nullptr),
            previous(present?std::getenv("CSPARK_SHUFFLE_BATCH_FETCH"):"") {setenv("CSPARK_SHUFFLE_BATCH_FETCH","0",1);}
        ~SingleArtifactMode(){if(present)setenv("CSPARK_SHUFFLE_BATCH_FETCH",previous.c_str(),1);else unsetenv("CSPARK_SHUFFLE_BATCH_FETCH");}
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
