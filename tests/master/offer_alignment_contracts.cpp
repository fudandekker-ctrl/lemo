#include "control_fixture.hpp"
#include "cspark/master/task_scheduler.hpp"
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <iostream>
#include <mutex>
#include <set>
#include <thread>
using namespace cspark;
namespace {
void measure_alignment(unsigned workers, unsigned queries) {
    std::mutex mutex;
    std::condition_variable changed;
    unsigned created=0, epoch=0;
    bool armed=false, done=false;
    std::set<std::string> visited;
    std::vector<int64_t> samples;
    std::chrono::steady_clock::time_point began;
    TaskSchedulerImpl owner;
    std::vector<std::shared_ptr<TaskSchedulerQuery>> contexts;
    SchedulingHooks hooks;hooks.resource_domain=&mutex;
    hooks.offers=[&] {
        std::lock_guard<std::mutex> lock(mutex);
        ++epoch;visited.clear();armed=created==queries && !done;
        began=std::chrono::steady_clock::now();
        std::vector<SchedulingCandidate> offers;
        for(unsigned i=0;i<workers;++i) {
            SchedulingWorker worker{{"worker",static_cast<uint16_t>(1000+i)},"instance-"+std::to_string(i),"registration-"+std::to_string(i),4};
            worker.task_protocol=WorkerInventory{}.task_protocol;
            if(i==2 && epoch%2)worker.registration="rotating-registration";
            offers.push_back({worker,(i+epoch)%7!=0,(i+epoch)%3});
        }
        return offers;
    };
    hooks.place_offers=[&](auto &offers,size_t,const TaskIdentity &id)->std::optional<size_t> {
        std::lock_guard<std::mutex> lock(mutex);
        if(!armed || done)return {};
        const auto &candidates=offers.candidates();
        // Query-local worker order differs; missing exact registration must not
        // match a shared offer merely because its endpoint/incarnation agrees.
        for(const size_t n:{size_t(0),size_t(1),size_t(2),candidates.size()-3,candidates.size()-2,candidates.size()-1}) {
            const auto &candidate=candidates.at(n);const unsigned i=candidate.worker.endpoint.port-1000;
            const bool matches=candidate.worker.registration!="stale-registration" && !(i==2 && epoch%2);
            check(candidate.available==(matches && (i+epoch)%7!=0),"offer alignment mixed worker identities/availability");
            check(candidate.occupied==(matches?(i+epoch)%3:0),"offer alignment lost occupied snapshot");
        }
        check(visited.insert(id.query_id).second,"query placed twice in one offer round");
        return {}; // Measure preparation/alignment, not reserve_worker or RPC.
    };
    hooks.task_set_pending=[&](auto,auto,auto) {
        std::lock_guard<std::mutex> lock(mutex);
        if(!armed || done || visited.size()!=queries)return;
        samples.push_back(std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-began).count());
        armed=false;
        if(samples.size()==6){done=true;changed.notify_all();}
    };
    for(unsigned q=0;q<queries;++q) {
        auto backend=std::make_unique<test::control::AsyncBackend>();backend->nodes.clear();
        for(unsigned i=0;i<workers;++i)
            backend->nodes.push_back({{"worker",static_cast<uint16_t>(1000+i)},"instance-"+std::to_string(i),true,4,
                (q%2 && i==1)?"stale-registration":"registration-"+std::to_string(i)});
        if(q%2)std::reverse(backend->nodes.begin(),backend->nodes.end());
        NetworkSchedulingCallbacks callbacks;
        callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
        callbacks.check_cancelled=[]{};callbacks.submit_fenced=[](const auto &apply){apply();};
        callbacks.read_result=[](const auto &,const auto &,const auto &){return std::vector<std::string>{};};
        callbacks.confirm_result=[](const auto &,const auto &,const auto &,const auto &){return PreparedTaskResult{[]{}};};
        callbacks.event=[](const auto &){};
        const auto id="alignment-"+std::to_string(q);
        auto context=owner.create_query(id,{},hooks,test::with_dispatch(callbacks),std::move(backend));
        context->initialize();context->submit_tasks({1,1},{simulated_task(id,1,0)});contexts.push_back(std::move(context));
        {std::lock_guard<std::mutex> lock(mutex);++created;}
    }
    bool complete = false;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    // No placement succeeds, so explicitly request observation rounds rather
    // than relying on periodic retries from the legacy preparation path.
    while (std::chrono::steady_clock::now() < deadline) {
        {std::unique_lock<std::mutex> lock(mutex);
            if (changed.wait_for(lock,std::chrono::milliseconds(5),[&]{return done;})) { complete=true; break; }
        }
        for (auto &context : contexts) (void)context->poll();
    }
    if(!complete)for(auto &context:contexts)(void)context->poll(); // Surface captured callback failures.
    check(complete,"offer alignment samples did not complete");
    for(auto &context:contexts)context->detach();
    for(size_t i=0;i<samples.size();++i)
        std::cout<<"OFFER_ALIGNMENT workers="<<workers<<" queries="<<queries<<" warmup="<<(i==0)<<" sample="<<i<<" round_us="<<samples[i]<<'\n';
}
}
void offer_alignment_contracts() {
    // Representation widths only, not allocator/RSS or an SQL performance claim.
    std::cout<<"OFFER_INDEX_WIDTH optional_bytes="<<sizeof(std::optional<size_t>)
        <<" index_bytes="<<sizeof(size_t)<<'\n';
    for(unsigned workers:{1024u,8192u})for(unsigned queries:{1u,8u,32u})measure_alignment(workers,queries);
}
