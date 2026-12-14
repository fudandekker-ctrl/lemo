#pragma once
#include "lemo/transport/server.hpp"

namespace {
void admission_fairness_contracts(const std::filesystem::path &root) {
    using namespace lemo;
    namespace fs=std::filesystem;
    using namespace std::chrono_literals;
    fs::create_directories(root);
    const auto file=root/"source",bad=root/"bad";
    {std::ofstream out(file);out<<"ready";}
    {std::ofstream out(bad);out<<"wrong";}
    const auto digest=fingerprint_local_file(file).sha256;
    NetworkServer fast({"127.0.0.1",0},"127.0.0.1",root/"fast");
    NetworkServer slow({"127.0.0.1",0},"127.0.0.1",root/"slow");
    fast.publish("block",file);fast.publish("bad",bad);slow.publish("block",file);
    fast.start();slow.start();
    const auto deadline=std::chrono::steady_clock::now()+8s;
    const auto check=[&] {require(std::chrono::steady_clock::now()<deadline,"fair admission progress deadline expired");};
    const auto wait=[&](const auto &predicate) {while(!predicate()){check();std::this_thread::sleep_for(1ms);}};
    const auto requests=[&](uint32_t begin,unsigned count,const std::string &prefix,bool mixed=false) {
        std::vector<ShuffleReadRequest> result;
        for(unsigned i=0;i<count;++i)result.push_back({begin+i,
            {mixed && i%2?slow.endpoint():fast.endpoint(),"block",5},root/(prefix+std::to_string(i)),digest});
        return result;
    };
    {
        // All three callers are registered before any IO can start. A hot
        // batch must not reacquire the owner's next turn ahead of B and C.
        ShuffleReadBudget budget(100,1,1,4);
        auto held=budget.reserve_read(check);
        auto a=requests(0,8,"round-a"),b=requests(100,1,"round-b"),c=requests(200,1,"round-c");
        std::vector<uint32_t> order;order.reserve(10);
        std::vector<std::future<void>> calls;
        struct Release {std::shared_ptr<void> &hold;~Release(){hold.reset();}} release{held};
        const auto done=[&](uint32_t id,bool success){require(success,"fair round failed a selected input");order.push_back(id);};
        calls.push_back(std::async(std::launch::async,[&]{ShuffleReader{}.fetch_many(a,budget,check,done);}));
        wait([&]{const auto s=budget.execution_stats();return s.batches==1 && s.queued==1;});
        calls.push_back(std::async(std::launch::async,[&]{ShuffleReader{}.fetch_many(b,budget,check,done);}));
        wait([&]{return budget.execution_stats().batches==2;});
        calls.push_back(std::async(std::launch::async,[&]{ShuffleReader{}.fetch_many(c,budget,check,done);}));
        wait([&]{return budget.execution_stats().batches==3;});
        const auto s=budget.execution_stats();
        require(s.capacity==4 && s.owner_share==1 && s.max_owner_admitted==1 && !s.running,
            "owner admission share bypassed the existing read budget");
        held.reset();for(auto &call:calls)call.get();
        require(order.size()==10 && order[0]==0 && order[1]==100 && order[2]==200,
            "registered batches did not receive successive owner admission turns");
        const std::set<uint32_t> expected{0,1,2,3,4,5,6,7,100,200};
        require(std::set<uint32_t>(order.begin(),order.end())==expected,"fair admission lost or duplicated an input identity");
        for(const auto *batch:{&a,&b,&c})for(const auto &request:*batch)
            require(fingerprint_local_file(request.destination).sha256==digest,"fair admission changed payload");
        require(!budget.execution_stats().batches,"completed admission waiter remained registered");
    }
    {
        ShuffleReadBudget budget(100,2,2,4);
        auto first=budget.reserve_read(check),second=budget.reserve_read(check);
        auto a=requests(10,6,"cap-a",true),b=requests(30,6,"cap-b",true),c=requests(50,1,"cap-c");
        CancellationSource stop_a,stop_c;
        std::atomic<bool> cancel_a{false},cancel_c{false};
        std::vector<std::future<void>> calls;
        struct Release {std::shared_ptr<void> &a,&b;~Release(){a.reset();b.reset();}} release{first,second};
        calls.push_back(std::async(std::launch::async,[&]{
            try {ShuffleReader{}.fetch_many(a,budget,CancellationContext([&]{check();if(cancel_a)throw Cancelled();}).with(stop_a.token()),{});}
            catch(const Cancelled &){return;}throw std::runtime_error("queued batch was not cancelled");
        }));
        wait([&]{return budget.execution_stats().queued==2;});
        calls.push_back(std::async(std::launch::async,[&]{ShuffleReader{}.fetch_many(b,budget,check,{});}));
        wait([&]{return budget.execution_stats().queued==4;});
        calls.push_back(std::async(std::launch::async,[&]{
            try {ShuffleReader{}.fetch_many(c,budget,CancellationContext([&]{check();if(cancel_c)throw Cancelled();}).with(stop_c.token()),{});}
            catch(const Cancelled &){return;}throw std::runtime_error("unadmitted batch was not cancelled");
        }));
        wait([&]{return budget.execution_stats().batches==3;});
        const auto s=budget.execution_stats();
        require(s.queued+s.running==s.capacity && s.batch_share==2 && s.owner_share==2 &&
            s.max_batch_admitted==2 && s.max_owner_admitted==2 && !s.running,
            "batch/owner shares or global admission capacity were exceeded");
        cancel_c=true;stop_c.cancel();calls[2].get();
        require(budget.execution_stats().queued==4 && !fs::exists(c[0].destination),
            "cancelling an unadmitted waiter consumed a queue slot or published input");
        cancel_a=true;stop_a.cancel();calls[0].get();
        wait([&]{return budget.execution_stats().batches==1;});
        require(budget.execution_stats().queued==2,"cancellation lost or retained owner admission shares");
        first.reset();second.reset();calls[1].get();
        require(!budget.execution_stats().queued && !budget.execution_stats().running && !budget.execution_stats().batches,
            "cancelled admission left queued/running work or a borrowed waiter");
        for(const auto &request:a)require(!fs::exists(request.destination),"cancelled queued input was downloaded");
        for(const auto &request:b)require(fingerprint_local_file(request.destination).sha256==digest,"surviving batch changed bytes");
    }
    {
        // Completion callbacks run without a read permit and may start another
        // batch. The completed owner's queue share must not become a new lock.
        ShuffleReadBudget budget(100,2,1,4);
        auto outer=requests(60,1,"callback-outer"),inner=requests(61,1,"callback-inner");
        unsigned completed=0;
        ShuffleReader{}.fetch_many(outer,budget,check,[&](uint32_t,bool success) {
            require(success,"outer callback failed");
            ShuffleReader{}.fetch_many(inner,budget,check,{});++completed;
        });
        require(completed==1 && fingerprint_local_file(inner[0].destination).sha256==digest &&
            !budget.execution_stats().batches,"completion callback retained the completed owner's admission share");
    }
    {
        // Capacity one cannot be held by a retry whose owner has no read quota.
        // Primary corruption must free both admission and primary read shares.
        ShuffleReadBudget budget(100,2,1,1);
        auto held=budget.reserve_read(slow.endpoint(),check);
        RemoteFile source{fast.endpoint(),"bad",5,slow.endpoint(),"block",InputOrigin::ExchangeOutput};
        std::vector<ShuffleReadRequest> retry{{70,source,root/"fallback",digest}};
        auto peer=requests(71,1,"fallback-peer");
        const auto sent=RpcClient(fast.endpoint()).stats().files_sent;
        std::future<void> pending,eligible;
        struct Release {std::shared_ptr<void> &hold;~Release(){hold.reset();}} release{held};
        pending=std::async(std::launch::async,[&]{ShuffleReader{}.fetch_many(retry,budget,check,{});});
        wait([&] {
            const auto s=budget.execution_stats();
            return RpcClient(fast.endpoint()).stats().files_sent>sent && s.batches==1 && !s.queued && !s.running;
        });
        eligible=std::async(std::launch::async,[&]{ShuffleReader{}.fetch_many(peer,budget,check,{});});
        require(eligible.wait_for(1s)==std::future_status::ready,"blocked fallback retained the only admission slot");
        eligible.get();
        require(pending.wait_for(0ms)!=std::future_status::ready,"fallback bypassed its actual owner's read quota");
        held.reset();pending.get();
        require(fingerprint_local_file(retry[0].destination).sha256==digest &&
            !budget.execution_stats().batches && !budget.execution_stats().queued && !budget.execution_stats().running,
            "fallback changed bytes or retained admission state");
    }
    std::cout<<"FAIR_ADMISSION round_robin=3 batch_share=2 owner_share=2 capacity=4 cancelled_waiters=2 fallback_capacity=1\n";
}
} // namespace
