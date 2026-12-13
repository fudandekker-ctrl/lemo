#include "gtest_runner.hpp"
#include "lemo/master/scheduling.hpp"
#include <chrono>
#include <iostream>
#include <map>
#include <stdexcept>

using namespace lemo;
namespace {
void check(bool ok,const char *message) {if(!ok)throw std::runtime_error(message);}
SchedulingWorker worker(size_t index,uint32_t slots) {
    return {{"candidate",static_cast<uint16_t>(index+1)},"instance","registration",slots};
}
void ordering_contract() {
    const TaskIdentity task{"offer-order",1,0,0};
    for(unsigned distribution=0;distribution<3;++distribution)
    for(size_t start=0;start<24;++start)
    for(bool balance:{false,true})
    for(bool filter:{false,true})
    for(size_t rejected:{size_t(0),size_t(1),size_t(3),size_t(99)}) {
        std::vector<SchedulingCandidate> candidates;
        // All fractions here are exact binary values. The oracle uses an
        // ordered map of normalized loads and cyclic distance, independently
        // of the production integer comparator and sorting implementation.
        std::map<std::pair<double,size_t>,size_t> order;
        for(size_t i=0;i<12;++i) {
            const uint32_t slots=distribution==2?16:(4u<<(i%3));
            const uint32_t occupied=distribution==0?slots/4:distribution==1?slots*(i%3)/4:i;
            candidates.push_back({worker(i,slots),i%7!=0,occupied});
            if(candidates.back().available && (!filter || i%4!=1))
                order.emplace(std::make_pair(double(occupied)/slots,(i+12-start%12)%12),i);
        }
        SchedulingOfferBatch offers(candidates);
        const auto ready=[&](const SchedulingWorker &value) {return !filter || (value.endpoint.port-1)%3!=0;};
        const auto eligible=[&](const SchedulingWorker &value) {return !filter || (value.endpoint.port-1)%4!=1;};
        std::vector<size_t> expected,actual;
        std::optional<size_t> selected;
        for(const auto &entry:order) {
            if(balance && entry.first.first!=order.begin()->first.first)break;
            if(!ready(candidates[entry.second].worker))continue;
            expected.push_back(entry.second);
            if(expected.size()>rejected) {selected=entry.second;break;}
        }
        SchedulingHooks hooks;
        hooks.reserve=[&](const SchedulingWorker &value,const TaskIdentity &identity) {
            check(identity.query_id==task.query_id && identity.stage_id==1,"placement changed Attempt identity");
            actual.push_back(value.endpoint.port-1);return actual.size()>rejected;
        };
        check(reserve_worker(offers,start,task,hooks,eligible,{ready,balance})==selected && actual==expected,
            "placement changed normalized load, rotation, readiness or reservation order");
    }
}
void measure_candidate_counts() {
    const TaskIdentity task{"offer-cost",1,0,0};
    for(size_t count:{size_t(64),size_t(1024),size_t(8192)})
    for(bool mixed:{false,true}) {
        std::vector<SchedulingCandidate> candidates;
        for(size_t i=0;i<count;++i)candidates.push_back({worker(i,8),true,mixed?uint32_t(i%8):0});
        SchedulingOfferBatch offers(std::move(candidates));
        const auto run=[&] {
            for(size_t start=0;start<32;++start) {
                const size_t expected=mixed?((start+7)/8*8)%count:start;
                check(reserve_worker(offers,start,task,{})==expected,"measured offers changed placement");
            }
        };
        run(); // Same workload and one warm-up for both revisions.
        std::cout<<"MEASURE offers candidates="<<count<<" mixed="<<mixed<<" calls=32 ns=";
        for(unsigned sample=0;sample<5;++sample) {
            const auto begin=std::chrono::steady_clock::now();run();
            const auto ns=std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-begin).count();
            std::cout<<(sample?",":"")<<ns;
        }
        std::cout<<'\n';
    }
}
}

TEST(SchedulerOffers, OrderingContract) {
    ordering_contract();
}

TEST(SchedulerOffers, MeasureCandidateCounts) {
    measure_candidate_counts();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
