#include "gtest_runner.hpp"
#include "lemo/master/scheduling.hpp"
#include "lemo/master/fifo_queue.hpp"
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

namespace {
struct FifoLedger {
    unsigned reservations = 0;
    unsigned releases = 0;
    bool accept = true;
    SchedulingHooks hooks() {
        SchedulingHooks result;
        result.reserve = [this](const SchedulingWorker &, const TaskIdentity &) {
            ++reservations;
            return accept;
        };
        result.release = [this](const SchedulingWorker &, const TaskIdentity &) { ++releases; };
        return result;
    }
};
}

TEST(FifoTaskQueue, AdmissionPreservesRequestIdentityAndMonotonicPriorityAfterClose) {
    FifoTaskQueue queue({}, "master-session");
    FifoLedger ledger;
    const auto first = queue.admit("first"), second = queue.admit("second");
    const auto first_hooks = queue.scheduling(first, ledger.hooks());
    const auto second_hooks = queue.scheduling(second, ledger.hooks());
    EXPECT_LT(first_hooks.priority, second_hooks.priority);
    EXPECT_EQ(first_hooks.request_id, "first");
    EXPECT_EQ(second_hooks.request_id, "second");
    EXPECT_EQ(first_hooks.master_session, "master-session");
    queue.close(first);
    const auto third = queue.admit("third");
    EXPECT_GT(queue.scheduling(third, ledger.hooks()).priority, second_hooks.priority);
    EXPECT_EQ(ledger.reservations, 0u);
    EXPECT_EQ(ledger.releases, 0u);
}

TEST(FifoTaskQueue, MissingOrAlreadyWrappedLedgerRejectsWithoutAdmissionSideEffects) {
    FifoTaskQueue queue;
    FifoLedger ledger;
    const auto ticket = queue.admit("request");
    const auto original = queue.describe();
    auto missing_reserve = ledger.hooks(); missing_reserve.reserve = {};
    EXPECT_THROW(queue.scheduling(ticket, missing_reserve), std::invalid_argument);
    auto missing_release = ledger.hooks(); missing_release.release = {};
    EXPECT_THROW(queue.scheduling(ticket, missing_release), std::invalid_argument);
    const auto wrapped = queue.scheduling(ticket, ledger.hooks());
    EXPECT_THROW(queue.scheduling(ticket, wrapped), std::invalid_argument);
    EXPECT_EQ(queue.describe(), original);
    EXPECT_EQ(ledger.reservations, 0u);
    EXPECT_EQ(ledger.releases, 0u);
    EXPECT_EQ(queue.scheduling(ticket, ledger.hooks()).request_id, "request");
}

TEST(FifoTaskQueue, PendingCountsIgnoreOlderRoundsAndKeepStagesAndQueriesIndependent) {
    FifoTaskQueue queue;
    FifoLedger ledger;
    const auto first = queue.admit("first"), second = queue.admit("second");
    auto a = queue.scheduling(first, ledger.hooks());
    auto b = queue.scheduling(second, ledger.hooks());
    a.task_set_pending(7, 4, 3);
    a.task_set_pending(8, 1, 2);
    b.task_set_pending(7, 1, 6);
    EXPECT_EQ(queue.describe(), "LEMO_SCHEDULING 1 FIFO 2\n0 \"first\" 5 0 waiting_capacity\n1 \"second\" 6 0 waiting_capacity");
    a.task_set_pending(7, 3, 99);
    a.task_set_pending(7, 3, 0);
    EXPECT_EQ(queue.describe(), "LEMO_SCHEDULING 1 FIFO 2\n0 \"first\" 5 0 waiting_capacity\n1 \"second\" 6 0 waiting_capacity");
    a.task_set_pending(7, 4, 1);
    a.task_set_pending(8, 2, 0);
    EXPECT_EQ(queue.describe(), "LEMO_SCHEDULING 1 FIFO 2\n0 \"first\" 1 0 waiting_capacity\n1 \"second\" 6 0 waiting_capacity");
    a.task_set_pending(7, 5, 0);
    a.task_set_pending(99, 1, 0);
    EXPECT_EQ(queue.describe(), "LEMO_SCHEDULING 1 FIFO 2\n0 \"first\" 0 0 no_ready_tasks\n1 \"second\" 6 0 waiting_capacity");
}

TEST(FifoTaskQueue, PlacementDelegatesAcceptanceAndReleaseToTheOriginalLedger) {
    FifoTaskQueue queue;
    FifoLedger ledger;
    auto hooks = queue.scheduling(queue.admit("request"), ledger.hooks());
    const auto candidate = worker(0, 1);
    const TaskIdentity task{"query", 7, 2, 3};
    SchedulingOfferBatch offers({{candidate, true, 0}});
    ledger.accept = false;
    EXPECT_FALSE(reserve_worker(offers, 0, task, hooks));
    EXPECT_EQ(ledger.reservations, 1u);
    EXPECT_EQ(ledger.releases, 0u);
    ledger.accept = true;
    EXPECT_EQ(reserve_worker(offers, 0, task, hooks), std::optional<size_t>{0});
    EXPECT_EQ(ledger.reservations, 2u);
    EXPECT_EQ(ledger.releases, 0u);
    hooks.release(candidate, task);
    EXPECT_EQ(ledger.releases, 1u);
    // Placement does not fabricate the separate dispatch-completed notification.
    EXPECT_EQ(queue.describe(), "LEMO_SCHEDULING 1 FIFO 1\n0 \"request\" 0 0 no_ready_tasks");
}

TEST(FifoTaskQueue, ClosedAndUnknownTicketsCannotReserveOrUpdateDiagnostics) {
    unsigned events = 0;
    FifoTaskQueue queue([&](LogRecord) { ++events; return true; });
    FifoLedger ledger;
    const auto ticket = queue.admit("closed");
    auto closed = queue.scheduling(ticket, ledger.hooks());
    auto unknown = queue.scheduling(ticket + 100, ledger.hooks());
    queue.close(ticket); queue.close(ticket); queue.close(ticket + 100);
    const auto candidate = worker(0, 1);
    const TaskIdentity task{"query", 1, 0, 0};
    for (auto *hooks : {&closed, &unknown}) {
        SchedulingOfferBatch offers({{candidate, true, 0}});
        EXPECT_FALSE(reserve_worker(offers, 0, task, *hooks));
        hooks->task_set_pending(1, 1, 10);
        hooks->dispatched(task, candidate, 17, 1);
    }
    EXPECT_EQ(ledger.reservations, 0u);
    EXPECT_EQ(ledger.releases, 0u);
    EXPECT_EQ(events, 0u);
    EXPECT_EQ(queue.describe(), "LEMO_SCHEDULING 1 FIFO 0");
    auto live = queue.scheduling(queue.admit("live"), ledger.hooks());
    SchedulingOfferBatch offers({{candidate, true, 0}});
    EXPECT_TRUE(reserve_worker(offers, 0, task, live));
    EXPECT_EQ(ledger.reservations, 1u);
}

TEST(FifoTaskQueue, DispatchEventsKeepGlobalSequenceAndFullExecutionIdentity) {
    std::vector<std::string> events;
    FifoTaskQueue queue([&](LogRecord event) { events.push_back(event.str()); return true; }, "master-session");
    FifoLedger ledger;
    auto first = queue.scheduling(queue.admit("first"), ledger.hooks());
    auto second = queue.scheduling(queue.admit("second"), ledger.hooks());
    auto candidate = worker(0, 1); candidate.worker_id = "worker-id";
    first.dispatched({"query-a", 7, 2, 3}, candidate, 17, 4);
    second.dispatched({"query-b", 8, 5, 6}, candidate, 19, 9);
    ASSERT_EQ(events.size(), 2u);
    for (const auto &field : {"\"request_id\":\"first\"", "\"master_session\":\"master-session\"",
             "\"query_id\":\"query-a\"", "\"stage_id\":7,", "\"task_id\":2,", "\"attempt_id\":3,",
             "\"stage_round\":4,", "\"incarnation\":\"instance\"", "\"registration\":\"registration\"",
             "\"worker_id\":\"worker-id\"", "\"sequence\":0,", "\"ticket\":0,", "\"wait_ns\":17,"}) {
        EXPECT_NE(events[0].find(field), std::string::npos) << field;
    }
    EXPECT_NE(events[1].find("\"request_id\":\"second\""), std::string::npos);
    EXPECT_NE(events[1].find("\"sequence\":1,"), std::string::npos);
    EXPECT_NE(events[1].find("\"ticket\":1,"), std::string::npos);
    EXPECT_EQ(queue.describe(), "LEMO_SCHEDULING 1 FIFO 2\n0 \"first\" 0 1 no_ready_tasks\n1 \"second\" 0 1 no_ready_tasks");
}

TEST(FifoTaskQueue, RejectedDiagnosticSinkDoesNotRollBackDispatchOrBlockOtherQueries) {
    unsigned events = 0;
    FifoTaskQueue queue([&](LogRecord) { return ++events > 1; });
    FifoLedger ledger;
    auto first = queue.scheduling(queue.admit("first"), ledger.hooks());
    auto second = queue.scheduling(queue.admit("second"), ledger.hooks());
    const auto candidate = worker(0, 1);
    first.dispatched({"query-a", 1, 0, 0}, candidate, 0, 1);
    second.dispatched({"query-b", 1, 0, 0}, candidate, 0, 1);
    EXPECT_EQ(events, 2u);
    EXPECT_EQ(queue.describe(), "LEMO_SCHEDULING 1 FIFO 2 diagnostic_failed=1\n0 \"first\" 0 1 no_ready_tasks\n1 \"second\" 0 1 no_ready_tasks");
    SchedulingOfferBatch offers({{candidate, true, 0}});
    EXPECT_TRUE(reserve_worker(offers, 0, {"query-b", 1, 1, 0}, second));
    EXPECT_EQ(ledger.reservations, 1u);
    queue.close(0); queue.close(1);
    EXPECT_EQ(queue.describe(), "LEMO_SCHEDULING 1 FIFO 0 diagnostic_failed=1");
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
