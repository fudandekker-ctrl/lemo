#include "gtest_runner.hpp"
#include "lemo/master/scheduling.hpp"
#include "lemo/master/fifo_queue.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/master/task_set_manager.hpp"
#include "lemo/master/scheduler_backend.hpp"
#include <chrono>
#include <iostream>
#include <map>
#include <stdexcept>
#include <thread>
#include <exception>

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

TEST(SchedulerOfferBoundaries, UpdatesMaintainLiveAndFreeCountsAcrossFullUnavailableAndRecoveredWorkers) {
    SchedulingOfferBatch offers({{worker(0, 0), true, 0}, {worker(1, 2), true, 2}, {worker(2, 2), false, 0}});
    EXPECT_EQ(offers.available_workers(), 2u); EXPECT_EQ(offers.free_workers(), 0u);
    EXPECT_FALSE(reserve_worker(offers, 99, {"q", 1, 0, 0}, {}).has_value());
    offers.update(1, true, 1);
    EXPECT_EQ(offers.available_workers(), 2u); EXPECT_EQ(offers.free_workers(), 1u);
    EXPECT_EQ(reserve_worker(offers, 0, {"q", 1, 0, 0}, {}), 1u);
    offers.update(2, true, 0);
    EXPECT_EQ(offers.available_workers(), 3u); EXPECT_EQ(offers.free_workers(), 2u);
    EXPECT_EQ(reserve_worker(offers, 0, {"q", 1, 0, 0}, {}), 2u);
    offers.update(2, false, 0); offers.update(1, true, 2);
    EXPECT_TRUE(offers.empty());
    EXPECT_EQ(offers.available_workers(), 2u);
    EXPECT_THROW(offers.update(3, true, 0), std::out_of_range);
    offers.update(1, true, 0);
    EXPECT_EQ(reserve_worker(offers, 0, {"q", 1, 0, 0}, {}), 1u);
}

TEST(SchedulerOfferBoundaries, PreferredProcessWinsThenFallsBackWhenItsSenderCannotSend) {
    SchedulingOfferBatch offers({{worker(0, 4), true, 0}, {worker(1, 4), true, 3}});
    SchedulingReadiness readiness;
    readiness.preferred = [](const SchedulingWorker &value) { return value.endpoint.port == 2; };
    EXPECT_EQ(reserve_worker(offers, 0, {"q", 1, 0, 0}, {}, {}, readiness), 1u);
    readiness.ready = [](const SchedulingWorker &value) { return value.endpoint.port == 1; };
    EXPECT_EQ(reserve_worker(offers, 0, {"q", 1, 0, 0}, {}, {}, readiness), 0u);
    // Preference is local to this call; an ordinary call retains load ordering.
    EXPECT_EQ(reserve_worker(offers, 0, {"q", 1, 0, 0}, {}), 0u);
}

TEST(SchedulerOfferBoundaries, DiagnosticsSeparateCapabilitySenderAndReservationRejections) {
    SchedulingOfferBatch offers({{worker(0, 4), true, 0}, {worker(1, 4), true, 0}, {worker(2, 4), true, 0}});
    SchedulingHooks hooks;
    hooks.reserve = [](const auto &, const auto &) { return false; };
    const auto eligible = [](const SchedulingWorker &value) { return value.endpoint.port != 1; };
    SchedulingReadiness readiness;
    readiness.ready = [](const SchedulingWorker &value) { return value.endpoint.port != 2; };
    PlacementObservation observation;
    EXPECT_FALSE(reserve_worker(offers, 0, {"q", 1, 0, 0}, hooks, eligible, readiness, &observation).has_value());
    EXPECT_TRUE(observation.observed); EXPECT_FALSE(observation.balance_wait);
    EXPECT_EQ(observation.workers, 3u); EXPECT_EQ(observation.available, 3u); EXPECT_EQ(observation.free, 3u);
    EXPECT_EQ(observation.capability, 1u); EXPECT_EQ(observation.sender, 1u); EXPECT_EQ(observation.reservation, 1u);
    EXPECT_EQ(reserve_worker(offers, 0, {"q", 1, 0, 0}, {}), 0u);
    EXPECT_EQ(offers.free_workers(), 3u); // Failed placement consumes no advisory slot.
}

TEST(SchedulerOfferBoundaries, BalanceWaitDoesNotSkipCompatibleLowerLoadWithBlockedSender) {
    SchedulingOfferBatch offers({{worker(0, 4), true, 0}, {worker(1, 4), true, 1}});
    SchedulingReadiness readiness;
    readiness.ready = [](const SchedulingWorker &value) { return value.endpoint.port == 2; };
    readiness.wait_for_balance = true;
    PlacementObservation observation;
    EXPECT_FALSE(reserve_worker(offers, 0, {"q", 1, 0, 0}, {}, {}, readiness, &observation).has_value());
    EXPECT_TRUE(observation.balance_wait); EXPECT_EQ(observation.sender, 1u);
    readiness.wait_for_balance = false;
    EXPECT_EQ(reserve_worker(offers, 0, {"q", 1, 0, 0}, {}, {}, readiness), 1u);
    // An incompatible lower-load worker cannot force balance waiting.
    readiness.wait_for_balance = true;
    EXPECT_EQ(reserve_worker(offers, 0, {"q", 1, 0, 0}, {},
        [](const SchedulingWorker &value) { return value.endpoint.port == 2; }, readiness), 1u);
}

TEST(SchedulerOfferBoundaries, CustomPlacementRejectsInvalidSelectionAndRestoresCallerGatesAfterException) {
    SchedulingOfferBatch offers({{worker(0, 4), true, 0}, {worker(1, 4), true, 0}});
    const TaskIdentity identity{"q", 1, 0, 0};
    const auto original_gate = [](const SchedulingWorker &value) { return value.endpoint.port == 2; };
    offers.exchange_eligibility(original_gate);
    offers.exchange_readiness({original_gate, true, original_gate});
    PlacementObservation sentinel;
    offers.exchange_observation(&sentinel);
    for (unsigned mode = 0; mode < 4; ++mode) {
        SCOPED_TRACE(mode);
        SchedulingHooks hooks;
        hooks.place_offers = [mode](auto &, size_t, const auto &) -> std::optional<size_t> {
            if (mode == 3) throw std::runtime_error("placement failure");
            return mode == 0 ? 2 : 0;
        };
        const auto eligible = [mode](const SchedulingWorker &) { return mode != 1; };
        SchedulingReadiness readiness;
        readiness.ready = [mode](const SchedulingWorker &) { return mode != 2; };
        if (mode == 3) EXPECT_THROW(reserve_worker(offers, 0, identity, hooks, eligible, readiness), std::runtime_error);
        else EXPECT_THROW(reserve_worker(offers, 0, identity, hooks, eligible, readiness), std::invalid_argument);
        auto restored_gate = offers.exchange_eligibility({});
        ASSERT_TRUE(bool(restored_gate));
        EXPECT_FALSE(restored_gate(worker(0, 4))); EXPECT_TRUE(restored_gate(worker(1, 4)));
        offers.exchange_eligibility(std::move(restored_gate));
        auto restored_readiness = offers.exchange_readiness({});
        ASSERT_TRUE(bool(restored_readiness.ready)); ASSERT_TRUE(bool(restored_readiness.preferred));
        EXPECT_FALSE(restored_readiness.ready(worker(0, 4))); EXPECT_TRUE(restored_readiness.ready(worker(1, 4)));
        EXPECT_FALSE(restored_readiness.preferred(worker(0, 4))); EXPECT_TRUE(restored_readiness.preferred(worker(1, 4)));
        EXPECT_TRUE(restored_readiness.wait_for_balance);
        offers.exchange_readiness(std::move(restored_readiness));
        sentinel = {};
        EXPECT_EQ(offers.reserve(0, identity, {}), 1u);
        EXPECT_TRUE(sentinel.observed); // Direct call observes restored non-default state.
    }
    SchedulingHooks valid;
    valid.place_offers = [](auto &, size_t, const auto &) { return std::optional<size_t>{1}; };
    EXPECT_EQ(reserve_worker(offers, 0, identity, valid, original_gate, {original_gate}), 1u);
    offers.exchange_observation(nullptr);
}

namespace {
class AdmissionBackend final : public SchedulerBackend {
public:
    std::vector<SchedulingNode> nodes;
    unsigned starts = 0;
    void initialize() override { ++starts; }
    void refresh() override {}
    std::vector<SchedulingNode> &workers() override { return nodes; }
    bool close_query(size_t, const std::string &) override { return true; }
    std::future<int> submit_async(size_t, const RemoteTask &, std::function<std::shared_ptr<void>()>,
        std::function<void()>) override { throw std::logic_error("admission UT must not dispatch"); }
    std::future<RemoteStatus> status_async(size_t, const TaskIdentity &, std::function<void()>) override {
        throw std::logic_error("admission UT must not read status");
    }
    std::future<RemoteStatus> retire_async(size_t, const TaskIdentity &, bool, std::function<void()>) override {
        throw std::logic_error("admission UT has no remote attempts to retire");
    }
};
class SchedulerAdmissionContracts : public ::testing::Test {
protected:
    std::unique_ptr<TaskSchedulerImpl> owner;
    std::shared_ptr<TaskSchedulerQuery> query;
    std::unique_ptr<TaskSchedulerQuery::DagAccess> handoff;
    AdmissionBackend *backend = nullptr;
    NetworkSchedulingCallbacks callbacks() const {
        NetworkSchedulingCallbacks value;
        value.check_cancelled = [] {};
        value.submit_fenced = [](const auto &action) { action(); };
        value.acquire_dispatch = [] { return std::make_shared<int>(1); };
        value.prepare_task = [](RemoteTask) -> RemoteTask { throw std::logic_error("admission UT must not prepare"); };
        value.event = [](const RemoteAttempt &) {};
        value.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{}; };
        value.confirm_result = [](const auto &, const auto &, const auto &, const auto &) { return PreparedTaskResult{[] {}}; };
        return value;
    }
    void SetUp() override {
        owner = std::make_unique<TaskSchedulerImpl>();
        auto injected = std::make_unique<AdmissionBackend>(); backend = injected.get();
        query = owner->create_query("admission-ut", {}, {}, callbacks(), std::move(injected));
        // Hold the public DAG handoff for this entire test. These are identity-only
        // admission requests; no Task computation or transport is under test.
        handoff = std::make_unique<TaskSchedulerQuery::DagAccess>(query->access_dag());
    }
    void TearDown() override {
        if (query) query->detach();
        handoff.reset(); query.reset(); owner.reset();
    }
    RemoteTask request(uint32_t stage = 3, uint32_t task = 7) const {
        RemoteTask value; value.spec.identity = {"admission-ut", stage, task, 0}; return value;
    }
};

TEST_F(SchedulerAdmissionContracts, InitializationGuardDoesNotConsumeStageRoundAndDetachIsFinal) {
    EXPECT_THROW(query->submit_tasks({3, 1}, {request()}), std::runtime_error);
    EXPECT_EQ(query->last_stage_round(3), 0u);
    query->initialize(); EXPECT_EQ(backend->starts, 1u);
    EXPECT_THROW(query->initialize(), std::runtime_error);
    EXPECT_EQ(backend->starts, 1u);
    EXPECT_NO_THROW(query->submit_tasks({3, 1}, {request()}));
    EXPECT_EQ(query->last_stage_round(3), 1u);
    query->detach(); query->detach();
    EXPECT_THROW(query->submit_tasks({3, 2}, {request()}), std::runtime_error);
    EXPECT_EQ(query->last_stage_round(3), 1u);
}

TEST_F(SchedulerAdmissionContracts, ForeignIdentityAndDuplicateTaskRejectWithoutConsumingRound) {
    query->initialize();
    auto foreign = request(); foreign.spec.identity.query_id = "another-query";
    EXPECT_THROW(query->submit_tasks({3, 1}, {foreign}), std::runtime_error);
    EXPECT_THROW(query->submit_tasks({3, 1}, {request(4)}), std::runtime_error);
    auto duplicate = request(); duplicate.spec.identity.attempt_id = 1;
    EXPECT_THROW(query->submit_tasks({3, 1}, {request(), duplicate}), std::invalid_argument);
    EXPECT_EQ(query->last_stage_round(3), 0u);
    EXPECT_NO_THROW(query->submit_tasks({3, 1}, {request(), request(3, 99)}));
    EXPECT_EQ(query->last_stage_round(3), 1u);
}

TEST_F(SchedulerAdmissionContracts, RejectionOrderPreservesRoundAndTaskSetNumberForRetry) {
    query->initialize();
    const auto first = query->submit_tasks({3, 1}, {request()});
    auto other = request(3, 99);
    other.spec.identity.query_id = "foreign";
    auto duplicate = request();
    duplicate.spec.identity.attempt_id = 8;
    const auto reject = [&](uint64_t round, const std::vector<RemoteTask> &work, const char *reason) {
        try {
            query->submit_tasks({3, round}, work);
            FAIL() << "accepted invalid TaskSet";
        } catch (const std::runtime_error &error) {
            EXPECT_NE(std::string(error.what()).find(reason), std::string::npos) << error.what();
        }
        EXPECT_EQ(query->last_stage_round(3), 1u);
    };
    reject(1, {other}, "stale or duplicate Stage Attempt");
    reject(2, {request(), duplicate, other}, "task belongs to another query/stage");
    reject(2, {request(), request(4, 9)}, "task belongs to another query/stage");
    reject(2, {request(), duplicate}, "stage already has an active task set");
    query->retire_stages({3});
    EXPECT_THROW(query->submit_tasks({3, 2}, {request(), request(3, 99), duplicate}), std::invalid_argument);
    EXPECT_EQ(query->last_stage_round(3), 1u);
    EXPECT_EQ(query->submit_tasks({3, 2}, {request(3, 99), request()}), first + 1);
    EXPECT_EQ(query->last_stage_round(3), 2u);
}

TEST_F(SchedulerAdmissionContracts, RetiredStageAcceptsNewRoundAndOtherStageRemainsIndependent) {
    query->initialize();
    const auto first = query->submit_tasks({3, 1}, {request()});
    EXPECT_THROW(query->submit_tasks({3, 1}, {request()}), std::runtime_error);
    EXPECT_THROW(query->submit_tasks({3, 2}, {request()}), std::runtime_error);
    EXPECT_EQ(query->last_stage_round(3), 1u);
    const auto independent = query->submit_tasks({4, 1}, {request(4)});
    query->retire_stages({3});
    const auto replacement = query->submit_tasks({3, 2}, {request()});
    EXPECT_GT(independent, first); EXPECT_GT(replacement, independent);
    EXPECT_EQ(query->last_stage_round(3), 2u); EXPECT_EQ(query->last_stage_round(4), 1u);
    EXPECT_THROW(query->submit_tasks({4, 2}, {request(4)}), std::runtime_error);
    EXPECT_EQ(query->last_stage_round(4), 1u);
}

TEST_F(SchedulerAdmissionContracts, CapacityCountsLiveSchedulableSlotsAndSaturatesWithoutReserving) {
    query->initialize();
    auto lock = query->lock_state();
    EXPECT_EQ(query->default_parallelism_locked(), 1u);
    backend->nodes = {{{"127.0.0.1", 9001}, "a", true, 4, "r-a"},
        {{"127.0.0.1", 9002}, "b", false, 8, "r-b"},
        {{"127.0.0.1", 9003}, "c", true, 16, "r-c"}};
    backend->nodes[2].schedulable = false;
    EXPECT_EQ(query->default_parallelism_locked(), 4u);
    backend->nodes[1].alive = true; backend->nodes[2].schedulable = true;
    EXPECT_EQ(query->default_parallelism_locked(), 28u);
    backend->nodes[0].slots = UINT32_MAX;
    EXPECT_EQ(query->default_parallelism_locked(), UINT32_MAX);
    EXPECT_EQ(backend->nodes[1].slots, 8u); // Observation never reserves/decrements slots.
}

TEST_F(SchedulerAdmissionContracts, JobRebindingRequiresDetachedScopeAndPreservesRoundAllocation) {
    query->initialize();
    EXPECT_THROW(query->rebind_job(callbacks()), std::runtime_error);
    query->submit_tasks({3, 1}, {request()});
    query->detach();
    EXPECT_THROW(query->rebind_job(callbacks()), std::runtime_error); // DAG handoff still owned.
    handoff.reset();
    auto incomplete = callbacks(); incomplete.confirm_result = {};
    EXPECT_THROW(query->rebind_job(incomplete), std::runtime_error);
    EXPECT_NO_THROW(query->rebind_job(callbacks()));
    handoff = std::make_unique<TaskSchedulerQuery::DagAccess>(query->access_dag());
    EXPECT_EQ(query->last_stage_round(3), 1u);
    EXPECT_THROW(query->submit_tasks({3, 2}, {request()}), std::runtime_error); // Needs initialization for the new Job.
    query->initialize();
    EXPECT_THROW(query->submit_tasks({3, 1}, {request()}), std::runtime_error);
    EXPECT_NO_THROW(query->submit_tasks({3, 2}, {request()}));
    EXPECT_EQ(backend->starts, 2u); // Same backend is initialized once per Job.
}

TEST_F(SchedulerAdmissionContracts, CheckedPreparationCanRebindOnlyAfterJobDrain) {
    auto typed = callbacks(); typed.prepare_task = {};
    typed.prepare_snapshot = [](RemoteTask task) { return CheckedRemoteTaskSnapshot::prepare(std::move(task)); };
    query->initialize();
    EXPECT_THROW(query->rebind_job(typed), std::runtime_error);
    query->detach(); handoff.reset();
    EXPECT_NO_THROW(query->rebind_job(typed));
    handoff = std::make_unique<TaskSchedulerQuery::DagAccess>(query->access_dag());
    EXPECT_NO_THROW(query->initialize());
    EXPECT_EQ(backend->starts, 2u);
}

TEST(TaskSetAdmissionContracts, EmptyAndPendingSetsExposeOnlySelectedResults) {
    TaskSetManager empty({3, 1}, {});
    EXPECT_TRUE(empty.finished()); EXPECT_FALSE(empty.in_flight()); EXPECT_FALSE(empty.has_results());
    RemoteTask first; first.spec.identity = {"q", 3, 7, 0};
    RemoteTask second; second.spec.identity = {"q", 3, 99, 8};
    TaskSetManager pending({3, 1}, {first, second});
    EXPECT_FALSE(pending.finished()); EXPECT_FALSE(pending.in_flight()); EXPECT_FALSE(pending.has_results());
    EXPECT_THROW((TaskSetManager({3, 1}, {first, first})), std::invalid_argument);
    EXPECT_FALSE(pending.finished()); EXPECT_FALSE(pending.has_results());
}

TEST(TaskSetAdmissionContracts, DirectConstructionChecksTheWholeBatchWithoutUsingAttemptAsTaskId) {
    RemoteTask first;
    first.spec.identity = {"q", 3, 99, 5};
    RemoteTask second;
    second.spec.identity = {"q", 3, 2, 0};
    EXPECT_THROW((TaskSetManager({4, 1}, {first, second})), std::invalid_argument);
    auto last = first;
    last.spec.identity.attempt_id = 7;
    EXPECT_THROW((TaskSetManager({3, 1}, {first, second, last})), std::invalid_argument);
    last.spec.identity = {"other", 3, 4, 0};
    EXPECT_THROW((TaskSetManager({3, 1}, {first, second, last})), std::invalid_argument);
    last.spec.identity = {"q", 4, 4, 0};
    EXPECT_THROW((TaskSetManager({3, 1}, {first, second, last})), std::invalid_argument);
    last.spec.identity = {"", 3, 4, 0};
    EXPECT_THROW((TaskSetManager({3, 1}, {last})), std::invalid_argument);
    EXPECT_NO_THROW((TaskSetManager({3, 1}, {first, second})));
}
} // namespace

namespace {
DispatchPipelineLimits dispatch_limits() {
    DispatchPipelineLimits limits;
    limits.prepared_tasks = 2; limits.query_prepared_tasks = 1;
    limits.sends = 4; limits.query_sends = 4; limits.worker_sends = 1;
    limits.prepared_bytes = limits.query_prepared_bytes = 1024;
    limits.send_bytes = limits.query_send_bytes = limits.worker_send_bytes = 1024;
    return limits;
}

TEST(DispatchBudgetContracts, InvalidLimitsAndChargesRejectBeforeAnyCreditIsInstalled) {
    for (unsigned field = 0; field < 12; ++field) {
        SCOPED_TRACE(field); auto limits = dispatch_limits();
        if (field == 0) limits.preparation_threads = 0;
        if (field == 1) limits.sender_threads = 0;
        if (field == 2) limits.prepared_tasks = 0;
        if (field == 3) limits.query_prepared_tasks = 0;
        if (field == 4) limits.sends = 0;
        if (field == 5) limits.query_sends = 0;
        if (field == 6) limits.worker_sends = 0;
        if (field == 7) limits.prepared_bytes = 0;
        if (field == 8) limits.query_prepared_bytes = 0;
        if (field == 9) limits.send_bytes = 0;
        if (field == 10) limits.query_send_bytes = 0;
        if (field == 11) limits.worker_send_bytes = 0;
        EXPECT_THROW((DispatchBudget(limits)), std::invalid_argument);
    }
    auto limits = dispatch_limits(); limits.worker_send_bytes = 300;
    DispatchBudget budget(limits); unsigned wakes = 0; budget.set_wake([&] { ++wakes; });
    EXPECT_TRUE(budget.fits_preparation(300)); EXPECT_FALSE(budget.fits_preparation(301));
    EXPECT_FALSE(budget.fits_preparation(0));
    EXPECT_THROW(budget.prepare("q", 0), std::runtime_error);
    EXPECT_THROW(budget.prepare("q", 301), std::runtime_error);
    EXPECT_THROW(budget.send("q", 301, worker(0, 4)), std::runtime_error);
    const auto empty = budget.snapshot("q"); ASSERT_TRUE(empty.has_value());
    EXPECT_EQ(empty->prepared_tasks, 0u); EXPECT_EQ(empty->sends, 0u); EXPECT_EQ(wakes, 0u);
    EXPECT_TRUE(bool(budget.prepare("q", 300)));
}

TEST(DispatchBudgetContracts, PreparationCountsAndBytesReleaseOnlyWithLastCreditOwner) {
    DispatchBudget budget(dispatch_limits());
    auto first = budget.prepare("a", 600); ASSERT_TRUE(bool(first));
    EXPECT_FALSE(bool(budget.prepare("a", 1))); EXPECT_FALSE(bool(budget.prepare("b", 600)));
    auto peer = budget.prepare("b", 424); ASSERT_TRUE(bool(peer));
    EXPECT_FALSE(bool(budget.prepare("c", 1)));
    const auto occupied = budget.snapshot("a"); ASSERT_TRUE(occupied.has_value());
    EXPECT_EQ(occupied->prepared_tasks, 2u); EXPECT_EQ(occupied->prepared_bytes, 1024u);
    EXPECT_EQ(occupied->query_prepared_tasks, 1u); EXPECT_EQ(occupied->query_prepared_bytes, 600u);
    auto alias = first; first.reset();
    EXPECT_FALSE(bool(budget.prepare("a", 1)));
    alias.reset(); peer.reset();
    auto exact = budget.prepare("a", 1024); ASSERT_TRUE(bool(exact));
    const auto current = budget.snapshot("a"); ASSERT_TRUE(current.has_value());
    EXPECT_EQ(current->prepared_tasks, 1u); EXPECT_EQ(current->prepared_bytes, 1024u);
    EXPECT_EQ(occupied->prepared_tasks, 2u); // Observation is an immutable numerical snapshot.
}

TEST(DispatchBudgetContracts, SendCreditsUseExactProcessRegistrationAndIgnoreAdvisoryWorkerFields) {
    DispatchBudget budget(dispatch_limits());
    const auto original = worker(0, 4);
    auto first = budget.send("q", 100, original); ASSERT_TRUE(bool(first));
    auto display = original; display.slots = 99; display.worker_id = "display-name";
    EXPECT_FALSE(budget.can_send("q", 1, display));
    EXPECT_FALSE(bool(budget.send("other-query", 1, display)));
    auto incarnation = original; incarnation.incarnation += "-next";
    auto registration = original; registration.registration += "-next";
    auto endpoint = original; ++endpoint.endpoint.port;
    auto second = budget.send("q", 100, incarnation), third = budget.send("q", 100, registration),
        fourth = budget.send("q", 100, endpoint);
    ASSERT_TRUE(bool(second)); ASSERT_TRUE(bool(third)); ASSERT_TRUE(bool(fourth));
    EXPECT_FALSE(budget.can_send("unrelated-query"));
    first.reset(); EXPECT_TRUE(budget.can_send("q", 100, original));
    auto reopened = budget.send("q", 100, original); ASSERT_TRUE(bool(reopened));
    EXPECT_FALSE(budget.can_send("q", 1, original));
}

TEST(DispatchBudgetContracts, ByteHeadroomChecksCannotOverflowAtUint64Limit) {
    auto limits = dispatch_limits(); limits.query_prepared_tasks = 2;
    limits.prepared_bytes = limits.query_prepared_bytes = UINT64_MAX;
    limits.send_bytes = limits.query_send_bytes = limits.worker_send_bytes = UINT64_MAX;
    DispatchBudget budget(limits);
    auto first = budget.prepare("q", UINT64_MAX - 1); ASSERT_TRUE(bool(first));
    EXPECT_FALSE(bool(budget.prepare("q", 2)));
    const auto sample = budget.snapshot("q"); ASSERT_TRUE(sample.has_value());
    const auto blocked = sample->blockers(true, 2);
    EXPECT_TRUE(blocked.global_bytes); EXPECT_TRUE(blocked.query_bytes);
    EXPECT_FALSE(blocked.global_count); EXPECT_FALSE(blocked.query_count);
    auto last_byte = budget.prepare("q", 1); ASSERT_TRUE(bool(last_byte));
    const auto full = budget.snapshot("q"); ASSERT_TRUE(full.has_value());
    EXPECT_EQ(full->prepared_bytes, UINT64_MAX); EXPECT_EQ(full->query_prepared_bytes, UINT64_MAX);
    first.reset(); last_byte.reset();
    EXPECT_TRUE(bool(budget.prepare("q", UINT64_MAX)));
}

TEST(DispatchBudgetContracts, ReleaseWakesOutsideBudgetLockAndCallbackFailureCannotLeakCredits) {
    DispatchBudget budget(dispatch_limits()); unsigned calls = 0;
    budget.set_wake([&] {
        ++calls;
        const auto released = budget.snapshot("q");
        EXPECT_TRUE(released.has_value());
        if (released) EXPECT_EQ(released->prepared_tasks, 0u);
        throw std::runtime_error("diagnostic wake failure");
    });
    auto credit = budget.prepare("q", 1024); ASSERT_TRUE(bool(credit));
    auto alias = credit; credit.reset(); EXPECT_EQ(calls, 0u);
    EXPECT_NO_THROW(alias.reset()); EXPECT_EQ(calls, 1u);
    auto next = budget.prepare("q", 1024); ASSERT_TRUE(bool(next));
    EXPECT_NO_THROW(next.reset()); EXPECT_EQ(calls, 2u);
}


TEST(DispatchBudgetContracts, SendQueryCountAndGlobalCountRejectIndependently) {
    auto limits = dispatch_limits(); limits.sends = 3; limits.query_sends = 1; limits.worker_sends = 2;
    DispatchBudget budget(limits);
    const auto first_worker = worker(0, 4), second_worker = worker(1, 4);
    auto first = budget.send("a", 100, first_worker); ASSERT_TRUE(bool(first));
    EXPECT_FALSE(budget.can_send("a")); EXPECT_TRUE(budget.can_send("b"));
    EXPECT_FALSE(bool(budget.send("a", 1, second_worker)));
    auto peer = budget.send("b", 100, first_worker); ASSERT_TRUE(bool(peer));
    EXPECT_FALSE(budget.can_send("c", 1, first_worker)); // Worker count, below global count.
    auto third = budget.send("c", 100, second_worker); ASSERT_TRUE(bool(third));
    EXPECT_FALSE(budget.can_send("d")); EXPECT_FALSE(bool(budget.send("d", 1, worker(2, 4))));
    first.reset();
    EXPECT_TRUE(budget.can_send("a", 100, first_worker));
    auto recovered = budget.send("a", 100, first_worker); ASSERT_TRUE(bool(recovered));
}

TEST(DispatchBudgetContracts, SendByteLimitsDistinguishQueryWorkerAndGlobalHeadroom) {
    auto limits = dispatch_limits(); limits.sends = limits.query_sends = limits.worker_sends = 8;
    limits.send_bytes = 1000; limits.query_send_bytes = 600; limits.worker_send_bytes = 500;
    DispatchBudget budget(limits);
    auto first = budget.send("a", 400, worker(0, 4)); ASSERT_TRUE(bool(first));
    EXPECT_FALSE(bool(budget.send("a", 201, worker(1, 4)))); // Query bytes, other limits have room.
    const auto sample = budget.snapshot("a"); ASSERT_TRUE(sample.has_value());
    EXPECT_TRUE(sample->blockers(false, 201).query_bytes); EXPECT_FALSE(sample->blockers(false, 201).global_bytes);
    auto second = budget.send("a", 200, worker(1, 4)); ASSERT_TRUE(bool(second));
    EXPECT_FALSE(bool(budget.send("b", 101, worker(0, 4)))); // Worker bytes, fresh query.
    auto third = budget.send("b", 100, worker(0, 4)); ASSERT_TRUE(bool(third));
    auto fourth = budget.send("c", 300, worker(1, 4)); ASSERT_TRUE(bool(fourth));
    EXPECT_FALSE(bool(budget.send("d", 1, worker(2, 4)))); // Global bytes, fresh query/worker.
    const auto full = budget.snapshot("d"); ASSERT_TRUE(full.has_value());
    EXPECT_EQ(full->send_bytes, 1000u); EXPECT_EQ(full->sends, 4u);
    EXPECT_TRUE(full->blockers(false, 1).global_bytes); EXPECT_FALSE(full->blockers(false, 1).query_bytes);
    EXPECT_FALSE(full->blockers(false, 1).global_count); EXPECT_FALSE(full->blockers(false, 1).query_count);
    first.reset(); EXPECT_TRUE(bool(budget.send("d", 400, worker(2, 4))));
}

TEST(DispatchBudgetContracts, ConcurrentPreparationCannotOverAdmitOneQueryAndReleasesAfterJoin) {
    DispatchBudget budget(dispatch_limits());
    std::vector<std::shared_ptr<void>> credits(16); std::vector<std::exception_ptr> failures(16);
    std::promise<void> start; const auto ready = start.get_future().share();
    std::vector<std::thread> threads;
    struct Join {
        std::vector<std::thread> &threads;
        ~Join() { for (auto &thread : threads) if (thread.joinable()) thread.join(); }
    } join{threads};
    struct Release {
        std::promise<void> &start;
        ~Release() { try { start.set_value(); } catch (...) {} }
    } release{start}; // On thread-construction failure, release before joining.
    for (size_t index = 0; index < credits.size(); ++index) threads.emplace_back([&, index] {
        ready.wait();
        try { credits[index] = budget.prepare("q", 100); }
        catch (...) { failures[index] = std::current_exception(); }
    });
    start.set_value();
    for (auto &thread : threads) thread.join();
    size_t admitted = 0;
    for (size_t index = 0; index < credits.size(); ++index) {
        EXPECT_FALSE(bool(failures[index])); if (credits[index]) ++admitted;
    }
    EXPECT_EQ(admitted, 1u);
    const auto occupied = budget.snapshot("q"); ASSERT_TRUE(occupied.has_value());
    EXPECT_EQ(occupied->prepared_tasks, 1u); EXPECT_EQ(occupied->prepared_bytes, 100u);
    credits.clear();
    EXPECT_TRUE(bool(budget.prepare("q", 1024)));
}

TEST(DispatchBudgetContracts, CreditRetainsOnlyItsStateAndCanOutliveBudgetOwner) {
    unsigned notifications = 0;
    auto token = std::make_shared<int>(7); std::weak_ptr<int> retained = token;
    auto budget = std::make_unique<DispatchBudget>(dispatch_limits());
    budget->set_wake([token, &notifications] { EXPECT_EQ(*token, 7); ++notifications; });
    auto credit = budget->prepare("q", 100); ASSERT_TRUE(bool(credit));
    token.reset(); budget.reset(); EXPECT_FALSE(retained.expired());
    EXPECT_NO_THROW(credit.reset()); EXPECT_TRUE(retained.expired()); EXPECT_EQ(notifications, 1u);
}

TEST(SchedulerOfferBoundaries, BackendSnapshotPreservesIndicesAndCopiesCurrentCapabilities) {
    unsigned discovery_calls=0, validity_calls=0;
    uint64_t revision=1;
    std::vector<uint64_t> observed_revisions;
    auto first=worker(0,2), second=worker(1,3);
    second.task_status_updates=true; second.task_protocol=lemo::current_task_protocol; second.worker_id="current-worker";
    second.scan_preparation_protocol=3; second.task_result_protocol=4; second.task_definition_protocol=1;
    second.broadcast_metadata_protocol=1; second.remote_protocol=2; second.result_lease_protocol=2;
    second.root_lock_identity="current-root"; second.boot_sequence_id="current-boot"; second.boot_generation=7;
    std::vector<SchedulingCandidate> candidates{{first,true,0},{second,true,0}};
    SchedulingHooks hooks;
    hooks.discover=[&] { ++discovery_calls; return std::vector<SchedulingWorker>{}; };
    hooks.valid=[&](const auto &) { ++validity_calls; return false; };
    hooks.membership_snapshot=[&](uint64_t &seen) -> std::optional<std::vector<SchedulingCandidate>> {
        observed_revisions.push_back(seen);
        if (seen==revision) return {};
        seen=revision; return candidates;
    };
    NetworkSchedulerBackend backend(500,hooks,false,false);
    backend.initialize(); ASSERT_EQ(backend.workers().size(),2u);
    auto replacement=first; replacement.incarnation="new-instance"; replacement.registration="new-registration";
    second.slots=9;
    candidates={{second,false,1},{replacement,true,0}}; ++revision;
    backend.refresh(); ASSERT_EQ(backend.workers().size(),3u);
    EXPECT_FALSE(backend.workers()[0].alive); EXPECT_TRUE(backend.workers()[0].outputs_lost);
    EXPECT_FALSE(backend.workers()[0].schedulable);
    const auto current=backend.workers()[1].descriptor();
    EXPECT_TRUE(backend.workers()[1].alive); EXPECT_FALSE(backend.workers()[1].outputs_lost);
    EXPECT_FALSE(backend.workers()[1].schedulable);
    EXPECT_EQ(current.endpoint.str(),second.endpoint.str()); EXPECT_EQ(current.slots,9u);
    EXPECT_TRUE(current.task_status_updates); EXPECT_EQ(current.task_protocol,lemo::current_task_protocol);
    EXPECT_EQ(current.worker_id,"current-worker"); EXPECT_EQ(current.scan_preparation_protocol,3u);
    EXPECT_EQ(current.task_result_protocol,4u); EXPECT_EQ(current.task_definition_protocol,1u);
    EXPECT_EQ(current.broadcast_metadata_protocol,1u); EXPECT_EQ(current.remote_protocol,2u);
    EXPECT_EQ(current.result_lease_protocol,2u); EXPECT_EQ(current.root_lock_identity,"current-root");
    EXPECT_EQ(current.boot_sequence_id,"current-boot"); EXPECT_EQ(current.boot_generation,7u);
    EXPECT_EQ(backend.workers()[2].registration,"new-registration");
    EXPECT_TRUE(backend.workers()[2].alive); EXPECT_TRUE(backend.workers()[2].schedulable);
    backend.refresh(); EXPECT_EQ(backend.workers().size(),3u);
    EXPECT_EQ(observed_revisions,(std::vector<uint64_t>{0,1,2}));
    EXPECT_EQ(discovery_calls,0u); EXPECT_EQ(validity_calls,0u);
}

TEST(SchedulerOfferBoundaries, BackendDrainReplacementAndRetirementRemapAreDistinct) {
    auto first=worker(0,2), replacement=first;
    replacement.incarnation="new-instance"; replacement.registration="new-registration";
    std::vector<SchedulingWorker> discovered{first}; bool old_valid=true;
    SchedulingHooks hooks;
    hooks.discover=[&] { return discovered; };
    hooks.valid=[&](const SchedulingWorker &node) {
        return node.registration==first.registration ? old_valid : !discovered.empty();
    };
    NetworkSchedulerBackend missing(500,{},false,false);
    EXPECT_THROW(missing.initialize(),std::invalid_argument);
    NetworkSchedulerBackend backend(500,hooks,false,false);
    backend.initialize(); discovered.clear(); backend.refresh();
    ASSERT_EQ(backend.workers().size(),1u);
    EXPECT_FALSE(backend.workers()[0].schedulable);
    EXPECT_TRUE(backend.workers()[0].alive); EXPECT_FALSE(backend.workers()[0].outputs_lost);
    old_valid=false; discovered={replacement}; backend.refresh();
    ASSERT_EQ(backend.workers().size(),2u);
    EXPECT_TRUE(backend.workers()[0].outputs_lost); EXPECT_FALSE(backend.workers()[0].alive);
    EXPECT_TRUE(backend.reclaim_retired({0}).empty());
    EXPECT_THROW(backend.reclaim_retired({},[](const auto &) { throw std::runtime_error("remap refused"); }),std::runtime_error);
    ASSERT_EQ(backend.workers().size(),2u);
    EXPECT_EQ(backend.workers()[0].registration,first.registration);
    EXPECT_EQ(backend.workers()[1].registration,replacement.registration);
    unsigned remapped=0;
    const auto remap=backend.reclaim_retired({},[&](const auto &indices) {
        ++remapped; EXPECT_EQ(backend.workers().size(),2u);
        EXPECT_EQ(indices,(std::vector<size_t>{static_cast<size_t>(-1),0}));
    });
    EXPECT_EQ(remapped,1u); EXPECT_EQ(remap,(std::vector<size_t>{static_cast<size_t>(-1),0}));
    ASSERT_EQ(backend.workers().size(),1u);
    EXPECT_EQ(backend.workers()[0].registration,replacement.registration);
    discovered.clear(); backend.refresh();
    EXPECT_EQ(backend.reclaim_retired({}),(std::vector<size_t>{static_cast<size_t>(-1)}));
    EXPECT_TRUE(backend.workers().empty()); EXPECT_TRUE(backend.reclaim_retired({}).empty());
}
} // namespace
