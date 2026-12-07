#pragma once
#include <chrono>
#include <random>

// Frozen pre-batch-reuse placement algorithm. It is a test oracle for the
// established load/rotation policy, not another production scheduler.
class ReferenceOfferBatch {
public:
    explicit ReferenceOfferBatch(std::vector<SchedulingCandidate> candidates)
        : candidates_(std::move(candidates)) {
        for (size_t i = 0; i < candidates_.size(); ++i)
            if (candidates_[i].available && candidates_[i].occupied < candidates_[i].worker.slots)
                available_.insert(available_.end(), i);
    }
    void update(size_t index, bool available, uint32_t occupied) {
        auto &candidate = candidates_.at(index);
        candidate.available = available;
        candidate.occupied = occupied;
        if (available && occupied < candidate.worker.slots) available_.insert(index);
        else available_.erase(index);
    }
    std::optional<size_t> reserve(size_t start, const TaskIdentity &task,
        const SchedulingHooks &hooks, const WorkerEligibility &eligible,
        const SchedulingReadiness &readiness) {
        if (available_.empty()) return std::nullopt;
        auto current = available_.lower_bound(start % candidates_.size());
        if (current == available_.end()) current = available_.begin();
        const auto first = current;
        std::vector<size_t> ranked;
        do {
            if (!eligible || eligible(candidates_[*current].worker)) ranked.push_back(*current);
            if (++current == available_.end()) current = available_.begin();
        } while (current != first);
        const auto less = [&](size_t a, size_t b) {
            return uint64_t(candidates_[a].occupied) * candidates_[b].worker.slots <
                uint64_t(candidates_[b].occupied) * candidates_[a].worker.slots;
        };
        std::stable_sort(ranked.begin(), ranked.end(), less);
        for (const auto index : ranked) {
            if (readiness.wait_for_balance && less(ranked.front(), index)) break;
            if (readiness.ready && !readiness.ready(candidates_[index].worker)) continue;
            if (!hooks.reserve || hooks.reserve(candidates_[index].worker, task)) return index;
        }
        return std::nullopt;
    }
private:
    std::vector<SchedulingCandidate> candidates_;
    std::set<size_t> available_;
};

void offer_batch_equivalence() {
    std::vector<SchedulingCandidate> candidates;
    for (size_t i = 0; i < 48; ++i) {
        SchedulingWorker worker{{"mock", static_cast<uint16_t>(i + 1)}, "instance", "registration",
            static_cast<uint32_t>(i % 5 ? (1u << (i % 4)) : 0)};
        worker.task_protocol = i % 3 + 25;
        candidates.push_back({worker, true, 0});
    }
    SchedulingOfferBatch batch(candidates);
    ReferenceOfferBatch reference(candidates);
    std::mt19937 random(104729);
    for (size_t step = 0; step < 4000; ++step) {
        const auto index = random() % candidates.size();
        const bool available = random() % 5 != 0;
        const uint32_t occupied = random() % (candidates[index].worker.slots + 2);
        batch.update(index, available, occupied);
        reference.update(index, available, occupied);
        const uint32_t protocol = 25 + random() % 4;
        const WorkerEligibility eligible = [=](const auto &worker) { return worker.task_protocol >= protocol; };
        SchedulingReadiness readiness;
        readiness.wait_for_balance = random() % 2;
        readiness.ready = [=](const auto &worker) { return (worker.endpoint.port + step) % 3 != 0; };
        std::vector<uint16_t> attempted, expected_attempts;
        SchedulingHooks hooks, expected_hooks;
        hooks.reserve = [&](const auto &worker, const auto &) {
            attempted.push_back(worker.endpoint.port);
            return (worker.endpoint.port + step) % 4 == 0;
        };
        expected_hooks.reserve = [&](const auto &worker, const auto &) {
            expected_attempts.push_back(worker.endpoint.port);
            return (worker.endpoint.port + step) % 4 == 0;
        };
        const size_t start = random();
        const TaskIdentity task{"batch-equivalence", 1, static_cast<uint32_t>(step), 0};
        const auto expected = reference.reserve(start, task, expected_hooks, eligible, readiness);
        PlacementObservation observation;
        const auto actual = reserve_worker(batch, start, task, hooks, eligible, readiness, &observation);
        check(actual == expected && attempted == expected_attempts,
            "batch reuse changed load, rotation, compatibility, readiness, or reservation fallback");
        if (actual) {
            const auto &candidate = batch.candidates()[*actual];
            batch.update(*actual, true, candidate.occupied + 1);
            reference.update(*actual, true, batch.candidates()[*actual].occupied);
        }
    }
}

void placement_observation_contract() {
    const SchedulingWorker worker{{"observe",1},"instance","generation",1};
    const TaskIdentity task{"observe",0,0,0};
    SchedulingOfferBatch offers({{worker,true,0},{worker,true,0}});
    PlacementObservation observation;
    unsigned reserved = 0;
    SchedulingHooks hooks;
    hooks.reserve = [&](const auto &,const auto &) { ++reserved; return false; };
    check(!reserve_worker(offers,0,task,hooks,[](const auto &) { return false; },{},&observation) &&
        observation.observed && observation.free==2 && observation.capability==2 && !observation.sender && !reserved,
        "capability rejection was reported as capacity or invoked reservation");
    SchedulingReadiness readiness{[](const auto &) { return false; },true};
    check(!reserve_worker(offers,0,task,hooks,{},readiness,&observation) && observation.sender==2 &&
        observation.balance_wait && !observation.capability && !observation.reservation && !reserved,
        "sender or balance gate retained stale capability evidence");
    check(!reserve_worker(offers,0,task,hooks,{},{},&observation) && observation.reservation==2 && reserved==2 &&
        !observation.sender && !observation.balance_wait,"reservation rejection was collapsed into sender capacity");
    offers.update(0,true,1);offers.update(1,false,0);
    check(!reserve_worker(offers,0,task,hooks,{},{},&observation) && observation.available==1 &&
        !observation.free && !observation.capability && reserved==2,"full and unavailable Workers were conflated");
    offers.update(0,false,1);offers.update(0,false,1);
    check(!reserve_worker(offers,0,task,hooks,{},{},&observation) && !observation.available,
        "duplicate offer update corrupted availability evidence");
    hooks.place_offers=[](auto &,size_t,const auto &) { return std::optional<size_t>{}; };
    check(!reserve_worker(offers,0,task,hooks,{},{},&observation) && !observation.observed,
        "custom placement without observed gates fabricated a reason");
    hooks.place_offers=[](auto &,size_t,const auto &) -> std::optional<size_t> { throw std::runtime_error("observe failure"); };
    rejects([&] { reserve_worker(offers,0,task,hooks,{},{},&observation); });
    hooks.place_offers={};
    observation.capability=99;
    reserve_worker(offers,0,task,hooks);
    check(observation.capability==99,"exception leaked a borrowed diagnostic observer into another placement");
}

void shuffle_placement_preference_contract() {
    const SchedulingWorker remote{{"remote",1},"remote-instance","registration",2};
    const SchedulingWorker local{{"local",1},"local-instance","registration",2};
    const TaskIdentity task{"shuffle-locality",1,0,0};
    SchedulingOfferBatch offers({{remote,true,0},{local,true,1}});
    SchedulingReadiness readiness;
    readiness.preferred=[&](const auto &worker) {
        return worker.endpoint.str()==local.endpoint.str() && worker.incarnation==local.incarnation;
    };
    check(reserve_worker(offers,0,task,{}, {},readiness)==1,
        "available producer locality must precede a lighter remote offer");
    check(reserve_worker(offers,0,task,{},[&](const auto &worker) {
        return worker.incarnation!=local.incarnation;
    },readiness)==0,"locality must not override task protocol eligibility");
    readiness.ready=[&](const auto &worker) { return worker.incarnation!=local.incarnation; };
    check(reserve_worker(offers,0,task,{}, {},readiness)==0,"locality must not override sender readiness");
    readiness.ready={};
    std::vector<std::string> reserved;
    SchedulingHooks hooks;
    hooks.reserve=[&](const auto &worker,const auto &) {
        reserved.push_back(worker.incarnation);
        return worker.incarnation!=local.incarnation;
    };
    check(reserve_worker(offers,0,task,hooks,{},readiness)==0 &&
            reserved==std::vector<std::string>{local.incarnation,remote.incarnation},
        "local reservation rejection must fall back without duplicate attempts");
    offers.update(1,true,2);
    check(reserve_worker(offers,0,task,{}, {},readiness)==0,"full producer must not block remote execution");
    auto restarted=local;
    restarted.incarnation="new-instance";
    SchedulingOfferBatch replacements({{remote,true,0},{restarted,true,1}});
    check(reserve_worker(replacements,0,task,{}, {},readiness)==0,
        "a Worker restart must not inherit the old incarnation's local preference");
}

// In-memory only: 1024 placements into 100/1000 one-slot Workers. Release a
// completed wave before filling the next. No RPC, SQL, threads or execution.
void offer_batch_mock() {
    using Clock = std::chrono::steady_clock;
    for (const size_t workers : {size_t(100), size_t(1000)}) {
        for (unsigned round = 0; round < 5; ++round) {
            std::vector<SchedulingCandidate> candidates;
            for (size_t i = 0; i < workers; ++i) {
                SchedulingWorker worker{{"mock", static_cast<uint16_t>(i + 1)}, "instance", "registration", 1};
                candidates.push_back({worker, true, 0});
            }
            uint64_t before_checks = 0, after_checks = 0;
            double before_ms = 0, after_ms = 0;
            const auto run = [&](bool optimized) {
                const auto begin = Clock::now();
                std::optional<ReferenceOfferBatch> reference;
                std::optional<SchedulingOfferBatch> batch;
                if (optimized) batch.emplace(candidates);
                else reference.emplace(candidates);
                auto &checks = optimized ? after_checks : before_checks;
                const WorkerEligibility eligible = [&](const auto &) { ++checks; return true; };
                for (size_t i = 0; i < 1024; ++i) {
                    if (i && i % workers == 0) {
                        for (size_t n = 0; n < workers; ++n) {
                            if (optimized) batch->update(n, true, 0);
                            else reference->update(n, true, 0);
                        }
                    }
                    const TaskIdentity task{"mock-placement", 1, static_cast<uint32_t>(i), 0};
                    const auto selected = optimized ? reserve_worker(*batch, i, task, {}, eligible) :
                        reference->reserve(i, task, {}, eligible, {});
                    check(selected.has_value(), "mock placement failed with free slots");
                    // Equal-load rotation is independently specified by the contract.
                    check(*selected == i % workers, "mock placement changed equal-load rotation");
                    if (optimized) {
                        batch->update(*selected, true, 1);
                    } else {
                        reference->update(*selected, true, 1);
                    }
                }
                return std::chrono::duration<double, std::milli>(Clock::now() - begin).count();
            };
            if (round % 2) { after_ms = run(true); before_ms = run(false); }
            else { before_ms = run(false); after_ms = run(true); }
            check(after_checks == 1024 && before_checks > after_checks * 40,
                "batch reuse still scans all available Workers per Task");
            std::cout << "OFFER_BATCH_MOCK workers=" << workers << " tasks=1024 round=" << round
                << " reference_checks=" << before_checks << " batch_checks=" << after_checks
                << " reference_ms=" << before_ms << " batch_ms=" << after_ms << '\n';
        }
    }
}
