#include "lemo/common/wire_namespace.hpp"
#include "lemo/common/query_trace.h"
#include "control_fixture.hpp"
#include "../../../../../tests/scheduler_backend_fixture.hpp"
#include "../../../../../tests/schema_fixture.hpp"
#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "../../../../../tests/rpc_fixture.hpp"
#include "lemo/master/fifo_queue.hpp"
#include "lemo/cluster/registry.hpp"
#include "lemo/master/dag_scheduler.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/master/scheduling.hpp"
#include "lemo/adaptive/native_planning.hpp"
#include "lemo/compilation/table_output.hpp"
#include "lemo/master/dispatch_fence.hpp"
#include "lemo/master/coordinator.hpp"
#include "lemo/master/shuffle_metadata.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/worker/client.hpp"
#include <filesystem>
#include <atomic>
#include <future>
#include <algorithm>
#include <iostream>
#include <fstream>
#include <sstream>
#include <iomanip>
#include <set>
#include <thread>
#include <unistd.h>

using namespace lemo;
namespace fs = std::filesystem;
using lemo::test::control::AsyncGate;
using lemo::test::control::AsyncBackend;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
#include "offer_batch_contracts.hpp"
void reducer_locality_contract() {
    using Location = std::pair<std::string,std::string>;
    ShuffleMetadataRegistry::View view;
    view.domain.buckets = 3;
    const auto add_map = [&](uint16_t port, std::string incarnation, uint64_t first, uint64_t second) {
        auto selected = std::make_shared<SelectedTaskOutput>();
        selected->worker.endpoint = {"127.0.0.1",port};
        selected->worker.incarnation = std::move(incarnation);
        selected->local.outputs = {{0,{},0,first},{1,{},0,second},{2,{},0,0}};
        for (uint32_t bucket = 0; bucket < view.domain.buckets; ++bucket)
            selected->output_indices.emplace(std::make_pair(0,bucket),bucket);
        view.selected.push_back(std::move(selected));
    };
    add_map(1001,"a",41,0);
    add_map(1001,"a",38,0);
    add_map(1002,"b",20,0);
    add_map(1003,"c",1,10);
    std::set<Location> preferred;
    view.add_reducer_preferences(0,1,preferred);
    check(preferred==std::set<Location>{{"127.0.0.1:1001","a"},{"127.0.0.1:1002","b"}},
        "selected reducer locality must combine mapper bytes and include exactly 20 percent");
    std::set<Location> partial;
    view.add_mapper_preferences(2,4,partial);
    check(ShuffleMetadataRegistry::paired_preferences(partial,preferred)==
            std::set<Location>{{"127.0.0.1:1002","b"}},
        "a Skew Join must prefer a Worker common to both selected read domains");
    check(ShuffleMetadataRegistry::paired_preferences({{"127.0.0.1:1002","stale"}},preferred)==
            std::set<Location>{{"127.0.0.1:1001","a"},{"127.0.0.1:1002","b"},{"127.0.0.1:1002","stale"}},
        "disjoint Skew Join preferences must fall back to the union without matching stale incarnations");
    view.add_reducer_preferences(1,3,preferred);
    check(preferred.size()==3 && preferred.count({"127.0.0.1:1003","c"}),
        "coalesced reducer locality must use each nonempty bucket distribution");
    preferred.clear();
    view.domain.buckets = 1000;
    view.add_reducer_preferences(0,1,preferred);
    check(preferred.empty(),"large reducer domains must skip locality accounting");
}
void mapper_locality_snapshot_contract() {
    using Location = std::pair<std::string,std::string>;
    const auto output = [](uint32_t mapper, uint32_t attempt, std::string incarnation) {
        auto selected = std::make_shared<SelectedTaskOutput>();
        selected->local.identity = {"mapper-locality",1,mapper,attempt};
        selected->local.outputs = {{0,{},1,10}};
        selected->output_indices.emplace(std::make_pair(0,0),0);
        selected->sha256 = {fingerprint_bytes("selected block").sha256};
        selected->worker.endpoint = {"127.0.0.1",1001};
        selected->worker.incarnation = std::move(incarnation);
        RemoteFile source;
        source.owner = selected->worker.endpoint; source.key = "map-" + std::to_string(mapper);
        source.bytes = 10; source.fallback = {"127.0.0.1",1002}; source.fallback_key = "backup";
        selected->sources.push_back(std::move(source));
        return selected;
    };
    ShuffleMetadataRegistry registry;
    const PlanShuffleDomains::Domain domain{1,0,4,1,ExchangeKind::Hash,
        std::make_shared<const std::vector<uint32_t>>(std::initializer_list<uint32_t>{3,7})};
    OutputTracker::InputSnapshot selected{
        {{1,3},output(3,0,"old")},{{1,7},output(7,0,"other")}};
    const auto before = registry.publish("mapper-locality",domain,selected);
    const auto original_digest = fingerprint_bytes(" 0 10 1 " + fingerprint_bytes("selected block").sha256).sha256;
    const auto original_token = fingerprint_bytes(R"(shared-shuffle-v1 "mapper-locality" 1 0 4 1 )" +
        std::to_string(unsigned(ExchangeKind::Hash)) + R"( 3 0 "old" )" + original_digest +
        R"( 7 0 "other" )" + original_digest).sha256;
    check(before->token == original_token && before->map_digests == std::vector<std::string>(2,original_digest),
        "map memoization changed the original canonical token bytes");
    selected.at({1,3})=output(3,1,"replacement");
    const auto after = registry.publish("mapper-locality",domain,selected);
    check(before->token!=after->token,"repaired mapper did not bind a new selected output snapshot");
    auto changed = output(3,2,"replacement");
    changed->local.outputs[0].bytes = 11; changed->sources[0].bytes = 11;
    changed->sha256[0] = fingerprint_bytes("repaired block").sha256;
    auto repaired = selected; repaired.at({1,3}) = changed;
    const auto changed_view = registry.publish("mapper-locality",domain,repaired);
    const auto repaired_digest = fingerprint_bytes(" 0 11 1 " + fingerprint_bytes("repaired block").sha256).sha256;
    check(changed_view->map_digests == std::vector<std::string>{repaired_digest,original_digest} &&
        changed_view->token != after->token && before->token == original_token,
        "replacement map reused stale metadata or altered a previously bound snapshot");
    auto wider = domain; wider.buckets = 2;
    rejects([&] { (void)registry.publish("mapper-locality",wider,selected); });
    // Return to the previous accepted selection after the alternative snapshot.
    auto equivalent_domain = domain;
    equivalent_domain.maps = std::make_shared<const std::vector<uint32_t>>(*domain.maps);
    check(registry.publish("mapper-locality",equivalent_domain,selected) == after,
        "an equivalent map domain must reuse the current immutable publication");
    auto missing = selected; missing.erase({1,7});
    rejects([&] { (void)registry.publish("mapper-locality",domain,missing); });
    rejects([&] { (void)registry.publish("foreign-query",domain,selected); });
    auto subset = domain;
    subset.maps = std::make_shared<const std::vector<uint32_t>>(std::initializer_list<uint32_t>{7});
    check(registry.publish("mapper-locality",subset,selected)->selected.size() == 1,
        "a changed mapper domain reused an unrelated publication");
    auto other_exchange = domain; ++other_exchange.exchange;
    check(registry.publish("mapper-locality",other_exchange,selected)->token != after->token,
        "Exchange identity must participate in publication reuse");
    std::weak_ptr<const ShuffleMetadataRegistry::View> expired;
    std::weak_ptr<const SelectedTaskOutput> released_output;
    {
        ShuffleMetadataRegistry leases;
        auto owned = output(3,0,"retired"); released_output = owned;
        OutputTracker::InputSnapshot inputs{{{1,3},owned}};
        auto single = domain;
        single.maps = std::make_shared<const std::vector<uint32_t>>(std::initializer_list<uint32_t>{3});
        auto lease = leases.publish("mapper-locality",single,inputs); expired = lease;
        const auto token = lease->token;
        ShuffleMetadataRequest request;
        request.query = "mapper-locality"; request.read.snapshot = token;
        request.read.stage = 1; request.read.port = 0; request.read.exchange = 4;
        request.read.map_end = 1; request.read.bucket_end = 1;
        const auto page = leases.page(request);
        check(page.blocks.size() == 1 && page.blocks[0].file.key == "map-3" &&
            page.blocks[0].file.bytes == 10 && page.blocks[0].file.fallback.port == 1002 &&
            page.blocks[0].file.fallback_key == "backup" &&
            page.blocks[0].sha256 == fingerprint_bytes("selected block").sha256,
            "publication reuse changed exact block metadata or its fallback");
        owned.reset(); inputs.clear(); lease.reset();
        check(expired.expired() && released_output.expired(),
            "publication lookup retained an output after the last consumer exited");
        rejects([&] { (void)leases.page(request); });
    }

    std::set<Location> preferred;
    before->add_mapper_preferences(0,1,preferred);
    check(preferred==std::set<Location>{{"127.0.0.1:1001","old"}},
        "an already bound read must retain only its original mapper incarnation");
    preferred.clear();
    after->add_mapper_preferences(0,1,preferred);
    check(preferred==std::set<Location>{{"127.0.0.1:1001","replacement"}},
        "the same mapper slot must prefer the replacement incarnation after recovery");
    after->add_mapper_preferences(1,2,preferred);
    check(preferred==std::set<Location>{{"127.0.0.1:1001","replacement"},{"127.0.0.1:1001","other"}},
        "coalesced mapper preferences must include each selected mapper incarnation");
}
void async_completion_notification() {
    AsyncWorkPool pool(1);
    for (bool fail : {false, true}) {
        std::promise<void> notified;
        auto notification = notified.get_future();
        auto result = pool.submit([fail] { if (fail) throw std::runtime_error("expected async failure"); return 42; },
            [&] { notified.set_value(); });
        check(bool(result), "completion test was not admitted");
        notification.get();
        check(reply_ready(*result), "notification preceded future readiness");
        if (fail) rejects([&] { result->get(); });
        else check(result->get() == 42, "notification changed async reply");
    }
}
void offer_batch_contract() {
    placement_observation_contract();
    shuffle_placement_preference_contract();
    const SchedulingWorker worker{{"worker", 1}, "instance", "generation", 1};
    const TaskIdentity task{"offers", 0, 0, 0};
    std::vector<SchedulingCandidate> candidates{{worker, false, 0}, {worker, true, 1}, {worker, true, 0}, {worker, true, 0}};
    SchedulingOfferBatch offers(candidates);
    for (size_t start = 0; start < 8; ++start) {
        size_t calls = 0;
        SchedulingHooks hooks;
        hooks.reserve = [&](const auto &, const auto &) { return ++calls == 2; };
        const size_t expected[] = {3,3,3,2,3,3,3,2};
        check(reserve_worker(offers, start, task, hooks) == expected[start] && calls == 2, "offer rotation/rejection changed");
    }
    offers.update(2, true, 1); offers.update(3, false, 0);
    check(offers.empty() && !reserve_worker(offers, 0, task, {}), "full/lost offer remained usable");
    offers.update(1, true, 0);
    check(reserve_worker(offers, 3, task, {}) == 1, "released slot not reusable in same batch");
    auto old_worker = worker, new_worker = worker;
    old_worker.task_protocol = 2; new_worker.task_protocol = lemo::current_task_protocol;
    SchedulingOfferBatch mixed({{old_worker, true, 0}, {new_worker, true, 0}});
    size_t reserved = 0;
    SchedulingHooks compatible_hooks;
    compatible_hooks.reserve = [&](const auto &candidate, const auto &) {
        ++reserved; check(candidate.task_protocol == lemo::current_task_protocol, "incompatible Worker reached reservation"); return true;
    };
    const WorkerEligibility needs_26 = [](const auto &candidate) { return candidate.task_protocol == lemo::current_task_protocol; };
    check(reserve_worker(mixed, 0, task, compatible_hooks, needs_26) == 1 && reserved == 1,
        "mixed protocol placement did not preserve compatible rotation");
    check(reserve_worker(mixed, 0, task, {}) == 0, "eligibility leaked into following Task");
    SchedulingHooks fifo_style;
    fifo_style.place_offers = [&](auto &batch, size_t start, const auto &identity) {
        return batch.reserve(start, identity, compatible_hooks.reserve);
    };
    check(reserve_worker(mixed, 0, task, fifo_style, needs_26) == 1,
        "FIFO placement bypassed Task eligibility");
    SchedulingHooks bad_placement;
    bad_placement.place_offers = [](const auto &, size_t, const auto &) { return std::optional<size_t>(0); };
    rejects([&] { reserve_worker(mixed, 0, task, bad_placement, needs_26); });
    SchedulingOfferBatch unknown({{worker, true, 0}});
    check(!reserve_worker(unknown, 0, task, {}, needs_26), "unknown capability admitted native Task");
    SchedulingHooks throwing;
    throwing.place_offers = [](auto &, size_t, const auto &) -> std::optional<size_t> { throw std::runtime_error("expected placement failure"); };
    rejects([&] { reserve_worker(mixed, 0, task, throwing, needs_26); });
    check(reserve_worker(mixed, 0, task, {}) == 0, "exception leaked Task eligibility");
    // Capacity is advisory; prefer normalized execution load, not reply order.
    auto left=worker,right=worker;left.endpoint={"left",1};right.endpoint={"right",1};
    left.slots=8;right.slots=2;
    SchedulingOfferBatch weighted({{left,true,2},{right,true,1}});
    check(reserve_worker(weighted,1,task,{})==0,"placement ignored occupied/slot ratio");
    right.slots=8;
    SchedulingOfferBatch balanced({{left,true,0},{right,true,0}});
    uint32_t load[2]={0,0},sending[2]={0,0};size_t reservations=0;
    SchedulingHooks ledger;ledger.reserve=[&](const auto &,const auto &) {++reservations;return true;};
    SchedulingReadiness readiness{[&](const auto &w) {return sending[w.endpoint.host=="left"?0:1]<4;},true};
    const auto place=[&](size_t index) {
        auto chosen=reserve_worker(balanced,index,task,ledger,{},readiness);
        if(chosen) {++load[*chosen];++sending[*chosen];balanced.update(*chosen,true,load[*chosen]);}
        return chosen;
    };
    for(size_t i=0;i<8;++i)check(place(i).has_value(),"initial concurrent sends were serialized");
    check(load[0]==4 && load[1]==4,"initial eight sends were not balanced");
    sending[1]=0; // Right's replies arrive first; left still has four sends.
    check(place(8)==1,"equally loaded ready Worker was unnecessarily blocked");
    const auto before=reservations;
    check(!place(9) && reservations==before && load[0]==4 && load[1]==5,
        "faster replies caused unbounded placement skew or premature reservation");
    sending[0]=0;
    for(size_t i=9;i<12;++i)check(place(i).has_value(),"reply completion did not revive balanced admission");
    check(load[0]==6 && load[1]==6,"asymmetric replies did not converge to six tasks per Worker");
    balanced.update(0,true,4);balanced.update(1,true,5);sending[0]=4;sending[1]=0;
    readiness.wait_for_balance=false; // The caller's bounded grace has expired.
    check(reserve_worker(balanced,0,task,ledger,{},readiness)==1,
        "persistent sender pressure blocked fallback to usable capacity");
    check(reserve_worker(balanced,0,task,{})==0,"sender readiness leaked into later placement");
    SchedulingOfferBatch empty(std::vector<SchedulingCandidate>{});
    check(!reserve_worker(empty, 0, task, {}), "empty batch admitted task");
}
void fifo() {
    FifoTaskQueue queue;
    const auto first = queue.admit("first"), second = queue.admit("second");
    SchedulingWorker worker{{"127.0.0.1", 1}, "instance", "generation", 1};
    std::set<std::string> reservations;
    SchedulingHooks ledger;
    ledger.discover = [&] { return std::vector<SchedulingWorker>{worker}; };
    ledger.can_reserve = [&](const SchedulingWorker &, const TaskIdentity &t) {
        return reservations.count(remote_task_key(t)) || reservations.empty();
    };
    ledger.reserve = [&](const SchedulingWorker &w, const TaskIdentity &t) {
        if (!ledger.can_reserve(w, t)) return false;
        reservations.insert(remote_task_key(t)); return true;
    };
    ledger.release = [&](const SchedulingWorker &, const TaskIdentity &t) { reservations.erase(remote_task_key(t)); };
    auto a = queue.scheduling(first, ledger), b = queue.scheduling(second, ledger);
    TaskIdentity one{"q1", 0, 0, 0}, two{"q2", 0, 0, 0}, retry{"q1", 0, 0, 1};
    std::vector<SchedulingCandidate> candidates{{worker, true, 0}};
    SchedulingOfferBatch offers(candidates), full({{worker,true,1}}), unavailable({{worker,false,0}});
    rejects([&]{queue.scheduling(first,a);});
    check(a.priority < b.priority, "query admission did not assign FIFO priorities");
    check(!reserve_worker(full,0,two,b) && reservations.empty(), "admitted onto a locally occupied slot");
    check(!reserve_worker(unavailable,0,two,b) && reservations.empty(), "admitted onto an unavailable Worker");
    check(reserve_worker(offers,0,one,a).has_value(), "first offer did not reserve");
    check(!reserve_worker(offers,0,two,b) && reservations.size()==1, "global capacity bypassed");
    ledger.release(worker,one);
    queue.close(first); queue.close(first);
    check(!reserve_worker(offers,0,retry,a), "closed query admitted work");
    check(reserve_worker(offers,0,two,b).has_value(), "remaining query could not reserve");
    ledger.release(worker,two); queue.close(second);
    check(queue.describe() == "LEMO_SCHEDULING 1 FIFO 0" && reservations.empty(), "queue did not converge");
}

// A deterministic backend: the slow independent branch cannot complete until
// the fast branch's child has launched. A serial Stage loop or wave barrier
// fails instead of passing due to favorable timing.
class GatedBackend final : public lemo::test::SchedulerBackendFixture {
public:
    std::mutex mutex;
    std::vector<SchedulingNode> nodes{{{"127.0.0.1", 1}, "instance", true, 2}};
    std::set<uint32_t> launched, published, active;
    size_t maximum_active = 0;
    bool close_draining = false, close_unreachable = false;
    std::vector<std::pair<SchedulingWorker, std::string>> close_requests;
    bool multi_output = false, completed_shared = false, shared_input = false;
    std::set<std::string> cancelled;
    unsigned remaining_fetch_failures = 0, fetch_failure_count = 0;
    bool fetch_failure = false, failure_seen = false, producer_recomputed = false, delay_shared_failure = true;
    void initialize() override { for (auto &node : nodes) node.task_protocol = WorkerInventory{}.task_protocol; }
    bool lose_worker = false, worker_lost = false;
    void refresh() override {
        std::lock_guard<std::mutex> lock(mutex);
        if (lose_worker && !worker_lost && launched.count(30)) {
            nodes[0].outputs_lost = true; nodes[0].alive = false; worker_lost = true;
        }
    }
    std::vector<SchedulingNode> &workers() override { return nodes; }
    void submit(size_t, const RemoteTask &request) override {
        std::lock_guard<std::mutex> lock(mutex);
        const auto stage = request.spec.identity.stage_id;
        check(active.insert(stage).second, "duplicate launch");
        launched.insert(stage); maximum_active = std::max(maximum_active, active.size());
        check(active.size() <= nodes[0].slots, "TaskSets oversubscribed shared Worker capacity");
        if (stage == 30) check(published.count(10), "child launched before parent publication");
        if (stage == 40) check(published.count(20) && published.count(30), "join launched before both inputs");
    }
    RemoteStatus status(size_t, const TaskIdentity &identity) override {
        std::lock_guard<std::mutex> lock(mutex);
        const auto stage = identity.stage_id;
        if(cancelled.count(remote_task_key(identity)))return {"cancelled",1,{},{},{}};
        if (stage == 10) {
            if (!launched.count(20)) return {"running",1,{},{},{}};
            if (identity.attempt_id > 0) {
                if(!producer_recomputed)check(active.count(20), "input repair drained an unrelated running branch");
                producer_recomputed = true;
            }
        }
        if (stage == 20 && (!launched.count(30) || (fetch_failure && !producer_recomputed))) return {"running", 1, {}, {}, {}};
        if (completed_shared && stage == 30 && identity.attempt_id == 0 && !published.count(35)) return {"running",1,{},{},{}};
        if (!completed_shared && fetch_failure && stage == 35 && identity.attempt_id == 0 && delay_shared_failure && !producer_recomputed)
            return {"running",1,{},{},{}};
        if (fetch_failure && shared_input && (stage == 30 || stage == 35) && identity.attempt_id == 0 &&
            (!launched.count(30) || !launched.count(35))) return {"running",1,{},{},{}};
        if (fetch_failure && (stage == 30 || (stage == 35 && !completed_shared)) && (identity.attempt_id == 0 || remaining_fetch_failures)) {
            if(remaining_fetch_failures)--remaining_fetch_failures;
            ++fetch_failure_count;
            failure_seen = true; active.erase(stage);
            return {"fetch_failed",1,TaskFailure{TaskFailureCategory::Fetch,"test input loss",0,{}},{},{}};
        }
        active.erase(stage);
        ResultManifest result{identity, {{0, fs::path("/objects") / (remote_task_key(identity) + "-port-0-part-0"), 1, 100}}};
        if (multi_output && stage == 10) result.outputs.push_back({0,fs::path("/objects")/(remote_task_key(identity)+"-port-1-part-0"),1,100,1});
        return {"succeeded", 1, {}, result, {}};
    }
    void cancel(size_t, const TaskIdentity &identity) override {
        std::lock_guard<std::mutex> lock(mutex);
        cancelled.insert(remote_task_key(identity));
        active.erase(identity.stage_id);
    }
    bool close_query(size_t worker, const std::string &query) override {
        close_requests.emplace_back(nodes.at(worker).descriptor(), query);
        if (close_unreachable) throw NetworkError("test close unreachable");
        return !close_draining;
    }
};
void backend_close(const fs::path &root) {
    auto backend = std::make_unique<GatedBackend>();
    auto *remote = backend.get();
    // Cleanup must address the selected historical incarnation even when the
    // node is no longer schedulable; it must not rediscover a replacement.
    remote->nodes.push_back({{"127.0.0.1",2},"old-instance",false,1,"old-registration",false});
    std::atomic<bool> cancelled{false};
    unsigned ledger_changes = 0;
    SchedulingHooks resources;
    resources.release = [&](const auto &, const auto &) { ++ledger_changes; };
    resources.finish_query = [&](const auto &, const auto &, bool) { ++ledger_changes; };
    NetworkSchedulingCallbacks hooks;
    hooks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    hooks.check_cancelled = [&] { if (cancelled) throw Cancelled(); };
    hooks.submit_fenced = [](const auto &action) { action(); };
    hooks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{}; };
    hooks.confirm_result = [](const auto &, const auto &, const auto &, const auto &) {
        return PreparedTaskResult{ [] {}};
    };
    hooks.event = [](const auto &) {};
    TaskSchedulerImpl scheduler_owner; auto scheduler_context = scheduler_owner.create_query("closing-query",{},resources,lemo::test::with_dispatch(hooks),std::move(backend)); auto &scheduler = *scheduler_context;
    scheduler.initialize();
    check(scheduler.cleanup_workers().empty(), "discovery alone created query cleanup targets");
    cancelled = true;
    scheduler.abandon(true);
    check(scheduler.close_query(1), "confirmed close did not cross Backend boundary");
    remote->close_draining = true;
    check(!scheduler.close_query(1), "draining close became confirmed success");
    remote->close_unreachable = true;
    bool unknown = false;
    try { scheduler.close_query(1); } catch (const NetworkError &) { unknown = true; }
    check(unknown, "close communication failure did not remain unknown");
    check(remote->close_requests.size() == 3, "cleanup skipped Backend or retried outside Coordinator");
    for (const auto &request : remote->close_requests)
        check(request.first.endpoint.str() == "127.0.0.1:2" && request.first.incarnation == "old-instance" &&
            request.first.registration == "old-registration" && request.second == "closing-query",
            "cleanup changed Worker or Query identity");
    check(ledger_changes == 0, "Backend close bypassed Coordinator resource reconciliation");
}
// Real scheduler/backend boundary; only remote close replies are controlled.
void parallel_query_close() {
    struct Probe {
        std::mutex mutex;std::condition_variable changed;
        bool release_wave=false,release_first=false;
        unsigned entered=0,active=0,maximum=0,finished=0;
        std::map<uint16_t,std::pair<bool,std::exception_ptr>> outcomes;
        std::vector<SchedulingWorker> requests;
        std::exception_ptr remote_error=std::make_exception_ptr(NetworkError("close reply unknown"));
        void open() {std::lock_guard<std::mutex> lock(mutex);release_wave=release_first=true;changed.notify_all();}
        void await(const std::function<bool()> &ready,const char *message) {
            std::unique_lock<std::mutex> lock(mutex);
            check(changed.wait_for(lock,std::chrono::seconds(5),ready),message);
        }
    };
    class CloseBackend final : public AsyncBackend {
    public:
        explicit CloseBackend(std::shared_ptr<Probe> probe):probe_(std::move(probe)) {}
        bool close_query(const SchedulingWorker &worker,const std::string &query) override {
            check(query=="parallel-close" && worker.incarnation=="historical" && worker.registration=="original",
                "close batch rediscovered or changed its owned registration");
            const auto index=worker.endpoint.port-1000;
            std::unique_lock<std::mutex> lock(probe_->mutex);
            probe_->requests.push_back(worker);++probe_->entered;++probe_->active;
            probe_->maximum=std::max(probe_->maximum,probe_->active);probe_->changed.notify_all();
            if(index<4)probe_->changed.wait(lock,[&] {return probe_->release_wave;});
            if(index==0)probe_->changed.wait(lock,[&] {return probe_->release_first;});
            --probe_->active;++probe_->finished;probe_->changed.notify_all();
            if(index==2)std::rethrow_exception(probe_->remote_error);
            return index!=3;
        }
    private:
        std::shared_ptr<Probe> probe_;
    };
    for(unsigned mode=0;mode<3;++mode) {
        auto probe=std::make_shared<Probe>();
        std::atomic<bool> cancelled{false};
        NetworkSchedulingCallbacks hooks;
        hooks.prepare_task=[](RemoteTask task) {return make_remote_task_snapshot(std::move(task));};
        hooks.check_cancelled=[&] {if(cancelled)throw Cancelled();};
        hooks.submit_fenced=[](const auto &action) {action();};hooks.event=[](const auto &) {};
        hooks.read_result=[](const auto &,const auto &,const auto &) {return std::vector<std::string>{};};
        hooks.confirm_result=[](const auto &,const auto &,const auto &,const auto &) {return PreparedTaskResult{[]{}};};
        std::shared_ptr<TaskSchedulerQuery> query;
        { // Closing still works after the host is gone: the detached handle owns its cleanup pool.
            TaskSchedulerImpl owner;
            query=owner.create_query("parallel-close",{},{},lemo::test::with_dispatch(hooks),std::make_unique<CloseBackend>(probe));
            query->initialize();
            rejects([&] {query->close_queries({},[](const auto &,bool,std::exception_ptr) {});});
            if(mode==1){cancelled=true;query->abandon(true);}
            query->detach();
        }
        std::vector<SchedulingWorker> workers;
        for(uint16_t i=0;i<10;++i)workers.push_back({{"close",static_cast<uint16_t>(1000+i)},"historical","original",1});
        const auto observer_error=std::make_exception_ptr(std::runtime_error("close observer failure"));
        auto running=std::async(std::launch::async,[&,query,workers] {
            const auto caller=std::this_thread::get_id();
            try {
                query->close_queries(workers,[&](const auto &worker,bool closed,std::exception_ptr error) {
                    check(std::this_thread::get_id()==caller,"close observer ran on a pool thread");
                    {std::lock_guard<std::mutex> lock(probe->mutex);
                        check(probe->outcomes.emplace(worker.endpoint.port,std::make_pair(closed,error)).second,
                            "close batch reported the same target twice");probe->changed.notify_all();}
                    if(mode==2 && worker.endpoint.port==1001)std::rethrow_exception(observer_error);
                });
                return std::exception_ptr{};
            } catch(...) {return std::current_exception();}
        });
        struct Open {std::shared_ptr<Probe> probe;~Open(){probe->open();}} open{probe};
        probe->await([&] {return probe->entered==4;},"first close window did not run concurrently");
        {std::lock_guard<std::mutex> lock(probe->mutex);
            check(probe->active==4 && probe->maximum==4,"close window exceeded or lost its bound");
            probe->release_wave=true;probe->changed.notify_all();}
        probe->await([&] {return probe->outcomes.size()==9;},"oldest close blocked other completions or window refill");
        check(running.wait_for(std::chrono::milliseconds(0))!=std::future_status::ready,
            "close batch returned before its last accepted RPC drained");
        probe->open();const auto error=running.get();
        check(error==(mode==2?observer_error:std::exception_ptr{}),"close batch changed observer error or query cancellation");
        {std::lock_guard<std::mutex> lock(probe->mutex);
            check(probe->entered==10 && probe->finished==10 && !probe->active && probe->maximum<=4 &&
                probe->outcomes.size()==10 && probe->outcomes.at(1002).second==probe->remote_error &&
                !probe->outcomes.at(1002).first && !probe->outcomes.at(1003).first && !probe->outcomes.at(1003).second,
                "partial close failure lost targets or treated unknown/draining as closed");
            for(const auto &outcome:probe->outcomes)if(outcome.first!=1002 && outcome.first!=1003)
                check(outcome.second.first && !outcome.second.second,"confirmed close changed identity/outcome");}
    }
}
enum class RecoveryScenario { None, SingleLoss, StaleConsumer, ConcurrentConsumers, Cancel, Preselected, WorkerLoss, WorkerLossNoDemand, SharedOutputLoss, SharedSingleOutputLoss };
void optional_preparation_contract() {
    using Clock = OptionalPreparation::Clock;
    const auto start = Clock::time_point{};
    OptionalPreparation absent;
    check(absent.ready(start, {}), "absent preparation blocked admission");
    OptionalPreparation delayed(std::chrono::milliseconds(10));
    check(!delayed.ready(start, start+std::chrono::seconds(1)), "preparation did not defer");
    check(!delayed.ready(start+std::chrono::milliseconds(9), start+std::chrono::seconds(2)),
        "preparation released before its bounded deadline");
    check(delayed.ready(start+std::chrono::milliseconds(10), start+std::chrono::seconds(3)),
        "moving preparation deadline prevented fallback");
    check(delayed.ready(start, start+std::chrono::seconds(4)), "finished preparation was rearmed");
    OptionalPreparation early;
    check(!early.ready(start, start+std::chrono::seconds(1)) && early.ready(start, {}),
        "ready preparation did not release admission");
    OptionalPreparation disabled(std::chrono::milliseconds(0));
    check(disabled.ready(start, start+std::chrono::seconds(1)), "zero preparation budget delayed admission");
    rejects([] { OptionalPreparation invalid(std::chrono::milliseconds(-1)); });
    rejects([] { OptionalPreparation invalid(std::chrono::milliseconds(1001)); });
}
enum class StageBudgetCheck { None, Recovery, TotalAfterSuccess, ResetAfterSuccess };
// Exercise the production preparation boundary while a sibling TaskSet is
// pending under its DagAccess. Outer Coordinator cleanup has not run yet.
void preparation_failure_fence(const fs::path &root, const ExecutionPlan &plan) {
    for (const bool cancelled : {false, true}) for (const bool cleanup_failure : {false, true}) {
        std::atomic<unsigned> sent{0}, selected{0};
        std::atomic<bool> fail_cleanup{false};
        class CountingBackend final : public AsyncBackend {
        public:
            explicit CountingBackend(std::atomic<unsigned> &sent) : sent_(sent) {}
            void submit(size_t worker, const RemoteTask &task) override {
                ++sent_; AsyncBackend::submit(worker, task);
            }
        private:
            std::atomic<unsigned> &sent_;
        };
        SchedulingHooks placement;
        placement.task_set_pending = [&](uint32_t, uint64_t, size_t count) {
            if (!count && fail_cleanup.exchange(false))
                throw std::runtime_error("injected readiness cleanup failure");
        };
        NetworkSchedulingCallbacks callbacks;
        callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
        callbacks.check_cancelled = [] {};
        callbacks.submit_fenced = [](const auto &action) { action(); };
        callbacks.event = [](const auto &) {};
        callbacks.read_result = [](const auto &, const auto &, const auto &) {
            return std::vector<std::string>{std::string(64, 'a')};
        };
        callbacks.confirm_result = [&](const auto &, const auto &, const auto &, const auto &) {
            return PreparedTaskResult{[&] { ++selected; }};
        };
        TaskSchedulerImpl owner;
        auto query = owner.create_query("prepare-failure", {}, placement,
            lemo::test::with_dispatch(callbacks), std::make_unique<CountingBackend>(sent));
        query->initialize();
        StageOutputTracker outputs(plan, "prepare-failure", std::string(64, 'a'), root);
        DAGScheduler dag(plan, outputs);
        const auto original = cancelled ? std::make_exception_ptr(Cancelled()) :
            std::make_exception_ptr(std::runtime_error("injected adaptive installation failure"));
        DAGScheduler::Callbacks hooks;
        hooks.make_task = [](const PlanStage &, const PlanTask &) -> RemoteTask {
            throw std::runtime_error("failed preparation reached task factory");
        };
        hooks.prepare = [&](uint32_t) {
            query->submit_tasks({90, 1}, {simulated_task("prepare-failure", 90, 0)});
            query->submit_tasks({91, 1}, {simulated_task("prepare-failure", 91, 0)});
            fail_cleanup = cleanup_failure;
            std::rethrow_exception(original);
        };
        try {
            dag.submit_ready(*query, hooks);
            check(false, "failed preparation returned success");
        } catch (...) {
            check(std::current_exception() == original, "preparation cleanup replaced original exception");
        }
        rejects([&] { query->submit_tasks({92, 1}, {simulated_task("prepare-failure", 92, 0)}); });
        check(!fail_cleanup, "injected readiness cleanup boundary was not reached");
        // A healthy query on the same host proves background scheduling can
        // advance while failed-query outer cleanup is deliberately deferred.
        auto healthy = owner.create_query("prepare-healthy", {}, {},
            lemo::test::with_dispatch(callbacks), std::make_unique<AsyncBackend>());
        healthy->initialize();
        healthy->submit_tasks({1, 1}, {simulated_task("prepare-healthy", 1, 0)});
        bool completed = false;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
        while (!completed && std::chrono::steady_clock::now() < deadline)
            for (const auto &event : lemo::test::observe_scheduler(*healthy)) {
                check(event.kind == TaskSetEventKind::Completed, "healthy sibling query failed");
                completed = true;
            }
        check(completed && selected == 1 && sent == 0,
            "failed preparation allowed sibling dispatch/selection or blocked healthy query");
        healthy->detach();
        query->detach();
    }
}
void dag_scheduling(const fs::path &root, RecoveryScenario scenario = RecoveryScenario::None,
        bool optional_delay = false, unsigned repeated_failures = 0,
        NetworkOptions retry_options = {}, StageBudgetCheck budget_check = StageBudgetCheck::None) {
    fs::create_directories(root);
    const bool multi_output = scenario == RecoveryScenario::SharedOutputLoss;
    const bool completed_shared = multi_output || scenario == RecoveryScenario::SharedSingleOutputLoss;
    const bool preselected = scenario == RecoveryScenario::Preselected;
    const bool worker_loss = scenario == RecoveryScenario::WorkerLoss || scenario == RecoveryScenario::WorkerLossNoDemand;
    const bool repair_failure = scenario != RecoveryScenario::None && !preselected && scenario != RecoveryScenario::WorkerLossNoDemand;
    const bool shared_failure = scenario == RecoveryScenario::StaleConsumer || scenario == RecoveryScenario::ConcurrentConsumers || completed_shared;
    const bool cancel_during_repair = scenario == RecoveryScenario::Cancel;
    ExecutionPlan plan; plan.partition_count = 1; plan.result_stage = 40;
    auto definition = [](uint32_t id, std::vector<uint32_t> parents) {
        PlanStage stage; stage.id = id;
        PlanTask task;task.id=0;
        const auto count=std::max<size_t>(1,parents.size());
        stage.native_fragment=lemo::test::native_dependency_fragment(count);
        for(uint32_t i=0;i<count;++i) {
            const auto source=std::find_if(stage.native_fragment->sources.begin(),stage.native_fragment->sources.end(),
                [&](const auto &input){return input.identity=="dependency_"+std::to_string(i);});
            check(source!=stage.native_fragment->sources.end(),"missing native DAG dependency binding");
            task.inputs.push_back(parents.empty()?PlanInput{{},{},true}:PlanInput{{},ProducerPartition{parents[i],0,0,0}});
            task.input_ports.push_back({source->port,{i},parents.empty()?PartitionReadKind::Source:PartitionReadKind::Narrow,0});
        }
        task.output_ports={{0,OutputLayout::Single,1,0,0}};
        stage.tasks={task};return stage;
    };
    plan.stages = {definition(40, {20,30}), definition(30, {10}), definition(20, {}), definition(10, {})};
    if (shared_failure) {
        plan.stages.push_back(definition(35,{10}));
        plan.stages[0]=definition(40,{20,30,35});
    }
    if (multi_output) {
        auto &producer=plan.stages.at(3);const auto base=*producer.native_fragment;
        const auto source=base.sources.front().port;
        producer.native_fragment=make_native_region_base({{{1,base,{{source,0,source,{}}},true},
            {2,base,{{source,1,0,{}}}},{3,base,{{source,1,0,{}}}}},{{0,2},{1,3}}},base.sources)->fragment();
        producer.tasks.front().output_ports.push_back({1,OutputLayout::Single,1,0,0});
        plan.stages.at(4).tasks.front().inputs.front().producer->port=1;
    }
    auto backend = std::make_unique<GatedBackend>(); auto *gate = backend.get();
    if (shared_failure) gate->nodes[0].slots = 3;
    if (worker_loss) {
        gate->lose_worker = true;
        gate->nodes.push_back({{"127.0.0.1", 2}, "replacement", true, 2});
    }
    gate->multi_output = multi_output;
    gate->completed_shared = completed_shared;
    gate->shared_input = shared_failure;
    gate->fetch_failure = repair_failure;
    gate->remaining_fetch_failures = repeated_failures;
    gate->delay_shared_failure = scenario != RecoveryScenario::ConcurrentConsumers;
    std::atomic<unsigned> checks{0};
    std::atomic<bool> cancel_requested{false};
    StageOutputTracker outputs(plan, "dag", std::string(64, 'a'), root);
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.check_cancelled = [&] { if (cancel_requested) throw Cancelled(); check(++checks < 2000u, "DAG event pump failed to progress"); };
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.read_result = [](const auto &, const auto &, const auto &result) { return std::vector<std::string>(result.outputs.size(),std::string(64, 'a')); };
    callbacks.confirm_result = [&](const auto &, const auto &worker, const ResultManifest &result, const auto &hashes) {
        return PreparedTaskResult{ [&, result, worker, hashes] {
            std::vector<RemoteFile> files;
            for(const auto &output:result.outputs) files.push_back({worker.endpoint,
                remote_task_key(result.identity)+"-port-"+std::to_string(output.port)+"-part-0",100,{}, {},InputOrigin::ExchangeOutput});
            outputs.selected({result,std::move(files),worker,hashes});
        }};
    };
    callbacks.event = [](const auto &) {};
    SchedulingHooks placement;
    if (worker_loss) placement.place_offers = [](auto &offers, size_t, const TaskIdentity &id) -> std::optional<size_t> {
        const auto &candidates=offers.candidates();
        const size_t node = id.stage_id == 10 && id.attempt_id == 0 ? 0 : 1;
        if (!candidates[node].available || candidates[node].occupied >= candidates[node].worker.slots) return {};
        return node;
    };
    auto owner = std::make_shared<TaskSchedulerImpl>();
    auto context = owner->create_query("dag",retry_options,placement,lemo::test::with_dispatch(callbacks),std::move(backend));
    auto &scheduler=*context;
    scheduler.initialize();
    auto request = [&](uint32_t id) {
        const auto stage = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == id; });
        RemoteTask task;
        task.spec = plan_task_spec(plan, *stage, stage->tasks[0], {"dag", id, 0, 0}, "/output");
        task.spec.inputs.assign(stage->tasks[0].inputs.size(), {{}, 0, {}, true});
        task.files.resize(task.spec.inputs.size());
        return task;
    };
    unsigned repairs = 0, invalidations = 0;
    if (scenario == RecoveryScenario::None && !optional_delay && !repeated_failures)
        preparation_failure_fence(root / "preparation-failure", plan);
    auto initial_definition = make_plan_snapshot(plan, "dag");
    DAGScheduler dag(initial_definition, outputs);
    std::vector<uint32_t> unstarted;
    for (const auto &stage : plan.stages) unstarted.push_back(stage.id);
    {
        auto refused = make_plan_snapshot(plan, "dag");
        const std::weak_ptr<const ExecutionPlanSnapshot> refused_lifetime = refused;
        for (const bool cancelled : {false, true}) {
            DAGScheduler stopped(initial_definition, outputs);
            const auto error = cancelled ? std::make_exception_ptr(Cancelled()) :
                std::make_exception_ptr(std::runtime_error("injected output install failure"));
            try {
                stopped.replace_unstarted_tasks(refused, unstarted, [&] { std::rethrow_exception(error); });
                check(false, "failed installation returned success");
            } catch (...) { check(std::current_exception() == error, "installation replaced its original error"); }
            bool installed = false;
            unsigned factories = 0;
            DAGScheduler::Callbacks stopped_hooks;
            stopped_hooks.make_task = [&](const PlanStage &, const PlanTask &) -> RemoteTask {
                ++factories;
                throw std::runtime_error("aborted DAG reached task preparation");
            };
            rejects([&] { stopped.replace_unstarted_tasks(refused, unstarted, [&] { installed = true; }); });
            rejects([&] { stopped.submit_ready(scheduler, stopped_hooks); });
            rejects([&] { stopped.run(scheduler, stopped_hooks); });
            check(!installed && !factories, "failed task installation accepted another plan or prepared work");
        }
        refused.reset();
        check(refused_lifetime.expired(), "failed DAG install retained the rejected version");
    }
    auto installed_definition = make_plan_snapshot(plan, "dag");
    const std::weak_ptr<const ExecutionPlanSnapshot> installed_lifetime = installed_definition;
    std::map<uint32_t, const PlanStage *> installed_stages;
    for (const auto &stage : installed_definition->plan().stages) installed_stages.emplace(stage.id, &stage);
    dag.replace_unstarted_tasks(installed_definition, unstarted, [] {});
    initial_definition.reset(); installed_definition.reset();
    check(!installed_lifetime.expired(), "DAG did not retain the installed immutable version");
    DAGScheduler::Callbacks hooks;
    if (preselected) {
        ResultManifest result{{"dag",10,0,0},{{0,"/preselected/part-0",1,100}}};
        outputs.register_selected({result, {{{"127.0.0.1",1},remote_task_key(result.identity)+"-port-0-part-0",100,{}, {},InputOrigin::ExchangeOutput}}, gate->nodes[0].descriptor(), {std::string(64,'a')}});
    }
    hooks.make_task = [&](const PlanStage &stage, const PlanTask &) {
        check(installed_stages.at(stage.id) == &stage, "DAG copied the installed Stage definition");
        const auto id = stage.id;
        auto work = request(id);
        if (id == 30 || id == 35) {
            ++repairs;
            work.spec.inputs = {{"/network/input",100}};
            work.files = {{{"127.0.0.1",1},remote_task_key(outputs.find(10,0)->local.identity)+"-port-0-part-0",100,{}, {},InputOrigin::ExchangeOutput}};
        }
        return work;
    };
    hooks.completed = [&](uint32_t id) {
        bool installed = false;
        rejects([&] { dag.replace_unstarted_tasks(plan, {id}, [&] { installed = true; }); });
        check(!installed, "attempted Stage reached adaptive output installation");
        std::lock_guard<std::mutex> lock(gate->mutex);
        check(gate->published.insert(id).second, "Stage completed twice");
    };
    unsigned optional_calls = 0;
    if (optional_delay) hooks.optional_preparation = [&](uint32_t id) -> std::optional<OptionalPreparation::Time> {
        ++optional_calls;
        if (id != 10) return {};
        std::lock_guard<std::mutex> lock(gate->mutex);
        // A runnable sibling must run while this Stage is deferred. Releasing
        // on its completion also tests a readiness event before the deadline.
        if (gate->published.count(20)) return {};
        return OptionalPreparation::Clock::now()+std::chrono::milliseconds(100);
    };
    hooks.invalidated = [&](const TaskIdentity &identity, const std::string &) {
        ++invalidations;
        { std::lock_guard<std::mutex> lock(gate->mutex); gate->published.erase(identity.stage_id); }
        if (cancel_during_repair) cancel_requested = true;
    };
    unsigned worker_loss_events = 0;
    hooks.worker_lost = [&](const SchedulingWorker &worker) {
        ++worker_loss_events;
        std::set<uint32_t> affected;
        for (const auto &identity : outputs.on_worker(worker))
            if (dag.output_lost(identity, scheduler, hooks, "test Worker lost")) affected.insert(identity.stage_id);
        return std::vector<uint32_t>(affected.begin(), affected.end());
    };
    const auto drive = [&] {
        unsigned turns = 0;
        while (!dag.finished()) {
            check(++turns < 200, "external DAG event driver failed to progress");
            dag.submit_ready(scheduler, hooks);
            const auto events = lemo::test::observe_scheduler(scheduler);
            const auto losses = scheduler.take_worker_losses();
            dag.handle_events(scheduler, hooks, events, losses);
        }
    };
    if (repeated_failures >= retry_options.max_consecutive_stage_attempts) {
        bool exhausted=false;
        try {drive();}catch(const std::runtime_error &error) {
            exhausted=std::string(error.what()).find("stage fetch failure limit reached")!=std::string::npos;
        }
        check(exhausted && gate->fetch_failure_count==retry_options.max_consecutive_stage_attempts,
            "Stage consecutive failures used the Task budget or lost their limit");
        scheduler.abandon(true);scheduler.detach();dag.abort(false);return;
    }
    if (budget_check != StageBudgetCheck::None) {
        drive();
        check(dag.finished() && outputs.ready(plan.result_stage) && gate->fetch_failure_count==repeated_failures,
            "independent Stage recovery budget failed to complete");
        if (budget_check == StageBudgetCheck::ResetAfterSuccess) {
            const auto result=outputs.find(40,0)->local.identity;
            const auto consumer=outputs.find(30,0)->local.identity;
            check(dag.output_lost(result,scheduler,hooks,"test result lost"),"completed result did not invalidate");
            check(dag.output_lost(consumer,scheduler,hooks,"test consumer lost"),"completed consumer did not invalidate");
            {std::lock_guard<std::mutex> lock(gate->mutex);gate->remaining_fetch_failures=repeated_failures;}
            dag.run(scheduler,hooks);
            check(dag.finished() && outputs.ready(40) && gate->fetch_failure_count==2*repeated_failures,
                "successful Stage failed to reset its consecutive failure budget");
        }
        if (budget_check == StageBudgetCheck::TotalAfterSuccess) {
            const auto total=std::max(retry_options.max_stage_attempts,retry_options.max_consecutive_stage_attempts);
            for(uint32_t attempt=1;attempt<total;++attempt) {
                const auto selected=outputs.find(40,0)->local.identity;
                check(dag.output_lost(selected,scheduler,hooks,"test selected result lost"),"successful result was not invalidated");
                dag.run(scheduler,hooks);
                check(outputs.ready(40),"permitted total Stage attempt did not complete");
            }
            const auto selected=outputs.find(40,0)->local.identity;
            check(dag.output_lost(selected,scheduler,hooks,"test selected result lost"),"final result was not invalidated");
            const auto parent=outputs.find(30,0)->local.identity;
            check(dag.output_lost(parent,scheduler,hooks,"test parent also lost"),"completed parent did not invalidate");
            size_t before;
            {auto lock=scheduler.lock_state();before=scheduler.attempts().size();}
            bool exhausted=false;
            try {dag.run(scheduler,hooks);}catch(const std::runtime_error &error) {
                exhausted=std::string(error.what()).find("stage total attempt limit reached")!=std::string::npos;
            }
            {auto lock=scheduler.lock_state();
                check(exhausted && scheduler.attempts().size()==before,
                    "Stage success reset its total budget or exhausted Stage dispatched work");}
        }
        scheduler.detach();return;
    }
    if (cancel_during_repair) {
        bool was_cancelled = false;
        try { drive(); } catch (const Cancelled &) { was_cancelled = true; }
        check(was_cancelled && gate->failure_seen && !gate->producer_recomputed, "cancel during FetchFailed did not fence repair");
        for (const auto &attempt : scheduler.attempts()) check(attempt.identity.attempt_id == 0, "cancelled repair dispatched a new Attempt");
        scheduler.abandon(true); scheduler.detach(); dag.abort(true); return;
    }
    if (scenario == RecoveryScenario::None || preselected) {
        // Normal progress needs no output-invalidation observer.
        auto observer=std::move(hooks.invalidated);
        drive();
        hooks.invalidated=std::move(observer);
    } else drive();
    check((optional_delay ? gate->maximum_active>=1 : gate->maximum_active == (shared_failure?3u:2u)) && gate->published.size() == (shared_failure?5u:scenario == RecoveryScenario::WorkerLossNoDemand?3u:4u) && gate->active.empty(), ("branched DAG did not converge: scenario="+std::to_string(static_cast<int>(scenario))+" maximum="+std::to_string(gate->maximum_active)+" published="+std::to_string(gate->published.size())+" active="+std::to_string(gate->active.size())).c_str());
    if (optional_delay) check(optional_calls > 0, "optional admission hook was not called");
    check(!fs::exists(root / "tasks"), "memory scheduler wrote recovery records");
    check(repairs == (shared_failure ? (repair_failure ? 4u : 2u) : (repair_failure ? 2u : 1u)), "unexpected consumer submission count");
    check(invalidations == (completed_shared ? 2u : repair_failure || worker_loss ? 1u : 0u), "stale shared consumer invalidated a replacement producer");
    check(worker_loss_events == (worker_loss ? 1u : 0u), "Worker loss event duplicated or missing");
    if (scenario == RecoveryScenario::WorkerLossNoDemand) {
        check(!gate->producer_recomputed, "completed downstream caused unnecessary upstream repair");
        scheduler.detach(); return;
    }
    if (completed_shared) {
        check(outputs.find(35,0)->local.identity.attempt_id > 0,
            "completed consumer retained an obsolete shared producer evaluation");
        check(outputs.find(30,0)->local.identity.attempt_id > 0,
            "failed consumer did not join the replacement shared generation");
    }
    if (preselected) check(!gate->launched.count(10), "preselected Stage was recomputed");
    // Final result loss must use the same DAG path, preserve other stages, and
    // allocate a fresh round/Attempt. An old identity cannot invalidate it.
    const auto old_result = outputs.find(40,0)->local.identity;
    check(dag.output_lost(old_result, scheduler, hooks, "test final output lost"), "final output not invalidated");
    dag.run(scheduler, hooks);
    drain_logging();
    const auto materialization_events=[&] {
        std::ifstream input(root/"materializations.log");
        return std::string(std::istreambuf_iterator<char>(input),{});
    };
    const auto before_repeat=materialization_events();
    outputs.commit(plan.result_stage);outputs.commit(plan.result_stage);
    drain_logging();
    check(materialization_events()==before_repeat,"idempotent Stage commit repeated materialization logs");

    check(outputs.find(40,0)->local.identity.attempt_id > old_result.attempt_id, "final repair reused Attempt");
    check(!dag.output_lost(old_result, scheduler, hooks, "late old result loss"), "stale loss invalidated replacement");
    check(outputs.missing(40).empty(), "final repair lost output");
    const auto empty = scheduler.submit_tasks({99, 1}, {});
    auto events = lemo::test::observe_scheduler(scheduler);
    for (unsigned i=0; events.empty() && i<100; ++i) events=lemo::test::observe_scheduler(scheduler);
    check(events.size() == 1 && events[0].task_set == empty && events[0].results.empty(), "restored-only Stage did not finish");
    check(lemo::test::observe_scheduler(scheduler).empty(), "completion delivered twice");
    rejects([&] { scheduler.submit_tasks({30, 1}, {request(30)}); });
    if (repair_failure) check(gate->producer_recomputed, "producer was not repaired beside the running sibling");
    const auto *retained = outputs.find(40,0);
    const auto materialization = outputs.materialization_snapshot(40);
    const auto loss_count = worker_loss_events;
    dag.abort(false);dag.abort(true);
    TaskSetEvent late;
    late.kind = TaskSetEventKind::Completed;
    late.execution = {40,1};
    late.task_set = empty;
    dag.handle_events(scheduler, hooks, {late}, {gate->nodes[0].descriptor()});
    check(!dag.output_lost(retained->local.identity, scheduler, hooks, "late loss after abort") &&
        outputs.find(40,0) == retained && outputs.materialization_snapshot(40) == materialization &&
        worker_loss_events == loss_count, "aborted DAG consumed late completion or output loss");
    rejects([&] { dag.submit_ready(scheduler, hooks); });
    rejects([&] { dag.run(scheduler, hooks); });
    scheduler.detach();
}
RemoteTask simulated_task(const std::string &query, uint32_t stage, uint32_t task) {
    RemoteTask result;
    result.spec.identity = {query, stage, task, 0};

    static const auto fragment = [] {
        const TableDefinition source({"/fixture/input.parquet"}, raw_schema());
        return lemo::test::fixed_task_fragment(lemo::test::scan_query_fixture("simulated_input", source),
            {{"simulated_input", source}});
    }();
    result.spec.native_fragment = fragment;
    result.spec.input_ports = {{fragment.sources.front().port,{0}}}; result.spec.output_ports = {{0,OutputLayout::Single,1,0,0}};
    result.spec.output_directory = "/output";
    result.spec.inputs = {{{},0,{},true}}; result.files = {{}};
    return result;
}
// These transport fixtures accept current native tasks; advertise capability
// through the same typed inventory RPC that the production client checks.
class NativeWorkerFixture final : public WorkerFixture {
public:
    std::atomic<unsigned> inventories{0};
    NativeWorkerFixture(NetworkServer &server, std::function<RpcResponse(uint8_t,const std::string &)> handler)
        : WorkerFixture(server,std::move(handler)), server_(server) {}
    std::atomic<int64_t> submit_deadline_ms{0};
    grpc::ServerUnaryReactor *SubmitTask(grpc::CallbackServerContext *context,
        const wire::SubmitTaskRequest *request, wire::Ack *response) override {
        submit_deadline_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            context->deadline().time_since_epoch()).count();
        return WorkerFixture::SubmitTask(context, request, response);
    }
    grpc::ServerUnaryReactor *Inventory(grpc::CallbackServerContext *context,
        const wire::WorkerSession *request, wire::WorkerInventory *response) override {
        return server_.dispatch(context,[this,request,response] {
            ++inventories;
            check(request->incarnation()==server_.incarnation(),"native fixture inventory session mismatch");
            WorkerInventory inventory; inventory.worker_id="native-fixture";
            inventory.slots=8; inventory.threads=8; inventory.memory_bytes=512000000;
            inventory.resource_config.slots=8; inventory.resource_config.threads=8;
            *response=protobuf::to_wire(inventory);
        });
    }
private:
    NetworkServer &server_;
};
// The cancelled old-round peer deliberately reports success late. That result
// must never reach output validation/selection, even after the new round starts.
class RetiringBackend final : public lemo::test::SchedulerBackendFixture {
public:
    std::mutex mutex;
    std::vector<SchedulingNode> nodes{{{"127.0.0.1",1},"instance",true,2}, {{"127.0.0.1",2},"other",true,1}};
    std::set<std::string> active;
    bool executor_loss = false, malformed = false;
    unsigned cancelled = 0;
    void initialize() override { for (auto &node : nodes) node.task_protocol = WorkerInventory{}.task_protocol; }
    void refresh() override {}
    std::vector<SchedulingNode> &workers() override { return nodes; }
    void submit(size_t, const RemoteTask &request) override {
        std::lock_guard<std::mutex> lock(mutex);
        check(active.insert(remote_task_key(request.spec.identity)).second, "duplicate Attempt executed");
    }
    RemoteStatus status(size_t, const TaskIdentity &id) override {
        std::lock_guard<std::mutex> lock(mutex);
        // The late-success scenario requires the old peer to be admitted first.
        if (!executor_loss && id.stage_id==1 && !id.attempt_id && id.task_id==0 &&
            !active.count(remote_task_key({id.query_id,id.stage_id,1,0})))return {"running",1,{},{},{}};
        if (id.stage_id==1 && !id.attempt_id && id.task_id==1 && !cancelled)return {"running",1,{},{},{}};
        active.erase(remote_task_key(id));
        if (!id.attempt_id && id.task_id == 0)
            return executor_loss ? RemoteStatus{"lost",1,TaskFailure{TaskFailureCategory::Infrastructure,"test Executor loss",{},{}},{},{}} :
                RemoteStatus{"fetch_failed",1,TaskFailure{TaskFailureCategory::Fetch,"test input loss",0,{}},{},{}};
        ResultManifest result{id, {{0,fs::path("/objects")/(remote_task_key(id)+"-port-0-part-0"),1,100}}};
        if (malformed) result.identity.task_id = 999;
        return {"succeeded",1,{},result,{}};
    }
    void cancel(size_t, const TaskIdentity &) override { std::lock_guard<std::mutex> lock(mutex); ++cancelled; }
    bool close_query(size_t, const std::string &) override { return true; }
};
void retired_rounds(const fs::path &root, bool executor_loss = false, bool unbounded = false) {
    auto backend = std::make_unique<RetiringBackend>(); auto *remote = backend.get();
    remote->executor_loss = executor_loss;
    std::vector<TaskIdentity> accepted;
    std::atomic<bool> cancelled{false};
    NetworkSchedulingCallbacks hooks;
    hooks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    hooks.check_cancelled = [&] { if (cancelled) throw Cancelled(); };
    hooks.submit_fenced = [&](const auto &action) { if (cancelled) throw Cancelled(); action(); };
    hooks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{std::string(64, 'a')}; };
    hooks.confirm_result = [&](const RemoteTask &request, const auto &, const auto &result, const auto &) {
        check(result.identity == request.spec.identity, "bad result identity");
        accepted.push_back(request.spec.identity);
        return PreparedTaskResult{[]{}};
    };
    hooks.event = [](const auto &) {};
    auto owner=std::make_shared<TaskSchedulerImpl>();
    NetworkOptions limits; if (unbounded) { limits.task_timeout_ms=0; limits.admission_timeout_ms=0; }
    auto context=owner->create_query("retire",limits,{},lemo::test::with_dispatch(hooks),std::move(backend));
    auto &scheduler=*context;
    const auto event=[&] {
        std::vector<TaskSetEvent> events;
        for(unsigned i=0;i<200 && events.empty();++i)events=lemo::test::observe_scheduler(scheduler);
        return events;
    };
    scheduler.initialize();
    auto task = [&](uint32_t id) { return simulated_task("retire",1,id); };
    const auto first = scheduler.submit_tasks({1,1}, executor_loss ? std::vector<RemoteTask>{task(0)} : std::vector<RemoteTask>{task(0),task(1)});
    auto failed = executor_loss ? std::vector<TaskSetEvent>{} : event();
    if (!executor_loss) {
        check(failed.size()==1 && failed[0].task_set==first && failed[0].execution.round==1 &&
            failed[0].kind==TaskSetEventKind::FetchFailed && !failed[0].reason.counts_towards_task_failures(), "FetchFailed classification/round lost");
        scheduler.submit_tasks({1,2},{task(0),task(1)});
    } else check(failed.empty(), "Executor loss aborted the Stage instead of retrying its task");
    std::vector<TaskSetEvent> finished;
    for (unsigned i=0;i<200 && finished.empty();++i) finished=lemo::test::observe_scheduler(scheduler);
    check(finished.size()==1 && finished[0].kind==TaskSetEventKind::Completed &&
        finished[0].execution.round==(executor_loss?1u:2u), "replacement Stage completion lost");
    check(accepted.size()==(executor_loss?1u:2u), "late retired output reached selection");
    for (const auto &id:accepted) check(id.attempt_id==1,"old-round result selected");
    if (!executor_loss) check(remote->cancelled==1,"old Stage peer not retired");
    if (!executor_loss) for(uint64_t round=3;round<=6;++round) {
        scheduler.submit_tasks({1,round},{task(0),task(1)});
        const auto result=event();
        check(result.size()==1 && result[0].kind==TaskSetEventKind::Completed,
            "healthy replacement round consumed the Task failure budget");
        check(accepted.back().attempt_id==round-1,"Attempt identity was reused across rounds");
    }
    check(lemo::test::observe_scheduler(scheduler).empty(), "old Stage emitted another completion");
    {std::lock_guard<std::mutex> lock(remote->mutex);remote->malformed = true;}
    scheduler.submit_tasks({3,1},{simulated_task("retire",3,1)});
    const auto invalid = event();
    check(invalid.size()==1 && invalid[0].kind==TaskSetEventKind::Failed &&
        invalid[0].reason.kind==TaskFailureKind::InvalidResult, "malformed result was retried as infrastructure loss");
    check(lemo::test::observe_scheduler(scheduler).empty(), "invalid result caused another Attempt");
    // Cancellation is checked before admission and before the actual RPC.
    cancelled=true;
    rejects([&] { scheduler.submit_tasks({2,1},{simulated_task("retire",2,0)}); });
    scheduler.detach();
    check(remote->active.empty(), "cancelled scheduler dispatched new work");
}
// Successful output selection resets failure budget, not the monotonic identity.
void successful_round_resets_failures(const fs::path &) {
    struct RecoveringBackend final : lemo::test::SchedulerBackendFixture {
        std::vector<SchedulingNode> nodes;
        RecoveringBackend() {
            for(uint16_t port=1;port<=4;++port)nodes.push_back({{"127.0.0.1",port},"instance",true,1});
        }
        void initialize() override {for(auto &node:nodes)node.task_protocol=WorkerInventory{}.task_protocol;}
        void refresh() override {}
        void cancel(size_t,const TaskIdentity &) override {}
        bool close_query(size_t,const std::string &) override {return true;}
        std::vector<SchedulingNode> &workers() override {return nodes;}
        void submit(size_t,const RemoteTask &) override {}
        RemoteStatus status(size_t,const TaskIdentity &id) override {
            if(id.attempt_id%2==0)return {"lost",1,TaskFailure{TaskFailureCategory::Infrastructure,"test worker lost",{},{}},{},{}};
            return {"succeeded",1,{},ResultManifest{id,{{0,fs::path("/objects")/(remote_task_key(id)+"-port-0-part-0"),1,100}}},{}};
        }
    };
    NetworkSchedulingCallbacks hooks;
    hooks.prepare_task=[](RemoteTask task){return make_remote_task_snapshot(std::move(task));};
    hooks.check_cancelled=[]{};hooks.submit_fenced=[](const auto &f){f();};hooks.event=[](const auto &){};
    hooks.prepare_task=[](RemoteTask task){return make_remote_task_snapshot(std::move(task));};
    hooks.read_result=[](const auto &,const auto &,const auto &){return std::vector<std::string>{std::string(64,'a')};};
    hooks.confirm_result=[](const auto &,const auto &,const auto &,const auto &){return PreparedTaskResult{[]{}};};
    TaskSchedulerImpl owner;
    auto context=owner.create_query("reset-failures",{},{},lemo::test::with_dispatch(hooks),std::make_unique<RecoveringBackend>());
    context->initialize();
    for(uint64_t round=1;round<=3;++round) {
        context->submit_tasks({1,round},{simulated_task("reset-failures",1,0)});
        std::vector<TaskSetEvent> events;
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while(events.empty() && std::chrono::steady_clock::now()<deadline) {
            events=context->poll();
            if(events.empty())std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        if(events.size()==1 && events[0].kind!=TaskSetEventKind::Completed)
            std::cerr<<"reset-failures round="<<round<<" detail="<<events[0].detail<<'\n';
        check(events.size()==1 && events[0].kind==TaskSetEventKind::Completed &&
            events[0].results.front().identity.attempt_id==round*2-1,
            "successful round did not reset consecutive ExecutorLost failures");
    }
    context->detach();
}
// Two selected partitions are still inside an unfinished TaskSet when their
// producing session disappears. They must not leak into the completion event.
class SelectedLossBackend final : public lemo::test::SchedulerBackendFixture {
public:
    std::vector<SchedulingNode> nodes{{{"127.0.0.1",1},"old",true,3}, {{"127.0.0.1",1},"new",true,3}};
    unsigned selected = 0;
    bool lost = false;
    void initialize() override { for (auto &node : nodes) node.task_protocol = WorkerInventory{}.task_protocol; }
    void refresh() override {
        if (selected == 2 && !lost) {
            lost = true; nodes[0].alive = false; nodes[0].outputs_lost = true;
        }
    }
    std::vector<SchedulingNode> &workers() override { return nodes; }
    void submit(size_t, const RemoteTask &request) override {
        const auto expected = simulated_task(request.spec.identity.query_id,
            request.spec.identity.stage_id, request.spec.identity.task_id);
        const auto *fragment = task_native_fragment(request.spec);
        check(fragment && fragment->payload == expected.spec.native_fragment->payload &&
            request.spec.inputs.size() == 1 && request.spec.inputs.front().empty && request.files.size() == 1 &&
            request.spec.input_ports.size() == 1 && request.spec.output_ports.size() == 1,
            "selected Worker loss retried an incomplete computation/input request");
    }
    void cancel(size_t, const TaskIdentity &) override {}
    bool close_query(size_t, const std::string &) override { return true; }
    RemoteStatus status(size_t node, const TaskIdentity &id) override {
        if (id.task_id == 2 && !lost) return {"running",1,{},{},{}};
        check(node == 1 || !lost, "old session selected a late output");
        ++selected;
        return {"succeeded",1,{},ResultManifest{id,{{0,fs::path("/objects")/(remote_task_key(id)+"-port-0-part-0"),1,100}}},{}};
    }
};
void stage_retry_budgets(const fs::path &root) {
    const auto invalid=[&](const std::string &name,NetworkOptions options) {
        bool rejected=false;
        try {dag_scheduling(root/name,RecoveryScenario::None,false,0,options);}
        catch(const std::runtime_error &error) {
            rejected=std::string(error.what()).find("invalid retry/timeout settings")!=std::string::npos;
        }
        check(rejected,"invalid Stage budget was not rejected at scheduler admission");
    };
    NetworkOptions invalid_options;invalid_options.max_consecutive_stage_attempts=0;
    invalid("zero-consecutive",invalid_options);
    invalid_options={};invalid_options.max_stage_attempts=0;invalid("zero-total",invalid_options);
    invalid_options={};invalid_options.max_consecutive_stage_attempts=UINT32_MAX;invalid("overflow-consecutive",invalid_options);
    invalid_options={};invalid_options.max_stage_attempts=UINT32_MAX;invalid("overflow-total",invalid_options);
    invalid_options={};invalid_options.rpc_timeout_ms=0;invalid("zero-rpc",invalid_options);
    invalid_options={};invalid_options.rpc_timeout_ms=60001;invalid("overflow-rpc",invalid_options);
    invalid_options={};invalid_options.max_attempts=0;invalid("zero-task",invalid_options);
    invalid_options={};invalid_options.max_attempts=1001;invalid("overflow-task",invalid_options);
    NetworkOptions independent;independent.max_attempts=1;
    independent.max_consecutive_stage_attempts=3;independent.max_stage_attempts=1;
    // Spark's effective total is max(total, consecutive): two failures then a
    // successful third round remain legal even with a Task budget of one.
    dag_scheduling(root/"independent",RecoveryScenario::SingleLoss,false,2,independent,StageBudgetCheck::Recovery);
    NetworkOptions consecutive;consecutive.max_attempts=5;
    consecutive.max_consecutive_stage_attempts=1;
    dag_scheduling(root/"consecutive",RecoveryScenario::SingleLoss,false,1,consecutive);
    NetworkOptions reset;reset.max_attempts=1;reset.max_consecutive_stage_attempts=2;
    dag_scheduling(root/"reset-consecutive",RecoveryScenario::SingleLoss,false,1,reset,StageBudgetCheck::ResetAfterSuccess);
    NetworkOptions total;total.max_attempts=1;
    total.max_consecutive_stage_attempts=1;total.max_stage_attempts=2;
    dag_scheduling(root/"total",RecoveryScenario::None,false,0,total,StageBudgetCheck::TotalAfterSuccess);
}
void selected_worker_loss(const fs::path &root) {
    auto backend = std::make_unique<SelectedLossBackend>();
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled = [] {};
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{std::string(64, 'a')}; };
    callbacks.confirm_result = [](const auto &, const auto &, const auto &, const auto &) {
        return PreparedTaskResult{[] {}};
    };
    callbacks.event = [](const auto &) {};
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    SchedulingHooks placement;
    placement.place_offers = [](auto &offers, size_t, const TaskIdentity &id) -> std::optional<size_t> {
        const auto &candidates=offers.candidates();
        const size_t node = id.task_id < 2 && id.attempt_id == 0 ? 0 : 1;
        if (!candidates[node].available || candidates[node].occupied >= candidates[node].worker.slots) return {};
        return node;
    };
    TaskSchedulerImpl scheduler_owner; auto scheduler_context = scheduler_owner.create_query("batch",{},placement,lemo::test::with_dispatch(callbacks),std::move(backend)); auto &scheduler = *scheduler_context;
    scheduler.initialize();
    std::vector<RemoteTask> identities;
    for (uint32_t task = 0; task < 3; ++task) {
        RemoteTask request; request.spec.identity = {"batch",1,task,0};
        identities.push_back(std::move(request));
    }
    // Exercise loss after the initial requests have been expanded, when the
    // deferred factory can already have released its shared input references.
    scheduler.submit_tasks({1,1},std::move(identities),[](const TaskIdentity &identity) {
        return simulated_task(identity.query_id,identity.stage_id,identity.task_id);
    });
    unsigned losses = 0;
    std::vector<TaskSetEvent> done;
    for (unsigned i = 0; i < 12 && done.empty(); ++i) {
        done = lemo::test::observe_scheduler(scheduler);
        for (const auto &worker : scheduler.take_worker_losses()) {
            check(worker.incarnation == "old", "loss crossed session identity at same address");
            ++losses;
            for (uint32_t task : {0u,1u}) {
                scheduler.invalidate({"batch",1,task,0},"test selected Worker lost");
            }
        }
    }
    check(losses == 1 && done.size() == 1 && done[0].kind == TaskSetEventKind::Completed &&
        done[0].results.size() == 3, "batch Worker loss did not converge");
    for (const auto &result : done[0].results)
        check(result.identity.attempt_id == (result.identity.task_id < 2 ? 1u : 0u), "lost output retained or healthy sibling rerun");
    check(lemo::test::observe_scheduler(scheduler).empty() && scheduler.take_worker_losses().empty(), "duplicate Worker loss event");
}
void membership_loss_classification() {
    SchedulingWorker old{{"127.0.0.1",1},"old","r1",2};
    SchedulingWorker replacement{{"127.0.0.1",1},"new","r2",2};
    old.task_protocol = lemo::current_task_protocol + 1; replacement.task_protocol = lemo::current_task_protocol;
    std::vector<SchedulingWorker> discovered{old};
    bool valid = true;
    SchedulingHooks hooks;
    hooks.discover = [&] { return discovered; };
    hooks.valid = [&](const auto &worker) { return worker.incarnation == "new" ? (!discovered.empty() && worker.registration==discovered[0].registration) : valid; };
    NetworkSchedulerBackend backend(500,hooks);
    backend.initialize();
    check(backend.workers().at(0).task_protocol == lemo::current_task_protocol + 1 && backend.workers().at(0).descriptor().task_protocol == lemo::current_task_protocol + 1,
        "discover lost Worker capability");
    discovered.clear(); // Drain: no offers, but registration remains valid.
    backend.refresh();
    check(!backend.workers()[0].schedulable && !backend.workers()[0].outputs_lost, "drain revoked outputs");
    valid = false; discovered = {replacement}; backend.refresh();
    check(backend.workers().size() == 2 && backend.workers()[0].outputs_lost &&
        !backend.workers()[1].outputs_lost && backend.workers()[1].schedulable &&
        backend.workers()[0].task_protocol == lemo::current_task_protocol + 1 && backend.workers()[1].task_protocol == lemo::current_task_protocol,
        "membership replacement lost session fencing/capability");
    check(backend.reclaim_retired({0}).empty(),"pinned old node reclaimed");
    rejects([&]{backend.reclaim_retired({},[](const auto &){throw std::runtime_error("remap preparation failed");});});
    check(backend.workers().size()==2 && backend.workers()[0].registration=="r1","failed remap changed backend");
    const auto remap=backend.reclaim_retired({});
    check(remap.size()==2 && remap[0]==static_cast<size_t>(-1) && remap[1]==0 &&
        backend.workers().size()==1 && backend.workers()[0].registration=="r2","retired compaction lost replacement");
    for (unsigned generation=3;generation<103;++generation) {
        discovered[0].registration="r"+std::to_string(generation);
        backend.refresh();
        backend.reclaim_retired({});
        check(backend.workers().size()==1 && backend.workers()[0].registration==discovered[0].registration,
            "reentry accumulated retired backend history");
    }
}
void membership_reclamation() {
    SchedulingWorker current{{"127.0.0.1",1},"same-process","r0",2};
    current.task_protocol=WorkerInventory{}.task_protocol;
    bool present=true;
    std::atomic<bool> preparing{false};
    std::promise<void> release;
    auto released=release.get_future().share();
    SchedulingHooks resources;
    resources.discover=[&]{return present ? std::vector<SchedulingWorker>{current} : std::vector<SchedulingWorker>{};};
    resources.valid=[&](const auto &worker){return present && worker.registration==current.registration;};
    resources.reserve=[](const auto &,const auto &){return true;};
    resources.release=[](const auto &,const auto &){};
    resources.accept=[](const auto &,const auto &action){action();return true;};
    resources.finish_query=[](const auto &,const auto &,bool){};
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.check_cancelled=[]{};callbacks.submit_fenced=[](const auto &action){action();};
    callbacks.event=[](const auto &){};
    callbacks.read_result=[](const auto &,const auto &,const auto &){return std::vector<std::string>{};};
    callbacks.confirm_result=[](const auto &,const auto &,const auto &,const auto &hashes){return PreparedTaskResult{[]{}};};
    callbacks.validate_worker=[&](const auto &,const auto &worker) {
        preparing=true;
        check(released.wait_for(std::chrono::seconds(10))==std::future_status::ready,"retired preparation gate deadline");
        check(worker.registration=="r100","in-flight preparation changed Worker generation");
    };
    TaskSchedulerImpl owner;
    auto query=owner.create_query("reclaim-generations",{},resources,lemo::test::with_dispatch(callbacks));
    query->initialize();
    for (unsigned i=1;i<=100;++i) {
        const auto old="r"+std::to_string(i-1);
        {auto lock=query->lock_state();current.registration="r"+std::to_string(i);}
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        bool lost=false;
        while(true) {
            lemo::test::observe_scheduler(*query);
            for(const auto &worker:query->take_worker_losses()) {
                check(!lost && worker.registration==old,"loss handoff duplicated or changed identity");lost=true;
            }
            {auto lock=query->lock_state();
                if(lost && query->workers().size()==1 && query->workers()[0].registration==current.registration)break;
            }
            check(std::chrono::steady_clock::now()<deadline,"retired query node was not reclaimed");
        }
    }
    {auto lock=query->lock_state();check(query->cleanup_workers().empty(),"unused member generations became cleanup targets");}
    query->submit_tasks({1,1},{simulated_task("reclaim-generations",1,0)});
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(!preparing) {
        lemo::test::observe_scheduler(*query);check(std::chrono::steady_clock::now()<deadline,"preparation did not start");
    }
    {auto lock=query->lock_state();present=false;}
    bool lost=false;
    while(!lost) {
        lemo::test::observe_scheduler(*query);lost=!query->take_worker_losses().empty();
        check(std::chrono::steady_clock::now()<deadline,"preparing Worker loss not delivered");
    }
    {auto lock=query->lock_state();check(query->workers().size()==1 && query->workers()[0].outputs_lost,
        "in-flight preparation did not pin retired node");}
    release.set_value();
    while(true) {
        lemo::test::observe_scheduler(*query);query->take_worker_losses();
        {auto lock=query->lock_state();if(query->workers().empty())break;}
        check(std::chrono::steady_clock::now()<deadline,"completed old preparation retained node");
    }
    query->abandon(true);query->detach();
    const auto cleanup=query->cleanup_workers();
    check(cleanup.size()==1 && cleanup[0].incarnation==current.incarnation && cleanup[0].registration=="r100",
        "compaction forgot the reserved Worker cleanup identity");
}
// Blocking gates live only in the test backend/callbacks. A third query must
// complete while both gates remain closed; no elapsed-time performance claim.
class RetirementAdmissionBackend final : public AsyncBackend {
public:
    AsyncGate *gate = nullptr;
    int outcome = 1;
    std::atomic<unsigned> sends{0}, cancels{0};
    AsyncWorkPool pool{1};
    std::future<int> submit_async(size_t, const RemoteTask &task, std::function<std::shared_ptr<void>()> acquire,
        std::function<void()> done) override {
        auto lease=acquire();
        if(!lease) {
            std::promise<int> promise;auto future=promise.get_future();promise.set_value(1);if(done)done();return future;
        }
        if(task.spec.identity.task_id==0) {
            std::promise<int> promise;auto future=promise.get_future();promise.set_value(0);if(done)done();return future;
        }
        ++sends;
        auto work=pool.submit([this,lease=std::move(lease)] {gate->wait();return outcome;},std::move(done));
        check(bool(work),"retirement fixture queue full");return std::move(*work);
    }
    std::future<RemoteStatus> status_async(size_t, const TaskIdentity &id,std::function<void()> done) override {
        std::promise<RemoteStatus> promise;auto future=promise.get_future();
        if(id.task_id==0 && gate->entered)promise.set_value({"fetch_failed",1,TaskFailure{TaskFailureCategory::Fetch,"forced input loss",0,{}},{},{}});
        else promise.set_value({"running",1,{},{},{}});
        if(done)done();return future;
    }
    std::future<RemoteStatus> retire_async(size_t, const TaskIdentity &, bool,
        std::function<void()> done) override {
        ++cancels;
        std::promise<RemoteStatus> promise;auto future=promise.get_future();
        promise.set_exception(std::make_exception_ptr(NetworkError("unknown task attempt")));
        if(done)done();return future;
    }
};
void retirement_admission_contract(unsigned scenario) {
    TaskSchedulerImpl owner;AsyncGate gate;
    auto backend=std::make_unique<RetirementAdmissionBackend>();auto *remote=backend.get();
    remote->gate=&gate;remote->outcome=scenario==2?0:scenario==3?2:1;
    std::atomic<unsigned> reserved{0},released{0},abandoned{0};
    SchedulingHooks hooks;
    hooks.reserve=[&](const auto &,const auto &){++reserved;return true;};
    hooks.release=[&](const auto &,const auto &){++released;};
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled=[]{};callbacks.submit_fenced=[](const auto &send){send();};
    callbacks.event=[&](const RemoteAttempt &attempt){if(attempt.state=="abandoned")++abandoned;};
    callbacks.read_result=[](const auto &,const auto &,const auto &){return std::vector<std::string>{};};
    callbacks.confirm_result=[](const auto &,const auto &,const auto &,const auto &){return PreparedTaskResult{[]{}};};
    callbacks.prepare_task=[](RemoteTask task){return make_remote_task_snapshot(std::move(task));};
    if(scenario==0)callbacks.validate_worker=[&](const auto &task,const auto &) {
        if(task.spec.identity.task_id==1)gate.wait();
    };
    auto query=owner.create_query("retirement-admission",{},hooks,lemo::test::with_dispatch(callbacks),std::move(backend));
    struct Release {AsyncGate &gate;~Release(){gate.open();}} release{gate};
    query->initialize();query->submit_tasks({1,1},{simulated_task("retirement-admission",1,0),simulated_task("retirement-admission",1,1)});
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(!gate.entered){check(std::chrono::steady_clock::now()<deadline,"admission fixture did not enter");std::this_thread::yield();}
    bool failed=false;
    while(!failed){for(const auto &event:lemo::test::observe_scheduler(*query))failed|=event.kind==TaskSetEventKind::FetchFailed;
        check(std::chrono::steady_clock::now()<deadline,"fixture did not retire Stage after input loss");std::this_thread::sleep_for(std::chrono::milliseconds(1));}
    while(released<1){check(std::chrono::steady_clock::now()<deadline,"failed sibling did not release its reservation");std::this_thread::sleep_for(std::chrono::milliseconds(1));}
    check(reserved==2 && released==1 && remote->cancels==0 && !abandoned,
        "retirement released an in-flight admission before its outcome");
    gate.open();
    while(released<2 && !abandoned){check(std::chrono::steady_clock::now()<deadline,"retirement did not reconcile admission");std::this_thread::sleep_for(std::chrono::milliseconds(1));}
    query->detach();
    check(reserved==2,"admission fixture did not reserve both tasks");
    if(scenario<2)check(released==2 && remote->cancels==0 && !abandoned,
        "definite non-admission cancelled remotely or leaked reservation");
    else check(released==1 && remote->cancels==1 && abandoned==1,
        "accepted/unknown submission released without termination proof");
    check(remote->sends==(scenario==0?0u:1u),"retirement sent late or duplicate work");
    std::cout<<"PASS retirement admission scenario="<<scenario<<'\n';
}
void capability_snapshot_query(const fs::path &root) {
    auto backend = std::make_unique<AsyncBackend>();
    auto *fixture = backend.get();
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.check_cancelled = [] {};
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{}; };
    callbacks.confirm_result = [](const auto &, const auto &, const auto &, const auto &) { return PreparedTaskResult{ {}}; };
    callbacks.event = [](const auto &) {};
    TaskSchedulerImpl query_owner; auto query_context = query_owner.create_query("capability-snapshot",{}, {},lemo::test::with_dispatch(callbacks),std::move(backend)); auto &query = *query_context;
    query.initialize();
    auto lock = query.lock_state();
    TaskSpec native; native.native_fragment = NativeTaskFragment{};
    native.native_fragment->format_version = 17;
    fixture->nodes[0].task_protocol = 0;
    check(!query.supports_task_locked(native), "unknown capability counted as native support");
    fixture->nodes[0].task_protocol = lemo::current_task_protocol + 1;
    check(!query.supports_task_locked(native), "mismatched Task format counted as current support");
    fixture->nodes[0].task_protocol = lemo::current_task_protocol;
    check(query.supports_task_locked(native), "current Task format lost compatible Worker");
    fixture->nodes[0].schedulable = false;
    check(!query.supports_task_locked(native), "draining Worker counted as eligible");
    fixture->nodes[0].schedulable = true; fixture->nodes[0].alive = false;
    check(!query.supports_task_locked(native), "lost Worker counted as eligible");
}
class UnknownSubmitBackend final : public AsyncBackend {
public:
    std::set<size_t> unknown_workers;
    std::atomic<unsigned> cancelled{0};
    UnknownSubmitBackend() {
        nodes={{{"127.0.0.1",1},"one",true,4,"generation-one"},
               {{"127.0.0.1",2},"two",true,4,"generation-two"}};
    }
    std::future<int> submit_async(size_t worker,const RemoteTask &task,
            std::function<std::shared_ptr<void>()> acquire,std::function<void()> done) override {
        auto credit=acquire();check(bool(credit),"unknown submit fixture lost send credit");
        const bool unknown=unknown_workers.insert(worker).second;
        std::promise<int> result;auto future=result.get_future();result.set_value(unknown?2:0);
        credit.reset();if(done)done();return future;
    }
    void cancel(size_t,const TaskIdentity &) override {++cancelled;}
    std::future<RemoteStatus> retire_async(size_t,const TaskIdentity &,bool,std::function<void()> done) override {
        ++cancelled;
        std::promise<RemoteStatus> reply;auto result=reply.get_future();
        reply.set_exception(std::make_exception_ptr(NetworkError("termination remains unknown")));
        if(done)done();return result;
    }
};
void registered_unknown_submission() {
    TaskSchedulerImpl owner;auto backend=std::make_unique<UnknownSubmitBackend>();auto *remote=backend.get();
    std::mutex mutex;std::map<std::string,std::string> reservations;
    std::set<std::string> unknown_keys;std::atomic<unsigned> selected{0};bool completed=false;
    SchedulingHooks hooks;hooks.resource_domain=&reservations;
    hooks.discover=[&] {std::vector<SchedulingWorker> result;for(const auto &node:remote->nodes)result.push_back(node.descriptor());return result;};
    hooks.valid=[](const auto &){return true;};hooks.accept=[](const auto &,const auto &action){action();return true;};
    hooks.reserve=[&](const SchedulingWorker &worker,const TaskIdentity &task) {
        std::lock_guard<std::mutex> guard(mutex);const auto key=remote_task_key(task);
        if(reservations.count(key))return true;
        size_t used=0;for(const auto &entry:reservations)if(entry.second==worker.endpoint.str())++used;
        if(used>=worker.slots)return false;
        reservations.emplace(key,worker.endpoint.str());return true;
    };
    hooks.release=[&](const auto &,const TaskIdentity &task) {
        std::lock_guard<std::mutex> guard(mutex);
        check(!unknown_keys.count(remote_task_key(task)),"unknown submission reservation released without termination proof");
        reservations.erase(remote_task_key(task));
    };
    hooks.finish_query=[](const auto &,const auto &,bool){};
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task=[](RemoteTask task){return make_remote_task_snapshot(std::move(task));};
    callbacks.check_cancelled=[]{};callbacks.submit_fenced=[](const auto &action){action();};
    callbacks.event=[](const auto &){};
    callbacks.event=[&](const RemoteAttempt &attempt) {
        if(attempt.state=="lost") {std::lock_guard<std::mutex> guard(mutex);unknown_keys.insert(remote_task_key(attempt.identity));}
    };
    callbacks.read_result=[](const auto &,const auto &,const auto &){return std::vector<std::string>{std::string(64,'a')};};
    callbacks.confirm_result=[&](const auto &,const auto &,const auto &,const auto &){return PreparedTaskResult{[&]{++selected;}};};
    NetworkOptions options;options.max_attempts=3;options.admission_timeout_ms=1000;options.task_timeout_ms=1000;
    auto query=owner.create_query("registered-unknown",options,hooks,lemo::test::with_dispatch(callbacks),std::move(backend));
    query->initialize();std::vector<RemoteTask> tasks;
    for(uint32_t i=0;i<12;++i)tasks.push_back(simulated_task("registered-unknown",1,i));
    query->submit_tasks({1,1},std::move(tasks));
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(4);
    while(!completed && std::chrono::steady_clock::now()<deadline) {
        for(const auto &event:lemo::test::observe_scheduler(*query)) {
            check(event.kind==TaskSetEventKind::Completed,"unknown submission failed the registered TaskSet");completed=true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    query->detach();
    check(completed && selected==12 && remote->unknown_workers.size()==2,
        "two live registered Workers became permanently ineligible after unknown submits");
    std::lock_guard<std::mutex> guard(mutex);
    check(unknown_keys.size()==2 && reservations.size()==2,"unknown reservations were lost or successful retries leaked capacity");
    for(const auto &key:unknown_keys)check(reservations.count(key),"unknown Attempt no longer charged");
}
// Production scheduler + Registry; the Worker responses alone are controlled.
void single_slot_unknown_submission(bool pushed, bool fail_first_cancel, bool retire_stage = false, bool delay_cancel = false) {
    WorkerInventory inventory;
    inventory.worker_id="single-slot-worker";inventory.duckdb_version="v2.0.0";
    inventory.hash_semantics="duckdb_hash_2_0_0";inventory.slots=1;
    inventory.task_status_protocol=pushed?1:0;
    ClusterRegistry registry(60000,500,[&](const auto &,const auto &){return inventory;});
    registry.register_worker(inventory.worker_id,"instance",{"127.0.0.1",1});
    auto resources=registry.scheduling();const auto worker=resources.discover().at(0);
    class Backend final : public AsyncBackend {
    public:
        std::atomic<unsigned> sends{0},cancels{0};
        std::atomic<bool> terminal{false};
        bool fail_first,delay;
        std::promise<RemoteStatus> cancellation;
        std::function<void()> cancelled_reply;
        std::atomic<bool> pending_cancel{false};
        Backend(const SchedulingWorker &worker,bool fail,bool delayed):fail_first(fail),delay(delayed) {
            nodes={SchedulingNode{worker.endpoint,worker.incarnation,true,worker.slots,worker.registration,
                true,false,worker.task_status_updates,worker.task_protocol,worker.worker_id,worker.scan_preparation_protocol}};
        }
        std::future<int> submit_async(size_t,const RemoteTask &task,
            std::function<std::shared_ptr<void>()> acquire,std::function<void()> done) override {
            auto credit=acquire();check(bool(credit),"unknown submit lost dispatch credit");
            ++sends;std::promise<int> reply;auto result=reply.get_future();
            reply.set_value(task.spec.identity.attempt_id==0?2:0);
            credit.reset();if(done)done();return result;
        }
        std::future<RemoteStatus> retire_async(size_t,const TaskIdentity &,bool fetch,std::function<void()> done) override {
            const auto count=++cancels;
            if(delay && count==1) {
                auto result=cancellation.get_future();cancelled_reply=std::move(done);pending_cancel=true;return result;
            }
            std::promise<RemoteStatus> reply;auto result=reply.get_future();
            if(fail_first && count==1)reply.set_exception(std::make_exception_ptr(NetworkError("lost cancellation reply")));
            else reply.set_value(RemoteStatus{fetch && terminal?"cancelled":"queued",0,{},{},{}});
            if(done)done();return result;
        }
    };
    TaskSchedulerImpl owner;auto backend=std::make_unique<Backend>(worker,fail_first_cancel,delay_cancel);auto *remote=backend.get();
    std::atomic<unsigned> selected{0};
    NetworkSchedulingCallbacks callbacks;callbacks.check_cancelled=[]{};callbacks.submit_fenced=[](const auto &send){send();};
    callbacks.prepare_task=[](RemoteTask task){return make_remote_task_snapshot(std::move(task));};callbacks.event=[](const auto &){};
    callbacks.read_result=[](const auto &,const auto &,const auto &){return std::vector<std::string>{std::string(64,'a')};};
    callbacks.confirm_result=[&](const auto &task,const auto &,const auto &,const auto &){
        check(task.spec.identity.attempt_id==1,"unknown Attempt output selected");
        return PreparedTaskResult{[&]{++selected;}};
    };
    NetworkOptions options;options.admission_timeout_ms=2000;options.task_timeout_ms=2000;
    const std::string id=pushed?"unknown-pushed":"unknown-legacy";
    auto query=owner.create_query(id,options,resources,lemo::test::with_dispatch(callbacks),std::move(backend));
    struct DrainCancellation {
        Backend *backend;
        bool delayed;
        ~DrainCancellation() {
            if(!delayed)return;
            try { backend->cancellation.set_value(RemoteStatus{"queued",0,{},{},{}}); } catch(const std::future_error &) {}
            if(backend->pending_cancel && backend->cancelled_reply)backend->cancelled_reply();
        }
    } drain{remote,delay_cancel};
    query->initialize();query->submit_tasks({1,1},{simulated_task(id,1,0)});
    const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(4);
    const auto progress=[&] {
        check(std::chrono::steady_clock::now()<until,"single-slot unknown submission stalled");
        return lemo::test::observe_scheduler(*query);
    };
    while(remote->cancels<(fail_first_cancel?2u:1u))check(progress().empty(),"unknown submission completed without terminal proof");
    check(remote->sends==1 && selected==0 && registry.members().at(0).occupied==1,
        "unknown submission released or reused its only slot before termination");
    if(retire_stage) query->retire_stages({1});
    if(pushed) {
        auto stale=worker;stale.registration="stale-generation";
        owner.status_updates(stale,{TaskStatusUpdate{1,{id,1,0,0},"succeeded"}});
        progress();
        check(remote->sends==1 && registry.members().at(0).occupied==1,"stale registration released unknown slot");
        owner.status_updates(worker,{TaskStatusUpdate{2,{id,1,0,0},"succeeded"}});
        if(delay_cancel) {
            while(!remote->pending_cancel) progress();
            progress();
            check(remote->sends==1 && registry.members().at(0).occupied==1,
                "terminal notice removed Attempt while cancellation closure was outstanding");
            remote->cancellation.set_value(RemoteStatus{"queued",0,{},{},{}});
            if(remote->cancelled_reply)remote->cancelled_reply();
        }
    } else remote->terminal=true;
    if(retire_stage) {
        while(registry.members().at(0).occupied) progress();
        check(remote->sends==1 && selected==0,"retired unknown Attempt was retried or selected");
        query->detach();return;
    }
    bool completed=false,notified=false;
    while(!completed) {
        for(const auto &event:progress()) {
            check(event.kind==TaskSetEventKind::Completed,"single-slot retry failed");completed=true;
        }
        if(pushed && remote->sends==2 && !notified) {
            owner.status_updates(worker,{TaskStatusUpdate{3,{id,1,0,1},"succeeded"}});notified=true;
        }
    }
    check(selected==1 && remote->sends==2 && registry.members().at(0).occupied==0,
        "terminal confirmation did not free single slot for exactly one retry");
    query->detach();
}
class CallbackBackend final : public AsyncBackend {
public:
    std::promise<int> pending;
    std::function<void()> completed;
    std::shared_ptr<void> lease;
    std::atomic<bool> started{false};
    std::future<int> submit_async(size_t, const RemoteTask &,
        std::function<std::shared_ptr<void>()> acquire, std::function<void()> done) override {
        lease = acquire(); completed = std::move(done); started = true;
        return pending.get_future();
    }
    std::future<RemoteStatus> status_async(size_t worker, const TaskIdentity &id,
        std::function<void()> done) override {
        std::promise<RemoteStatus> reply; auto result = reply.get_future();
        reply.set_value(AsyncBackend::status(worker, id)); done(); return result;
    }
    void submit(size_t, const RemoteTask &) override { throw std::runtime_error("async scheduler used synchronous submit"); }
    void release() { lease.reset(); pending.set_value(0); completed(); }
};
void callback_scheduler(const fs::path &root) {
    // Hold twelve replies on one simulated registration to test thread release,
    // rather than the separately tested default per-Worker send backpressure.
    DispatchPipelineLimits limits; limits.worker_sends = 12;
    TaskSchedulerImpl owner(limits);
    std::vector<std::shared_ptr<TaskSchedulerQuery>> queries;
    std::vector<CallbackBackend *> backends;
    std::atomic<unsigned> selected{0};
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.check_cancelled = [] {};
    callbacks.submit_fenced = [](const auto &) { throw std::runtime_error("async scheduler used blocking fence"); };
    callbacks.acquire_dispatch = [] { return std::make_shared<int>(1); };
    callbacks.select_fenced = [](const auto &action) { action(); return true; };
    callbacks.event = [](const auto &) {};
    callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{std::string(64, 'a')}; };
    callbacks.confirm_result = [&](const auto &, const auto &, const auto &, const auto &) {
        return PreparedTaskResult{ [&] { ++selected; }};
    };
    // More pending replies than the eight sender workers; replies retain leases, not threads.
    for (unsigned i = 0; i < 12; ++i) {
        const auto id = "callback-" + std::to_string(i);
        auto backend = std::make_unique<CallbackBackend>(); backends.push_back(backend.get());
        auto query = owner.create_query(id, {}, {},lemo::test::with_dispatch(callbacks), std::move(backend));
        query->initialize(); query->submit_tasks({1, 1}, {simulated_task(id, 1, 0)});
        queries.push_back(std::move(query));
    }
    bool released = false;
    try {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (true) {
            size_t started = 0;
            for (size_t i = 0; i < queries.size(); ++i) {
                auto lock = queries[i]->lock_state(); started += backends[i]->started;
            }
            if (started == queries.size()) break;
            check(std::chrono::steady_clock::now() < deadline, "async sends exhausted I/O worker threads");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        for (size_t i = 0; i < queries.size(); ++i) { auto lock = queries[i]->lock_state(); backends[i]->release(); }
        released = true;
        while (selected != queries.size()) {
            for (auto &query : queries) lemo::test::observe_scheduler(*query);
            check(std::chrono::steady_clock::now() < deadline, "async scheduler completion did not converge");
        }
    } catch (...) {
        if (!released) for (size_t i = 0; i < queries.size(); ++i) {
            auto lock = queries[i]->lock_state(); if (backends[i]->started) backends[i]->release();
        }
        throw;
    }
    for (auto &query : queries) query->detach();
}
void dispatch_fence_contract() {
    std::mutex terminal;
    DispatchFence fence(terminal);
    {
        std::unique_lock<std::mutex> lock(terminal);
        auto attempt = std::async(std::launch::async, [&] { return fence.try_acquire(); });
        const auto ready = attempt.wait_for(std::chrono::milliseconds(100)) == std::future_status::ready;
        lock.unlock();
        check(!attempt.get() && ready, "async admission waited for terminal lock");
    }
    AsyncGate first, second;
    auto a = std::async(std::launch::async, [&] { fence.run([&] { first.wait(); }); });
    auto b = std::async(std::launch::async, [&] { fence.run([&] { second.wait(); }); });
    std::future<void> cancel_a, cancel_b;
    struct Release { AsyncGate &a, &b; ~Release() { a.open(); b.open(); } } release{first, second};
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!first.entered || !second.entered) {
        check(std::chrono::steady_clock::now() < deadline, "dispatch calls serialized under terminal lock");
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    check(terminal.try_lock(), "network wait retained terminal lock"); terminal.unlock();
    std::promise<void> closing;
    cancel_a = std::async(std::launch::async, [&] {
        std::unique_lock<std::mutex> lock(terminal);
        closing.set_value(); fence.close_and_wait(lock);
    });
    closing.get_future().get();
    // Taking this lock observes the first caller having closed admission and
    // released the mutex in its condition-variable wait.
    { std::lock_guard<std::mutex> lock(terminal); }
    std::promise<void> closing_again;
    cancel_b = std::async(std::launch::async, [&] {
        std::unique_lock<std::mutex> lock(terminal);
        closing_again.set_value(); fence.close_and_wait(lock);
    });
    closing_again.get_future().get();
    { std::lock_guard<std::mutex> lock(terminal); }
    bool denied = false;
    try { fence.run([] {}); } catch (const Cancelled &) { denied = true; }
    check(denied, "closed dispatch fence admitted a new send");
    check(!reply_ready(cancel_a) && !reply_ready(cancel_b), "cancel returned with admitted sends in flight");
    first.open(); a.get();
    check(!reply_ready(cancel_a) && !reply_ready(cancel_b), "cancel drained only one of two sends");
    second.open(); b.get(); cancel_a.get(); cancel_b.get();
    rejects([&] { fence.run([] {}); });
    std::mutex other_terminal;
    DispatchFence exceptional(other_terminal);
    rejects([&] { exceptional.run([] { throw NetworkError("lost reply"); }); });
    rejects([&] { exceptional.run([] { throw WorkerBusy("capacity"); }); });
    rejects([&] { exceptional.run([] { throw std::runtime_error("send failed"); }); });
    std::unique_lock<std::mutex> lock(other_terminal); exceptional.close_and_wait(lock);
    std::mutex async_terminal;
    DispatchFence asynchronous(async_terminal);
    auto lease = asynchronous.acquire();
    std::promise<void> async_closing;
    auto cancelled = std::async(std::launch::async, [&] {
        std::unique_lock<std::mutex> guard(async_terminal);
        async_closing.set_value(); asynchronous.close_and_wait(guard);
    });
    async_closing.get_future().get();
    { std::lock_guard<std::mutex> guard(async_terminal); }
    check(!reply_ready(cancelled), "cancel returned before async callback released its lease");
    rejects([&] { asynchronous.acquire(); });
    lease.reset(); cancelled.get();
}
class RetrySubmitBackend final : public AsyncBackend {
public:
    std::atomic<unsigned> calls{0};
    std::vector<std::string> identities;
    AsyncGate *first = nullptr;
    void submit(size_t, const RemoteTask &task) override {
        identities.push_back(remote_task_key(task.spec.identity));
        if (++calls == 1) {
            if (first) first->wait();
            throw NetworkError("fixture lost submit reply");
        }
    }
};
void dispatch_retry(const fs::path &root, bool cancel) {
    TaskSchedulerImpl owner;
    std::mutex terminal;
    DispatchFence fence(terminal);
    AsyncGate gate;
    std::atomic<bool> cancelled{false}, selected{false};
    std::atomic<unsigned> released{0};
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.check_cancelled = [&] { if (cancelled) throw Cancelled(); };
    callbacks.submit_fenced = [&](const auto &send) { fence.run(send); };
    callbacks.acquire_dispatch = [&] { return fence.try_acquire(callbacks.check_cancelled); };
    callbacks.event = [](const auto &) {};
    callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{std::string(64, 'a')}; };
    callbacks.confirm_result = [&](const auto &, const auto &, const auto &, const auto &) {
        return PreparedTaskResult{ [&] { selected = true; }};
    };
    SchedulingHooks hooks;
    hooks.reserve = [](const auto &, const auto &) { return true; };
    hooks.release = [&](const auto &, const auto &) { ++released; };
    auto backend = std::make_unique<RetrySubmitBackend>();
    auto *remote = backend.get(); if (cancel) remote->first = &gate;
    auto query = owner.create_query("dispatch-retry", {},hooks,lemo::test::with_dispatch(callbacks), std::move(backend));
    std::future<void> cancellation;
    struct Release { AsyncGate &gate; ~Release() { gate.open(); } } release{gate};
    query->initialize(); query->submit_tasks({1, 1}, {simulated_task("dispatch-retry", 1, 0)});
    const auto wait = [](const auto &predicate) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!predicate()) {
            check(std::chrono::steady_clock::now() < deadline, "dispatch retry test deadline");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    };
    if (cancel) {
        wait([&] { return gate.entered.load(); });
        std::promise<void> closing;
        cancellation = std::async(std::launch::async, [&] {
            std::unique_lock<std::mutex> lock(terminal);
            cancelled = true; closing.set_value(); fence.close_and_wait(lock);
        });
        closing.get_future().get();
        { std::lock_guard<std::mutex> lock(terminal); }
        check(!reply_ready(cancellation), "cancel ignored admitted retry call");
        gate.open(); cancellation.get();
        bool observed = false;
        wait([&] { try { lemo::test::observe_scheduler(*query); } catch (const Cancelled &) { observed = true; } return observed; });
        query->detach();
        check(remote->calls == 1 && !selected && released == 0,
            "cancel resubmitted or selected an ambiguous attempt, or freed unknown occupancy");
    } else {
        wait([&] { return selected.load(); }); query->detach();
        check(remote->calls == 2 && remote->identities.size() == 2 &&
            remote->identities[0] == remote->identities[1] && released == 1,
            "lost reply did not retry the same Attempt exactly once");
    }
}
void asynchronous_worker_client(const fs::path &root) {
    NetworkServer worker({"127.0.0.1", 0}, "127.0.0.1", root);
    std::atomic<unsigned> sends{0};
    std::atomic<unsigned> mode{0};
    std::vector<std::string> requests;
    NativeWorkerFixture service(worker, [&](uint8_t command, const std::string &payload) -> RpcResponse {
        if (command == worker_rpc::submit_command) {
            requests.push_back(payload); ++sends;
            if (mode == 1) return {3, "busy"};
            if (mode == 3) {mode=1;return {2,"lost reply before busy retry"};}
            if (mode == 2) return {0, "invalid"};
            if (sends == 1) return {2, "lost reply"};
            return {0, "accepted"};
        }
        if (command == worker_rpc::cancel_command) return {0, "accepted"};
        if (command == worker_rpc::status_command) return {0, "cancelled 1 \"\" \"\""};
        return {1, "unexpected method"};
    });
    worker.start();
    NetworkClient client(worker.endpoint(), 1000);
    auto task = simulated_task("async-client", 1, 0);
    std::mutex terminal; DispatchFence fence(terminal);
    auto acquire = [&] { return fence.acquire(); };
    check(client.submit_async(worker.incarnation(), task, acquire, {}).get() == 0,
        "async retry did not accept submission");
    check(sends == 2 && requests[0] == requests[1], "async retry changed Attempt or request");
    mode = 1;
    check(client.submit_async(worker.incarnation(), task, acquire, {}).get() == 1 && sends == 3,
        "async busy response retried or changed classification");
    mode = 2;
    rejects([&] { client.submit_async(worker.incarnation(), task, acquire, {}).get(); });
    check(sends == 4, "invalid acknowledgement retried");
    check(client.retire_async(worker.incarnation(), task.spec.identity, true, {}).get().state == "cancelled",
        "async cancellation/status chain changed termination");
    { std::unique_lock<std::mutex> lock(terminal); fence.close_and_wait(lock); }
    check(client.submit_async(worker.incarnation(), task, acquire, {}).get()==1,"closed fence was not definite non-admission");
    check(sends == 4, "closed fence started an async send");
    mode=3;
    check(client.submit_async(worker.incarnation(),task,[]{return std::make_shared<int>(1);},{}).get()==2 && sends==6,
        "Busy retry erased an earlier unknown submission");
    mode=3;unsigned acquisitions=0;
    check(client.submit_async(worker.incarnation(),task,[&]() -> std::shared_ptr<void> {
        return ++acquisitions==1 ? std::make_shared<int>(1) : nullptr;
    },{}).get()==2 && sends==7 && acquisitions==2,
        "closed retry admission erased an earlier unknown submission");
}
void registered_capability_submission(const fs::path &root) {
    NetworkServer worker({"127.0.0.1",0},"127.0.0.1",root);
    std::mutex mutex;
    std::string accepted_registration = "registration-1";
    std::vector<std::string> requests;
    std::atomic<unsigned> sends{0}, mode{0}, acquired{0};
    std::atomic<bool> lose_next{false};
    struct SubmitPause {
        std::promise<void> entered, release;
        std::shared_future<void> released = release.get_future().share();
        std::atomic<bool> signalled{false};
        void resume() { try { release.set_value(); } catch (const std::future_error &) {} }
    };
    std::mutex pause_mutex;
    std::shared_ptr<SubmitPause> pause;
    NativeWorkerFixture service(worker,[&](uint8_t command,const std::string &payload) -> RpcResponse {
        check(command == worker_rpc::submit_command, "unexpected registered submission RPC");
        std::istringstream in(payload); std::string incarnation, separator;
        in >> std::quoted(incarnation); std::getline(in,separator);
        const auto request = decode_remote_task({std::istreambuf_iterator<char>(in),{}});
        std::shared_ptr<SubmitPause> gate;
        { std::lock_guard<std::mutex> lock(pause_mutex); gate = pause; }
        if (gate) {
            if (!gate->signalled.exchange(true)) gate->entered.set_value();
            gate->released.wait();
        }
        std::lock_guard<std::mutex> lock(mutex);
        requests.push_back(payload); ++sends;
        if (incarnation != worker.incarnation() || request.registration != accepted_registration)
            return {2,"Worker session changed"};
        if (lose_next.exchange(false)) return {2,"lost reply"};
        if (mode == 1) return {3,"busy"};
        if (mode == 2) return {0,"invalid"};
        return {0,"accepted"};
    });
    worker.start();
    SchedulingWorker descriptor{worker.endpoint(),worker.incarnation(),accepted_registration,8};
    descriptor.task_protocol = WorkerInventory{}.task_protocol;
    SchedulingHooks hooks;
    hooks.discover = [&] { return std::vector<SchedulingWorker>{descriptor}; };
    hooks.valid = [&](const SchedulingWorker &value) {
        return value.endpoint.str() == descriptor.endpoint.str() && value.incarnation == descriptor.incarnation &&
            value.registration == descriptor.registration;
    };
    NetworkSchedulerBackend backend(1000,hooks); backend.initialize();
    std::mutex terminal; DispatchFence fence(terminal);
    auto acquire = [&] { ++acquired; return fence.acquire(); };
    auto task = simulated_task("registered-client",1,0); task.registration = descriptor.registration;
    lose_next = true;
    check(NetworkClient(worker.endpoint(),1000).submit_async(worker.incarnation(),task,acquire,{}).get() == 0 &&
        service.inventories == 2 && sends == 2, "standalone retry lost its capability probes");
    task.spec.identity.task_id = 1; lose_next = true;
    check(backend.submit_async(0,task,acquire,{}).get() == 0 && service.inventories == 2 && sends == 4,
        "registered retry repeated Inventory or changed submission count");
    { std::lock_guard<std::mutex> lock(mutex);
        check(requests[0] == requests[1] && requests[2] == requests[3], "capability reuse changed retry payload"); }
    for (unsigned i = 2; i < 6; ++i) {
        task.spec.identity.task_id = i;
        check(backend.submit_async(0,task,acquire,{}).get() == 0, "registered task was not accepted");
    }
    check(service.inventories == 2 && sends == 8, "registered Tasks performed per-Task Inventory");
    const auto before = acquired.load();
    auto mismatched = task; mismatched.registration = "registration-2";
    rejects([&] { backend.submit_async(0,mismatched,acquire,{}).get(); });
    for (const auto protocol : {0u,required_task_protocol(task.spec)-1}) {
        backend.workers()[0].task_protocol = protocol;
        bool incompatible = false;
        try { backend.submit_async(0,task,acquire,{}).get(); }
        catch (const WorkerCapabilityError &) { incompatible = true; }
        check(incompatible, "unknown/incompatible registered capability was accepted");
    }
    backend.workers()[0].task_protocol = descriptor.task_protocol;
    check(acquired == before && sends == 8 && service.inventories == 2,
        "rejected session/capability acquired dispatch or sent an RPC");
    descriptor.registration = "registration-2";
    { std::lock_guard<std::mutex> lock(mutex); accepted_registration = descriptor.registration; }
    backend.refresh();
    check(backend.workers().size() == 2 && !backend.workers()[0].alive, "old registration remained eligible");
    rejects([&] { backend.submit_async(1,task,acquire,{}).get(); });
    check(backend.submit_async(0,task,acquire,{}).get() == 2 && service.inventories == 2,
        "old registration bypassed Worker fencing or fell back to Inventory");
    task.registration = descriptor.registration;
    check(backend.submit_async(1,task,acquire,{}).get() == 0, "replacement registration did not dispatch");
    mode = 1;
    const auto busy_sends = sends.load();
    check(backend.submit_async(1,task,acquire,{}).get() == 1 && sends == busy_sends+1,
        "registered Busy was retried or reclassified");
    mode = 2;
    rejects([&] { backend.submit_async(1,task,acquire,{}).get(); });
    check(sends == busy_sends+2 && service.inventories == 2, "invalid acknowledgement retried or probed Inventory");
    mode = 0;
    descriptor.incarnation = "replacement-incarnation"; descriptor.registration = "registration-3";
    backend.refresh(); task.registration = descriptor.registration;
    check(backend.submit_async(2,task,acquire,{}).get() == 2 && service.inventories == 2,
        "stale endpoint accepted replacement incarnation or reused a probe");
    { std::unique_lock<std::mutex> lock(terminal); fence.close_and_wait(lock); }
    const auto cancelled_sends = sends.load();
    check(backend.submit_async(2,task,acquire,{}).get()==1,"closed registered fence was not definite non-admission");
    check(sends == cancelled_sends && service.inventories == 2, "closed fence sent a registered RPC");
    // Unregistered embedding retains the public client's conservative probe.
    descriptor.incarnation = worker.incarnation(); descriptor.registration.clear(); descriptor.task_protocol = 0;
    { std::lock_guard<std::mutex> lock(mutex); accepted_registration.clear(); }
    backend.refresh(); task.registration.clear();
    check(backend.submit_async(3,task,[] { return std::make_shared<int>(1); },{}).get() == 0 &&
        service.inventories == 3, "unregistered Backend bypassed capability discovery");
    // Real owned Backend/client path: retain the exact Attempt when no
    // adaptation is needed; trim optional fields only in an independent copy.
    descriptor.registration = "owned-registration"; descriptor.task_protocol = WorkerInventory{}.task_protocol;
    { std::lock_guard<std::mutex> lock(mutex); accepted_registration = descriptor.registration; }
    backend.refresh(); task.registration = descriptor.registration;
    const auto owned_worker = backend.workers().size() - 1;
    ScanKeyDomain domain; domain.target_port = task.spec.input_ports.front().port;
    domain.schema = task.spec.native_fragment->sources.front().schema;
    domain.blocks = {{{task.spec.identity.query_id, 0, 0, 0}, "producer-incarnation", 0, 0,
        {}, fingerprint_bytes("").sha256, true}};
    task.scan_keys = {domain};
    for (bool trim : {false, true}) {
        backend.workers()[owned_worker].scan_preparation_protocol = trim ? 0 : 1;
        auto owned = std::make_shared<const RemoteTask>(task);
        const auto canonical = encode_remote_task(*owned);
        std::weak_ptr<const RemoteTask> weak = owned;
        auto gate = std::make_shared<SubmitPause>(); auto entered = gate->entered.get_future();
        struct Resume { std::shared_ptr<SubmitPause> gate; ~Resume() { gate->resume(); } } resume{gate};
        { std::lock_guard<std::mutex> lock(pause_mutex); pause = gate; }
        lose_next = true;
        auto send = backend.owned_submission_until(owned_worker, std::chrono::steady_clock::now() + std::chrono::seconds(5));
        auto reply = send(owned, [] { return std::make_shared<int>(1); }, {});
        check(entered.wait_for(std::chrono::seconds(2)) == std::future_status::ready,
            "owned submission did not reach the held Worker");
        check(encode_remote_task(*owned) == canonical && owned->scan_keys.size() == 1,
            "capability adaptation changed the caller's Attempt snapshot");
        owned.reset();
        check(weak.expired() == trim, "client copied an unchanged Attempt or retained the untrimmed caller");
        gate->resume();
        check(reply.get() == 0, "owned submission failed its same-identity retry");
        { std::lock_guard<std::mutex> lock(mutex);
            check(requests.size() >= 2 && requests[requests.size()-2] == requests.back(),
                "owned retry changed its canonical request");
            std::istringstream in(requests.back()); std::string incarnation, separator;
            in >> std::quoted(incarnation); std::getline(in, separator);
            const auto received = decode_remote_task({std::istreambuf_iterator<char>(in),{}});
            auto expected = task; if (trim) expected.scan_keys.clear();
            check(encode_remote_task(received) == encode_remote_task(expected),
                "owned submission changed fields beyond negotiated scan preparation");
        }
        { std::lock_guard<std::mutex> lock(pause_mutex); pause.reset(); }
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!weak.expired() && std::chrono::steady_clock::now() < until)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        check(weak.expired(), "terminal owned submission retained its Attempt snapshot");
    }
    std::cout << "PASS registered submission: no Inventory per Task/retry; standalone probes and session/cancel fences retained\n";
}
void coordinator_dispatch(const fs::path &root) {
    fs::create_directories(root);
    AsyncGate gate;
    std::atomic<unsigned> sends{0}, reservations{0}, maximum{0}, releases{0}, entered_releases{0};
    std::set<std::string> held,entered;
    std::mutex ledger;
    NetworkServer worker({"127.0.0.1", 0}, "127.0.0.1", root / "worker");
    NativeWorkerFixture rpc_fixture(worker,[&](uint8_t command, const std::string &payload) -> RpcResponse {
        if (command == worker_rpc::submit_command) {
            std::istringstream in(payload); std::string incarnation, separator;
            in >> std::quoted(incarnation); std::getline(in, separator);
            const auto task = decode_remote_task({std::istreambuf_iterator<char>(in), {}});
            check(incarnation == worker.incarnation() && !task.spec.identity.query_id.empty(), "invalid real dispatch request");
            {std::lock_guard<std::mutex> lock(ledger);entered.insert(remote_task_key(task.spec.identity));}
            ++sends; gate.wait(); return {0, "accepted"};
        }
        if (command == worker_rpc::status_command) return {0, "running 1 \"\" \"\""};
        if (command == worker_rpc::cancel_command) return {0, "accepted"};
        if (command == worker_rpc::close_query_command) return {0, "closed"};
        return {1, "fixture has no diagnostic RPC"};
    });
    worker.start();
    SchedulingWorker descriptor{worker.endpoint(), worker.incarnation(), "generation", 8};
    descriptor.task_protocol=WorkerInventory{}.task_protocol;
    SchedulingHooks hooks;
    hooks.discover = [&] { return std::vector<SchedulingWorker>{descriptor}; };
    hooks.valid = [](const auto &) { return true; };
    hooks.reserve = [&](const auto &, const TaskIdentity &id) {
        std::lock_guard<std::mutex> lock(ledger);
        held.insert(remote_task_key(id)); reservations = held.size();
        maximum = std::max(maximum.load(), reservations.load()); return true;
    };
    hooks.release = [&](const auto &, const TaskIdentity &id) {
        std::lock_guard<std::mutex> lock(ledger);
        if(entered.count(remote_task_key(id)))++entered_releases;
        held.erase(remote_task_key(id)); ++releases;
    };
    hooks.accept = [](const auto &, const auto &publish) { publish(); return true; };
    hooks.finish_query = [&](const auto &, const auto &, bool closed) {
        if (closed) { std::lock_guard<std::mutex> lock(ledger); held.clear(); }
    };
    DispatchPipelineLimits limits;limits.worker_sends=2;
    auto owner = std::make_shared<TaskSchedulerImpl>(limits);
    NetworkOptions options; options.rpc_timeout_ms = 5000;
    options.max_stage_attempts = 1;
    options.result_retention_concurrency = 2;
    struct PolicyTrace {
        int previous = lemo_query_trace_exchange(1);
        ~PolicyTrace() { lemo_query_trace_exchange(previous); }
    } trace;
    NetworkCoordinator coordinator(root / "query", options, hooks, owner);
    drain_logging();
    std::ifstream events(root / "query" / "events.log");
    const std::string policy(std::istreambuf_iterator<char>(events), {});
    for (const auto *field : {R"("event":"scheduling_policy")", R"("rpc_timeout_ms":5000,)",
                              R"("remote_result_rpc_timeout_ms":60000,)",
                              R"("task_execution_timeout_ms":60000,)", R"("task_admission_timeout_ms":60000,)",
                              R"("max_attempts":3,)", R"("max_consecutive_stage_attempts":3,)",
                              R"("configured_max_stage_attempts":1,)", R"("max_stage_attempts":3,)",
                              R"("query_result_retain_concurrency":2)"})
        check(policy.find(field) != std::string::npos, field);
    const auto wall_ms = [] {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
    };
    const auto earliest_submit = wall_ms();
    std::vector<fs::path> inputs;
    for (unsigned i = 0; i < 12; ++i) {
        inputs.push_back(root / ("source-" + std::to_string(i)));
        std::ofstream(inputs.back()) << "fixture input is never executed";
    }
    const auto plan = lemo::test::native_shuffle_tasks(inputs, 2);
    auto execution = std::async(std::launch::async, [&] {
        try { coordinator.execute(plan); return false; } catch (const Cancelled &) { return true; }
    });
    std::future<bool> first_cancel, second_cancel;
    struct Release {
        AsyncGate &gate;NetworkCoordinator &coordinator;std::future<bool> &execution;
        ~Release() {
            gate.open();
            // On an assertion failure the fake Worker reports running forever.
            // Cancel before the future destructor joins so the original error
            // reaches the test report instead of being hidden by a timeout.
            if(execution.valid())try {coordinator.request_cancel();}catch(...){}
        }
    } release{gate,coordinator,execution};
    const auto wait = [](const auto &predicate) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!predicate()) {
            check(std::chrono::steady_clock::now() < deadline, "coordinator dispatch fixture deadline");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    };
    wait([&] { return sends == 2 && reservations == 2; });
    // Compare absolute deadlines to bracket network latency rather than requiring a fast response.
    const auto deadline_ms = rpc_fixture.submit_deadline_ms.load();
    check(deadline_ms >= earliest_submit + 4900 && deadline_ms <= wall_ms() + 5100,
        "SubmitTask RPC did not inherit the configured five-second control timeout");
    // An unrelated query on the same owner can prepare and send while
    // both Coordinator submission replies remain blocked.
    std::atomic<bool> selected{false};
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.check_cancelled = [] {};
    callbacks.submit_fenced = [](const auto &send) { send(); };
    callbacks.event = [](const auto &) {};
    callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{std::string(64, 'a')}; };
    callbacks.confirm_result = [&](const auto &, const auto &, const auto &, const auto &) {
        return PreparedTaskResult{ [&] { selected = true; }};
    };
    auto peer = owner->create_query("dispatch-peer", {}, {},lemo::test::with_dispatch(callbacks), std::make_unique<AsyncBackend>());
    peer->initialize(); peer->submit_tasks({1, 1}, {simulated_task("dispatch-peer", 1, 0)});
    wait([&] { return selected.load(); }); peer->detach();
    std::cerr<<"dispatch observed sends="<<sends<<" maximum="<<maximum<<" releases="<<releases<<" entered_releases="<<entered_releases<<'\n';
    // A definite pre-admission Busy can release a reservation before its RPC
    // enters this fixture. Once entered, occupancy is possible until close;
    // neither cancellation nor queued work may release those reservations.
    check(sends == 2 && maximum <= 2 && entered_releases == 0,
        "blocked dispatch exceeded local permits or released possible remote occupancy");
    first_cancel = std::async(std::launch::async, [&] { return coordinator.request_cancel(); });
    second_cancel = std::async(std::launch::async, [&] { return coordinator.request_cancel(); });
    check(first_cancel.wait_for(std::chrono::milliseconds(30)) == std::future_status::timeout &&
        second_cancel.wait_for(std::chrono::milliseconds(30)) == std::future_status::timeout,
        "Coordinator cancellation returned before admitted RPCs finished");
    gate.open();
    check(first_cancel.get() && second_cancel.get() && execution.get(), "Coordinator lost cancellation outcome");
    check(sends == 2 && maximum <= 2 && entered_releases == 0,
        "cancellation launched queued work or released unknown attempts");
    { std::lock_guard<std::mutex> lock(ledger); check(held.empty(), "confirmed query close failed to reconcile occupancy"); }
}
// Exercise the actual Coordinator callback composition, rather than opting in
// directly on a scheduler fixture. Worker-side gates are the only fault hooks.
void coordinator_registered_capabilities(const fs::path &root, unsigned scenario) {
    fs::create_directories(root);
    AsyncGate gate;
    std::atomic<unsigned> checking{0}, checks{0}, peak{0}, sends{0}, rejected_sends{0}, released{0}, entered_releases{0};
    std::mutex ledger;
    std::map<std::string,std::string> held;
    std::set<std::string> entered;
    const auto update_peak = [](auto &maximum,unsigned value) {
        auto old = maximum.load(); while (old < value && !maximum.compare_exchange_weak(old,value)) {}
    };
    NetworkServer first({"127.0.0.1",0},"127.0.0.1",root/"first");
    NetworkServer second({"127.0.0.1",0},"127.0.0.1",root/"second");
    const auto handler = [&](NetworkServer &server,bool unsupported) {
        return [&,server_ptr=&server,unsupported](uint8_t command,const std::string &payload) -> RpcResponse {
            std::istringstream in(payload); std::string incarnation; in >> std::quoted(incarnation);
            check(incarnation == server_ptr->incarnation(), "parallel preparation changed Worker incarnation");
            if (command == worker_rpc::inventory_command) {
                ++checks;
                return {1,"Inventory must not be queried after the registered snapshot"};
            }
            if (command == worker_rpc::submit_command) {
                std::string separator; std::getline(in, separator);
                const auto task = decode_remote_task({std::istreambuf_iterator<char>(in), {}});
                { std::lock_guard<std::mutex> lock(ledger); entered.insert(remote_task_key(task.spec.identity)); }
                ++sends; if (unsupported) ++rejected_sends;
                const auto active=++checking;update_peak(peak,active);
                struct Exit {std::atomic<unsigned> &active;~Exit(){--active;}} exit{checking};
                gate.wait();
                return {0,"accepted"};
            }
            if (command == worker_rpc::status_command) return {0,"running 1 \"\" \"\""};
            if (command == worker_rpc::cancel_command) return {0,"accepted"};
            if (command == worker_rpc::close_query_command) return {0,"closed"};
            return {1,"no diagnostic RPC"};
        };
    };
    WorkerFixture first_rpc(first,handler(first,(scenario==2 || scenario==4))), second_rpc(second,handler(second,(scenario==2 || scenario==4)));
    first.start(); second.start();
    std::vector<SchedulingWorker> workers{{first.endpoint(),first.incarnation(),"first-registration",8}};
    if (scenario != 3) workers.push_back({second.endpoint(),second.incarnation(),"second-registration",8});
    for (auto &worker : workers) {
        worker.task_protocol=WorkerInventory{}.task_protocol;
        worker.result_lease_protocol=scenario==4 ? 1 : (scenario==2 ? 0 : 2);
    }
    SchedulingHooks hooks;
    hooks.discover = [&] { return workers; };
    hooks.valid = [](const auto &) { return true; };
    hooks.reserve = [&](const SchedulingWorker &worker,const TaskIdentity &id) {
        std::lock_guard<std::mutex> lock(ledger);
        check(held.emplace(remote_task_key(id),worker.endpoint.str()).second,"parallel preparation reserved an Attempt twice");
        return true;
    };
    hooks.release = [&](const auto &,const TaskIdentity &id) {
        std::lock_guard<std::mutex> lock(ledger);
        if (entered.count(remote_task_key(id))) ++entered_releases;
        held.erase(remote_task_key(id)); ++released;
    };
    hooks.accept = [](const auto &,const auto &publish) { publish(); return true; };
    hooks.finish_query = [&](const SchedulingWorker &worker,const auto &,bool closed) {
        if (!closed) return;
        std::lock_guard<std::mutex> lock(ledger);
        for (auto i=held.begin();i!=held.end();) {
            if (i->second==worker.endpoint.str()) i=held.erase(i); else ++i;
        }
    };
    DispatchPipelineLimits limits;limits.sender_threads=2;limits.query_sends=2;limits.worker_sends=2;
    auto owner = std::make_shared<TaskSchedulerImpl>(limits);
    NetworkOptions options; options.rpc_timeout_ms=5000;
    NetworkCoordinator coordinator(root/"query",options,hooks,owner);
    std::vector<fs::path> inputs;
    for (unsigned i=0;i<6;++i) {
        inputs.push_back(root/("input-"+std::to_string(i)));
        std::ofstream(inputs.back()) << "fixture input is never executed";
    }
    const auto plan = lemo::test::native_shuffle_tasks(inputs,2);
    auto execution = std::async(std::launch::async,[&] {
        try { coordinator.execute_result(plan, QueryResultDelivery::RemotePartitions); return 0; }
        catch (const Cancelled &) { return 1; }
        catch (const WorkerCapabilityError &error) {
            std::cerr << "registered capability scenario=" << scenario << " checks=" << checks << ": " << error.what() << std::endl; return 2; }
    });
    struct Release {
        AsyncGate &gate; NetworkCoordinator &coordinator; std::future<int> &execution;
        ~Release() {
            gate.open();
            if (execution.valid()) try { coordinator.request_cancel(); } catch (...) {}
        }
    } release{gate,coordinator,execution};
    const auto wait = [&](const auto &predicate) {
        const auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while (!predicate()) {
            if(std::chrono::steady_clock::now()>=deadline) {
                if(execution.wait_for(std::chrono::milliseconds(0))==std::future_status::ready)
                    throw std::runtime_error("registered capability exited early: outcome="+std::to_string(execution.get()));
                throw std::runtime_error("Coordinator registered capability deadline: checks="+std::to_string(checks.load())+
                    " active="+std::to_string(checking.load())+" sends="+std::to_string(sends.load()));
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    };
    if(scenario==2 || scenario==4) {
        gate.open();
        check(execution.wait_for(std::chrono::seconds(5))==std::future_status::ready,
            "registered capability rejection did not finish");
    } else {
        wait([&]{return checking==2 && peak==2;});
        check(peak==2 && sends==2,"registered capability did not permit concurrent Submit");
        {std::lock_guard<std::mutex> lock(ledger);check(held.size()==2,"Submit exceeded configured send budget");}
        if(scenario==1) {
            auto cancellation=std::async(std::launch::async,[&]{return coordinator.request_cancel();});
            const bool waiting=execution.wait_for(std::chrono::milliseconds(30))==std::future_status::timeout;
            gate.open();
            const bool accepted=cancellation.get();
            check(waiting && accepted,"cancellation failed to drain in-flight registered submissions");
        } else {
            gate.open();
            check(coordinator.request_cancel(),"registered query cancellation was rejected");
        }
    }
    check(execution.get()==((scenario==2 || scenario==4) ? 2 : 1),"registered capability lost failure/cancellation outcome");
    check(!checks && !checking && !rejected_sends && !entered_releases && peak<=2,
        "registered capability re-probed Inventory, leaked work or submitted unsupported Task");
    if(scenario==2 || scenario==4)check(!sends,"unknown or unsupported result capability submitted a Task");
    { std::lock_guard<std::mutex> lock(ledger); check(held.empty(),"query close left preparation reservations"); }
    std::cout << "PASS Coordinator registered capability scenario=" << scenario << " peak=" << peak << "\n";
}
void callback_concurrency(const fs::path &root) {
    // One spare shared thread permits peers while this query holds two credits.
    DispatchPipelineLimits limits; limits.preparation_threads=3;
    limits.query_prepared_tasks=2;
    TaskSchedulerImpl owner(limits);
    AsyncGate prepare_gate, read_gate, confirm_gate;
    std::atomic<unsigned> preparing{0}, reading{0}, confirming{0}, prepare_calls{0}, read_calls{0}, confirm_calls{0}, selected{0};
    std::atomic<unsigned> prepare_peak{0}, read_peak{0}, confirm_peak{0};
    const auto peak = [](auto &maximum, unsigned value) {
        auto old = maximum.load(); while (old < value && !maximum.compare_exchange_weak(old, value)) {}
    };
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled = [] {};
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.event = [](const auto &) {};
    callbacks.prepare_task = [&](RemoteTask task) {
        const auto active = ++preparing; peak(prepare_peak, active); ++prepare_calls;
        check(active <= 2, "query exceeded concurrent preparation bound");
        prepare_gate.wait(); --preparing;
        return make_remote_task_snapshot(std::move(task));
    };
    callbacks.read_result = [&](const auto &, const auto &, const auto &) {
        const auto active = ++reading; peak(read_peak, active); ++read_calls;
        check(active <= 2, "query exceeded concurrent result read bound");
        read_gate.wait(); --reading; return std::vector<std::string>{std::string(64, 'a')};
    };
    callbacks.confirm_result = [&](const auto &, const auto &, const auto &, const auto &) {
        const auto active = ++confirming; peak(confirm_peak, active);
        check(active == 1, "stateful confirmation ran concurrently");
        if (++confirm_calls == 1) confirm_gate.wait();
        --confirming;
        return PreparedTaskResult{ [&] { ++selected; }};
    };
    auto incomplete = lemo::test::with_dispatch(callbacks); incomplete.confirm_result = {};
    rejects([&] { owner.create_query("missing-confirm-result", {}, {}, incomplete, std::make_unique<AsyncBackend>()); });
    incomplete = lemo::test::with_dispatch(callbacks); incomplete.read_result = {};
    rejects([&] { owner.create_query("missing-read-result", {}, {}, incomplete, std::make_unique<AsyncBackend>()); });
    auto backend = std::make_unique<AsyncBackend>(); backend->nodes[0].slots = 8;
    auto query = owner.create_query("parallel-callbacks", {}, {},lemo::test::with_dispatch(callbacks), std::move(backend));
    struct Release { AsyncGate &a, &b, &c; ~Release() { a.open(); b.open(); c.open(); } } release{prepare_gate, read_gate, confirm_gate};
    query->initialize();
    std::vector<RemoteTask> tasks;
    for (uint32_t i = 0; i < 8; ++i) {
        RemoteTask task; task.spec.identity = {"parallel-callbacks", 1, i, 0};
        tasks.push_back(std::move(task));
    }
    auto materialized = std::make_shared<std::atomic<unsigned>>(0);
    query->submit_tasks({1, 1}, std::move(tasks), [materialized](const TaskIdentity &identity) {
        ++*materialized;
        return simulated_task(identity.query_id, identity.stage_id, identity.task_id);
    });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    const auto wait = [&](const auto &predicate) {
        while (!predicate()) {
            check(std::chrono::steady_clock::now() < deadline, "concurrent callback fixture did not progress");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    };
    const auto peer = [&](const std::string &name) {
        auto done = std::make_shared<std::atomic<bool>>(false);
        NetworkSchedulingCallbacks hooks;
        hooks.check_cancelled = [] {}; hooks.submit_fenced = [](const auto &action) { action(); }; hooks.event = [](const auto &) {};
        hooks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
        hooks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{std::string(64, 'a')}; };
        hooks.confirm_result = [done](const auto &, const auto &, const auto &, const auto &) {
            return PreparedTaskResult{ [done] { done->store(true); }};
        };
        auto other = owner.create_query(name, {}, {},lemo::test::with_dispatch(hooks), std::make_unique<AsyncBackend>());
        other->initialize(); other->submit_tasks({1, 1}, {simulated_task(name, 1, 0)});
        wait([&] { return done->load(); });
        other->detach();
    };
    wait([&] { return prepare_calls == 2; }); peer("prepare-peer");
    check(prepare_calls == 2 && read_calls == 0, "blocked preparation exceeded bound or reached result phase");
    prepare_gate.open();
    wait([&] { return read_calls == 2; }); peer("read-peer");
    check(read_calls == 2 && confirm_calls == 0, "blocked reads exceeded bound or confirmed partial candidate");
    read_gate.open();
    wait([&] { return confirm_calls == 1 && read_calls >= 4; }); peer("confirm-peer");
    check(confirm_calls == 1 && selected == 0, "confirmation fence did not retain stateful handoff");
    confirm_gate.open(); wait([&] { return selected == 8; });
    std::vector<TaskSetEvent> events; wait([&] { events = lemo::test::observe_scheduler(*query); return !events.empty(); });
    check(events.size() == 1 && events[0].results.size() == 8 && *materialized == 8 && prepare_peak == 2 && read_peak == 2 && confirm_peak == 1,
        "bounded callback pipeline lost results or concurrency");
    query->detach();
    std::cout << "PASS callback concurrency: preparation=2, result reads=2, confirmation=1; peers progress behind all gates\n";
}
void cancel_result_read(const fs::path &root) {
    TaskSchedulerImpl owner;
    AsyncGate gate;
    std::atomic<bool> cancelled{false};
    std::atomic<unsigned> reads{0}, confirms{0}, selected{0}, releases{0};
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled = [&] { if (cancelled.load()) throw Cancelled(); };
    callbacks.submit_fenced = [&](const auto &action) { callbacks.check_cancelled(); action(); };
    callbacks.event = [](const auto &) {};
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.read_result = [&](const auto &, const auto &, const auto &) {
        ++reads; gate.wait(); return std::vector<std::string>{std::string(64, 'a')};
    };
    callbacks.confirm_result = [&](const auto &, const auto &, const auto &, const auto &) {
        ++confirms; return PreparedTaskResult{ [&] { ++selected; }};
    };
    SchedulingHooks hooks; hooks.release = [&](const auto &, const auto &) { ++releases; };
    auto query = owner.create_query("cancel-read", {},hooks,lemo::test::with_dispatch(callbacks), std::make_unique<AsyncBackend>());
    struct Release { AsyncGate &gate; ~Release() { gate.open(); } } release{gate};
    query->initialize();
    query->submit_tasks({1, 1}, {simulated_task("cancel-read", 1, 0), simulated_task("cancel-read", 1, 1)});
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (reads != 2) {
        check(std::chrono::steady_clock::now() < deadline, "cancel-read fixture did not fill bounded read slots");
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    cancelled.store(true);
    bool accepted = false;
    while (!accepted) {
        check(std::chrono::steady_clock::now() < deadline, "cancellation was blocked by independent read");
        try { lemo::test::observe_scheduler(*query); } catch (const Cancelled &) { accepted = true; }
    }
    query->abandon(true); gate.open(); query->detach();
    check(confirms == 0 && selected == 0 && releases == 0, "cancelled read confirmed, selected or freed unknown output");
}
void failed_result_read(const fs::path &root) {
    TaskSchedulerImpl owner;
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled = [] {}; callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.event = [](const auto &) {};
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    std::atomic<unsigned> confirms{0};
    callbacks.read_result = [](const auto &, const auto &, const auto &) -> std::vector<std::string> {
        throw std::runtime_error("fixture output metadata rejected");
    };
    callbacks.confirm_result = [&](const auto &, const auto &, const auto &, const auto &) {
        ++confirms; return PreparedTaskResult{};
    };
    auto query = owner.create_query("failed-read", {}, {},lemo::test::with_dispatch(callbacks), std::make_unique<AsyncBackend>());
    query->initialize(); query->submit_tasks({1, 1}, {simulated_task("failed-read", 1, 0)});
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    std::vector<TaskSetEvent> events;
    while (events.empty()) {
        check(std::chrono::steady_clock::now() < deadline, "failed read did not return to TaskSet owner");
        events = lemo::test::observe_scheduler(*query);
    }
    check(events.size() == 1 && events[0].kind == TaskSetEventKind::Failed && events[0].reason.kind == TaskFailureKind::InvalidResult &&
        confirms == 0, "read failure reached confirmation or changed classification");
    query->detach();
}
void scheduling_cycle(const fs::path &root) {
    constexpr uint32_t task_count = 1024, worker_count = 256;
    auto backend = std::make_unique<AsyncBackend>();
    backend->nodes.clear();
    for (uint32_t i = 0; i < worker_count; ++i)
        backend->nodes.push_back({{"worker-" + std::to_string(i), 1}, "instance", true, 1, "generation"});
    std::vector<SchedulingWorker> workers;
    for (auto &node : backend->nodes) {
        node.task_protocol=WorkerInventory{}.task_protocol; workers.push_back(node.descriptor());
    }
    std::set<std::string> reservations;
    size_t selected = 0, admitted = 0;
    const SchedulingCandidate *offer_data = nullptr;
    SchedulingHooks ledger;
    ledger.discover = [&] { return workers; };
    ledger.reserve = [&](const auto &worker, const auto &id) {
        check(reservations.insert(worker.endpoint.str()).second, "cycle oversubscribed slot");
        check(id.attempt_id == 0, "cycle unexpectedly retried");
        ++admitted; return true;
    };
    ledger.release = [&](const auto &worker, const auto &) { check(reservations.erase(worker.endpoint.str()) == 1, "cycle double release"); };
    ledger.valid = [](const auto &) { return true; };
    ledger.accept = [](const auto &, const auto &publish) { publish(); return true; };
    ledger.finish_query = [](const auto &, const auto &, bool) {};
    ledger.can_reserve = [&](const auto &worker, const auto &) { return !reservations.count(worker.endpoint.str()); };
    // poll() observes an independently advancing host; a poll interval can
    // span multiple scheduling rounds. Reset at the actual snapshot boundary,
    // on the control thread, rather than racing a pointer reset in poll().
    ledger.offers = [&] {
        offer_data = nullptr;
        std::vector<SchedulingCandidate> snapshot;
        for (const auto &worker : workers)
            snapshot.push_back({worker,!reservations.count(worker.endpoint.str()),
                static_cast<uint32_t>(reservations.count(worker.endpoint.str()))});
        return snapshot;
    };
    FifoTaskQueue fifo;
    auto hooks = fifo.scheduling(fifo.admit("cycle"), ledger);
    const auto place_offers = hooks.place_offers;
    hooks.place_offers = [&](auto &offers, size_t start, const auto &id) {
        if (!offer_data) offer_data = offers.candidates().data();
        check(offer_data == offers.candidates().data(), "cycle rebuilt offers for each task");
        return place_offers(offers, start, id);
    };
    // The control thread may run several rounds between caller polls. Reset at
    // its summary boundary, never race the host from the polling thread.
    const auto summary=hooks.task_set_pending;
    hooks.task_set_pending=[&](uint32_t stage,uint64_t round,size_t count) {
        offer_data=nullptr;
        if(summary)summary(stage,round,count);
    };
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.check_cancelled = [] {};
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.event = [](const auto &) {};
    callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{std::string(64, 'a')}; };
    callbacks.confirm_result = [&](const auto &, const auto &, const auto &, const auto &) {
        return PreparedTaskResult{ [&] { ++selected; }};
    };
    TaskSchedulerImpl query_owner; auto query_context = query_owner.create_query("cycle", {},hooks,lemo::test::with_dispatch(callbacks), std::move(backend)); auto &query = *query_context;
    query.initialize();
    std::vector<RemoteTask> tasks;
    for (uint32_t i = 0; i < task_count; ++i) tasks.push_back(simulated_task("cycle", 1, i));
    const auto begin = std::chrono::steady_clock::now();
    query.submit_tasks({1, 1}, std::move(tasks));
    std::vector<TaskSetEvent> events;
    while (events.empty()) {
        events = lemo::test::observe_scheduler(query);
        if (std::chrono::steady_clock::now() - begin >= std::chrono::seconds(3)) {
            auto lock=query.lock_state();
            const auto stats=query.work_stats();
            std::cerr<<"cycle progress admitted="<<admitted<<" selected="<<selected
                <<" reservations="<<reservations.size()<<" task_steps="<<stats.task_steps
                <<" maximum_turn_steps="<<stats.maximum_turn_steps<<'\n';
            std::cerr<<'\n';
            throw std::runtime_error("cycle did not finish");
        }
    }
    const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - begin).count();
    check(events.size() == 1 && events[0].kind == TaskSetEventKind::Completed && events[0].results.size() == task_count &&
        admitted == task_count && selected == task_count && reservations.empty(), "cycle did not dispatch/select/release every task");
    std::cout << "Scheduling cycle " << task_count << " tasks/" << worker_count << " candidates: " << elapsed << " us\n";
}
void completed_readiness(const fs::path &root) {
    std::atomic<size_t> pending{0};
    SchedulingHooks hooks;
    hooks.task_set_pending = [&](uint32_t, uint64_t, size_t count) { pending = count; };
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.check_cancelled = [] {};
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.event = [](const auto &) {};
    callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{std::string(64, 'a')}; };
    callbacks.confirm_result = [](const auto &, const auto &, const auto &, const auto &) {
        return PreparedTaskResult{ [] {}};
    };
    auto backend = std::make_unique<AsyncBackend>(); auto *remote = backend.get();
    remote->nodes[0].slots = 0;
    TaskSchedulerImpl query_owner; auto query_context = query_owner.create_query("completed-ready", {},hooks,lemo::test::with_dispatch(callbacks), std::move(backend)); auto &query = *query_context;
    query.initialize(); query.submit_tasks({1, 1}, {simulated_task("completed-ready", 1, 0)});
    const auto ready_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (pending != 1) {
        check(std::chrono::steady_clock::now() < ready_deadline, "prepared TaskSet did not publish pending summary");
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    { auto lock = query.lock_state(); remote->nodes[0].slots = 1; }
    std::vector<TaskSetEvent> events;
    for (unsigned turn = 0; turn < 5 && events.empty(); ++turn) events = lemo::test::observe_scheduler(query);
    check(events.size() == 1 && events[0].kind == TaskSetEventKind::Completed && pending == 0,
        "completed TaskSet retained pending summary");
    struct LostBackend final : AsyncBackend {
        RemoteStatus status(size_t,const TaskIdentity &) override {
            return {"lost",1,TaskFailure{TaskFailureCategory::Infrastructure,"original infrastructure failure",{},{}},{},{}};
        }
    };
    NetworkOptions options;options.max_attempts=1;
    auto lost=query_owner.create_query("failure-exhaustion",options,{},lemo::test::with_dispatch(callbacks),std::make_unique<LostBackend>());
    lost->initialize();lost->submit_tasks({1,1},{simulated_task("failure-exhaustion",1,0)});
    events.clear();const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(events.empty()) {
        events=lemo::test::observe_scheduler(*lost);
        check(std::chrono::steady_clock::now()<deadline,"infrastructure failure did not exhaust its Attempt budget");
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    check(events.size()==1 && events[0].kind==TaskSetEventKind::Failed &&
        events[0].reason.kind==TaskFailureKind::ExecutorLost && events[0].failure &&
        events[0].failure->category==TaskFailureCategory::Infrastructure &&
        events[0].failure->message=="original infrastructure failure",
        "Attempt exhaustion lost structured infrastructure failure or changed retry category");
}
void detached_readiness(const fs::path &root) {
    TaskSchedulerImpl owner;
    std::atomic<size_t> pending{0};
    SchedulingHooks hooks;
    hooks.task_set_pending = [&](uint32_t, uint64_t, size_t count) { pending = count; };
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.check_cancelled = [] {};
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{}; };
    callbacks.confirm_result = [](const auto &, const auto &, const auto &, const auto &) { return PreparedTaskResult{ {}}; };
    callbacks.event = [](const auto &) {};
    auto backend = std::make_unique<AsyncBackend>(); backend->nodes[0].slots = 0;
    auto query = owner.create_query("detach-ready", {},hooks,lemo::test::with_dispatch(callbacks), std::move(backend));
    // Prepare without capacity, then detach an actual ready FIFO entry.
    query->initialize();
    query->submit_tasks({1, 1}, {simulated_task("detach-ready", 1, 0)});
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (pending != 1) {
        check(std::chrono::steady_clock::now() < deadline, "prepared TaskSet did not advertise readiness");
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    auto lock = query->lock_state();
    check(query->attempts().empty(), "zero capacity dispatched a pending Task");
    query->detach();
    check(pending == 0, "detached live context retained FIFO readiness");
    query->detach();
    rejects([&] { query->submit_tasks({2, 1}, {simulated_task("detach-ready", 2, 0)}); });
}
void query_dag_progress() {
    std::atomic<unsigned> older_sends{0},younger_sends{0};
    WorkerInventory inventory;
    inventory.worker_id="lock-worker";inventory.duckdb_version="v2.0.0";
    inventory.hash_semantics="duckdb_hash_2_0_0";inventory.slots=1;
    ClusterRegistry registry(60000,500,[&](const auto &,const auto &){return inventory;});
    registry.register_worker(inventory.worker_id,"instance",{"127.0.0.1",1});
    auto resources=registry.scheduling();const auto worker=resources.discover().at(0);
    FifoTaskQueue fifo;TaskSchedulerImpl owner;
    class CountingBackend final : public AsyncBackend {
        std::atomic<unsigned> &sends_;
    public:
        CountingBackend(const SchedulingWorker &worker,std::atomic<unsigned> &sends):sends_(sends) {
            nodes={SchedulingNode{worker.endpoint,worker.incarnation,true,worker.slots,worker.registration,
                true,false,worker.task_status_updates,worker.task_protocol,worker.worker_id,worker.scan_preparation_protocol}};
        }
        void submit(size_t,const RemoteTask &) override {++sends_;}
    };
    const auto create=[&](const std::string &id,std::atomic<unsigned> &sends) {
        NetworkSchedulingCallbacks callbacks;
        callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
        callbacks.check_cancelled=[]{};callbacks.submit_fenced=[](const auto &send){send();};
        callbacks.event=[](const auto &){};
        callbacks.read_result=[](const auto &,const auto &,const auto &){return std::vector<std::string>{std::string(64,'a')};};
        callbacks.confirm_result=[](const auto &,const auto &,const auto &,const auto &){return PreparedTaskResult{[]{}};};
        return owner.create_query(id,{},fifo.scheduling(fifo.admit(id),resources),lemo::test::with_dispatch(callbacks),
            std::make_unique<CountingBackend>(worker,sends));
    };
    const auto complete=[](const std::shared_ptr<TaskSchedulerQuery> &query) {
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        for(;;) {
            for(const auto &event:lemo::test::observe_scheduler(*query)) {
                check(event.kind==TaskSetEventKind::Completed,"query lock fixture failed");return;
            }
            check(std::chrono::steady_clock::now()<deadline,"query did not progress across DAG preparation");
        }
    };
    auto older=create("lock-older",older_sends);
    auto younger=create("lock-younger",younger_sends);
    // State transactions on different queries share the scheduler authority.
    // An explicit DAG handoff below, in contrast, never holds that lock.
    auto held=older->lock_state();
    std::promise<void> probing;
    auto probe=std::async(std::launch::async,[&]{probing.set_value();auto state=younger->lock_state();});
    probing.get_future().wait();
    const bool serialized=probe.wait_for(std::chrono::milliseconds(20))==std::future_status::timeout;
    held.unlock();probe.get();
    check(serialized,"queries retained separate scheduling-state locks");
    auto preparing=std::make_optional(older->access_dag());older->initialize();
    older->submit_tasks({1,1},{simulated_task("lock-older",1,0)});
    younger->initialize();
    younger->submit_tasks({1,1},{simulated_task("lock-younger",1,0)});
    complete(younger);
    check(!older_sends && younger_sends==1,"DAG preparation blocked its younger peer or dispatched before handoff");
    const auto peer_done=registry.members().at(0);
    check(!peer_done.reserved && !peer_done.occupied,"completed peer retained the sole Worker slot");
    preparing.reset();complete(older);
    older->detach();younger->detach();
    const auto finished=registry.members().at(0);
    check(older_sends==1 && younger_sends==1 && !finished.reserved && !finished.occupied,
        "prepared older query failed to progress or leaked Registry capacity");
    std::cout<<"QUERY_DAG_PROGRESS shared_state=1 older_submits_while_preparing=0 younger_completions_while_preparing=1 older_completions_after_handoff=1 final_reserved="
        <<finished.reserved<<" final_occupied="<<finished.occupied<<'\n';
}
void taskset_offers(const fs::path &root) {
    // Register the younger context first, submit Stage 9 before Stage 2, and
    // hold the younger DAG handoff while accepting the older TaskSets. FIFO must follow
    // priority/Stage, not context insertion, Task submission order, or Task ID.
    AsyncGate gate;
    std::mutex mutex;
    std::set<std::string> reservations;
    std::vector<TaskIdentity> dispatched;
    SchedulingWorker worker{{"127.0.0.1",1},"instance","generation",3};
    worker.task_protocol=WorkerInventory{}.task_protocol;
    std::atomic<bool> admit{false};
    SchedulingHooks ledger;
    ledger.discover = [&] { return std::vector<SchedulingWorker>{worker}; };
    ledger.valid = [](const auto &) { return true; };
    ledger.accept = [](const auto &, const auto &publish) { publish(); return true; };
    ledger.finish_query = [](const auto &, const auto &, bool) {};
    ledger.reserve = [&](const auto &, const TaskIdentity &id) {
        std::lock_guard<std::mutex> lock(mutex);
        if (reservations.size() >= 3) return false;
        reservations.insert(remote_task_key(id)); dispatched.push_back(id); return true;
    };
    ledger.release = [&](const auto &, const TaskIdentity &id) {
        std::lock_guard<std::mutex> lock(mutex); reservations.erase(remote_task_key(id));
    };
    ledger.resource_domain = &reservations;
    ledger.offers = [&] {
        std::lock_guard<std::mutex> lock(mutex);
        return std::vector<SchedulingCandidate>{{worker,admit.load(),static_cast<uint32_t>(reservations.size())}};
    };
    FifoTaskQueue fifo;
    const auto first = fifo.admit("older"), second = fifo.admit("younger");
    TaskSchedulerImpl owner;
    const auto create = [&](const std::string &id, uint64_t ticket) {
        auto backend = std::make_unique<AsyncBackend>(); backend->status_gate = &gate;
        NetworkSchedulingCallbacks callbacks;
        callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
        callbacks.check_cancelled = [] {};
        callbacks.submit_fenced = [](const auto &action) { action(); };
        callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{std::string(64, 'a')}; };
        callbacks.confirm_result = [](const auto &, const auto &, const auto &, const auto &) {
            return PreparedTaskResult{[] {}};
        };
        callbacks.event = [](const auto &) {};
        return owner.create_query(id,{},fifo.scheduling(ticket,ledger),lemo::test::with_dispatch(callbacks),std::move(backend));
    };
    std::shared_ptr<TaskSchedulerQuery> younger, older;
    struct Release { AsyncGate &gate; ~Release() { gate.open(); } } release{gate};
    younger = create("younger",second);
    auto younger_access = std::make_optional(younger->access_dag()); younger->initialize();
    younger->submit_tasks({0,1},{simulated_task("younger",0,0)});
    older = create("older",first);
    auto older_lock = older->lock_state(); older->initialize();
    older->submit_tasks({9,1},{simulated_task("older",9,0)});
    older->submit_tasks({2,1},{simulated_task("older",2,7),simulated_task("older",2,1),simulated_task("older",2,99)});
    older_lock.unlock();
    const auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(5);
    const auto ready = [&](const std::string &id, size_t count) {
        const auto state = "query \"" + id + "\" unprepared=0 preparing=0 ready=" + std::to_string(count) + " ";
        while (owner.diagnostics().find(state) == std::string::npos) {
            check(std::chrono::steady_clock::now() < deadline, "FIFO fixture Tasks did not become ready");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    };
    ready("older", 4);
    admit = true;
    lemo::test::observe_scheduler(*older);

    for (;;) {
        { std::lock_guard<std::mutex> lock(mutex); if (dispatched.size() == 3) break; }
        check(std::chrono::steady_clock::now()<deadline,"ordered TaskSet offers did not fill available slots");
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    younger_access.reset();
    ready("younger", 1);
    {
        std::lock_guard<std::mutex> lock(mutex);
        check(dispatched.size()==3 && std::all_of(dispatched.begin(),dispatched.end(),[](const auto &id) {
            return id.query_id=="older" && id.stage_id==2;
        }),"TaskSet FIFO lost query/Stage priority or oversubscribed capacity");
    }
    gate.open();
    // Preserve the completed mailbox while observing priority: completion
    // acknowledgement is a separate DAG handoff from placement ordering.
    for (;;) {
        { std::lock_guard<std::mutex> lock(mutex); if (dispatched.size()==5) break; }
        check(std::chrono::steady_clock::now()<deadline,"remaining TaskSets were not dispatched with completion pending");
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    size_t completions=0;
    while (completions<3) {
        for (const auto &event : lemo::test::observe_scheduler(*older)) { check(event.kind==TaskSetEventKind::Completed,"older TaskSet failed"); ++completions; }
        for (const auto &event : lemo::test::observe_scheduler(*younger)) { check(event.kind==TaskSetEventKind::Completed,"younger TaskSet failed"); ++completions; }
        check(std::chrono::steady_clock::now()<deadline,"remaining TaskSets did not consume released resources");
    }
    older->detach(); younger->detach();
    std::lock_guard<std::mutex> lock(mutex);
    check(dispatched.size()==5 && reservations.empty(),"TaskSet offers duplicated work or leaked capacity");
    check(dispatched[3].query_id=="older" && dispatched[3].stage_id==9 && dispatched[4].query_id=="younger",
        "completion mailbox let younger work overtake a ready older TaskSet");
}
void pending_offer_bound(const fs::path &root) {
    // A failed resource offer is one TaskSet decision, not one decision for
    // every pending partition on every control turn.
    std::atomic<size_t> decisions{0};
    size_t decisions_in_round = 0;
    SchedulingHooks hooks;
    hooks.place_offers = [&](auto &, size_t, const auto &id) -> std::optional<size_t> {
        ++decisions;check(id.task_id==0,"capacity rejection advanced across pending partitions");check(++decisions_in_round==1,"capacity rejection scanned pending Tasks in one round");return {};
    };
    hooks.task_set_pending=[&](uint32_t,uint64_t,size_t){decisions_in_round=0;};
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.check_cancelled = [] {};
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{}; };
    callbacks.confirm_result = [](const auto &, const auto &, const auto &, const auto &) { return PreparedTaskResult{ {}}; };
    callbacks.event = [](const auto &) {};
    DispatchPipelineLimits limits; limits.preparation_threads = 1;
    TaskSchedulerImpl query_owner(limits); auto query_context = query_owner.create_query("pending",{},hooks,lemo::test::with_dispatch(callbacks),std::make_unique<AsyncBackend>()); auto &query = *query_context;
    query.initialize();
    std::vector<RemoteTask> tasks;
    for (uint32_t i=0;i<2000;++i) tasks.push_back(simulated_task("pending",4,i));
    query.submit_tasks({4,1},std::move(tasks));
    for (size_t i=0;i<3;++i) check(lemo::test::observe_scheduler(query).empty(),"unadmitted TaskSet emitted completion");
    {auto lock=query.lock_state();check(decisions>0 && query.attempts().empty(),"capacity rejection created Attempts or did not run");}
    query.detach();
}
void global_progress(const fs::path &root, int mode, bool cancel_first=false) {
    TaskSchedulerImpl scheduler;
    AsyncGate a,b;
    struct OpenOnExit { AsyncGate &a,&b; ~OpenOnExit(){a.open();b.open();} };
    std::mutex ledger_mutex, events_mutex;
    std::set<std::string> reserved;
    std::set<std::thread::id> event_threads;
    size_t maximum=0;
    std::atomic<bool> selected_a{false},selected_b{false},selected_c{false},cancelled{false};
    SchedulingWorker worker{{"127.0.0.1",1},"instance","generation",3};
    worker.task_protocol=WorkerInventory{}.task_protocol;
    SchedulingHooks ledger;
    ledger.discover=[&]{return std::vector<SchedulingWorker>{worker};};
    ledger.valid=[](const auto &){return true;};
    ledger.can_reserve=[&](const auto &,const TaskIdentity &id){
        std::lock_guard<std::mutex> lock(ledger_mutex);return reserved.count(remote_task_key(id)) || reserved.size()<3;
    };
    ledger.reserve=[&](const auto &,const TaskIdentity &id){
        std::lock_guard<std::mutex> lock(ledger_mutex);
        if(!reserved.count(remote_task_key(id)) && reserved.size()>=3)return false;
        reserved.insert(remote_task_key(id));maximum=std::max(maximum,reserved.size());return true;
    };
    ledger.release=[&](const auto &,const TaskIdentity &id){std::lock_guard<std::mutex> lock(ledger_mutex);reserved.erase(remote_task_key(id));};
    ledger.accept=[&](const auto &,const auto &publish){std::lock_guard<std::mutex> lock(ledger_mutex);publish();return true;};
    ledger.finish_query=[](const auto &,const auto &,bool){};
    FifoTaskQueue fifo;
    const auto create=[&](const std::string &id, std::atomic<bool> &selected, AsyncGate *prepare,
        AsyncGate *submit, AsyncGate *status, AsyncGate *result, bool cancellable) {
        auto backend=std::make_unique<AsyncBackend>();backend->submit_gate=submit;backend->status_gate=status;
        NetworkSchedulingCallbacks callbacks;
        callbacks.check_cancelled=[&,cancellable]{if(cancellable && cancelled.load())throw Cancelled();};
        callbacks.submit_fenced=[&,cancellable](const auto &action){if(cancellable && cancelled.load())throw Cancelled();action();};
        callbacks.prepare_task=[prepare](RemoteTask task){
            if(prepare)prepare->wait();
            return make_remote_task_snapshot(std::move(task));
        };
        callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{std::string(64, 'a')}; };
        callbacks.confirm_result = [&,result](const auto &,const auto &,const auto &, const auto &) {
            if(result)result->wait();
            return PreparedTaskResult{[&selected]{selected.store(true);}};
        };
        callbacks.event=[&](const auto &){std::lock_guard<std::mutex> lock(events_mutex);event_threads.insert(std::this_thread::get_id());};
        const auto ticket=fifo.admit(id);
        auto query=scheduler.create_query(id,{},fifo.scheduling(ticket,ledger),lemo::test::with_dispatch(callbacks),std::move(backend));
        query->initialize();
        query->submit_tasks({1,1},{simulated_task(id,1,0)});
        return query;
    };
    const auto wait=[&](const auto &predicate){
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while(!predicate()) {
            check(std::chrono::steady_clock::now()<deadline,"global scheduler failed to advance an independent query");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    };
    auto first=create("first",selected_a,mode==1?&a:nullptr,mode==0?&a:nullptr,nullptr,mode==2?&a:nullptr,true);
    auto second=create("second",selected_b,nullptr,nullptr,mode?&b:nullptr,mode?nullptr:&b,false);
    OpenOnExit release{a,b};
    wait([&]{return a.entered.load() && b.entered.load();});
    if(cancel_first)cancelled.store(true);
    auto third=create("third",selected_c,nullptr,nullptr,nullptr,nullptr,false);
    wait([&]{return selected_c.load();}); // No caller has polled any context.
    check(!selected_a.load() && !selected_b.load(),"test gate did not retain both earlier queries");
    auto completion=lemo::test::observe_scheduler(*third);
    check(completion.size()==1 && completion[0].kind==TaskSetEventKind::Completed &&
        completion[0].results[0].identity.query_id=="third", "query mailboxes crossed identities");
    {
        std::lock_guard<std::mutex> lock(events_mutex);
        check(event_threads.size()==1 && !event_threads.count(std::this_thread::get_id()),"TaskSet mutations were not owned by one master control thread");
    }
    a.open();b.open();
    wait([&]{return selected_b.load() && (cancel_first || selected_a.load());});
    if(cancel_first) {
        bool seen=false;try{lemo::test::observe_scheduler(*first);}catch(const Cancelled &){seen=true;}
        check(seen && !selected_a.load(),"cancelled query selected a delayed result");
        first->abandon(true);
    } else check(lemo::test::observe_scheduler(*first).size()==1,"first query lost completion");
    check(lemo::test::observe_scheduler(*second).size()==1,"second query lost completion");
    first->detach();second->detach();third->detach();
    // A cancelled blocked submit has unknown remote termination; only explicit
    // close acknowledgement can release its reservation.
    if(cancel_first) {check(first->close_query(0),"query close not confirmed");ledger.release(worker,{"first",1,0,0});}
    {std::lock_guard<std::mutex> lock(ledger_mutex);check(maximum<=3 && reserved.empty(),"global queries oversubscribed or leaked confirmed reservations");}
}
class DelayedValidationBackend final : public AsyncBackend {
public:
    AsyncGate &gate;
    explicit DelayedValidationBackend(AsyncGate &value) : gate(value) {}
    RemoteStatus status(size_t worker, const TaskIdentity &id) override {
        if(!id.attempt_id && id.task_id==1) {
            if(!gate.entered.load())return {"running",1,{},{},{}};
            return {"fetch_failed",1,TaskFailure{TaskFailureCategory::Fetch,"test sibling input loss",0,{}},{},{}};
        }
        return AsyncBackend::status(worker,id);
    }
};
void delayed_stage_validation(const fs::path &root, bool delay_read = false) {
    TaskSchedulerImpl scheduler;
    AsyncGate gate;
    std::atomic<uint32_t> expected_attempt{0};
    std::vector<TaskIdentity> selected;
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled=[]{};
    callbacks.submit_fenced=[](const auto &action){action();};
    callbacks.event=[](const auto &){};
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{std::string(64, 'a')}; };
    callbacks.confirm_result = [&](const RemoteTask &task,const auto &,const auto &, const auto &) {
        if(task.spec.identity.task_id==0 && task.spec.identity.attempt_id==0)gate.wait();
        return PreparedTaskResult{[&,id=task.spec.identity]{selected.push_back(id);}};
    };
    if (delay_read) {
        callbacks.read_result = [&](const RemoteTask &task, const auto &, const auto &) {
            check(task.spec.identity.attempt_id == expected_attempt, "result read received stale Attempt identity");
            if (task.spec.identity.task_id == 0 && task.spec.identity.attempt_id == 0) gate.wait();
            return std::vector<std::string>{std::string(64, 'a')};
        };
        callbacks.confirm_result = [&](const RemoteTask &task, const auto &, const auto &, const auto &) {
            check(task.spec.identity.attempt_id == 1, "retired pure read entered stateful confirmation");
            return PreparedTaskResult{ [&, id = task.spec.identity] { selected.push_back(id); }};
        };
    }
    auto query=scheduler.create_query("delayed",{}, {},lemo::test::with_dispatch(callbacks),std::make_unique<DelayedValidationBackend>(gate));
    struct Release { AsyncGate &gate; ~Release(){gate.open();} } release{gate};
    query->initialize();
    auto tasks=[] {return std::vector<RemoteTask>{simulated_task("delayed",1,0),simulated_task("delayed",1,1)};};
    query->submit_tasks({1,1},tasks());
    const auto next=[&] {
        std::vector<TaskSetEvent> events;
        for(unsigned i=0;i<300 && events.empty();++i)events=lemo::test::observe_scheduler(*query);
        check(events.size()==1,"delayed validation event missing");return events.front();
    };
    const auto failed=next();
    check(gate.entered.load() && failed.kind==TaskSetEventKind::FetchFailed,"sibling failure did not retire blocked validation");
    expected_attempt.store(1);
    query->submit_tasks({1,2},tasks());
    if (!delay_read) gate.open();
    const auto done=next();
    gate.open();
    check(done.kind==TaskSetEventKind::Completed && done.execution.round==2 && selected.size()==2,
        "new Stage Attempt did not complete after old validation retired");
    for(const auto &id:selected)check(id.attempt_id==1,"old Stage validation selected a late output");
    query->detach();
}
class PushedStatusBackend final : public AsyncBackend {
public:
    std::atomic<unsigned> submits{0},reads{0},cancels{0};
    std::mutex reply_mutex;
    std::map<std::string,RemoteStatus> replies;
    PushedStatusBackend() {nodes[0].task_status_updates=true; nodes[0].task_protocol=WorkerInventory{}.task_protocol;}
    void submit(size_t,const RemoteTask &) override {++submits;}
    void cancel(size_t,const TaskIdentity &) override {++cancels;}
    RemoteStatus status(size_t worker,const TaskIdentity &id) override {
        ++reads;std::lock_guard<std::mutex> lock(reply_mutex);
        const auto found=replies.find(remote_task_key(id));
        return found==replies.end()?AsyncBackend::status(worker,id):found->second;
    }
};
void sparse_task_events(const fs::path &root) {
    constexpr uint32_t count = 512;
    TaskSchedulerImpl owner;
    auto backend = std::make_unique<PushedStatusBackend>();
    auto *remote = backend.get(); remote->nodes[0].slots = count;
    std::atomic<uint64_t> checks{0}, selected{0};
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.check_cancelled = [&] { ++checks; };
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.event = [](const auto &) {};
    callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{std::string(64, 'a')}; };
    callbacks.confirm_result = [&](const auto &, const auto &, const auto &, const auto &) {
        return PreparedTaskResult{ [&] { ++selected; }};
    };
    NetworkOptions options; options.task_timeout_ms = 0; options.admission_timeout_ms = 0;
    auto query = owner.create_query("sparse-events", options, {},lemo::test::with_dispatch(callbacks), std::move(backend));
    query->initialize();
    std::vector<RemoteTask> tasks;
    for (uint32_t i = 0; i < count; ++i) tasks.push_back(simulated_task("sparse-events", 1, i));
    query->submit_tasks({1, 1}, std::move(tasks));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(8);
    const auto wait = [&](const auto &predicate) {
        while (!predicate()) {
            check(std::chrono::steady_clock::now() < deadline, "sparse event fixture did not progress");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    };
    wait([&] {
        auto lock = query->lock_state();
        return query->attempts().size() == count && std::all_of(query->attempts().begin(), query->attempts().end(),
            [](const auto &attempt) { return attempt.state == "running"; });
    });
    const auto before = checks.load();
    const auto before_work = query->work_stats().task_steps;
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    const auto idle_checks = checks.load() - before;
    const auto idle_steps = query->work_stats().task_steps - before_work;
    check(idle_steps < 64, "unchanged running tasks were scanned instead of waiting for events");
    check(remote->reads == 0 && selected == 0, "idle push tasks were polled or selected");
    const auto worker = remote->nodes[0].descriptor();
    owner.status_updates(worker, {{1, {"sparse-events", 1, 317, 0}, "succeeded"}});
    wait([&] { return selected == 1; });
    check(remote->reads == 1, "one notice read unrelated task results");
    std::vector<TaskStatusUpdate> flood;
    for (uint32_t i = 0; i < count; ++i) flood.push_back({i + 2, {"sparse-events", 1, i, 0}, "succeeded"});
    owner.status_updates(worker, flood);
    wait([&] { return selected == count; });
    wait([&] { return !lemo::test::observe_scheduler(*query).empty(); });
    check(remote->reads == count && remote->submits == count, "completion flood duplicated or lost an Attempt");
    check(query->work_stats().maximum_turn_steps <= 256, "query exceeded per-turn work budget");
    std::cout << "Sparse events " << count << " running tasks/50ms: " << idle_checks << " cancellation checks, " << idle_steps << " task steps\n";
    query->detach();
}
void event_deadlines(const fs::path &root, bool admission, bool disabled = false, bool disable_other = false) {
    TaskSchedulerImpl owner;
    auto backend = std::make_unique<PushedStatusBackend>(); auto *remote = backend.get();
    if (admission) remote->nodes[0].slots = 0;
    const auto worker = remote->nodes[0].descriptor();
    std::atomic<unsigned> releases{0};
    SchedulingHooks ledger;
    ledger.discover = [worker] { return std::vector<SchedulingWorker>{worker}; };
    ledger.reserve = [](const auto &, const auto &) { return true; };
    ledger.release = [&](const auto &, const auto &) { ++releases; };
    ledger.valid = [](const auto &) { return true; };
    ledger.accept = [](const auto &, const auto &publish) { publish(); return true; };
    ledger.finish_query = [](const auto &, const auto &, bool) {};
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.check_cancelled = [] {};
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.event = [](const auto &) {};
    callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{std::string(64, 'a')}; };
    callbacks.confirm_result = [disabled](const auto &, const auto &, const auto &, const auto &) { if (disabled) return PreparedTaskResult{ [] {} }; throw std::runtime_error("deadline selected output"); return PreparedTaskResult{ {}}; };
    NetworkOptions options; options.max_attempts = 1;
    options.admission_timeout_ms = admission ? 40 : 1000; options.task_timeout_ms = 40;
    if (disabled) {
        options.task_timeout_ms = admission ? 40 : 0;
        options.admission_timeout_ms = admission ? 0 : 40;
        options.rpc_timeout_ms = 1;
    }
    if (disable_other) {
        if (admission) options.task_timeout_ms = 0;
        else options.admission_timeout_ms = 0;
    }
    const auto name = admission ? "admission-deadline" : "notice-deadline";
    auto query = owner.create_query(name, options, ledger,lemo::test::with_dispatch(callbacks), std::move(backend));
    query->initialize(); query->submit_tasks({1, 1}, {simulated_task(name, 1, 91)});
    if (disabled) {
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(3);
        if (!admission) while (remote->submits != 1) {
            check(std::chrono::steady_clock::now() < until, "unbounded Task did not submit");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        const auto steps = query->work_stats().task_steps;
        std::this_thread::sleep_for(std::chrono::milliseconds(120));
        check(query->poll().empty(), "disabled fixed bound expired healthy work");
        check(query->work_stats().task_steps - steps < 32, "unbounded deadline spun the scheduler");
        if (!admission) {
            owner.status_updates(worker, {{1, {name, 1, 91, 0}, "succeeded"}});
            std::vector<TaskSetEvent> events;
            while (events.empty()) {
                check(std::chrono::steady_clock::now() < until, "unbounded Task completion was lost");
                events = query->poll();
            }
            check(events.size()==1 && events[0].kind==TaskSetEventKind::Completed && remote->submits==1,
                "unbounded Task changed completion or retried");
        } else check(remote->submits==0, "unavailable capacity admitted a Task");
        query->detach(); return;
    }
    bool expired = false;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (!expired) {
        check(std::chrono::steady_clock::now() < deadline, "deadline queue lost wakeup");
        try {
            const auto events = lemo::test::observe_scheduler(*query);
            if (!events.empty()) {
                check(!admission && events.size() == 1 && events[0].kind == TaskSetEventKind::Failed &&
                    events[0].reason.kind == TaskFailureKind::ExecutorLost, "missing notice changed timeout classification");
                expired = true;
            }
        } catch (const std::runtime_error &error) {
            check(admission && std::string(error.what()).find("cluster capacity wait deadline exceeded") != std::string::npos,
                "admission timer changed failure classification");
            expired = true;
        }
    }
    check(remote->submits == (admission ? 0u : 1u) && remote->reads == 0 && releases == 0,
        "deadline polled push task, replayed submit or released unknown execution");
    owner.status_updates(worker, {{1, {name, 1, 91, 0}, "succeeded"}});
    query->detach();
    check(remote->cancels == (admission ? 0u : 1u) && remote->reads == 0 && releases == 0,
        "timeout did not retire precisely the submitted attempt or accepted a late result");
    unsigned closes = 0;
    query->close_queries(query->cleanup_workers(), [&](const auto &target, bool closed, std::exception_ptr error) {
        check(!error && closed && target.registration == worker.registration && target.incarnation == worker.incarnation,
            "timeout lost the original Worker registration before close");
        ++closes;
    });
    check(closes == (admission ? 0u : 1u), "timeout retained a foreign or missing cleanup owner");
}
void indexed_status_queries(const fs::path &root) {
    TaskSchedulerImpl owner;
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.check_cancelled = [] {};
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.event = [](const auto &) {};
    callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{std::string(64, 'a')}; };
    callbacks.confirm_result = [](const auto &, const auto &, const auto &, const auto &) {
        return PreparedTaskResult{ [] {}};
    };
    std::vector<std::shared_ptr<TaskSchedulerQuery>> queries;
    std::vector<PushedStatusBackend *> backends;
    for (const auto &name : {"indexed-a", "indexed-b"}) {
        auto backend = std::make_unique<PushedStatusBackend>();
        backends.push_back(backend.get());
        queries.push_back(owner.create_query(name, {}, {},lemo::test::with_dispatch(callbacks), std::move(backend)));
        queries.back()->initialize();
        queries.back()->submit_tasks({1, 1}, {simulated_task(name, 1, 777)});
    }
    rejects([&] { owner.create_query("indexed-a", {}, {},lemo::test::with_dispatch(callbacks), std::make_unique<PushedStatusBackend>()); });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (backends[0]->submits != 1 || backends[1]->submits != 1) {
        check(std::chrono::steady_clock::now() < deadline, "indexed queries did not dispatch");
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    const auto worker = backends[0]->nodes[0].descriptor();
    owner.status_updates(worker, {{1, {"indexed-b", 1, 777, 0}, "succeeded"},
        {2, {"absent-query", 1, 777, 0}, "succeeded"}, {3, {"indexed-a", 1, 777, 0}, "running"}});
    while (lemo::test::observe_scheduler(*queries[1]).empty())
        check(std::chrono::steady_clock::now() < deadline, "indexed completion routed to wrong query");
    check(backends[1]->reads == 1 && backends[0]->reads == 0 && lemo::test::observe_scheduler(*queries[0]).empty(), "mixed batch crossed query identities");
    owner.status_updates(worker, {{4, {"indexed-a", 1, 777, 0}, "succeeded"}});
    while (lemo::test::observe_scheduler(*queries[0]).empty())
        check(std::chrono::steady_clock::now() < deadline, "indexed first query lost its completion");
    for (auto &query : queries) query->detach();
}
void pushed_task_status(const fs::path &root) {
    const TaskStatusUpdate sample{1,{"push-status",1,0,0},"running"};
    validate_task_status_updates({});
    validate_task_status_updates(std::vector<TaskStatusUpdate>(64,sample));
    rejects([&]{validate_task_status_updates(std::vector<TaskStatusUpdate>(65,sample));});
    auto invalid=sample;invalid.sequence=0;
    rejects([&]{validate_task_status_updates({invalid});});
    invalid=sample;invalid.state="unknown";
    rejects([&]{validate_task_status_updates({invalid});});
    for(const auto &query:{std::string{},std::string(81,'q'),std::string("q\0x",3)}) {
        invalid=sample;invalid.identity.query_id=query;
        rejects([&]{validate_task_status_updates({invalid});});
    }
    wire::TaskStatusUpdatesRequest request;
    *request.add_updates()=protobuf::to_wire(sample);
    wire::TaskStatusUpdatesRequest decoded;
    check(decoded.ParseFromString(request.SerializeAsString()) && decoded.updates_size()==1,"task status protobuf roundtrip");
    const auto restored=protobuf::from_wire(decoded.updates(0));
    validate_task_status_updates({restored});
    check(restored.identity==sample.identity && restored.sequence==sample.sequence && restored.state==sample.state,
        "task status protobuf lost notice fields");
    TaskSchedulerImpl owner;auto backend=std::make_unique<PushedStatusBackend>();auto *remote=backend.get();
    std::atomic<unsigned> selected{0},released{0};
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.check_cancelled=[]{};callbacks.submit_fenced=[](const auto &action){action();};callbacks.event=[](const auto &attempt){
        std::cerr<<"push fixture "<<task_name(attempt.identity)<<' '<<attempt.state<<' '<<attempt.detail<<'\n';
    };
    callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{std::string(64, 'a')}; };
    callbacks.confirm_result = [&](const auto &,const auto &,const auto &, const auto &) {return PreparedTaskResult{[&]{++selected;}};};
    SchedulingHooks ledger;ledger.release=[&](const auto &,const auto &){++released;};
    NetworkOptions options;options.task_timeout_ms=3000;
    auto query=owner.create_query("push-status",options,ledger,lemo::test::with_dispatch(callbacks),std::move(backend));query->initialize();
    const char *phase="initial dispatch";
    const auto wait=[&](const auto &predicate) {
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        while(!predicate()){
            if(std::chrono::steady_clock::now()>=deadline)throw std::runtime_error(std::string("pushed status deadline: ")+phase+" submits="+std::to_string(remote->submits.load())+" reads="+std::to_string(remote->reads.load())+" released="+std::to_string(released.load()));
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    };
    const auto event=[&] {
        std::vector<TaskSetEvent> events;wait([&]{events=lemo::test::observe_scheduler(*query);return !events.empty();});check(events.size()==1,"duplicate pushed completion");return events[0];
    };
    const auto task=[](uint32_t stage,uint32_t id){return simulated_task("push-status",stage,17 + id * 100);};
    SchedulingWorker worker;
    {auto lock=query->lock_state();worker=remote->nodes[0].descriptor();}
    query->submit_tasks({1,1},{task(1,0),task(1,1)});wait([&]{return remote->submits==2;});
    auto stale=worker;stale.registration="old-generation";
    owner.status_updates(stale,{{10,task(1,0).spec.identity,"succeeded"}});
    auto future=task(1,0).spec.identity;future.attempt_id=1;
    owner.status_updates(worker,{{11,future,"succeeded"},{12,{"unknown",1,0,0},"succeeded"}});
    owner.status_updates(worker,{{1,task(1,0).spec.identity,"running"},{2,task(1,1).spec.identity,"running"}});
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    check(remote->reads==0 && selected==0 && released==0,"running/stale notifications polled or released work");
    {auto lock=query->lock_state();
        const std::vector<TaskStatusUpdate> terminal{{3,task(1,0).spec.identity,"succeeded"},{4,task(1,1).spec.identity,"succeeded"}};
        auto posted=std::async(std::launch::async,[&]{owner.status_updates(worker,terminal);});
        const bool independent=posted.wait_for(std::chrono::seconds(1))==std::future_status::ready;
        lock.unlock();posted.get();
        check(independent,"status mailbox waited for the query state lock");
        lock.lock();
        owner.status_updates(worker,terminal);owner.status_updates(worker,terminal);
        owner.status_updates(worker,{{5,task(1,0).spec.identity,"running"}});
    }
    phase="terminal completion";check(event().kind==TaskSetEventKind::Completed && remote->reads==2 && selected==2 && released==2,"terminal notification did not fetch/select exactly once");
    owner.status_updates(worker,{{6,task(1,0).spec.identity,"succeeded"}});
    check(lemo::test::observe_scheduler(*query).empty() && remote->reads==2,"late finished notification recreated a TaskSet");

    phase="failure dispatch";query->submit_tasks({2,1},{task(2,0),task(2,1)});wait([&]{return remote->submits==4;});
    {std::lock_guard<std::mutex> lock(remote->reply_mutex);remote->replies[remote_task_key(task(2,0).spec.identity)]={"fetch_failed",1,TaskFailure{TaskFailureCategory::Fetch,"fixture missing input",0,{}},{},{}};}
    owner.status_updates(worker,{{7,task(2,0).spec.identity,"fetch_failed"}});
    phase="fetch failure";check(event().kind==TaskSetEventKind::FetchFailed,"pushed fetch failure lost Stage semantics");
    wait([&]{return remote->cancels==1;});
    owner.status_updates(worker,{{8,task(2,1).spec.identity,"running"}});
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    check(released==3 && remote->reads==3 && remote->cancels==1,"retirement polled or released before terminal confirmation");
    owner.status_updates(worker,{{9,task(2,1).spec.identity,"succeeded"}});
    phase="retirement confirmation";wait([&]{return released==4;});check(selected==2 && lemo::test::observe_scheduler(*query).empty(),"retired late success reached selection");

    phase="loss dispatch";query->submit_tasks({3,1},{task(3,0)});wait([&]{return remote->submits==5;});
    SchedulingWorker replacement;
    {auto lock=query->lock_state();remote->nodes[0].alive=false;remote->nodes[0].outputs_lost=true;
        auto next=remote->nodes[0];next.alive=true;next.outputs_lost=false;next.incarnation="replacement";next.registration="new-generation";
        remote->nodes.push_back(next);replacement=next.descriptor();}
    phase="loss retry";wait([&]{lemo::test::observe_scheduler(*query);query->take_worker_losses();return remote->submits==6;});
    auto retry=task(3,0).spec.identity;retry.attempt_id=1;
    owner.status_updates(worker,{{10,task(3,0).spec.identity,"succeeded"},{11,retry,"succeeded"}});
    check(remote->reads==3 && released==4,"expired sender freed unknown work or completed replacement Attempt");
    owner.status_updates(replacement,{{1,retry,"succeeded"}});
    const auto done=event();check(done.kind==TaskSetEventKind::Completed && done.results[0].identity.attempt_id==1 && remote->reads==4 && released==5,"replacement notification lost Attempt fence");
    phase="permanent task failure";query->submit_tasks({4,1},{task(4,0)});wait([&]{return remote->submits==7;});
    {std::lock_guard<std::mutex> lock(remote->reply_mutex);remote->replies[remote_task_key(task(4,0).spec.identity)]={"failed",1,TaskFailure{TaskFailureCategory::Execution,"fixture SQL error",{},EngineDiagnostic{"duckdb","v2.0.0",EngineErrorPhase::Fetch,2}},{},{}};}
    owner.status_updates(replacement,{{2,task(4,0).spec.identity,"failed"}});
    const auto failed=event();check(failed.kind==TaskSetEventKind::Failed && failed.reason.kind==TaskFailureKind::TaskError && remote->reads==5 && released==6,"pushed TaskError changed retry/resource classification");
    check(failed.failure && failed.failure->engine && failed.failure->engine->code==2 &&
        failed.failure->category==TaskFailureCategory::Execution,"master discarded structured task failure");
    {
        auto lock=query->lock_state();
        const auto &attempts=query->attempts();
        const auto found=std::find_if(attempts.begin(),attempts.end(),[&](const auto &attempt) {
            return attempt.identity==task(4,0).spec.identity;
        });
        check(found!=attempts.end() && found->failure && found->failure->engine && found->failure->engine->code==2,
            "master attempt history lost engine diagnostic");
    }
    phase="terminal cancellation";query->submit_tasks({5,1},{task(5,0)});wait([&]{return remote->submits==8;});
    {std::lock_guard<std::mutex> lock(remote->reply_mutex);remote->replies[remote_task_key(task(5,0).spec.identity)]={"cancelled",1,{}, {},"fixture cancellation"};}
    owner.status_updates(replacement,{{3,task(5,0).spec.identity,"cancelled"}});
    const auto cancelled=event();check(cancelled.kind==TaskSetEventKind::Failed && cancelled.reason.kind==TaskFailureKind::Cancelled && remote->reads==6 && released==7,"pushed cancellation changed Task failure semantics");
    phase="contradictory terminal notice";query->submit_tasks({6,1},{task(6,0)});wait([&]{return remote->submits==9;});
    {std::lock_guard<std::mutex> lock(remote->reply_mutex);remote->replies[remote_task_key(task(6,0).spec.identity)]={"running",1,{},{},{}};}
    owner.status_updates(replacement,{{4,task(6,0).spec.identity,"succeeded"}});
    bool contradicted=false;
    try {wait([&]{lemo::test::observe_scheduler(*query);return false;});}
    catch(const std::exception &error){contradicted=std::string(error.what()).find("terminal status notice/result mismatch")!=std::string::npos;}
    check(contradicted && remote->reads==7 && remote->submits==9 && released==7,"contradictory notice was replayed or freed unknown work");
    bool backpressured=false;size_t posted=0;
    {auto lock=query->lock_state();
        for(;posted<8192;++posted)try {
            owner.status_updates(replacement,{{1,{"push-status",100,static_cast<uint32_t>(posted),0},"running"}});
        } catch(const WorkerBusy &) {backpressured=true;break;}
    }
    check(backpressured && posted<=4096,"status mailbox grew without bounded retryable backpressure");
    query->detach();owner.status_updates(replacement,{{2,retry,"succeeded"}});
}
void detached_status_progress() {
    TaskSchedulerImpl owner;AsyncGate gate;
    std::atomic<bool> armed{false},detaching{false};
    std::atomic<unsigned> selected{0};
    auto backend=std::make_unique<AsyncBackend>();backend->submit_gate=&gate;
    backend->nodes[0].task_status_updates=true;
    NetworkSchedulingCallbacks callbacks;
    callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
    callbacks.check_cancelled=[]{};callbacks.submit_fenced=[](const auto &action){action();};callbacks.event=[](const auto &){};
    callbacks.read_result=[](const auto &,const auto &,const auto &){return std::vector<std::string>{std::string(64,'a')};};
    callbacks.confirm_result=[&](const auto &,const auto &,const auto &,const auto &){return PreparedTaskResult{[&]{++selected;}};};
    SchedulingHooks hooks;
    hooks.task_set_pending=[&](auto,auto,size_t pending){if(armed && !pending)detaching=true;};
    auto first=owner.create_query("detached-status",{},hooks,lemo::test::with_dispatch(callbacks),std::move(backend));first->initialize();
    struct Release {AsyncGate &gate;~Release(){gate.open();}} release{gate};
    first->submit_tasks({1,1},{simulated_task("detached-status",1,0)});
    const auto wait=[&](const auto &ready){const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        while(!ready()){check(std::chrono::steady_clock::now()<until,"detach fixture gate deadline");std::this_thread::sleep_for(std::chrono::milliseconds(1));}};
    wait([&]{return gate.entered.load();});first->abandon(true);armed=true;
    auto closing=std::async(std::launch::async,[&]{first->detach();});
    // Every possible exit below opens the gate before joining blocked futures.
    bool announced=false;
    for(unsigned i=0;i<3000 && !(announced=detaching.load());++i)std::this_thread::sleep_for(std::chrono::milliseconds(1));
    auto other_backend=std::make_unique<PushedStatusBackend>();auto *other=other_backend.get();
    const auto worker=other->nodes[0].descriptor();
    auto second=owner.create_query("live-status",{}, {},lemo::test::with_dispatch(callbacks),std::move(other_backend));second->initialize();
    second->submit_tasks({1,1},{simulated_task("live-status",1,0)});
    const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(3);
    while(!other->submits && std::chrono::steady_clock::now()<until)std::this_thread::sleep_for(std::chrono::milliseconds(1));
    auto notices=std::async(std::launch::async,[&]{owner.status_updates(worker,
        {{1,{"detached-status",1,0,0},"running"},{1,{"live-status",1,0,0},"succeeded"}});});
    const bool acknowledged=notices.wait_for(std::chrono::seconds(1))==std::future_status::ready;
    bool completed=false,unlocked=false;
    auto state_probe=std::async(std::launch::async,[&]{auto lock=first->lock_state();});
    unlocked=state_probe.wait_for(std::chrono::seconds(1))==std::future_status::ready;
    if(acknowledged)for(unsigned i=0;i<100 && !completed;++i)completed=!lemo::test::observe_scheduler(*second).empty();
    const bool waiting=closing.wait_for(std::chrono::milliseconds(0))==std::future_status::timeout;
    gate.open();notices.get();state_probe.get();closing.get();
    check(announced && acknowledged && unlocked && completed && waiting && selected==1,
        "detached I/O blocked status delivery, sibling progress, or callback fencing");
    first->detach();second->detach();
}

void busy_admission_rpc(const fs::path &root) {
    NetworkServer first({"127.0.0.1",0},"127.0.0.1",root/"a"),second({"127.0.0.1",0},"127.0.0.1",root/"b");
    std::atomic<unsigned> rejected{0},accepted{0},released{0};
    const auto task=simulated_task("busy-rpc",1,0);
    NativeWorkerFixture a(first,[&](uint8_t command,const std::string &) -> RpcResponse {
        if(command==worker_rpc::submit_command){++rejected;return {3,"test definite Busy"};}
        return {1,"unexpected first Worker command"};
    });
    NativeWorkerFixture b(second,[&](uint8_t command,const std::string &payload) -> RpcResponse {
        if(command==worker_rpc::submit_command) {
            std::istringstream input(payload);std::string incarnation;input>>std::quoted(incarnation)>>std::ws;
            const auto received=decode_remote_task(std::string(std::istreambuf_iterator<char>(input),{}));
            check(received.spec.identity==task.spec.identity && received.registration=="rpc-b","RPC re-selection changed pending identity/session");
            ++accepted;return {0,"accepted"};
        }
        if(command==worker_rpc::status_command) {
            ResultManifest result{task.spec.identity,{{0,fs::path("/objects")/(remote_task_key(task.spec.identity)+"-port-0-part-0"),1,100}}};
            std::ostringstream output;output<<"succeeded 1 "<<std::quoted("")<<' '<<std::quoted(encode_result_manifest(result));return {0,output.str()};
        }
        return {1,"unexpected second Worker command"};
    });
    first.start();second.start();
    std::vector<SchedulingWorker> workers{{first.endpoint(),first.incarnation(),"rpc-a",1,false,WorkerInventory{}.task_protocol},
        {second.endpoint(),second.incarnation(),"rpc-b",1,false,WorkerInventory{}.task_protocol}};
    std::mutex mutex;std::map<std::string,std::string> ledger;
    SchedulingHooks resources;resources.resource_domain=&ledger;
    resources.discover=[&]{return workers;};resources.valid=[](const auto &){return true;};
    resources.accept=[](const auto &,const auto &apply){apply();return true;};resources.finish_query=[](const auto &,const auto &,bool){};
    resources.reserve=[&](const auto &worker,const auto &identity) {
        std::lock_guard<std::mutex> lock(mutex);return ledger.emplace(remote_task_key(identity),worker.endpoint.str()).second;
    };
    resources.release=[&](const auto &worker,const auto &identity) {
        std::lock_guard<std::mutex> lock(mutex);auto found=ledger.find(remote_task_key(identity));
        check(found!=ledger.end() && found->second==worker.endpoint.str(),"RPC release lost exact binding");
        ledger.erase(found);++released;
    };
    resources.offers=[&] {
        std::lock_guard<std::mutex> lock(mutex);std::vector<SchedulingCandidate> offers;
        for(const auto &worker:workers) {
            uint32_t occupied=0;for(const auto &entry:ledger)if(entry.second==worker.endpoint.str())++occupied;
            offers.push_back({worker,true,occupied});
        }
        return offers;
    };
    NetworkSchedulingCallbacks callbacks;callbacks.check_cancelled=[]{};
    callbacks.submit_fenced=[](const auto &send){send();};callbacks.acquire_dispatch=[] {return std::make_shared<int>(1);};
    callbacks.prepare_task=[](RemoteTask request){return make_remote_task_snapshot(std::move(request));};callbacks.event=[](const auto &){};
    callbacks.read_result=[](const auto &,const auto &,const auto &){return std::vector<std::string>{std::string(64,'a')};};
    callbacks.confirm_result=[](const auto &,const auto &,const auto &,const auto &){return PreparedTaskResult{[]{}};};
    NetworkOptions options;options.max_attempts=1;options.admission_timeout_ms=2000;
    TaskSchedulerImpl owner;auto query=owner.create_query("busy-rpc",options,resources,callbacks);
    query->initialize();query->submit_tasks({1,1},{task});
    bool completed=false;const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(3);
    while(!completed && std::chrono::steady_clock::now()<until)
        for(const auto &event:lemo::test::observe_scheduler(*query)){check(event.kind==TaskSetEventKind::Completed,"Busy RPC query failed");completed=true;}
    check(completed && rejected==1 && accepted==1 && released==2,"Busy RPC did not release and reselect exactly once");
    query->detach();check(ledger.empty(),"Busy RPC reservation leaked");
}
#include "control_scenario_groups.hpp"

int main(int argc,char **argv) {
    if (argc >= 3 && std::string(argv[1]) == "--group" && std::string(argv[2]) == "result-progress")
        return result_progress_probe(argc - 2, argv + 2);
    std::string group = "scheduling";
    if (argc == 2 && std::string(argv[1]) == "--task-status-only") group = "pushed-status";
    else if (argc == 3 && std::string(argv[1]) == "--group") group = argv[2];
    else if (argc != 1) { std::cerr << "expected --group scheduling|callbacks|status|recovery|pipeline|busy|result-cost|offer-alignment|dispatch-timing|batch-finalization|result-progress\n"; return 1; }
    if (group != "submit-unknown" && group != "events" && group != "scheduling" && group != "callbacks" && group != "status" && group != "recovery" && group != "pushed-status" && group != "pipeline" && group != "busy" && group != "result-cost" && group != "offer-alignment" && group != "dispatch-timing" && group != "batch-finalization") {
        std::cerr << "unknown control-plane group\n"; return 1;
    }
    const auto root = fs::temp_directory_path() / ("lemo-control-" + std::to_string(getpid()));
    try {
        fs::create_directories(root);
        run_control_group(root,group);
        fs::remove_all(root);
        std::cout << "PASS control-plane " << group << '\n';
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << " root=" << root << '\n'; return 1; }
}
