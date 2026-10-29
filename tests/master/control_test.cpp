#include "cspark/master/fifo_queue.hpp"
#include "cspark/master/dag_scheduler.hpp"
#include "cspark/common/cancellation.hpp"
#include "cspark/master/scheduling.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/master/stage_execution.hpp"
#include <filesystem>
#include <atomic>
#include <future>
#include <algorithm>
#include <iostream>
#include <set>
#include <thread>
#include <unistd.h>

using namespace cspark;
namespace fs = std::filesystem;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
template<class F> void rejects(F action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("invalid transition accepted");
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
    check(a.priority < b.priority, "query admission did not assign FIFO priorities");
    check(!reserve_worker({{worker,true,1}},0,two,b) && reservations.empty(), "admitted onto a locally occupied slot");
    check(!reserve_worker({{worker,false,0}},0,two,b) && reservations.empty(), "admitted onto an unavailable Worker");
    check(reserve_worker(candidates,0,one,a).has_value(), "first offer did not reserve");
    check(!reserve_worker(candidates,0,two,b) && reservations.size()==1, "global capacity bypassed");
    ledger.release(worker,one);
    queue.close(first); queue.close(first);
    check(!reserve_worker(candidates,0,retry,a), "closed query admitted work");
    check(reserve_worker(candidates,0,two,b).has_value(), "remaining query could not reserve");
    ledger.release(worker,two); queue.close(second);
    check(queue.describe() == "CSPARK_SCHEDULING 1 FIFO 0" && reservations.empty(), "queue did not converge");
}
void stages(const fs::path &root) {
    const auto plan = aggregate_plan({root / "source.parquet"}, 2);
    const auto order = validate_plan(plan);
    check(order.size() >= 2, "expected stage dependency fixture");
    const auto parent = order.front(), child = order.back();
    StageExecutionIdentity first;
    {
        StageExecutionState state(plan, "query");
        rejects([&] { state.begin(child, {}); });
        rejects([&] { state.begin(parent, {999999}); });
        first = state.begin(parent, {});
        rejects([&] { state.begin(parent, {}); });
        state.complete(first);
        for (size_t i = 1; i < order.size(); ++i) state.complete(state.begin(order[i], {}));
        state.invalidate(parent);
        const auto second = state.begin(parent, {});
        check(second.round > first.round, "stage round reused");
        rejects([&] { state.complete(first); });
        state.complete(second);
        state.invalidate(parent);
        const auto third = state.begin(parent, {});
        state.fail(third, true, "cancelled");
        rejects([&] { state.complete(third); });
    }
    {
        StageExecutionState restored(plan, "query");
        // Query lifetime owns the counters; a new owner does not restore old state.
        rejects([&] { restored.begin(child, {}); });
        const auto next = restored.begin(parent, {});
        check(next.round == 1 && !fs::exists(root / "stage-rounds"), "stage state was persisted or restored");
        restored.abort(true);
        rejects([&] { restored.complete(next); });
    }
}
// A deterministic backend: the slow independent branch cannot complete until
// the fast branch's child has launched. A serial Stage loop or wave barrier
// fails instead of passing due to favorable timing.
class GatedBackend final : public SchedulerBackend {
public:
    std::mutex mutex;
    std::vector<SchedulingNode> nodes{{{"127.0.0.1", 1}, "instance", true, 2}};
    std::set<uint32_t> launched, published, active;
    size_t maximum_active = 0;
    bool close_draining = false, close_unreachable = false;
    std::vector<std::pair<SchedulingWorker, std::string>> close_requests;
    bool fetch_failure = false, failure_seen = false, producer_recomputed = false, delay_shared_failure = true;
    void initialize(const std::vector<Endpoint> &, bool) override {}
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
        if (stage == 10) {
            if (!launched.count(20)) return {"running",1,{},{},{}};
            if (identity.attempt_id > 0) {
                check(active.count(20), "input repair drained an unrelated running branch");
                producer_recomputed = true;
            }
        }
        if (stage == 20 && (!launched.count(30) || (fetch_failure && !producer_recomputed))) return {"running", 1, {}, {}, {}};
        if (fetch_failure && stage == 35 && identity.attempt_id == 0 && delay_shared_failure && !producer_recomputed)
            return {"running",1,{},{},{}};
        if (fetch_failure && !delay_shared_failure && (stage == 30 || stage == 35) && identity.attempt_id == 0 &&
            (!launched.count(30) || !launched.count(35))) return {"running",1,{},{},{}};
        if (fetch_failure && (stage == 30 || stage == 35) && identity.attempt_id == 0) {
            failure_seen = true; active.erase(stage);
            return {"fetch_failed", 1, "test input loss", {}, 0};
        }
        active.erase(stage);
        ResultManifest result{identity, TaskOperation::ScanProject,
            {{0, fs::path("/objects") / (remote_task_key(identity) + "-part-0"), 1, 100}}};
        return {"succeeded", 1, {}, result, {}};
    }
    void cancel(size_t, const TaskIdentity &) override {}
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
    bool cancelled = false;
    unsigned ledger_changes = 0;
    SchedulingHooks resources;
    resources.release = [&](const auto &, const auto &) { ++ledger_changes; };
    resources.finish_query = [&](const auto &, const auto &, bool) { ++ledger_changes; };
    NetworkSchedulingCallbacks hooks;
    hooks.check_cancelled = [&] { if (cancelled) throw Cancelled(); };
    hooks.submit_fenced = [](const auto &action) { action(); };
    hooks.prepare_result = [](const auto &, const auto &, const auto &) {
        return PreparedTaskResult{{}, {}, [] {}};
    };
    hooks.event = [](const auto &) {};
    TaskSchedulerQuery scheduler("closing-query",root,{},resources,hooks,std::move(backend));
    scheduler.initialize({},false);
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
enum class RecoveryScenario { None, SingleLoss, StaleConsumer, ConcurrentConsumers, Cancel, Restored, WorkerLoss, WorkerLossNoDemand };
void dag_scheduling(const fs::path &root, RecoveryScenario scenario = RecoveryScenario::None, bool managed = false) {
    fs::create_directories(root);
    const bool restored = scenario == RecoveryScenario::Restored;
    const bool worker_loss = scenario == RecoveryScenario::WorkerLoss || scenario == RecoveryScenario::WorkerLossNoDemand;
    const bool repair_failure = scenario != RecoveryScenario::None && !restored && scenario != RecoveryScenario::WorkerLossNoDemand;
    const bool shared_failure = scenario == RecoveryScenario::StaleConsumer || scenario == RecoveryScenario::ConcurrentConsumers;
    const bool cancel_during_repair = scenario == RecoveryScenario::Cancel;
    ExecutionPlan plan; plan.partition_count = 1; plan.result_stage = 40;
    auto definition = [](uint32_t id, std::vector<uint32_t> parents) {
        PlanStage stage; stage.id = id; stage.operation = TaskOperation::ScanProject;
        stage.legacy.input_schema = raw_schema(); stage.legacy.output_schema = raw_schema(); stage.legacy.local_sql = "SELECT * FROM input";
        PlanTask task; task.id = 0;
        for (auto parent : parents) task.inputs.push_back({{}, ProducerPartition{parent, 0, 0}});
        if (parents.empty()) task.inputs.push_back({{}, {}, {}, true});
        stage.tasks.push_back(task); return stage;
    };
    plan.stages = {definition(40, {20,30}), definition(30, {10}), definition(20, {}), definition(10, {})};
    if (shared_failure) {
        plan.stages.push_back(definition(35,{10}));
        plan.stages[0].tasks[0].inputs.push_back({{},ProducerPartition{35,0,0}});
    }
    auto backend = std::make_unique<GatedBackend>(); auto *gate = backend.get();
    if (shared_failure) gate->nodes[0].slots = 3;
    if (worker_loss) {
        gate->lose_worker = true;
        gate->nodes.push_back({{"127.0.0.1", 2}, "replacement", true, 2});
    }
    gate->fetch_failure = repair_failure;
    gate->delay_shared_failure = scenario != RecoveryScenario::ConcurrentConsumers;
    unsigned checks = 0;
    bool cancel_requested = false;
    StageOutputTracker outputs(plan, "dag", std::string(64, 'a'), root);
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled = [&] { if (cancel_requested) throw Cancelled(); check(++checks < (managed?2000u:200u), "DAG event pump failed to progress"); };
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.prepare_result = [&](const auto &, const auto &worker, const ResultManifest &result) {
        return PreparedTaskResult{{}, {std::string(64, 'a')}, [&, result, worker] {
            outputs.selected({result, {{worker.endpoint,remote_task_key(result.identity)+"-part-0",100,{}, {},InputOrigin::ExchangeOutput}}, {}, worker, {std::string(64,'a')}});
        }};
    };
    callbacks.event = [](const auto &) {};
    SchedulingHooks placement;
    if (worker_loss) placement.place = [](const auto &candidates, size_t, const TaskIdentity &id) -> std::optional<size_t> {
        const size_t node = id.stage_id == 10 && id.attempt_id == 0 ? 0 : 1;
        if (!candidates[node].available || candidates[node].occupied >= candidates[node].worker.slots) return {};
        return node;
    };
    auto owner = managed ? std::make_shared<TaskSchedulerImpl>() : nullptr;
    auto context = owner ? owner->create_query("dag",root / "tasks",{},placement,callbacks,std::move(backend)) :
        std::make_shared<TaskSchedulerQuery>("dag",root / "tasks",NetworkOptions{},placement,callbacks,std::move(backend));
    auto &scheduler=*context;
    scheduler.initialize({}, false);
    auto request = [&](uint32_t id) {
        const auto stage = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == id; });
        RemoteTask task;
        task.spec = plan_task_spec(plan, *stage, stage->tasks[0], {"dag", id, 0, 0}, "/output");
        task.spec.inputs = {{{}, 0, {}, true}}; task.files = {{}};
        return task;
    };
    unsigned repairs = 0, invalidations = 0;
    StageExecutionState journal(plan, "dag");
    DAGScheduler dag(plan, outputs, journal);
    DAGScheduler::Callbacks hooks;
    std::map<uint32_t, unsigned> restores;
    hooks.restore = [&](uint32_t id) {
        check(++restores[id] == 1, "DAG restored saved output more than once");
        if (restored && id == 10) {
            ResultManifest result{{"dag",10,0,0},TaskOperation::ScanProject,
                {{0,"/restored/part-0",1,100}}};
            outputs.restore({result, {{{"127.0.0.1",1},remote_task_key(result.identity)+"-part-0",100,{}, {},InputOrigin::ExchangeOutput}}, {}, gate->nodes[0].descriptor(), {std::string(64,'a')}});
        }
    };
    hooks.make_task = [&](const PlanStage &stage, const PlanTask &) {
        const auto id = stage.id;
        auto work = request(id);
        if (id == 30 || id == 35) {
            ++repairs;
            work.spec.inputs = {{"/network/input",100}};
            work.files = {{{"127.0.0.1",1},remote_task_key(outputs.find(10,0)->local.identity)+"-part-0",100,{}, {},InputOrigin::ExchangeOutput}};
        }
        return work;
    };
    hooks.completed = [&](uint32_t id) {
        std::lock_guard<std::mutex> lock(gate->mutex);
        check(gate->published.insert(id).second, "Stage completed twice");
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
            size_t before=0;
            {std::lock_guard<std::mutex> lock(gate->mutex);before=gate->active.size();}
            dag.submit_ready(scheduler, hooks);
            if(!managed)check(gate->active.size() == before, "DAG submission polled or dispatched the backend");
            const auto events = scheduler.poll();
            const auto losses = scheduler.take_worker_losses();
            dag.handle_events(scheduler, hooks, events, losses);
        }
    };
    if (cancel_during_repair) {
        bool was_cancelled = false;
        try { drive(); } catch (const Cancelled &) { was_cancelled = true; }
        check(was_cancelled && gate->failure_seen && !gate->producer_recomputed, "cancel during FetchFailed did not fence repair");
        for (const auto &attempt : scheduler.attempts()) check(attempt.identity.attempt_id == 0, "cancelled repair dispatched a new Attempt");
        scheduler.abandon(true); scheduler.detach(); journal.abort(true); return;
    }
    drive();
    check(gate->maximum_active == (shared_failure?3u:2u) && gate->published.size() == (shared_failure?5u:scenario == RecoveryScenario::WorkerLossNoDemand?3u:4u) && gate->active.empty(), "branched DAG did not converge");
    check(!fs::exists(root / "tasks"), "memory scheduler wrote recovery records");
    check(repairs == (shared_failure ? (repair_failure ? 4u : 2u) : (repair_failure ? 2u : 1u)), "unexpected consumer submission count");
    check(invalidations == (repair_failure || worker_loss ? 1u : 0u), "stale shared consumer invalidated a replacement producer");
    check(restores.size() == plan.stages.size(), "Stage restore hook skipped");
    check(worker_loss_events == (worker_loss ? 1u : 0u), "Worker loss event duplicated or missing");
    if (scenario == RecoveryScenario::WorkerLossNoDemand) {
        check(!gate->producer_recomputed, "completed downstream caused unnecessary upstream repair");
        scheduler.detach(); return;
    }
    if (restored) check(!gate->launched.count(10), "verified restored Stage was recomputed");
    // Final result loss must use the same DAG path, preserve other stages, and
    // allocate a fresh round/Attempt. An old identity cannot invalidate it.
    const auto old_result = outputs.find(40,0)->local.identity;
    check(dag.output_lost(old_result, scheduler, hooks, "test final output lost"), "final output not invalidated");
    dag.run(scheduler, hooks);
    check(outputs.find(40,0)->local.identity.attempt_id > old_result.attempt_id, "final repair reused Attempt");
    check(!dag.output_lost(old_result, scheduler, hooks, "late old result loss"), "stale loss invalidated replacement");
    check(outputs.missing(40).empty() && restores.at(40) == 1, "final repair lost output or replayed restore");
    const auto empty = scheduler.submit_tasks({99, 1}, {});
    auto events = scheduler.poll();
    for (unsigned i=0; managed && events.empty() && i<100; ++i) events=scheduler.poll();
    check(events.size() == 1 && events[0].task_set == empty && events[0].results.empty(), "restored-only Stage did not finish");
    check(scheduler.poll().empty(), "completion delivered twice");
    rejects([&] { scheduler.submit_tasks({30, 1}, {request(30)}); });
    if (repair_failure) check(gate->producer_recomputed, "producer was not repaired beside the running sibling");
    scheduler.detach();
}
RemoteTask simulated_task(const std::string &query, uint32_t stage, uint32_t task) {
    RemoteTask result;
    result.spec.identity = {query, stage, task, 0};
    result.spec.operation = TaskOperation::ScanProject;
    result.spec.legacy.input_schema = result.spec.legacy.output_schema = raw_schema();
    result.spec.legacy.local_sql = "SELECT * FROM input";
    result.spec.output_directory = "/output";
    result.spec.inputs = {{{},0,{},true}}; result.files = {{}};
    return result;
}
// The cancelled old-round peer deliberately reports success late. That result
// must never reach output validation/selection, even after the new round starts.
class RetiringBackend final : public SchedulerBackend {
public:
    std::mutex mutex;
    std::vector<SchedulingNode> nodes{{{"127.0.0.1",1},"instance",true,2}, {{"127.0.0.1",2},"other",true,1}};
    std::set<std::string> active;
    bool executor_loss = false, malformed = false;
    unsigned cancelled = 0;
    void initialize(const std::vector<Endpoint> &, bool) override {}
    void refresh() override {}
    std::vector<SchedulingNode> &workers() override { return nodes; }
    void submit(size_t, const RemoteTask &request) override {
        std::lock_guard<std::mutex> lock(mutex);
        check(active.insert(remote_task_key(request.spec.identity)).second, "duplicate Attempt executed");
    }
    RemoteStatus status(size_t, const TaskIdentity &id) override {
        std::lock_guard<std::mutex> lock(mutex);
        if (id.stage_id==1 && !id.attempt_id && id.task_id==1 && !cancelled)return {"running",1,{},{},{}};
        active.erase(remote_task_key(id));
        if (!id.attempt_id && id.task_id == 0)
            return executor_loss ? RemoteStatus{"lost",1,"test Executor loss",{}, {}} :
                RemoteStatus{"fetch_failed",1,"test input loss",{},0};
        ResultManifest result{id, TaskOperation::ScanProject,
            {{0,fs::path("/objects")/(remote_task_key(id)+"-part-0"),1,100}}};
        if (malformed) result.identity.task_id = 999;
        return {"succeeded",1,{},result,{}};
    }
    void cancel(size_t, const TaskIdentity &) override { std::lock_guard<std::mutex> lock(mutex); ++cancelled; }
    bool close_query(size_t, const std::string &) override { return true; }
};
void retired_rounds(const fs::path &root, bool executor_loss = false, bool managed = false) {
    auto backend = std::make_unique<RetiringBackend>(); auto *remote = backend.get();
    remote->executor_loss = executor_loss;
    std::vector<TaskIdentity> accepted;
    std::atomic<bool> cancelled{false};
    NetworkSchedulingCallbacks hooks;
    hooks.check_cancelled = [&] { if (cancelled) throw Cancelled(); };
    hooks.submit_fenced = [&](const auto &action) { if (cancelled) throw Cancelled(); action(); };
    hooks.prepare_result = [&](const RemoteTask &request, const auto &, const auto &result) {
        check(result.identity == request.spec.identity, "bad result identity");
        accepted.push_back(request.spec.identity);
        return PreparedTaskResult{{},{std::string(64,'a')},[]{}};
    };
    hooks.event = [](const auto &) {};
    auto owner=managed?std::make_shared<TaskSchedulerImpl>():nullptr;
    auto context=owner?owner->create_query("retire",root/"tasks",{},{},hooks,std::move(backend)):
        std::make_shared<TaskSchedulerQuery>("retire",root/"tasks",NetworkOptions{},SchedulingHooks{},hooks,std::move(backend));
    auto &scheduler=*context;
    const auto event=[&] {
        std::vector<TaskSetEvent> events;
        for(unsigned i=0;i<200 && events.empty();++i)events=scheduler.poll();
        return events;
    };
    scheduler.initialize({},false);
    auto task = [&](uint32_t id) { return simulated_task("retire",1,id); };
    const auto first = scheduler.submit_tasks({1,1}, executor_loss ? std::vector<RemoteTask>{task(0)} : std::vector<RemoteTask>{task(0),task(1)});
    if(!managed)check(scheduler.poll().empty(), "new tasks completed before dispatch");
    auto failed = managed ? (executor_loss ? std::vector<TaskSetEvent>{} : event()) : scheduler.poll();
    if (!executor_loss) {
        check(failed.size()==1 && failed[0].task_set==first && failed[0].execution.round==1 &&
            failed[0].kind==TaskSetEventKind::FetchFailed && !failed[0].reason.counts_towards_task_failures(), "FetchFailed classification/round lost");
        scheduler.submit_tasks({1,2},{task(0),task(1)});
    } else check(failed.empty(), "Executor loss aborted the Stage instead of retrying its task");
    std::vector<TaskSetEvent> finished;
    for (unsigned i=0;i<200 && finished.empty();++i) finished=scheduler.poll();
    check(finished.size()==1 && finished[0].kind==TaskSetEventKind::Completed &&
        finished[0].execution.round==(executor_loss?1u:2u), "replacement Stage completion lost");
    check(accepted.size()==(executor_loss?1u:2u), "late retired output reached selection");
    for (const auto &id:accepted) check(id.attempt_id==1,"old-round result selected");
    if (!executor_loss) check(remote->cancelled==1,"old Stage peer not retired");
    check(scheduler.poll().empty(), "old Stage emitted another completion");
    {std::lock_guard<std::mutex> lock(remote->mutex);remote->malformed = true;}
    scheduler.submit_tasks({3,1},{simulated_task("retire",3,1)});
    if(!managed)check(scheduler.poll().empty(), "malformed result arrived before dispatch");
    const auto invalid = event();
    check(invalid.size()==1 && invalid[0].kind==TaskSetEventKind::Failed &&
        invalid[0].reason.kind==TaskFailureKind::InvalidResult, "malformed result was retried as infrastructure loss");
    check(scheduler.poll().empty(), "invalid result caused another Attempt");
    // Cancellation is checked before admission and before the actual RPC.
    cancelled=true;
    rejects([&] { scheduler.submit_tasks({2,1},{simulated_task("retire",2,0)}); });
    scheduler.detach();
    check(remote->active.empty(), "cancelled scheduler dispatched new work");
}
// Two selected partitions are still inside an unfinished TaskSet when their
// producing session disappears. They must not leak into the completion event.
class SelectedLossBackend final : public SchedulerBackend {
public:
    std::vector<SchedulingNode> nodes{{{"127.0.0.1",1},"old",true,3}, {{"127.0.0.1",1},"new",true,3}};
    unsigned selected = 0;
    bool lost = false;
    void initialize(const std::vector<Endpoint> &, bool) override {}
    void refresh() override {
        if (selected == 2 && !lost) {
            lost = true; nodes[0].alive = false; nodes[0].outputs_lost = true;
        }
    }
    std::vector<SchedulingNode> &workers() override { return nodes; }
    void submit(size_t, const RemoteTask &) override {}
    void cancel(size_t, const TaskIdentity &) override {}
    bool close_query(size_t, const std::string &) override { return true; }
    RemoteStatus status(size_t node, const TaskIdentity &id) override {
        if (id.task_id == 2 && !lost) return {"running",1,{},{},{}};
        check(node == 1 || !lost, "old session selected a late output");
        ++selected;
        return {"succeeded",1,{},ResultManifest{id,TaskOperation::ScanProject,
            {{0,fs::path("/objects")/(remote_task_key(id)+"-part-0"),1,100}}},{}};
    }
};
void selected_worker_loss(const fs::path &root) {
    auto backend = std::make_unique<SelectedLossBackend>();
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled = [] {};
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.prepare_result = [](const auto &, const auto &, const auto &) {
        return PreparedTaskResult{{},{std::string(64,'a')},[] {}};
    };
    callbacks.event = [](const auto &) {};
    SchedulingHooks placement;
    placement.place = [](const auto &candidates, size_t, const TaskIdentity &id) -> std::optional<size_t> {
        const size_t node = id.task_id < 2 && id.attempt_id == 0 ? 0 : 1;
        if (!candidates[node].available || candidates[node].occupied >= candidates[node].worker.slots) return {};
        return node;
    };
    TaskSchedulerQuery scheduler("batch",root / "tasks",{},placement,callbacks,std::move(backend));
    scheduler.initialize({},false);
    scheduler.submit_tasks({1,1},{simulated_task("batch",1,0),simulated_task("batch",1,1),simulated_task("batch",1,2)});
    unsigned losses = 0;
    std::vector<TaskSetEvent> done;
    for (unsigned i = 0; i < 12 && done.empty(); ++i) {
        done = scheduler.poll();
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
    check(scheduler.poll().empty() && scheduler.take_worker_losses().empty(), "duplicate Worker loss event");
}
void membership_loss_classification() {
    SchedulingWorker old{{"127.0.0.1",1},"old","r1",2};
    SchedulingWorker replacement{{"127.0.0.1",1},"new","r2",2};
    std::vector<SchedulingWorker> discovered{old};
    bool valid = true;
    SchedulingHooks hooks;
    hooks.discover = [&] { return discovered; };
    hooks.valid = [&](const auto &worker) { return worker.incarnation == "new" || valid; };
    NetworkSchedulerBackend backend(500,hooks);
    backend.initialize({},false);
    discovered.clear(); // Drain: no offers, but registration remains valid.
    backend.refresh();
    check(!backend.workers()[0].schedulable && !backend.workers()[0].outputs_lost, "drain revoked outputs");
    valid = false; discovered = {replacement}; backend.refresh();
    check(backend.workers().size() == 2 && backend.workers()[0].outputs_lost &&
        !backend.workers()[1].outputs_lost && backend.workers()[1].schedulable, "membership replacement lost session fencing");
}
// Blocking gates live only in the test backend/callbacks. A third query must
// complete while both gates remain closed; no elapsed-time performance claim.
class AsyncGate {
public:
    std::atomic<bool> entered{false};
    std::promise<void> promise;
    std::shared_future<void> release = promise.get_future().share();
    void wait() {
        entered.store(true);
        if (release.wait_for(std::chrono::seconds(10)) != std::future_status::ready)
            throw std::runtime_error("async test gate deadline");
    }
    void open() { if (!opened.exchange(true)) promise.set_value(); }
    ~AsyncGate() { open(); }
private:
    std::atomic<bool> opened{false};
};
class AsyncBackend : public SchedulerBackend {
public:
    std::vector<SchedulingNode> nodes{{{{"127.0.0.1",1},"instance",true,3,"generation"}}};
    AsyncGate *submit_gate=nullptr, *status_gate=nullptr;
    void initialize(const std::vector<Endpoint> &, bool) override {}
    void refresh() override {}
    std::vector<SchedulingNode> &workers() override { return nodes; }
    void submit(size_t, const RemoteTask &) override { if(submit_gate)submit_gate->wait(); }
    RemoteStatus status(size_t, const TaskIdentity &id) override {
        if(status_gate)status_gate->wait();
        return {"succeeded",1,{},ResultManifest{id,TaskOperation::ScanProject,{{0,fs::path("/objects")/(remote_task_key(id)+"-part-0"),1,100}}},{}};
    }
    void cancel(size_t, const TaskIdentity &) override {}
    bool close_query(size_t, const std::string &) override { return true; }
};
void taskset_offers(const fs::path &root) {
    // Register the younger context first, submit Stage 9 before Stage 2, and
    // hold both state locks until all TaskSets are accepted. FIFO must follow
    // priority/Stage, not context insertion, Task submission order, or Task ID.
    AsyncGate gate;
    struct Release { AsyncGate &gate; ~Release() { gate.open(); } } release{gate};
    std::mutex mutex;
    std::set<std::string> reservations;
    std::vector<TaskIdentity> dispatched;
    SchedulingWorker worker{{"127.0.0.1",1},"instance","generation",3};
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
        return std::vector<SchedulingCandidate>{{worker,true,static_cast<uint32_t>(reservations.size())}};
    };
    FifoTaskQueue fifo;
    const auto first = fifo.admit("older"), second = fifo.admit("younger");
    TaskSchedulerImpl owner;
    const auto create = [&](const std::string &id, uint64_t ticket) {
        auto backend = std::make_unique<AsyncBackend>(); backend->status_gate = &gate;
        NetworkSchedulingCallbacks callbacks;
        callbacks.check_cancelled = [] {};
        callbacks.submit_fenced = [](const auto &action) { action(); };
        callbacks.prepare_result = [](const auto &, const auto &, const auto &) {
            return PreparedTaskResult{{},{std::string(64,'a')},[] {}};
        };
        callbacks.event = [](const auto &) {};
        return owner.create_query(id,root/id,{},fifo.scheduling(ticket,ledger),callbacks,std::move(backend));
    };
    auto younger = create("younger",second);
    auto younger_lock = younger->lock_state(); younger->initialize({},false);
    younger->submit_tasks({0,1},{simulated_task("younger",0,0)});
    auto older = create("older",first);
    auto older_lock = older->lock_state(); older->initialize({},false);
    older->submit_tasks({9,1},{simulated_task("older",9,0)});
    older->submit_tasks({2,1},{simulated_task("older",2,7),simulated_task("older",2,1),simulated_task("older",2,99)});
    older_lock.unlock();
    const auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(5);
    for (;;) {
        { std::lock_guard<std::mutex> lock(mutex); if (dispatched.size() == 3) break; }
        check(std::chrono::steady_clock::now()<deadline,"ordered TaskSet offers did not fill available slots");
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    younger_lock.unlock();
    {
        std::lock_guard<std::mutex> lock(mutex);
        check(dispatched.size()==3 && std::all_of(dispatched.begin(),dispatched.end(),[](const auto &id) {
            return id.query_id=="older" && id.stage_id==2;
        }),"TaskSet FIFO lost query/Stage priority or oversubscribed capacity");
    }
    gate.open();
    size_t completions=0;
    while (completions<3) {
        for (const auto &event : older->poll()) { check(event.kind==TaskSetEventKind::Completed,"older TaskSet failed"); ++completions; }
        for (const auto &event : younger->poll()) { check(event.kind==TaskSetEventKind::Completed,"younger TaskSet failed"); ++completions; }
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
    size_t decisions = 0;
    SchedulingHooks hooks;
    hooks.place = [&](const auto &, size_t, const auto &) -> std::optional<size_t> { ++decisions; return {}; };
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled = [] {};
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.prepare_result = [](const auto &, const auto &, const auto &) { return PreparedTaskResult{}; };
    callbacks.event = [](const auto &) {};
    TaskSchedulerQuery query("pending",root,{},hooks,callbacks,std::make_unique<AsyncBackend>());
    query.initialize({},false);
    std::vector<RemoteTask> tasks;
    for (uint32_t i=0;i<2000;++i) tasks.push_back(simulated_task("pending",4,i));
    query.submit_tasks({4,1},std::move(tasks));
    for (size_t i=0;i<3;++i) check(query.poll().empty(),"unadmitted TaskSet emitted completion");
    check(decisions==3 && query.attempts().empty(),"capacity rejection scanned every pending Task or created Attempts");
    query.detach();
}
void detached_readiness(const fs::path &root) {
    TaskSchedulerImpl owner;
    size_t pending = 0;
    SchedulingHooks hooks;
    hooks.task_set_pending = [&](uint32_t, uint64_t, size_t count) { pending = count; };
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled = [] {};
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.prepare_result = [](const auto &, const auto &, const auto &) { return PreparedTaskResult{}; };
    callbacks.event = [](const auto &) {};
    auto query = owner.create_query("detach-ready", root, {}, hooks, callbacks, std::make_unique<AsyncBackend>());
    // Hold the state lock across submission and detach: no dispatch or timing
    // assumption is needed to exercise a pending readiness entry.
    auto lock = query->lock_state();
    query->initialize({}, false);
    query->submit_tasks({1, 1}, {simulated_task("detach-ready", 1, 0)});
    check(pending == 1, "submission did not advertise pending readiness");
    query->detach();
    check(pending == 0, "detached live context retained FIFO readiness");
    query->detach();
    rejects([&] { query->submit_tasks({2, 1}, {simulated_task("detach-ready", 2, 0)}); });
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
        callbacks.prepare_attempt=[prepare](auto &){if(prepare)prepare->wait();};
        callbacks.prepare_result=[&,result](const auto &,const auto &,const auto &){
            if(result)result->wait();
            return PreparedTaskResult{{},{std::string(64,'a')},[&selected]{selected.store(true);}};
        };
        callbacks.event=[&](const auto &){std::lock_guard<std::mutex> lock(events_mutex);event_threads.insert(std::this_thread::get_id());};
        const auto ticket=fifo.admit(id);
        auto query=scheduler.create_query(id,root/id,{},fifo.scheduling(ticket,ledger),callbacks,std::move(backend));
        query->initialize({},false);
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
    auto completion=third->poll();
    check(completion.size()==1 && completion[0].kind==TaskSetEventKind::Completed &&
        completion[0].results[0].identity.query_id=="third", "query mailboxes crossed identities");
    {
        std::lock_guard<std::mutex> lock(events_mutex);
        check(event_threads.size()==1 && !event_threads.count(std::this_thread::get_id()),"TaskSet mutations were not owned by one master control thread");
    }
    a.open();b.open();
    wait([&]{return selected_b.load() && (cancel_first || selected_a.load());});
    if(cancel_first) {
        bool seen=false;try{first->poll();}catch(const Cancelled &){seen=true;}
        check(seen && !selected_a.load(),"cancelled query selected a delayed result");
        first->abandon(true);
    } else check(first->poll().size()==1,"first query lost completion");
    check(second->poll().size()==1,"second query lost completion");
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
            return {"fetch_failed",1,"test sibling input loss",{},0};
        }
        return AsyncBackend::status(worker,id);
    }
};
void delayed_stage_validation(const fs::path &root) {
    TaskSchedulerImpl scheduler;
    AsyncGate gate;
    std::vector<TaskIdentity> selected;
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled=[]{};
    callbacks.submit_fenced=[](const auto &action){action();};
    callbacks.event=[](const auto &){};
    callbacks.prepare_result=[&](const RemoteTask &task,const auto &,const auto &){
        if(task.spec.identity.task_id==0 && task.spec.identity.attempt_id==0)gate.wait();
        return PreparedTaskResult{{},{std::string(64,'a')},[&,id=task.spec.identity]{selected.push_back(id);}};
    };
    auto query=scheduler.create_query("delayed",root,{}, {},callbacks,std::make_unique<DelayedValidationBackend>(gate));
    struct Release { AsyncGate &gate; ~Release(){gate.open();} } release{gate};
    query->initialize({},false);
    auto tasks=[] {return std::vector<RemoteTask>{simulated_task("delayed",1,0),simulated_task("delayed",1,1)};};
    query->submit_tasks({1,1},tasks());
    const auto next=[&] {
        std::vector<TaskSetEvent> events;
        for(unsigned i=0;i<300 && events.empty();++i)events=query->poll();
        check(events.size()==1,"delayed validation event missing");return events.front();
    };
    const auto failed=next();
    check(gate.entered.load() && failed.kind==TaskSetEventKind::FetchFailed,"sibling failure did not retire blocked validation");
    query->submit_tasks({1,2},tasks());
    gate.open();
    const auto done=next();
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
    PushedStatusBackend() {nodes[0].task_status_updates=true;}
    void submit(size_t,const RemoteTask &) override {++submits;}
    void cancel(size_t,const TaskIdentity &) override {++cancels;}
    RemoteStatus status(size_t worker,const TaskIdentity &id) override {
        ++reads;std::lock_guard<std::mutex> lock(reply_mutex);
        const auto found=replies.find(remote_task_key(id));
        return found==replies.end()?AsyncBackend::status(worker,id):found->second;
    }
};
void pushed_task_status(const fs::path &root) {
    const TaskStatusUpdate sample{1,{"push-status",1,0,0},"running"};
    const auto decoded=decode_task_status_updates(encode_task_status_updates({sample}));
    check(decoded.size()==1 && decoded[0].identity==sample.identity && decoded[0].sequence==1 && decoded[0].state=="running","task status wire roundtrip");
    for(const auto &wire:{"CSPARK_TASK_STATUS_UPDATES 2 0","CSPARK_TASK_STATUS_UPDATES 1 65","CSPARK_TASK_STATUS_UPDATES 1 0 junk", "CSPARK_TASK_STATUS_UPDATES 1 1 0 \"q\" 1 0 0 succeeded"})
        rejects([&]{decode_task_status_updates(wire);});
    TaskSchedulerImpl owner;auto backend=std::make_unique<PushedStatusBackend>();auto *remote=backend.get();
    std::atomic<unsigned> selected{0},released{0};
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled=[]{};callbacks.submit_fenced=[](const auto &action){action();};callbacks.event=[](const auto &attempt){
        std::cerr<<"push fixture "<<task_name(attempt.identity)<<' '<<attempt.state<<' '<<attempt.detail<<'\n';
    };
    callbacks.prepare_result=[&](const auto &,const auto &,const auto &){return PreparedTaskResult{{},{std::string(64,'a')},[&]{++selected;}};};
    SchedulingHooks ledger;ledger.release=[&](const auto &,const auto &){++released;};
    NetworkOptions options;options.task_timeout_ms=3000;
    auto query=owner.create_query("push-status",root,options,ledger,callbacks,std::move(backend));query->initialize({},false);
    const char *phase="initial dispatch";
    const auto wait=[&](const auto &predicate) {
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        while(!predicate()){
            if(std::chrono::steady_clock::now()>=deadline)throw std::runtime_error(std::string("pushed status deadline: ")+phase+" submits="+std::to_string(remote->submits.load())+" reads="+std::to_string(remote->reads.load())+" released="+std::to_string(released.load()));
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    };
    const auto event=[&] {
        std::vector<TaskSetEvent> events;wait([&]{events=query->poll();return !events.empty();});check(events.size()==1,"duplicate pushed completion");return events[0];
    };
    const auto task=[](uint32_t stage,uint32_t id){return simulated_task("push-status",stage,id);};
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
        owner.status_updates(worker,terminal);owner.status_updates(worker,terminal);
        owner.status_updates(worker,{{5,task(1,0).spec.identity,"running"}});
    }
    phase="terminal completion";check(event().kind==TaskSetEventKind::Completed && remote->reads==2 && selected==2 && released==2,"terminal notification did not fetch/select exactly once");
    owner.status_updates(worker,{{6,task(1,0).spec.identity,"succeeded"}});
    check(query->poll().empty() && remote->reads==2,"late finished notification recreated a TaskSet");

    phase="failure dispatch";query->submit_tasks({2,1},{task(2,0),task(2,1)});wait([&]{return remote->submits==4;});
    {std::lock_guard<std::mutex> lock(remote->reply_mutex);remote->replies[remote_task_key(task(2,0).spec.identity)]={"fetch_failed",1,"fixture missing input",{},0};}
    owner.status_updates(worker,{{7,task(2,0).spec.identity,"fetch_failed"}});
    phase="fetch failure";check(event().kind==TaskSetEventKind::FetchFailed,"pushed fetch failure lost Stage semantics");
    wait([&]{return remote->cancels==1;});
    owner.status_updates(worker,{{8,task(2,1).spec.identity,"running"}});
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    check(released==3 && remote->reads==3 && remote->cancels==1,"retirement polled or released before terminal confirmation");
    owner.status_updates(worker,{{9,task(2,1).spec.identity,"succeeded"}});
    phase="retirement confirmation";wait([&]{return released==4;});check(selected==2 && query->poll().empty(),"retired late success reached selection");

    phase="loss dispatch";query->submit_tasks({3,1},{task(3,0)});wait([&]{return remote->submits==5;});
    SchedulingWorker replacement;
    {auto lock=query->lock_state();remote->nodes[0].alive=false;remote->nodes[0].outputs_lost=true;
        auto next=remote->nodes[0];next.alive=true;next.outputs_lost=false;next.incarnation="replacement";next.registration="new-generation";
        remote->nodes.push_back(next);replacement=next.descriptor();}
    phase="loss retry";wait([&]{query->poll();query->take_worker_losses();return remote->submits==6;});
    auto retry=task(3,0).spec.identity;retry.attempt_id=1;
    owner.status_updates(worker,{{10,task(3,0).spec.identity,"succeeded"},{11,retry,"succeeded"}});
    check(remote->reads==3 && released==4,"expired sender freed unknown work or completed replacement Attempt");
    owner.status_updates(replacement,{{1,retry,"succeeded"}});
    const auto done=event();check(done.kind==TaskSetEventKind::Completed && done.results[0].identity.attempt_id==1 && remote->reads==4 && released==5,"replacement notification lost Attempt fence");
    phase="permanent task failure";query->submit_tasks({4,1},{task(4,0)});wait([&]{return remote->submits==7;});
    {std::lock_guard<std::mutex> lock(remote->reply_mutex);remote->replies[remote_task_key(task(4,0).spec.identity)]={"failed",1,"fixture SQL error",{},{}};}
    owner.status_updates(replacement,{{2,task(4,0).spec.identity,"failed"}});
    const auto failed=event();check(failed.kind==TaskSetEventKind::Failed && failed.reason.kind==TaskFailureKind::TaskError && remote->reads==5 && released==6,"pushed TaskError changed retry/resource classification");
    phase="terminal cancellation";query->submit_tasks({5,1},{task(5,0)});wait([&]{return remote->submits==8;});
    {std::lock_guard<std::mutex> lock(remote->reply_mutex);remote->replies[remote_task_key(task(5,0).spec.identity)]={"cancelled",1,"fixture cancellation",{},{}};}
    owner.status_updates(replacement,{{3,task(5,0).spec.identity,"cancelled"}});
    const auto cancelled=event();check(cancelled.kind==TaskSetEventKind::Failed && cancelled.reason.kind==TaskFailureKind::Cancelled && remote->reads==6 && released==7,"pushed cancellation changed Task failure semantics");
    phase="contradictory terminal notice";query->submit_tasks({6,1},{task(6,0)});wait([&]{return remote->submits==9;});
    {std::lock_guard<std::mutex> lock(remote->reply_mutex);remote->replies[remote_task_key(task(6,0).spec.identity)]={"running",1,{},{},{}};}
    owner.status_updates(replacement,{{4,task(6,0).spec.identity,"succeeded"}});
    bool contradicted=false;
    try {wait([&]{query->poll();return false;});}
    catch(const std::exception &error){contradicted=std::string(error.what()).find("terminal status notice/result mismatch")!=std::string::npos;}
    check(contradicted && remote->reads==7 && remote->submits==9 && released==7,"contradictory notice was replayed or freed unknown work");
    query->detach();owner.status_updates(replacement,{{2,retry,"succeeded"}});
}
int main(int argc,char **argv) {
    const auto root = fs::temp_directory_path() / ("cspark-control-" + std::to_string(getpid()));
    try {
        fs::create_directories(root);
        pushed_task_status(root/"pushed-status");
        if(argc==2 && std::string(argv[1])=="--task-status-only") {std::cout<<"PASS pushed status, duplicate/stale fences, retirement and loss\n";return 0;}
        async_completion_notification();
        detached_readiness(root / "detach-ready");
        global_progress(root / "global-submit-result",false);
        global_progress(root / "global-prepare-status",true);
        global_progress(root / "global-cancel",0,true);
        global_progress(root / "global-cancel-preparation",1,true);
        global_progress(root / "global-cancel-validation",2,true);
        for(auto scenario : {RecoveryScenario::None,RecoveryScenario::Restored,RecoveryScenario::SingleLoss,
            RecoveryScenario::StaleConsumer,RecoveryScenario::ConcurrentConsumers,RecoveryScenario::Cancel,
            RecoveryScenario::WorkerLoss,RecoveryScenario::WorkerLossNoDemand})
            dag_scheduling(root / ("managed-dag-"+std::to_string(static_cast<int>(scenario))),scenario,true);
        delayed_stage_validation(root / "delayed-stage-validation");
        membership_loss_classification(); selected_worker_loss(root / "batch-loss");
        pending_offer_bound(root / "pending"); taskset_offers(root / "offers"); fifo(); stages(root); backend_close(root / "close"); dag_scheduling(root / "dag"); dag_scheduling(root / "restored", RecoveryScenario::Restored); dag_scheduling(root / "repair", RecoveryScenario::SingleLoss);
        dag_scheduling(root / "shared-stale", RecoveryScenario::StaleConsumer);
        dag_scheduling(root / "shared-simultaneous", RecoveryScenario::ConcurrentConsumers);
        dag_scheduling(root / "cancel-repair", RecoveryScenario::Cancel);
        dag_scheduling(root / "worker-loss", RecoveryScenario::WorkerLoss);
        dag_scheduling(root / "worker-loss-no-demand", RecoveryScenario::WorkerLossNoDemand);
        retired_rounds(root / "managed-retire",false,true);
        retired_rounds(root / "managed-executor-loss",true,true);
        retired_rounds(root / "retire"); retired_rounds(root / "executor-loss", true);
        fs::remove_all(root);
        std::cout << "PASS FIFO, stage epochs, simultaneous branches, dependency publication, incremental child scheduling and capacity\n";
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << " root=" << root << '\n'; return 1; }
}
