#include "cspark/master/fifo_queue.hpp"
#include "cspark/master/dag_scheduler.hpp"
#include "cspark/common/cancellation.hpp"
#include "cspark/master/attempt_checkpoint.hpp"
#include "cspark/master/scheduling.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/master/stage_execution.hpp"
#include <filesystem>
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
    b.ready(two, candidates);
    check(reserve_worker(candidates, 0, two, b).has_value(), "idle earlier query blocked capacity");
    ledger.release(worker, two);
    // Membership became available after the earlier query published readiness.
    a.ready(one, {}); b.ready(two, candidates);
    check(!reserve_worker(candidates, 0, two, b), "younger query overtook ready predecessor on node join");
    a.ready(one, candidates);
    check(reserve_worker(candidates, 0, one, a).has_value(), "FIFO head not admitted");
    check(!reserve_worker(candidates, 0, two, b) && reservations.size() == 1, "capacity oversubscribed");
    a.ready(retry, candidates); a.withdraw(one);
    ledger.release(worker, one);
    check(!reserve_worker(candidates, 0, two, b), "retry lost query priority or stale withdrawal removed it");
    queue.close(first); queue.close(first);
    check(reserve_worker(candidates, 0, two, b).has_value(), "cancelled query retained queue ownership");
    ledger.release(worker, two);
    check(!reserve_worker(candidates, 0, retry, a), "closed query admitted work");
    queue.close(second);
    check(queue.describe() == "CSPARK_SCHEDULING 1 FIFO 0" && reservations.empty(), "queue did not converge");
    // Different Worker eligibility: unusable earlier work cannot block spare capacity.
    const auto third = queue.admit("third"), fourth = queue.admit("fourth");
    auto c = queue.scheduling(third, ledger), d = queue.scheduling(fourth, ledger);
    c.ready(one, {{worker, false, 0}}); d.ready(two, candidates);
    check(reserve_worker(candidates, 0, two, d).has_value(), "ineligible predecessor blocked usable capacity");
    ledger.release(worker, two); c.withdraw(one); queue.close(third); queue.close(fourth);
}
void stages(const fs::path &root) {
    const auto plan = aggregate_plan({root / "source.parquet"}, 2);
    const auto order = validate_plan(plan);
    check(order.size() >= 2, "expected stage dependency fixture");
    const auto parent = order.front(), child = order.back();
    StageExecutionIdentity first;
    {
        StageExecutionState state(plan, "query", root);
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
        StageExecutionState restored(plan, "query", root);
        // Persisted state does not authorize output reuse, but reserves round IDs.
        rejects([&] { restored.begin(child, {}); });
        const auto next = restored.begin(parent, {});
        check(next.round > first.round + 2, "recovery reused stage identity");
        restored.abort(true);
        rejects([&] { restored.complete(next); });
    }
}
// A deterministic backend: the slow independent branch cannot complete until
// the fast branch's child has launched. A serial Stage loop or wave barrier
// fails instead of passing due to favorable timing.
class GatedBackend final : public SchedulerBackend {
public:
    std::vector<SchedulingNode> nodes{{{"127.0.0.1", 1}, "instance", true, 2}};
    std::set<uint32_t> launched, published, active;
    size_t maximum_active = 0;
    bool fetch_failure = false, failure_seen = false, producer_recomputed = false, delay_shared_failure = true;
    void initialize(const std::vector<Endpoint> &, bool) override {}
    bool lose_worker = false, worker_lost = false;
    void refresh() override {
        if (lose_worker && !worker_lost && launched.count(30)) {
            nodes[0].outputs_lost = true; nodes[0].alive = false; worker_lost = true;
        }
    }
    std::vector<SchedulingNode> &workers() override { return nodes; }
    void submit(size_t, const RemoteTask &request) override {
        const auto stage = request.spec.identity.stage_id;
        check(active.insert(stage).second, "duplicate launch");
        launched.insert(stage); maximum_active = std::max(maximum_active, active.size());
        check(active.size() <= nodes[0].slots, "TaskSets oversubscribed shared Worker capacity");
        if (stage == 30) check(published.count(10), "child launched before parent publication");
        if (stage == 40) check(published.count(20) && published.count(30), "join launched before both inputs");
    }
    RemoteStatus status(size_t, const TaskIdentity &identity) override {
        const auto stage = identity.stage_id;
        if (stage == 10) {
            check(launched.count(20), "independent Stage was serialized");
            if (identity.attempt_id > 0) {
                check(active.count(20), "input repair drained an unrelated running branch");
                producer_recomputed = true;
            }
        }
        if (stage == 20 && (!launched.count(30) || (fetch_failure && !producer_recomputed))) return {"running", 1, {}, {}, {}};
        if (fetch_failure && stage == 35 && identity.attempt_id == 0 && delay_shared_failure && !producer_recomputed)
            return {"running",1,{},{},{}};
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
};
enum class RecoveryScenario { None, SingleLoss, StaleConsumer, ConcurrentConsumers, Cancel, WorkerLoss, WorkerLossNoDemand };
void dag_scheduling(const fs::path &root, RecoveryScenario scenario = RecoveryScenario::None) {
    const bool worker_loss = scenario == RecoveryScenario::WorkerLoss || scenario == RecoveryScenario::WorkerLossNoDemand;
    const bool repair_failure = scenario != RecoveryScenario::None && scenario != RecoveryScenario::WorkerLossNoDemand;
    const bool shared_failure = scenario == RecoveryScenario::StaleConsumer || scenario == RecoveryScenario::ConcurrentConsumers;
    const bool cancel_during_repair = scenario == RecoveryScenario::Cancel;
    ExecutionPlan plan; plan.partition_count = 1; plan.result_stage = 40;
    auto definition = [](uint32_t id, std::vector<uint32_t> parents) {
        PlanStage stage; stage.id = id; stage.operation = TaskOperation::ScanProject;
        stage.input_schema = raw_schema(); stage.output_schema = raw_schema(); stage.local_sql = "SELECT * FROM input";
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
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled = [&] { if (cancel_requested) throw Cancelled(); check(++checks < 200, "DAG event pump failed to progress"); };
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.prepare_result = [](const auto &, const auto &, const auto &) {
        return PreparedTaskResult{{}, {std::string(64, 'a')}, [] {}};
    };
    callbacks.event = [](const auto &) {};
    SchedulingHooks placement;
    if (worker_loss) placement.place = [](const auto &candidates, size_t, const TaskIdentity &id) -> std::optional<size_t> {
        const size_t node = id.stage_id == 10 && id.attempt_id == 0 ? 0 : 1;
        if (!candidates[node].available || candidates[node].occupied >= candidates[node].worker.slots) return {};
        return node;
    };
    TaskSchedulerImpl scheduler("dag", root / "tasks", {}, placement, callbacks, std::move(backend));
    scheduler.initialize({}, false);
    auto request = [&](uint32_t id) {
        const auto stage = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == id; });
        RemoteTask task;
        task.spec = plan_task_spec(plan, *stage, stage->tasks[0], {"dag", id, 0, 0}, "/output");
        task.spec.inputs = {{{}, 0, {}, true}}; task.files = {{}};
        return task;
    };
    unsigned repairs = 0, invalidations = 0;
    std::map<uint32_t, ResultManifest> selected;
    StageExecutionState journal(plan, "dag", root);
    DAGScheduler dag(plan);
    DAGScheduler::Callbacks hooks;
    hooks.submit = [&](uint32_t id) {
        const auto execution = journal.begin(id, selected.count(id) ? std::vector<uint32_t>{} : std::vector<uint32_t>{0});
        auto work = request(id);
        if (id == 30 || id == 35) {
            work.spec.inputs = {{"/network/input",100}};
            work.files = {{{"127.0.0.1",1},remote_task_key(selected.at(10).identity)+"-part-0",100,{}, {},InputOrigin::ExchangeOutput}};
        }
        auto tasks = selected.count(id) ? std::vector<RemoteTask>{} : std::vector<RemoteTask>{work};
        return DAGScheduler::Submission{execution, scheduler.submit_tasks(execution, std::move(tasks))};
    };
    hooks.publish = [&](StageExecutionIdentity execution, const auto &results, bool parents_ready) {
        for (const auto &result : results) selected[execution.stage_id] = result;
        check((parents_ready || worker_loss) && selected.count(execution.stage_id), "incomplete Stage published");
        check(gate->published.insert(execution.stage_id).second, "Stage completed twice");
        journal.complete(execution); return true;
    };
    hooks.failed = [&](StageExecutionIdentity execution, const auto &, const auto &detail) {
        journal.fail(execution, false, detail);
    };
    unsigned worker_loss_events = 0;
    if (worker_loss) hooks.worker_lost = [&](const SchedulingWorker &worker) {
        check(worker.incarnation == "instance", "loss revoked replacement Worker");
        ++worker_loss_events;
        std::vector<uint32_t> affected;
        if (selected.count(10)) {
            const auto identity = selected.at(10).identity;
            invalidate_attempt_selection(root / "tasks", identity);
            scheduler.invalidate(identity, "test Worker membership lost");
            selected.erase(10); gate->published.erase(10); journal.invalidate(10);
            ++invalidations; affected.push_back(10);
        }
        return affected;
    };
    hooks.input_lost = [&](const RemoteTask &failed, uint32_t) -> std::optional<uint32_t> {
        ++repairs;
        if (!selected.count(10)) return 10;
        const auto identity = selected.at(10).identity;
        if (failed.files[0].key != remote_task_key(identity)+"-part-0") return {};
        ++invalidations;
        invalidate_attempt_selection(root / "tasks", identity);
        scheduler.invalidate(identity, "test lost producer");
        selected.erase(10); gate->published.erase(10); journal.invalidate(10);
        if (cancel_during_repair) cancel_requested = true;
        return 10;
    };
    if (cancel_during_repair) {
        bool was_cancelled = false;
        try { dag.run(scheduler, hooks); } catch (const Cancelled &) { was_cancelled = true; }
        check(was_cancelled && gate->failure_seen && !gate->producer_recomputed, "cancel during FetchFailed did not fence repair");
        for (const auto &attempt : scheduler.attempts()) check(attempt.identity.attempt_id == 0, "cancelled repair dispatched a new Attempt");
        scheduler.abandon(true); journal.abort(true); return;
    }
    dag.run(scheduler, hooks);
    check(gate->maximum_active == (shared_failure?3u:2u) && gate->published.size() == (shared_failure?5u:scenario == RecoveryScenario::WorkerLossNoDemand?3u:4u) && gate->active.empty(), "branched DAG did not converge");
    check(load_attempt_checkpoints(root / "tasks", "dag").size() == (shared_failure ? 8u : repair_failure ? 6u : 4u), "event pump lost durable selections");
    check(repairs == (shared_failure ? 2u : repair_failure ? 1u : 0u), "unexpected dependency repair count");
    check(invalidations == (repair_failure || worker_loss ? 1u : 0u), "stale shared consumer invalidated a replacement producer");
    check(worker_loss_events == (worker_loss ? 1u : 0u), "Worker loss event duplicated or missing");
    if (scenario == RecoveryScenario::WorkerLossNoDemand)
        check(!gate->producer_recomputed, "completed downstream caused unnecessary upstream repair");
    const auto empty = scheduler.submit_tasks({99, 1}, {});
    const auto events = scheduler.poll();
    check(events.size() == 1 && events[0].task_set == empty && events[0].results.empty(), "restored-only Stage did not finish");
    check(scheduler.poll().empty(), "completion delivered twice");
    rejects([&] { scheduler.submit_tasks({30, 1}, {request(30)}); });
    if (repair_failure) check(gate->producer_recomputed, "producer was not repaired beside the running sibling");
}
RemoteTask simulated_task(const std::string &query, uint32_t stage, uint32_t task) {
    RemoteTask result;
    result.spec.identity = {query, stage, task, 0};
    result.spec.operation = TaskOperation::ScanProject;
    result.spec.input_schema = result.spec.output_schema = raw_schema();
    result.spec.local_sql = "SELECT * FROM input";
    result.spec.output_directory = "/output";
    result.spec.inputs = {{{},0,{},true}}; result.files = {{}};
    return result;
}
// The cancelled old-round peer deliberately reports success late. That result
// must never reach output validation/selection, even after the new round starts.
class RetiringBackend final : public SchedulerBackend {
public:
    std::vector<SchedulingNode> nodes{{{"127.0.0.1",1},"instance",true,2}, {{"127.0.0.1",2},"other",true,1}};
    std::set<std::string> active;
    bool executor_loss = false, malformed = false;
    unsigned cancelled = 0;
    void initialize(const std::vector<Endpoint> &, bool) override {}
    void refresh() override {}
    std::vector<SchedulingNode> &workers() override { return nodes; }
    void submit(size_t, const RemoteTask &request) override {
        check(active.insert(remote_task_key(request.spec.identity)).second, "duplicate Attempt executed");
    }
    RemoteStatus status(size_t, const TaskIdentity &id) override {
        active.erase(remote_task_key(id));
        if (!id.attempt_id && id.task_id == 0)
            return executor_loss ? RemoteStatus{"lost",1,"test Executor loss",{}, {}} :
                RemoteStatus{"fetch_failed",1,"test input loss",{},0};
        ResultManifest result{id, TaskOperation::ScanProject,
            {{0,fs::path("/objects")/(remote_task_key(id)+"-part-0"),1,100}}};
        if (malformed) result.identity.task_id = 999;
        return {"succeeded",1,{},result,{}};
    }
    void cancel(size_t, const TaskIdentity &) override { ++cancelled; }
};
void retired_rounds(const fs::path &root, bool executor_loss = false) {
    auto backend = std::make_unique<RetiringBackend>(); auto *remote = backend.get();
    remote->executor_loss = executor_loss;
    std::vector<TaskIdentity> accepted;
    bool cancelled = false;
    NetworkSchedulingCallbacks hooks;
    hooks.check_cancelled = [&] { if (cancelled) throw Cancelled(); };
    hooks.submit_fenced = [&](const auto &action) { if (cancelled) throw Cancelled(); action(); };
    hooks.prepare_result = [&](const RemoteTask &request, const auto &, const auto &result) {
        check(result.identity == request.spec.identity, "bad result identity");
        accepted.push_back(request.spec.identity);
        return PreparedTaskResult{{},{std::string(64,'a')},[]{}};
    };
    hooks.event = [](const auto &) {};
    TaskSchedulerImpl scheduler("retire",root/"tasks",{},{},hooks,std::move(backend));
    scheduler.initialize({},false);
    auto task = [&](uint32_t id) { return simulated_task("retire",1,id); };
    const auto first = scheduler.submit_tasks({1,1}, executor_loss ? std::vector<RemoteTask>{task(0)} : std::vector<RemoteTask>{task(0),task(1)});
    check(scheduler.poll().empty(), "new tasks completed before dispatch");
    auto failed = scheduler.poll();
    if (!executor_loss) {
        check(failed.size()==1 && failed[0].task_set==first && failed[0].execution.round==1 &&
            failed[0].kind==TaskSetEventKind::FetchFailed && !failed[0].reason.counts_towards_task_failures(), "FetchFailed classification/round lost");
        scheduler.submit_tasks({1,2},{task(0),task(1)});
    } else check(failed.empty(), "Executor loss aborted the Stage instead of retrying its task");
    std::vector<TaskSetEvent> finished;
    for (unsigned i=0;i<20 && finished.empty();++i) finished=scheduler.poll();
    check(finished.size()==1 && finished[0].kind==TaskSetEventKind::Completed &&
        finished[0].execution.round==(executor_loss?1u:2u), "replacement Stage completion lost");
    check(accepted.size()==(executor_loss?1u:2u), "late retired output reached selection");
    for (const auto &id:accepted) check(id.attempt_id==1,"old-round result selected");
    if (!executor_loss) check(remote->cancelled==1,"old Stage peer not retired");
    check(scheduler.poll().empty(), "old Stage emitted another completion");
    remote->malformed = true;
    scheduler.submit_tasks({3,1},{simulated_task("retire",3,1)});
    check(scheduler.poll().empty(), "malformed result arrived before dispatch");
    const auto invalid = scheduler.poll();
    check(invalid.size()==1 && invalid[0].kind==TaskSetEventKind::Failed &&
        invalid[0].reason.kind==TaskFailureKind::InvalidResult, "malformed result was retried as infrastructure loss");
    check(scheduler.poll().empty(), "invalid result caused another Attempt");
    // Cancellation is checked before admission and before the actual RPC.
    cancelled=true;
    rejects([&] { scheduler.submit_tasks({2,1},{simulated_task("retire",2,0)}); });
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
    TaskSchedulerImpl scheduler("batch",root / "tasks",{},placement,callbacks,std::move(backend));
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
                invalidate_attempt_selection(root / "tasks",{"batch",1,task,0});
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
int main() {
    const auto root = fs::temp_directory_path() / ("cspark-control-" + std::to_string(getpid()));
    try {
        fs::create_directories(root);
        membership_loss_classification(); selected_worker_loss(root / "batch-loss");
        fifo(); stages(root); dag_scheduling(root / "dag"); dag_scheduling(root / "repair", RecoveryScenario::SingleLoss);
        dag_scheduling(root / "shared-stale", RecoveryScenario::StaleConsumer);
        dag_scheduling(root / "shared-simultaneous", RecoveryScenario::ConcurrentConsumers);
        dag_scheduling(root / "cancel-repair", RecoveryScenario::Cancel);
        dag_scheduling(root / "worker-loss", RecoveryScenario::WorkerLoss);
        dag_scheduling(root / "worker-loss-no-demand", RecoveryScenario::WorkerLossNoDemand);
        retired_rounds(root / "retire"); retired_rounds(root / "executor-loss", true);
        fs::remove_all(root);
        std::cout << "PASS FIFO, stage epochs, simultaneous branches, dependency publication, incremental child scheduling and capacity\n";
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << " root=" << root << '\n'; return 1; }
}
