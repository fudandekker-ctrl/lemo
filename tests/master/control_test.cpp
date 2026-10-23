#include "cspark/master/fifo_queue.hpp"
#include "cspark/master/dag_scheduler.hpp"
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
    a.ready(retry, candidates); ledger.release(worker, one);
    check(!reserve_worker(candidates, 0, two, b), "retry lost query priority");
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
    bool fetch_failure = false, failure_seen = false;
    void initialize(const std::vector<Endpoint> &, bool) override {}
    void refresh() override {}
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
        if (stage == 10) check(launched.count(20), "independent Stage was serialized");
        if (stage == 20 && (!launched.count(30) || (fetch_failure && !failure_seen))) return {"running", 1, {}, {}, {}};
        if (fetch_failure && stage == 30 && identity.attempt_id == 0) {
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
void dag_scheduling(const fs::path &root, bool repair_failure = false) {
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
    auto backend = std::make_unique<GatedBackend>(); auto *gate = backend.get();
    gate->fetch_failure = repair_failure;
    unsigned checks = 0;
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled = [&] { check(++checks < 200, "DAG event pump failed to progress"); };
    callbacks.submit_fenced = [](const auto &action) { action(); };
    callbacks.prepare_result = [](const auto &, const auto &, const auto &) {
        return PreparedTaskResult{{}, {std::string(64, 'a')}, [] {}};
    };
    callbacks.event = [](const auto &) {};
    TaskSchedulerImpl scheduler("dag", root / "tasks", {}, {}, callbacks, std::move(backend));
    scheduler.initialize({}, false);
    auto request = [&](uint32_t id) {
        const auto stage = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == id; });
        RemoteTask task;
        task.spec = plan_task_spec(plan, *stage, stage->tasks[0], {"dag", id, 0, 0}, "/output");
        task.spec.inputs = {{{}, 0, {}, true}}; task.files = {{}};
        return task;
    };
    unsigned repairs = 0;
    TaskSchedulerImpl::RepairInput repair = [&](const RemoteTask &failed, uint32_t) {
        check(gate->active.empty(), "recursive input repair retained a peer's execution slots");
        ++repairs;
        const auto results = scheduler.run({request(10)}, {}, 2);
        check(results.size() == 1 && results[0].identity.attempt_id == 1, "repair reused producer Attempt identity");
        return failed;
    };
    DAGScheduler dag(plan);
    dag.run(scheduler, [&](uint32_t id) {
        return scheduler.submit_tasks({request(id)}, repair, 1);
    }, [&](uint32_t id, const auto &results) {
        check(results.size() == 1 && results[0].identity.stage_id == id, "completion assigned to wrong Stage");
        check(gate->published.insert(id).second, "Stage completed twice");
    });
    check(gate->maximum_active == 2 && gate->published.size() == 4 && gate->active.empty(), "branched DAG did not converge");
    check(load_attempt_checkpoints(root / "tasks", "dag").size() == (repair_failure ? 6u : 4u), "event pump lost durable selections");
    check(repairs == (repair_failure ? 1u : 0u), "unexpected dependency repair count");
    const auto empty = scheduler.submit_tasks({}, {}, 2);
    const auto events = scheduler.poll();
    check(events.size() == 1 && events[0].task_set == empty && events[0].results.empty(), "restored-only Stage did not finish");
    check(scheduler.poll().empty(), "completion delivered twice");
}
int main() {
    const auto root = fs::temp_directory_path() / ("cspark-control-" + std::to_string(getpid()));
    try {
        fs::create_directories(root);
        fifo(); stages(root); dag_scheduling(root / "dag"); dag_scheduling(root / "repair", true);
        fs::remove_all(root);
        std::cout << "PASS FIFO, stage epochs, simultaneous branches, dependency publication, incremental child scheduling and capacity\n";
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << " root=" << root << '\n'; return 1; }
}
