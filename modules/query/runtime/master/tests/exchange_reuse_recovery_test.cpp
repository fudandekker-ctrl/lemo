#include "gtest_runner.hpp"
#include "shared_worker_fixture.hpp"
#include "../../../../../tests/scheduler_backend_fixture.hpp"
#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "lemo/master/output_tracker.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/protocol/worker_wire.hpp"
#include "lemo/master/dag_scheduler.hpp"
#include "lemo/common/cancellation.hpp"
#include <atomic>
#include <mutex>

namespace lemo::test {
// Test Worker at the SchedulerBackend boundary: use the production compiled
// graph and output tracker, but control fault ordering without sleeps or disk races.
class ExchangeRecoveryWorker final : public lemo::test::SchedulerBackendFixture {
public:
    enum class Fault { Fetch, CancelBeforeRepair, CancelRunningRepair };
    std::vector<SchedulingNode> nodes{{{"127.0.0.1", 1},
                                       "reuse-test-worker",
                                       true,
                                       64,
                                       "reuse-test-registration",
                                       true,
                                       false,
                                       false,
                                       WorkerInventory{}.task_protocol}};
    std::map<std::string, RemoteTask> requests;
    std::set<std::string> active, cancelled;
    uint32_t producer = 0, producer_task = 0;
    Fault fault = Fault::Fetch;
    std::atomic<bool> repair_running{false};
    std::atomic<unsigned> failures{0}, repairs{0};
    std::mutex mutex;
    void initialize() override {}
    void refresh() override {}
    std::vector<SchedulingNode> &workers() override { return nodes; }
    void submit(size_t, const RemoteTask &task) override {
        std::lock_guard<std::mutex> lock(mutex);
        const auto key = remote_task_key(task.spec.identity);
        if (!requests.emplace(key, task).second) throw std::runtime_error("duplicate shared Attempt send");
        active.insert(key);
        const auto &id = task.spec.identity;
        if (id.stage_id == producer && id.attempt_id > 0) {
            if (id.task_id != producer_task || ++repairs != 1)
                throw std::runtime_error("shared repair replayed healthy task or launched twice");
            repair_running = true;
        }
    }
    RemoteStatus status(size_t, const TaskIdentity &identity) override {
        std::lock_guard<std::mutex> lock(mutex);
        const auto key = remote_task_key(identity);
        // Retirement may cancel a reserved Attempt before submit. The fake
        // Worker fences that identity and acknowledges its terminal cancellation.
        if (cancelled.count(key)) return {"cancelled", 1, {}, {}, {}};
        const auto found = requests.find(key);
        if (found == requests.end()) throw std::runtime_error("reuse Worker status before submit: " + key);
        const auto &task = found->second;
        if (identity.stage_id == producer && identity.attempt_id > 0 && fault == Fault::CancelRunningRepair)
            return {"running", 1, {}, {}, {}};
        for (uint32_t i = 0; i < task.files.size(); ++i) {
            const auto lost = remote_task_key({identity.query_id, producer, producer_task, 0});
            if (task.files[i].key.rfind(lost + "-", 0) == 0) {
                ++failures;
                active.erase(key);
                return {"fetch_failed",
                        1,
                        TaskFailure{TaskFailureCategory::Fetch, "test Worker lost shared output", i, {}},
                        {},
                        {}};
            }
        }
        ResultManifest result{identity, {}};
        for (const auto &port : task.spec.output_ports) {
            const auto count = partitioned_output(port.layout) ? port.buckets : 1;
            for (uint32_t i = 0; i < count; ++i) {
                const auto partition = partitioned_output(port.layout) ? i : port.partition;
                result.outputs.push_back({partition,
                                          std::filesystem::path("/objects") /
                                              (remote_task_key(identity) + output_suffix(port.port, partition)),
                                          1, 100, port.port});
            }
        }
        active.erase(key);
        return {"succeeded", 1, {}, result, {}};
    }
    void cancel(size_t, const TaskIdentity &id) override {
        std::lock_guard<std::mutex> lock(mutex);
        const auto key = remote_task_key(id);
        cancelled.insert(key);
        active.erase(key);
    }
    bool close_query(size_t, const std::string &) override {
        std::lock_guard<std::mutex> lock(mutex);
        active.clear();
        return true;
    }
};

using Fault = ExchangeRecoveryWorker::Fault;
class ExchangeRecovery : public testing::TestWithParam<Fault> {};
TEST_P(ExchangeRecovery, FencesStaleFailuresAndPreservesFrozenPlan) {
    FixtureDirectory root("lemo-exchange-recovery-");
    const auto plan = native_shuffle_tasks({root.path / "a.parquet", root.path / "b.parquet"}, 3);
    const auto fault = GetParam();
    std::set<uint32_t> exchange_producers;
    for (const auto &stage : plan.stages)
        for (const auto &exchange : stage.exchanges)
            if (exchange.kind == ExchangeKind::Hash || exchange.kind == ExchangeKind::Broadcast)
                exchange_producers.insert(stage.id);
    std::map<std::pair<uint32_t, uint32_t>, unsigned> uses;
    for (const auto &stage : plan.stages)
        for (const auto &task : stage.tasks)
            for (const auto &input : task.inputs)
                if (input.producer && exchange_producers.count(input.producer->stage_id))
                    ++uses[{input.producer->stage_id, input.producer->task_id}];
    if (uses.empty()) throw std::runtime_error("reuse recovery fixture has no producer");
    const auto victim = std::max_element(uses.begin(), uses.end(), [](const auto &a, const auto &b) {
                            return a.second < b.second;
                        })->first;
    const auto frozen = encode_plan(plan, "reuse-recovery");
    {
        const auto &directory = root.path;
        StageOutputTracker outputs(plan, "reuse-recovery", std::string(64, 'a'), directory);
        DAGScheduler dag(plan, outputs);
        auto backend = std::make_unique<ExchangeRecoveryWorker>();
        auto *worker = backend.get();
        worker->producer = victim.first;
        worker->producer_task = victim.second;
        worker->fault = fault;
        std::atomic<bool> cancel_requested{false};
        NetworkSchedulingCallbacks callbacks;
        callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
        callbacks.check_cancelled = [&] {
            if (cancel_requested || (fault == Fault::CancelRunningRepair && worker->repair_running))
                throw Cancelled();
        };
        callbacks.submit_fenced = [&](const auto &action) {
            callbacks.check_cancelled();
            action();
        };
        callbacks.read_result = [](const auto &, const auto &, const ResultManifest &result) {
            return std::vector<std::string>(result.outputs.size(), std::string(64, 'a'));
        };
        callbacks.confirm_result = [&](const auto &, const SchedulingWorker &node, const ResultManifest &result,
                                       const auto &hashes) {
            return PreparedTaskResult{[&, node, result, hashes] {
                std::vector<RemoteFile> files;
                for (const auto &file : result.outputs)
                    files.push_back({node.endpoint,
                                     remote_task_key(result.identity) + output_suffix(file.port, file.partition),
                                     file.bytes,
                                     {},
                                     {},
                                     InputOrigin::ExchangeOutput});
                outputs.selected({result, files, node, hashes});
            }};
        };
        callbacks.event = [](const auto &) {};
        TaskSchedulerImpl scheduler_owner;
        auto scheduler_context = scheduler_owner.create_query(
            "reuse-recovery", {}, {}, lemo::test::with_dispatch(callbacks), std::move(backend));
        auto &scheduler = *scheduler_context;
        scheduler.initialize();
        unsigned invalidations = 0, turns = 0;
        std::optional<RemoteTask> old_consumer;
        DAGScheduler::Callbacks hooks;
        hooks.make_task = [&](const PlanStage &stage, const PlanTask &task) {
            RemoteTask request;
            request.spec = plan_task_spec(plan, stage, task, {"reuse-recovery", stage.id, task.id, 0}, "/outputs");
            for (const auto &input : task.inputs) {
                if (input.producer) {
                    request.files.push_back(outputs.input(*input.producer));
                    request.spec.inputs[request.files.size() - 1] = {"/network/input", 100};
                } else {
                    request.files.push_back({});
                    request.spec.inputs[request.files.size() - 1] = {{}, 0, {}, true};
                }
            }
            for (size_t i = 0; i < task.inputs.size(); ++i)
                if (task.inputs[i].producer && task.inputs[i].producer->stage_id == victim.first &&
                    task.inputs[i].producer->task_id == victim.second && !old_consumer)
                    old_consumer = request;
            return request;
        };
        hooks.invalidated = [&](const TaskIdentity &, const std::string &) {
            if (++invalidations != 1)
                throw std::runtime_error("concurrent failures invalidated shared output twice");
            if (fault == Fault::CancelBeforeRepair) cancel_requested = true;
        };
        bool was_cancelled = false;
        std::vector<TaskSetEvent> delayed_failures;
        const char *operation = "cancellation";
        try {
            while (!dag.finished()) {
                if (++turns > 200) throw std::runtime_error("shared recovery did not converge");
                callbacks.check_cancelled();
                operation = "submit ready";
                dag.submit_ready(scheduler, hooks);
                operation = "wait events";
                const auto events =
                    scheduler.wait_events(std::chrono::steady_clock::now() + std::chrono::milliseconds(5));
                operation = "handle events";
                dag.handle_events(scheduler, hooks, events, {});
                // Retain/replay old failures across repair and consumer rounds.
                // A consumer round has one terminal event, even with fan-out.
                for (const auto &event : events)
                    if (event.kind == TaskSetEventKind::FetchFailed) delayed_failures.push_back(event);
                operation = "replay stale failures";
                dag.handle_events(scheduler, hooks, delayed_failures, {});
            }
        } catch (const Cancelled &) {
            was_cancelled = true;
        } catch (const std::exception &error) {
            throw std::runtime_error(std::string("shared recovery ") + operation + ": " + error.what());
        }
        if (invalidations != 1 || worker->failures == 0) throw std::runtime_error("shared loss was not exercised");
        if (fault == Fault::Fetch) {
            if (was_cancelled || !dag.finished() || worker->repairs != 1 || !old_consumer)
                throw std::runtime_error("shared output did not repair exactly once");
            for (uint32_t i = 0; i < old_consumer->files.size(); ++i) {
                const auto &input = old_consumer->files[i];
                const auto lost = remote_task_key({"reuse-recovery", victim.first, victim.second, 0});
                if (input.key.rfind(lost + "-", 0) == 0 && outputs.input_lost(*old_consumer, i))
                    throw std::runtime_error("late FetchFailed invalidated replacement output");
            }
            const auto replacement = outputs.find(victim.first, victim.second)->local.identity;
            if (replacement.attempt_id != 1 ||
                dag.output_lost({"reuse-recovery", victim.first, victim.second, 0}, scheduler, hooks, "late loss"))
                throw std::runtime_error("old shared Attempt remained authoritative");
        } else {
            if (!was_cancelled || dag.finished() ||
                worker->repairs != (fault == Fault::CancelRunningRepair ? 1u : 0u))
                throw std::runtime_error("cancellation failed to fence shared repair/publication");
            scheduler.abandon(true);
            dag.abort(true);
        }
        scheduler.detach();
        if (!scheduler.close_query(0) || !worker->active.empty())
            throw std::runtime_error("shared query cleanup leaked work");
        if (encode_plan(plan, "reuse-recovery") != frozen)
            throw std::runtime_error("recovery rewrote frozen plan");
    }
    root.remove();
}

INSTANTIATE_TEST_SUITE_P(TaskHandoff, ExchangeRecovery,
                         testing::Values(Fault::Fetch, Fault::CancelBeforeRepair, Fault::CancelRunningRepair),
                         [](const auto &info) {
                             switch (info.param) {
                             case Fault::Fetch:
                                 return "Fetch";
                             case Fault::CancelBeforeRepair:
                                 return "CancelBeforeRepair";
                             case Fault::CancelRunningRepair:
                                 return "CancelRunningRepair";
                             }
                             return "Unknown";
                         });
} // namespace lemo::test
