#include "gtest_runner.hpp"
#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "../../../../../tests/selected_output_fixture.hpp"
#include "../../../../../tests/scheduler_backend_fixture.hpp"
#include "lemo/master/dag_scheduler.hpp"
#include "lemo/master/shuffle_metadata.hpp"
#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <future>
#include <iostream>
#include <map>
#include <mutex>
#include <tuple>

namespace {
using namespace lemo;
using namespace std::chrono_literals;
namespace fs = std::filesystem;
enum class DagScript { Success, FirstConsumerFetchFailure, EveryConsumerFetchFailure };

class DagBackend final : public test::SchedulerBackendFixture {
public:
    std::vector<SchedulingNode> nodes{{{"127.0.0.1", 9001}, "worker-a", true, 2, "registration-a"}};
    std::atomic<bool> hold_independent{false};
    std::atomic<DagScript> script{DagScript::Success};
    void initialize() override {
        const WorkerInventory inventory;
        nodes[0].task_protocol = inventory.task_protocol; nodes[0].remote_protocol = inventory.remote_protocol;
    }
    void refresh() override {}
    std::vector<SchedulingNode> &workers() override { return nodes; }
    void submit(size_t, const RemoteTask &request) override {
        std::lock_guard<std::mutex> lock(mutex_);
        requests_.emplace(remote_task_key(request.spec.identity), request);
        sent_.push_back(request.spec.identity);
    }
    void cancel(size_t, const TaskIdentity &) override {}
    bool close_query(size_t, const std::string &) override { return true; }
    RemoteStatus status(size_t, const TaskIdentity &identity) override {
        if (identity.stage_id == 2 && hold_independent) return {"running", 1, {}, {}, {}};
        if (identity.stage_id == 1 && (script == DagScript::EveryConsumerFetchFailure ||
            (script == DagScript::FirstConsumerFetchFailure && identity.attempt_id == 0)))
            return {"fetch_failed", 1, TaskFailure{TaskFailureCategory::Fetch, "fixture input unavailable", 0, {}}, {}, {}};
        RemoteTask request;
        { std::lock_guard<std::mutex> lock(mutex_); request = requests_.at(remote_task_key(identity)); }
        ResultManifest result{identity, {}};
        for (const auto &port : request.spec.output_ports) {
            const auto count = partitioned_output(port.layout) ? port.buckets : 1;
            for (uint32_t bucket = 0; bucket < count; ++bucket) {
                const auto partition = partitioned_output(port.layout) ? bucket : port.partition;
                result.outputs.push_back({partition, fs::path("/objects") /
                    (remote_task_key(identity) + output_suffix(port.port, partition)), 2, 10, port.port});
            }
        }
        return {"succeeded", 1, {}, result, {}};
    }
    std::vector<TaskIdentity> sent() const { std::lock_guard<std::mutex> lock(mutex_); return sent_; }
    std::vector<std::string> input_keys(const TaskIdentity &id) const {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<std::string> keys;
        for (const auto &file : requests_.at(remote_task_key(id)).files) keys.push_back(file.key);
        return keys;
    }
private:
    mutable std::mutex mutex_;
    std::map<std::string, RemoteTask> requests_;
    std::vector<TaskIdentity> sent_;
};

class DagControlContracts : public ::testing::Test {
protected:
    fs::path root;
    ExecutionPlan plan;
    std::shared_ptr<const ExecutionPlanSnapshot> snapshot;
    std::unique_ptr<StageOutputTracker> outputs;
    std::unique_ptr<DAGScheduler> dag;
    std::unique_ptr<TaskSchedulerImpl> owner;
    std::shared_ptr<TaskSchedulerQuery> query;
    DagBackend *backend = nullptr;
    DAGScheduler::Callbacks callbacks;
    std::shared_ptr<SchedulingSignal> changes = std::make_shared<SchedulingSignal>();
    std::atomic<bool> cancelled{false};
    bool versioned_scan = false;
    using Begin = std::tuple<uint32_t, uint64_t, std::vector<uint32_t>>;
    std::vector<Begin> begun;
    std::vector<std::pair<uint32_t, uint64_t>> committed;
    std::vector<uint32_t> completed;
    std::vector<TaskIdentity> invalidated;
    OutputTracker::InputSnapshot initial_inputs;
    std::shared_ptr<const Materialization> initial_source;

    virtual NetworkOptions options() const {
        NetworkOptions value; value.max_stage_attempts = 3; value.max_consecutive_stage_attempts = 2; return value;
    }
    void SetUp() override {
        auto pattern = (fs::temp_directory_path() / "lemo-dag-lifecycle-XXXXXX").string();
        const auto directory = ::mkdtemp(pattern.data()); ASSERT_NE(directory, nullptr);
        root = directory;
        // Two real native map definitions feed one reduce partition. Only metadata
        // is bound; source files and Task computations are never executed here.
        plan = test::native_shuffle_tasks({root / "a.parquet", root / "b.parquet"}, 1);
        snapshot = make_plan_snapshot(plan, "dag-lifecycle");
        outputs = std::make_unique<StageOutputTracker>(snapshot, "dag-lifecycle", snapshot->sha256(), root);
        dag = std::make_unique<DAGScheduler>(snapshot, *outputs);
        owner = std::make_unique<TaskSchedulerImpl>();
        auto transport = std::make_unique<DagBackend>(); backend = transport.get();
        SchedulingHooks resources;
        resources.discover = [this] { return std::vector<SchedulingWorker>{backend->nodes[0].descriptor()}; };
        resources.reserve = [](const auto &, const auto &) { return true; };
        resources.release = [](const auto &, const auto &) {};
        resources.valid = [](const auto &) { return true; };
        resources.accept = [](const auto &, const auto &publish) { publish(); return true; };
        resources.finish_query = [](const auto &, const auto &, bool) {};
        NetworkSchedulingCallbacks network;
        network.check_cancelled = [this] { if (cancelled) throw Cancelled(); };
        network.subscribe_execution = [signal = changes](auto wake) { return signal->subscribe(std::move(wake)); };
        network.submit_fenced = [](const auto &publish) { publish(); };
        network.acquire_dispatch = [] { return std::make_shared<int>(1); };
        network.prepare_task = [](RemoteTask request) { return make_remote_task_snapshot(std::move(request)); };
        network.event = [](const RemoteAttempt &) {};
        network.read_result = [](const auto &, const auto &, const auto &result) {
            return std::vector<std::string>(result.outputs.size(), std::string(64, 'b'));
        };
        network.confirm_result = [this](const auto &, const auto &worker, const auto &result, const auto &hashes) {
            auto receipt = test::selected_output(result); receipt.worker = worker; receipt.sha256 = hashes;
            for (auto &source : receipt.sources) source.owner = worker.endpoint;
            return PreparedTaskResult{[this, receipt = std::move(receipt)]() mutable {
                outputs->selected(std::move(receipt));
            }};
        };
        query = owner->create_query("dag-lifecycle", options(), resources, network, std::move(transport));
        query->initialize();
        callbacks.make_task = [this](const auto &stage, const auto &task) { return make_task(stage, task); };
        callbacks.before_begin = [this](const auto &stage, auto round, const auto &tasks) {
            begun.emplace_back(stage.id, round, tasks);
            if (stage.id == 1 && !initial_source) {
                initial_source = outputs->materialization_snapshot(0); initial_inputs = outputs->inputs(1);
            }
        };
        callbacks.completed = [this](auto stage) { completed.push_back(stage); };
        callbacks.committed = [this](auto stage, auto round) { committed.emplace_back(stage, round); };
        callbacks.invalidated = [this](const auto &identity, const auto &) { invalidated.push_back(identity); };
        callbacks.versioned_scan_dependency = [this](auto stage) { return versioned_scan && stage == 0; };
    }
    void TearDown() override {
        if (query) query->detach();
        query.reset(); owner.reset(); dag.reset(); outputs.reset();
        initial_inputs.clear(); initial_source.reset(); snapshot.reset();
        drain_logging();
        if (root.empty()) return;
        if (HasFailure()) { std::cerr << "DAG lifecycle UT artifacts: " << root << '\n'; return; }
        std::error_code error; fs::remove_all(root, error); EXPECT_FALSE(error) << error.message();
    }
    RemoteTask make_task(const PlanStage &stage, const PlanTask &task) const {
        RemoteTask request;
        request.spec = plan_task_spec(plan, stage, task, {"dag-lifecycle", stage.id, task.id, 0}, root / "task-output");
        request.files.resize(task.inputs.size());
        for (size_t index = 0; index < task.inputs.size(); ++index) if (task.inputs[index].producer) {
            std::string hash;
            request.files[index] = outputs->input(*task.inputs[index].producer, &hash);
            request.spec.inputs[index].bytes = request.files[index].bytes;
            request.input_sha256.emplace(static_cast<uint32_t>(index), std::move(hash));
        }
        return request;
    }
    void execute(bool exchanges_only = false, std::set<uint32_t> targets = {0}) {
        // Exercise the production event pump. On a fixture deadline, wake the
        // actual cancellation subscription before the future joins.
        auto running = std::async(std::launch::async, [this, exchanges_only, targets] {
            if (exchanges_only) dag->run_exchanges(*query, callbacks, targets);
            else dag->run(*query, callbacks);
        });
        struct CancelOnTimeout {
            std::atomic<bool> &cancelled;
            std::shared_ptr<SchedulingSignal> changes;
            bool armed = true;
            ~CancelOnTimeout() { if (armed) { cancelled = true; changes->notify(); } }
        } cancel{cancelled, changes};
        if (running.wait_for(5s) != std::future_status::ready)
            throw std::runtime_error("DAG UT event pump deadline");
        cancel.armed = false;
        try { running.get(); } catch (const std::exception &error) {
            std::cerr << "DAG execution failure: " << error.what() << '\n';
            throw;
        }
    }
    const SelectedStageOutput &selection(uint32_t stage, uint32_t task) const {
        const auto *value = outputs->find(stage, task);
        if (!value) throw std::logic_error("DAG UT expected a selected output");
        return *value;
    }
    uint64_t generation(uint32_t stage) const {
        const auto value = outputs->materialization_snapshot(stage);
        if (!value) throw std::logic_error("DAG UT expected a materialization");
        return value->generation;
    }
    size_t sends(uint32_t stage, uint32_t task) const {
        const auto all = backend->sent();
        return std::count_if(all.begin(), all.end(), [&](const auto &id) { return id.stage_id == stage && id.task_id == task; });
    }
    void expect_finished() const {
        EXPECT_TRUE(dag->finished()); EXPECT_TRUE(outputs->ready(0)); EXPECT_TRUE(outputs->ready(1));
        EXPECT_TRUE(outputs->missing(0).empty()); EXPECT_TRUE(outputs->missing(1).empty());
    }
};
class DagEventContracts : public DagControlContracts {
protected:
    void install_sparse_maps(bool reverse_tracker = false) {
        for (auto &task : plan.stages.front().tasks) {
            task.partition_id = task.id;
            task.id = task.id ? 2 : 9;
        }
        for (auto &input : plan.stages.back().tasks.front().inputs)
            input.producer->task_id = input.producer->task_id ? 2 : 9;
        snapshot = make_plan_snapshot(plan, "dag-lifecycle");
        auto tracked = plan;
        if (reverse_tracker) std::reverse(tracked.stages.front().tasks.begin(), tracked.stages.front().tasks.end());
        dag->replace_unstarted_tasks(snapshot, {0, 1}, [&] { outputs->replace_unstarted_tasks(tracked, {0, 1}); });
    }
};
class DagRecoveryContracts : public DagControlContracts {
protected:
    // Both 1 and 2 read all maps of the same Hash output. Stage 3 reaches
    // the same result (4) but has no dependency on the shared producer.
    void install_fanout() {
        auto other_reader = plan.stages.at(1);
        other_reader.id = 2;
        plan.stages.push_back(std::move(other_reader));
        auto independent = test::native_partitioned_scan({root / "independent.parquet"}, 1).stages.front();
        independent.id = 3;
        independent.exchanges.clear();
        independent.tasks.front().output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
        plan.stages.push_back(std::move(independent));

        PlanStage merge;
        merge.id = 4;
        merge.native_fragment = test::native_dependency_fragment(3);
        PlanTask task;
        task.id = 0;
        for (uint32_t slot = 0; slot < 3; ++slot) {
            const auto &sources = merge.native_fragment->sources;
            const auto source = std::find_if(sources.begin(), sources.end(), [&](const auto &value) {
                return value.identity == "dependency_" + std::to_string(slot);
            });
            if (source == sources.end()) throw std::logic_error("missing merge dependency");
            task.inputs.push_back({{}, ProducerPartition{slot + 1, 0, 0, 0}});
            task.input_ports.push_back({source->port, {slot}, PartitionReadKind::Narrow, 0});
        }
        task.output_ports.emplace_back();
        merge.tasks.push_back(std::move(task));
        plan.result_stage = merge.id;
        plan.stages.push_back(std::move(merge));
        snapshot = make_plan_snapshot(plan, "dag-lifecycle");
        dag.reset();
        outputs = std::make_unique<StageOutputTracker>(snapshot, snapshot->query(), snapshot->sha256(), root);
        dag = std::make_unique<DAGScheduler>(snapshot, *outputs);
    }
};
class DagStageBudgetContracts : public DagControlContracts {
protected:
    NetworkOptions options() const override {
        auto value = DagControlContracts::options(); value.max_stage_attempts = 2; return value;
    }
};


class DagStageBudgetFloorContracts : public DagControlContracts {
protected:
    NetworkOptions options() const override {
        auto value = DagControlContracts::options(); value.max_stage_attempts = 1; return value;
    }
};

TEST_F(DagEventContracts, ParentsCommitBeforeConsumerBeginsAndSelectedReceiptsRemainQueryOwned) {
    ASSERT_NO_THROW(execute()); expect_finished();
    EXPECT_EQ(begun, (std::vector<Begin>{{0, 1, {0, 1}}, {1, 1, {0}}}));
    EXPECT_EQ(committed, (std::vector<std::pair<uint32_t, uint64_t>>{{0, 1}, {1, 1}}));
    EXPECT_EQ(completed, (std::vector<uint32_t>{0, 1}));
    EXPECT_TRUE(invalidated.empty()); EXPECT_EQ(backend->sent().size(), 3u);
    ASSERT_NE(initial_source, nullptr); EXPECT_EQ(initial_source->generation, 1u);
    EXPECT_EQ(initial_inputs.size(), 2u); EXPECT_EQ(generation(1), 1u);
    query->detach(); EXPECT_TRUE(outputs->ready(1));
    EXPECT_EQ(selection(1, 0).local.identity, (TaskIdentity{"dag-lifecycle", 1, 0, 0}));
}

TEST_F(DagEventContracts, ExchangeOnlyExecutionRejectsInvalidRootsAndKeepsResultSuffixUnsubmitted) {
    EXPECT_THROW(dag->run_exchanges(*query, callbacks, {}), std::runtime_error);
    EXPECT_THROW(dag->run_exchanges(*query, callbacks, {99}), std::runtime_error);
    EXPECT_THROW(dag->run_exchanges(*query, callbacks, {1}), std::runtime_error);
    EXPECT_TRUE(backend->sent().empty());
    ASSERT_NO_THROW(execute(true));
    EXPECT_TRUE(dag->finished()); EXPECT_TRUE(outputs->ready(0)); EXPECT_FALSE(outputs->ready(1));
    EXPECT_EQ(begun, (std::vector<Begin>{{0, 1, {0, 1}}})); EXPECT_EQ(backend->sent().size(), 2u);
    EXPECT_EQ(query->last_stage_round(1), 0u); EXPECT_EQ(outputs->missing(1), (std::vector<uint32_t>{0}));
    EXPECT_THROW(dag->run_exchanges(*query, callbacks, {0}), std::runtime_error);
    ASSERT_NO_THROW(execute()); // The restricted root set survives later pumping.
    EXPECT_EQ(backend->sent().size(), 2u); EXPECT_EQ(query->last_stage_round(1), 0u);
}

TEST_F(DagEventContracts, MixedRootsReleaseChildBeforeUnrelatedProducerCompletes) {
    // 0 -> 1 (broadcast), alongside independent Hash writer 2. Hold 2 until
    // the consumer of 0 finishes: a submission barrier would hit the deadline.
    plan.stages.back().exchanges.emplace_back(2, 0, ExchangeKind::Broadcast, 1, 0);
    auto other = test::native_partitioned_scan({root / "c.parquet"}, 1).stages.front();
    other.id = 2;
    other.exchanges.front().id = 3;
    plan.stages.push_back(std::move(other));
    EXPECT_THROW(validate_plan(plan), std::invalid_argument);
    EXPECT_THROW(validate_exchange_preparation_graph(plan, {1}), std::invalid_argument);
    EXPECT_THROW(validate_exchange_preparation_graph(plan, {1, 2, 2}), std::invalid_argument);
    EXPECT_THROW(validate_exchange_preparation_graph(plan, {1, 3}), std::invalid_argument);
    auto proof = validate_exchange_preparation_graph(plan, {1, 2});
    auto changed = plan;
    changed.stages.back().tasks.front().inputs.front().uri += ".other";
    EXPECT_THROW(make_plan_snapshot_from_validation(changed, "dag-lifecycle", proof), std::invalid_argument);
    snapshot = make_plan_snapshot_from_validation(plan, "dag-lifecycle", proof);
    EXPECT_THROW(snapshot->wire(), std::logic_error);
    EXPECT_FALSE(snapshot->sha256().empty());
    dag.reset();
    outputs = std::make_unique<StageOutputTracker>(snapshot, "dag-lifecycle", snapshot->sha256(), root);
    dag = std::make_unique<DAGScheduler>(snapshot, *outputs);
    EXPECT_THROW(dag->run_exchanges(*query, callbacks, {1}), std::runtime_error);
    EXPECT_THROW(dag->submit_ready(*query, callbacks), std::runtime_error);
    EXPECT_TRUE(backend->sent().empty());
    backend->hold_independent = true;
    callbacks.completed = [this](auto id) {
        completed.push_back(id);
        if (id == 1) backend->hold_independent = false;
    };
    ASSERT_NO_THROW(execute(true, {1, 2}));
    EXPECT_EQ(begun, (std::vector<Begin>{{0, 1, {0, 1}}, {2, 1, {0}}, {1, 1, {0}}}));
    EXPECT_EQ(completed, (std::vector<uint32_t>{0, 1, 2}));
    expect_finished();
    EXPECT_TRUE(outputs->ready(2));
}

TEST_F(DagEventContracts, PreparationFailurePreservesExceptionAndFencesBothDagAndScheduler) {
    const auto failure = std::make_exception_ptr(std::runtime_error("prepare denied"));
    callbacks.prepare = [failure](uint32_t) { std::rethrow_exception(failure); };
    std::exception_ptr received;
    try { execute(); } catch (...) { received = std::current_exception(); }
    EXPECT_EQ(received, failure); EXPECT_TRUE(backend->sent().empty()); EXPECT_TRUE(committed.empty());
    EXPECT_FALSE(dag->finished()); EXPECT_EQ(query->last_stage_round(0), 0u);
    EXPECT_THROW(dag->submit_ready(*query, callbacks), std::runtime_error);
    const auto source = make_task(plan.stages[0], plan.stages[0].tasks[0]);
    EXPECT_THROW(query->submit_tasks({0, 1}, {source}), std::runtime_error);
}

TEST_F(DagEventContracts, ForeignAndDuplicateCompletionEventsCannotConsumePendingSelectionsTwice) {
    dag->submit_ready(*query, callbacks);
    const auto events = query->wait_events(std::chrono::steady_clock::now() + 5s);
    ASSERT_EQ(events.size(), 1u); ASSERT_EQ(events[0].kind, TaskSetEventKind::Completed);
    for (unsigned mutation = 0; mutation < 4; ++mutation) {
        SCOPED_TRACE(mutation); auto stale = events[0];
        if (mutation == 0) ++stale.task_set;
        if (mutation == 1) ++stale.execution.round;
        if (mutation == 2) stale.execution.stage_id = 99;
        if (mutation == 3) stale.kind = TaskSetEventKind::FetchFailureNotice;
        EXPECT_NO_THROW(dag->handle_events(*query, callbacks, {stale}, {}));
        EXPECT_TRUE(committed.empty()); EXPECT_FALSE(outputs->ready(0));
        EXPECT_EQ(outputs->missing(0), (std::vector<uint32_t>{0, 1}));
        EXPECT_EQ(outputs->stage_identities(0).size(), 2u);
    }
    dag->handle_events(*query, callbacks, events, {});
    const auto source = outputs->materialization_snapshot(0); ASSERT_NE(source, nullptr);
    EXPECT_EQ(committed.size(), 1u);
    dag->handle_events(*query, callbacks, events, {});
    EXPECT_EQ(committed.size(), 1u); EXPECT_EQ(outputs->materialization_snapshot(0), source);
    query->acknowledge_events(); ASSERT_NO_THROW(execute()); expect_finished();
    EXPECT_EQ(backend->sent().size(), 3u);
}

TEST_F(DagEventContracts, AttemptedReaderRejectsReplacementEvenWhenWaitingForRepair) {
    auto alternative = plan;
    auto &reader = alternative.stages.at(1).tasks.at(0);
    reader.partition_id = reader.id;
    reader.id = 7;
    const auto late = make_plan_snapshot(alternative, "dag-lifecycle");
    unsigned installations = 0;
    const auto reject = [&](const std::vector<uint32_t> &stages) {
        EXPECT_THROW(dag->replace_unstarted_tasks(late, stages, [&] { ++installations; }), std::runtime_error);
        EXPECT_EQ(installations, 0u);
    };

    dag->submit_ready(*query, callbacks);
    // Validate the entire set before installing even the still-waiting reader.
    reject({1, 0});
    const auto maps = query->wait_events(std::chrono::steady_clock::now() + 5s);
    ASSERT_EQ(maps.size(), 1u);
    ASSERT_EQ(maps.front().kind, TaskSetEventKind::Completed);
    dag->handle_events(*query, callbacks, maps, {});
    query->acknowledge_events();
    dag->submit_ready(*query, callbacks);
    ASSERT_EQ(query->last_stage_round(1), 1u);
    reject({1});
    ASSERT_NO_THROW(execute());
    expect_finished();
    reject({1});

    const auto lost = selection(1, 0).local.identity;
    ASSERT_TRUE(dag->output_lost(lost, *query, callbacks, "reader result unavailable"));
    ASSERT_FALSE(outputs->ready(1));
    EXPECT_EQ(outputs->missing(1), std::vector<uint32_t>{0});
    reject({1});
    ASSERT_NO_THROW(execute());
    expect_finished();
    EXPECT_EQ(sends(1, 7), 0u);
    EXPECT_EQ(sends(1, 0), 2u);
    EXPECT_EQ(query->last_stage_round(1), 2u);
    EXPECT_EQ(selection(1, 0).local.identity.attempt_id, 1u);
    EXPECT_EQ(outputs->materialization_snapshot(0), initial_source);
}

TEST_F(DagEventContracts, SparseRepairBuildsOnlyTheMissingRequestInPlanOrder) {
    install_sparse_maps();
    std::vector<uint32_t> built;
    callbacks.make_task = [&](const PlanStage &stage, const PlanTask &task) {
        built.push_back(task.id);
        return make_task(stage, task);
    };
    ASSERT_NO_THROW(execute(true));
    EXPECT_EQ(built, (std::vector<uint32_t>{9, 2}));
    const auto retained = selection(0, 9).local.identity;
    const auto lost = selection(0, 2).local.identity;
    ASSERT_TRUE(dag->output_lost(lost, *query, callbacks, "lost second map"));
    built.clear();
    ASSERT_NO_THROW(execute());
    EXPECT_EQ(built, std::vector<uint32_t>{2});
    EXPECT_EQ(begun, (std::vector<Begin>{{0, 1, {9, 2}}, {0, 2, {2}}}));
    EXPECT_EQ(selection(0, 9).local.identity, retained);
    EXPECT_EQ(sends(0, 9), 1u);
    EXPECT_EQ(sends(0, 2), 2u);
}

TEST_F(DagEventContracts, IndependentDefinitionsPreserveRequestAndObserverOrder) {
    install_sparse_maps(true);
    std::vector<uint32_t> built;
    callbacks.make_task = [&](const PlanStage &stage, const PlanTask &task) {
        built.push_back(task.id);
        return make_task(stage, task);
    };
    ASSERT_NO_THROW(execute(true));
    EXPECT_EQ(built, (std::vector<uint32_t>{9, 2}));
    EXPECT_EQ(begun, (std::vector<Begin>{{0, 1, {2, 9}}}));
    EXPECT_TRUE(outputs->ready(0));
}

TEST_F(DagEventContracts, DeferredFactoriesOwnRequestsAndReleaseThemAfterDispatchDrains) {
    install_sparse_maps();
    using Requests = std::map<uint32_t, RemoteTask>;
    auto factories = std::make_shared<std::vector<std::weak_ptr<const Requests>>>();
    auto materialized = std::make_shared<std::atomic<unsigned>>(0);
    callbacks.make_task = {};
    callbacks.make_task_factory = [this, factories, materialized](const PlanStage &stage) {
        auto requests = std::make_shared<Requests>();
        for (const auto &task : stage.tasks) requests->emplace(task.id, make_task(stage, task));
        std::shared_ptr<const Requests> owned = requests; factories->push_back(owned);
        return [owned, materialized](const TaskIdentity &identity) {
            ++*materialized; auto request = owned->at(identity.task_id); request.spec.identity = identity; return request;
        };
    };
    ASSERT_NO_THROW(execute()); expect_finished(); query->detach();
    EXPECT_EQ(begun, (std::vector<Begin>{{0, 1, {9, 2}}, {1, 1, {0}}}));
    EXPECT_EQ(sends(0, 9), 1u);
    EXPECT_EQ(sends(0, 2), 1u);
    EXPECT_EQ(factories->size(), 2u); EXPECT_EQ(materialized->load(), 3u); EXPECT_EQ(backend->sent().size(), 3u);
    for (const auto &factory : *factories) EXPECT_TRUE(factory.expired());
}

TEST_F(DagRecoveryContracts, SharedMapLossRevokesBothBranchesAndMergeButPreservesIndependentInputs) {
    install_fanout();
    ASSERT_NO_THROW(execute());
    ASSERT_TRUE(dag->finished());
    const auto lost = selection(0, 0).local.identity;
    const auto independent = outputs->materialization_snapshot(3);
    const auto old_merge = outputs->inputs(4);
    const auto old_map = initial_inputs.at({0, 0});
    ASSERT_TRUE(dag->output_lost(lost, *query, callbacks, "shared map lost before publication"));
    EXPECT_FALSE(dag->finished());
    EXPECT_EQ(outputs->missing(0), std::vector<uint32_t>{0});
    EXPECT_EQ(outputs->find(0, 1), initial_inputs.at({0, 1}).get());
    EXPECT_EQ(outputs->materialization_snapshot(3), independent);
    ASSERT_EQ(invalidated.size(), 4u);
    for (auto stage : {0u, 1u, 2u, 4u}) {
        EXPECT_FALSE(outputs->ready(stage));
        EXPECT_EQ(outputs->find(stage, 0), nullptr);
        EXPECT_EQ(std::count(invalidated.begin(), invalidated.end(), TaskIdentity{"dag-lifecycle", stage, 0, 0}), 1);
    }
    ASSERT_NO_THROW(execute());
    ASSERT_TRUE(dag->finished());
    EXPECT_FALSE(dag->output_lost(lost, *query, callbacks, "late duplicate loss"));
    EXPECT_EQ(sends(0, 1), 1u);
    EXPECT_EQ(sends(3, 0), 1u);
    EXPECT_EQ(outputs->materialization_snapshot(3), independent);
    for (auto stage : {0u, 1u, 2u, 4u}) {
        EXPECT_EQ(sends(stage, 0), 2u);
        EXPECT_EQ(generation(stage), 2u);
        EXPECT_EQ(selection(stage, 0).local.identity.attempt_id, 1u);
    }
    const auto left = outputs->inputs(1);
    const auto right = outputs->inputs(2);
    EXPECT_EQ(left.at({0, 0}), right.at({0, 0}));
    EXPECT_NE(left.at({0, 0}), old_map);
    EXPECT_EQ(left.at({0, 1}), initial_inputs.at({0, 1}));
    const auto current = outputs->inputs(4);
    EXPECT_NE(current.at({1, 0}), old_merge.at({1, 0}));
    EXPECT_NE(current.at({2, 0}), old_merge.at({2, 0}));
    EXPECT_EQ(current.at({3, 0}), old_merge.at({3, 0}));
    // Check the actual requests, not just the tracker after recovery.
    const auto key = [&](uint32_t stage, uint32_t task) {
        return selection(stage, task).sources.at(0).key;
    };
    for (auto stage : {1u, 2u}) {
        EXPECT_EQ(backend->input_keys(selection(stage, 0).local.identity),
            (std::vector<std::string>{key(0, 0), key(0, 1)}));
    }
    EXPECT_EQ(backend->input_keys(selection(4, 0).local.identity),
        (std::vector<std::string>{key(1, 0), key(2, 0), key(3, 0)}));
}

TEST_F(DagRecoveryContracts, SharedMapLossFencesAnAcceptedButUncollectedMerge) {
    install_fanout();
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    for (;;) {
        dag->submit_ready(*query, callbacks);
        const auto events = query->wait_events(deadline);
        ASSERT_FALSE(events.empty());
        if (events.front().execution.stage_id != plan.result_stage) {
            dag->handle_events(*query, callbacks, events, {});
            query->acknowledge_events();
            continue;
        }
        // The merge cannot start until all three parents have committed.
        ASSERT_EQ(events.size(), 1u);
        ASSERT_EQ(events.front().kind, TaskSetEventKind::Completed);
        ASSERT_EQ(outputs->stage_identities(4), (std::vector<TaskIdentity>{{"dag-lifecycle", 4, 0, 0}}));
        const auto lost = selection(0, 0).local.identity;
        ASSERT_TRUE(dag->output_lost(lost, *query, callbacks, "loss while merge awaits collection"));
        EXPECT_TRUE(outputs->stage_identities(4).empty());
        dag->handle_events(*query, callbacks, events, {});
        query->acknowledge_events();
        EXPECT_FALSE(dag->finished());
        EXPECT_FALSE(outputs->ready(4));
        break;
    }
    ASSERT_NO_THROW(execute());
    EXPECT_TRUE(dag->finished());
    EXPECT_EQ(sends(3, 0), 1u);
    EXPECT_EQ(sends(4, 0), 2u);
    EXPECT_EQ(selection(4, 0).local.identity.attempt_id, 1u);
    EXPECT_EQ(generation(4), 1u);
    EXPECT_EQ(std::count(completed.begin(), completed.end(), 4u), 1);
}

TEST_F(DagRecoveryContracts, LateMapCompletionCannotCollectThePendingRepair) {
    dag->submit_ready(*query, callbacks);
    const auto original = query->wait_events(std::chrono::steady_clock::now() + 5s);
    ASSERT_EQ(original.size(), 1u);
    ASSERT_EQ(original.front().kind, TaskSetEventKind::Completed);
    dag->handle_events(*query, callbacks, original, {});
    query->acknowledge_events();
    const auto lost = selection(0, 0).local.identity;
    const auto sibling = selection(0, 1).local.identity;
    ASSERT_TRUE(dag->output_lost(lost, *query, callbacks, "lost selected map"));
    dag->submit_ready(*query, callbacks);
    const auto repair = query->wait_events(std::chrono::steady_clock::now() + 5s);
    ASSERT_EQ(repair.size(), 1u);
    ASSERT_EQ(repair.front().kind, TaskSetEventKind::Completed);
    ASSERT_EQ(repair.front().results.size(), 1u);
    const TaskIdentity replacement{"dag-lifecycle", 0, 0, 1};
    ASSERT_EQ(repair.front().results.front().identity, replacement);

    // Replay the actual first-round completion between acceptance by the
    // scheduler and collection by the DAG. Neither round may commit here.
    dag->handle_events(*query, callbacks, original, {});
    EXPECT_FALSE(outputs->ready(0));
    EXPECT_EQ(outputs->missing(0), std::vector<uint32_t>{0});
    EXPECT_EQ(selection(0, 1).local.identity, sibling);
    EXPECT_EQ(committed.size(), 1u);
    dag->handle_events(*query, callbacks, repair, {});
    query->acknowledge_events();
    ASSERT_TRUE(outputs->ready(0));
    dag->handle_events(*query, callbacks, original, {});
    EXPECT_FALSE(dag->output_lost(lost, *query, callbacks, "late loss after repair"));
    EXPECT_EQ(selection(0, 0).local.identity, replacement);
    EXPECT_EQ(generation(0), 2u);
    EXPECT_EQ(committed, (std::vector<std::pair<uint32_t, uint64_t>>{{0, 1}, {0, 2}}));
    ASSERT_NO_THROW(execute());
    expect_finished();
    EXPECT_EQ(sends(0, 0), 2u);
    EXPECT_EQ(sends(0, 1), 1u);
    EXPECT_EQ(sends(1, 0), 1u);
}

TEST_F(DagRecoveryContracts, LossDuringRepairDefersCommitUntilTheRemainingMapReturns) {
    ASSERT_NO_THROW(execute(true));
    const auto first = selection(0, 0).local.identity;
    const auto sibling = selection(0, 1).local.identity;
    ASSERT_TRUE(dag->output_lost(first, *query, callbacks, "first map lost"));
    dag->submit_ready(*query, callbacks);
    const auto events = query->wait_events(std::chrono::steady_clock::now() + 5s);
    ASSERT_EQ(events.size(), 1u);
    ASSERT_EQ(events.front().kind, TaskSetEventKind::Completed);
    ASSERT_TRUE(dag->output_lost(sibling, *query, callbacks, "sibling lost during repair"));
    dag->handle_events(*query, callbacks, events, {});
    query->acknowledge_events();
    EXPECT_FALSE(outputs->ready(0));
    EXPECT_EQ(outputs->missing(0), std::vector<uint32_t>{1});
    EXPECT_EQ(committed.size(), 1u);
    EXPECT_EQ(completed.size(), 1u);
    ASSERT_NO_THROW(execute());
    EXPECT_EQ(begun, (std::vector<Begin>{{0, 1, {0, 1}}, {0, 2, {0}}, {0, 3, {1}}}));
    EXPECT_EQ(committed, (std::vector<std::pair<uint32_t, uint64_t>>{{0, 1}, {0, 3}}));
    EXPECT_EQ(generation(0), 2u);
    EXPECT_FALSE(outputs->ready(1));
}

TEST_F(DagRecoveryContracts, FinalOutputRepairReusesAllValidParentSelections) {
    ASSERT_NO_THROW(execute());
    const auto lost = selection(1, 0).local.identity;
    ASSERT_TRUE(dag->output_lost(lost, *query, callbacks, "final output unavailable"));
    EXPECT_FALSE(dag->finished()); EXPECT_TRUE(outputs->ready(0));
    EXPECT_FALSE(dag->output_lost(lost, *query, callbacks, "duplicate loss"));
    ASSERT_NO_THROW(execute()); expect_finished();
    EXPECT_EQ(sends(0, 0), 1u); EXPECT_EQ(sends(0, 1), 1u); EXPECT_EQ(sends(1, 0), 2u);
    EXPECT_EQ(outputs->find(0, 1), initial_inputs.at({0, 1}).get());
    EXPECT_EQ(outputs->materialization_snapshot(0), initial_source);
    EXPECT_EQ(generation(1), 2u);
    EXPECT_EQ(invalidated, (std::vector<TaskIdentity>{lost}));
    EXPECT_FALSE(dag->output_lost(lost, *query, callbacks, "stale loss"));
    EXPECT_EQ(selection(1, 0).local.identity.attempt_id, 1u);
}

TEST_F(DagRecoveryContracts, FetchFailureRepairsOnlyItsProducerAndPreservesSiblingAndOldSnapshot) {
    backend->script = DagScript::FirstConsumerFetchFailure;
    ASSERT_NO_THROW(execute()); expect_finished();
    EXPECT_EQ(begun, (std::vector<Begin>{{0, 1, {0, 1}}, {1, 1, {0}}, {0, 2, {0}}, {1, 2, {0}}}));
    EXPECT_EQ(sends(0, 0), 2u); EXPECT_EQ(sends(0, 1), 1u); EXPECT_EQ(sends(1, 0), 2u);
    EXPECT_EQ(invalidated, (std::vector<TaskIdentity>{{"dag-lifecycle", 0, 0, 0}}));
    EXPECT_EQ(selection(0, 0).local.identity.attempt_id, 1u);
    EXPECT_EQ(outputs->find(0, 1), initial_inputs.at({0, 1}).get());
    EXPECT_EQ(initial_inputs.at({0, 0})->local.identity.attempt_id, 0u);
    ASSERT_NE(initial_source, nullptr); EXPECT_EQ(initial_source->generation, 1u);
    EXPECT_EQ(generation(0), 2u);
    EXPECT_EQ(generation(1), 1u);
}

TEST_F(DagRecoveryContracts, RevocationCheckKeepsExactAttemptAndIncarnationFences) {
    ASSERT_NO_THROW(execute());
    auto selected = outputs->inputs(1);
    ASSERT_FALSE(selected.empty());
    ShuffleMetadataRegistry registry; registry.track(selected);
    const auto retained = selected.begin()->second;
    const auto &output = retained->local.outputs.front();
    ShuffleBlockIdentity block{retained->local.identity,retained->worker.incarnation,output.port,output.partition,{}};
    EXPECT_EQ(registry.check_output(block),ShuffleOutputState::Selected);
    const auto foreign = [&](auto change) {
        auto copy = block; change(copy);
        EXPECT_EQ(registry.check_output(copy),ShuffleOutputState::Unknown);
    };
    foreign([](auto &b) { b.incarnation += "-old"; });
    foreign([](auto &b) { ++b.producer.attempt_id; });
    foreign([](auto &b) { b.producer.query_id += "-foreign"; });
    foreign([](auto &b) { b.bucket = 9999; });
    foreign([](auto &b) { b.snapshot = "unknown-snapshot"; });
    ASSERT_TRUE(outputs->invalidate(block.producer));
    EXPECT_EQ(registry.check_output(block),ShuffleOutputState::Revoked);
    // Ordinary completed consumers retain their own independently selected result.
    EXPECT_TRUE(outputs->ready(1));
    foreign([](auto &b) { ++b.producer.attempt_id; });
    foreign([](auto &b) { b.incarnation += "-replacement"; });
}

TEST_F(DagRecoveryContracts, CompletedOrdinaryConsumerDoesNotRequireLostParentToBeRecomputed) {
    ASSERT_NO_THROW(execute()); const auto result = outputs->materialization_snapshot(1);
    const auto lost = selection(0, 0).local.identity;
    ASSERT_TRUE(dag->output_lost(lost, *query, callbacks, "upstream output unavailable"));
    EXPECT_TRUE(dag->finished()); EXPECT_FALSE(outputs->ready(0)); EXPECT_TRUE(outputs->ready(1));
    ASSERT_NO_THROW(execute());
    EXPECT_EQ(outputs->materialization_snapshot(1), result); EXPECT_EQ(backend->sent().size(), 3u);
    EXPECT_EQ(outputs->missing(0), (std::vector<uint32_t>{0}));
    EXPECT_EQ(invalidated, (std::vector<TaskIdentity>{lost}));
}

TEST_F(DagRecoveryContracts, VersionedScanLossRevokesDescendantBeforeRepairingSelectedGeneration) {
    versioned_scan = true; ASSERT_NO_THROW(execute());
    const auto parent = selection(0, 0).local.identity, consumer = selection(1, 0).local.identity;
    ASSERT_TRUE(dag->output_lost(parent, *query, callbacks, "scan build generation lost"));
    EXPECT_FALSE(dag->finished()); EXPECT_FALSE(outputs->ready(1));
    EXPECT_EQ(outputs->missing(1), (std::vector<uint32_t>{0}));
    EXPECT_EQ(invalidated, (std::vector<TaskIdentity>{parent, consumer}));
    ASSERT_NO_THROW(execute()); expect_finished();
    EXPECT_EQ(sends(0, 0), 2u); EXPECT_EQ(sends(0, 1), 1u); EXPECT_EQ(sends(1, 0), 2u);
    EXPECT_EQ(generation(0), 2u);
    EXPECT_EQ(generation(1), 2u);
}


TEST_F(DagRecoveryContracts, SuccessfulConsumerClearsConsecutiveFailuresWithoutResettingTotalAttempts) {
    backend->script = DagScript::FirstConsumerFetchFailure;
    ASSERT_NO_THROW(execute()); expect_finished();
    const auto completed_consumer = selection(1, 0).local.identity;
    ASSERT_TRUE(dag->output_lost(completed_consumer, *query, callbacks, "completed result lost"));
    backend->script = DagScript::EveryConsumerFetchFailure;
    std::string message;
    try { execute(); } catch (const std::runtime_error &error) { message = error.what(); }
    // Failure in round1, success in round2, then failure in round3 is one
    // consecutive failure. The total limit3 terminates the next submission.
    EXPECT_NE(message.find("stage total attempt limit reached: stage 1, limit 3"), std::string::npos);
    EXPECT_EQ(message.find("stage fetch failure limit reached"), std::string::npos);
    EXPECT_EQ(query->last_stage_round(1), 3u); EXPECT_EQ(query->last_stage_round(0), 2u);
    EXPECT_EQ(sends(1, 0), 3u); EXPECT_EQ(sends(0, 0), 2u); EXPECT_EQ(sends(0, 1), 1u);
    EXPECT_EQ(completed, (std::vector<uint32_t>{0, 0, 1}));
}

TEST_F(DagStageBudgetFloorContracts, SmallerTotalConfigurationKeepsConsecutiveAttemptFloor) {
    EXPECT_EQ(query->max_consecutive_stage_attempts(), 2u); EXPECT_EQ(query->max_stage_attempts(), 2u);
    ASSERT_NO_THROW(execute());
    const auto first_loss = selection(1, 0).local.identity;
    ASSERT_TRUE(dag->output_lost(first_loss, *query, callbacks, "first final loss"));
    ASSERT_NO_THROW(execute()); expect_finished();
    EXPECT_EQ(query->last_stage_round(1), 2u); EXPECT_EQ(sends(1, 0), 2u);
    const auto second_loss = selection(1, 0).local.identity;
    ASSERT_TRUE(dag->output_lost(second_loss, *query, callbacks, "second final loss"));
    std::string message;
    try { execute(); } catch (const std::runtime_error &error) { message = error.what(); }
    EXPECT_NE(message.find("stage total attempt limit reached: stage 1, limit 2"), std::string::npos);
    EXPECT_EQ(sends(1, 0), 2u); EXPECT_EQ(sends(0, 0), 1u); EXPECT_EQ(sends(0, 1), 1u);
}

TEST_F(DagStageBudgetContracts, ConsecutiveFetchFailureBudgetStopsBeforeInvalidatingAnotherParent) {
    backend->script = DagScript::EveryConsumerFetchFailure;
    std::string message;
    try { execute(); } catch (const std::runtime_error &error) { message = error.what(); }
    EXPECT_NE(message.find("stage fetch failure limit reached"), std::string::npos);
    EXPECT_EQ(query->last_stage_round(0), 2u); EXPECT_EQ(query->last_stage_round(1), 2u);
    EXPECT_EQ(sends(0, 0), 2u); EXPECT_EQ(sends(0, 1), 1u); EXPECT_EQ(sends(1, 0), 2u);
    EXPECT_TRUE(outputs->ready(0)); EXPECT_FALSE(outputs->ready(1));
    EXPECT_EQ(invalidated, (std::vector<TaskIdentity>{{"dag-lifecycle", 0, 0, 0}}));
    EXPECT_THROW(dag->submit_ready(*query, callbacks), std::runtime_error);
}

TEST_F(DagStageBudgetContracts, TotalAttemptBudgetIncludesSuccessfulFinalOutputRepairs) {
    ASSERT_NO_THROW(execute());
    const auto first_loss = selection(1, 0).local.identity;
    ASSERT_TRUE(dag->output_lost(first_loss, *query, callbacks, "first final loss"));
    ASSERT_NO_THROW(execute());
    const auto second_loss = selection(1, 0).local.identity;
    ASSERT_TRUE(dag->output_lost(second_loss, *query, callbacks, "second final loss"));
    std::string message;
    try { execute(); } catch (const std::runtime_error &error) { message = error.what(); }
    EXPECT_NE(message.find("stage total attempt limit reached: stage 1, limit 2"), std::string::npos);
    EXPECT_EQ(query->last_stage_round(1), 2u); EXPECT_EQ(sends(1, 0), 2u);
    EXPECT_EQ(sends(0, 0), 1u); EXPECT_EQ(sends(0, 1), 1u); EXPECT_TRUE(outputs->ready(0));
}

TEST_F(DagStageBudgetContracts, ExhaustedConsumerDoesNotSpendWorkRepairingItsMissingParent) {
    ASSERT_NO_THROW(execute());
    const auto final_loss = selection(1, 0).local.identity;
    ASSERT_TRUE(dag->output_lost(final_loss, *query, callbacks, "final loss"));
    backend->script = DagScript::EveryConsumerFetchFailure;
    std::string message;
    try { execute(); } catch (const std::runtime_error &error) { message = error.what(); }
    EXPECT_NE(message.find("stage total attempt limit reached: stage 1, limit 2"), std::string::npos);
    EXPECT_EQ(query->last_stage_round(0), 1u); EXPECT_EQ(query->last_stage_round(1), 2u);
    EXPECT_EQ(sends(0, 0), 1u); EXPECT_EQ(sends(0, 1), 1u); EXPECT_EQ(sends(1, 0), 2u);
    EXPECT_FALSE(outputs->ready(0)); EXPECT_EQ(outputs->missing(0), (std::vector<uint32_t>{0}));
    EXPECT_EQ(outputs->find(0, 1), initial_inputs.at({0, 1}).get());
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
