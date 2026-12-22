#include "gtest_runner.hpp"
#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "../../../../../tests/scheduler_backend_fixture.hpp"
#include <atomic>
#include <algorithm>
#include <future>
#include <condition_variable>
#include <map>
#include <mutex>
#include <thread>
#include "lemo/common/cancelled.hpp"

namespace {
using namespace lemo;
using namespace std::chrono_literals;
enum class Script { Success, ExecutionFailure, LostFirst, LostAlways, FetchFailure, UnknownFirst };

class LifecycleBackend final : public test::SchedulerBackendFixture {
public:
    std::vector<SchedulingNode> nodes{{{"127.0.0.1", 9001}, "incarnation", true, 2, "registration"}};
    std::atomic<Script> script{Script::Success};
    std::atomic<unsigned> sends{0}, cancels{0}, statuses{0}, closes{0};
    std::promise<void> submitted, status_observed;
    std::function<bool(const SchedulingWorker &, const std::string &)> close_handler;
    std::function<void()> before_unknown_terminal;
    void initialize() override {
        const WorkerInventory inventory;
        nodes[0].task_protocol = inventory.task_protocol;
        nodes[0].remote_protocol = inventory.remote_protocol;
    }
    void refresh() override {}
    std::vector<SchedulingNode> &workers() override { return nodes; }
    void submit(size_t, const RemoteTask &task) override {
        if (++sends == 1) submitted.set_value();
        if (script == Script::UnknownFirst && task.spec.identity.attempt_id == 0)
            throw NetworkError("fixture submit reply unavailable");
    }
    void cancel(size_t, const TaskIdentity &) override { ++cancels; }
    bool close_query(size_t, const std::string &) override { return true; }
    bool close_query(const SchedulingWorker &worker, const std::string &query) override {
        ++closes;
        return close_handler ? close_handler(worker, query) : true;
    }
    RemoteStatus status(size_t, const TaskIdentity &identity) override {
        if (++statuses == 1) status_observed.set_value();
        if (script == Script::UnknownFirst && identity.attempt_id == 0 && before_unknown_terminal)
            before_unknown_terminal();
        if (script == Script::ExecutionFailure)
            return {"failed", 1, TaskFailure{TaskFailureCategory::Execution, "permanent engine failure", {},
                EngineDiagnostic{"duckdb", "v2.0.0", EngineErrorPhase::Fetch, 2}}, {}, {}};
        if (script == Script::LostAlways || (script == Script::LostFirst && identity.attempt_id == 0))
            return {"lost", 1, TaskFailure{TaskFailureCategory::Infrastructure, "attempt disappeared", {}, {}}, {}, {}};
        if (script == Script::FetchFailure)
            return {"fetch_failed", 1, TaskFailure{TaskFailureCategory::Fetch, "input unavailable", 0, {}}, {}, {}};
        ResultManifest manifest{identity, {}};
        for (uint32_t bucket = 0; bucket < 2; ++bucket)
            manifest.outputs.push_back({bucket, std::filesystem::path("/objects") /
                (remote_task_key(identity) + output_suffix(0, bucket)), bucket + 2, (bucket + 1) * 10});
        return {"succeeded", 1, {}, manifest, {}};
    }
};

class SchedulerLifecycleContracts : public ::testing::Test {
protected:
    ExecutionPlan plan;
    std::unique_ptr<TaskSchedulerImpl> owner;
    std::shared_ptr<TaskSchedulerQuery> query;
    LifecycleBackend *backend = nullptr;
    std::atomic<unsigned> selected{0}, reads{0}, confirmations{0}, metrics_preparations{0}, metrics_checks{0};
    bool retry_metrics_once = false;
    std::atomic<unsigned> released_initial{0}, released_retry{0};
    std::atomic<bool> allow_selection{true}, invalid_hashes{false}, cancelled{false};
    std::atomic<bool> cancel_admission{false};
    const std::thread::id caller_thread = std::this_thread::get_id();
    std::promise<void> confirmed;
    std::future<void> confirmation = confirmed.get_future();

    void SetUp() override {
        // Bind a real native plan, but replace only Worker transport/result I/O.
        // No source file is read and no local or remote Task computation executes.
        plan = test::native_partitioned_scan({"/fixture/a.parquet", "/fixture/b.parquet"}, 2);
        owner = std::make_unique<TaskSchedulerImpl>();
        auto transport = std::make_unique<LifecycleBackend>(); backend = transport.get();
        SchedulingHooks hooks;
        hooks.discover = [this] { return std::vector<SchedulingWorker>{backend->nodes[0].descriptor()}; };
        hooks.reserve = [](const auto &, const auto &) { return true; };
        hooks.release = [this](const auto &, const TaskIdentity &identity) {
            if (identity.attempt_id == 0) ++released_initial; else ++released_retry;
        };
        hooks.valid = [](const auto &) { return true; };
        hooks.accept = [](const auto &, const auto &action) { action(); return true; };
        hooks.finish_query = [](const auto &, const auto &, bool) {};
        NetworkSchedulingCallbacks callbacks;
        callbacks.check_cancelled = [this] {
            if (cancelled || (cancel_admission && std::this_thread::get_id() == caller_thread)) throw Cancelled();
        };
        callbacks.submit_fenced = [](const auto &action) { action(); };
        callbacks.acquire_dispatch = [] { return std::make_shared<int>(1); };
        callbacks.prepare_task = [](RemoteTask task) { return make_remote_task_snapshot(std::move(task)); };
        callbacks.event = [](const RemoteAttempt &) {};
        callbacks.select_fenced = [this](const auto &action) {
            if (!allow_selection) return false;
            action(); return true;
        };
        callbacks.read_result = [this](const auto &, const auto &, const auto &result) {
            ++reads;
            return std::vector<std::string>(invalid_hashes ? 1 : result.outputs.size(), std::string(64, 'a'));
        };
        callbacks.confirm_result = [this](const auto &, const auto &, const auto &, const auto &) {
            if (++confirmations == 1) confirmed.set_value();
            PreparedTaskResult result{[this] { ++selected; }};
            if (retry_metrics_once) {
                result.prepare_metrics = [this](const RemoteTask &task, const ResultManifest &receipt) {
                    EXPECT_EQ(task.spec.identity, receipt.identity);
                    const auto version = ++metrics_preparations;
                    return [this, version] { ++metrics_checks; return version > 1; };
                };
            }
            return result;
        };
        NetworkOptions options; options.max_attempts = 2;
        query = owner->create_query("lifecycle-ut", options, hooks, callbacks, std::move(transport));
        query->initialize();
    }
    void TearDown() override {
        if (query) query->detach();
        query.reset(); owner.reset();
    }
    RemoteTask request(uint32_t task) const {
        const auto &stage = plan.stages.front();
        RemoteTask value;
        value.spec = plan_task_spec(plan, stage, stage.tasks.at(task), {"lifecycle-ut", 0, task, 0}, "/fixture/output");
        value.files.resize(value.spec.inputs.size());
        return value;
    }
    std::vector<TaskSetEvent> terminal() {
        return query->wait_events(std::chrono::steady_clock::now() + 3s);
    }
};

TEST_F(SchedulerLifecycleContracts, CompletionSelectsOnceAndPreservesRequestOrderAcrossStageRounds) {
    const auto first_set = query->submit_tasks({0, 1}, {request(1), request(0)});
    const auto first = terminal(); ASSERT_EQ(first.size(), 1u);
    EXPECT_EQ(first[0].task_set, first_set); EXPECT_EQ(first[0].kind, TaskSetEventKind::Completed);
    EXPECT_EQ(first[0].execution.stage_id, 0u); EXPECT_EQ(first[0].execution.round, 1u);
    ASSERT_EQ(first[0].results.size(), 2u);
    EXPECT_EQ(first[0].results[0].identity.task_id, 1u); EXPECT_EQ(first[0].results[1].identity.task_id, 0u);
    for (const auto &result : first[0].results) {
        EXPECT_EQ(result.identity.attempt_id, 0u); ASSERT_EQ(result.outputs.size(), 2u);
        EXPECT_EQ(result.outputs[0].rows, 2u); EXPECT_EQ(result.outputs[1].rows, 3u);
    }
    EXPECT_EQ(selected, 2u); EXPECT_EQ(first[0].failed_attempts, 0u); EXPECT_EQ(first[0].retried_attempts, 0u);
    query->acknowledge_events();
    const auto second_set = query->submit_tasks({0, 2}, {request(0)});
    const auto second = terminal(); ASSERT_EQ(second.size(), 1u);
    EXPECT_GT(second_set, first_set); EXPECT_EQ(second[0].task_set, second_set);
    EXPECT_EQ(second[0].execution.round, 2u); ASSERT_EQ(second[0].results.size(), 1u);
    EXPECT_EQ(second[0].results[0].identity.attempt_id, 1u);
    EXPECT_EQ(selected, 3u); EXPECT_EQ(backend->sends, 3u);
}

TEST_F(SchedulerLifecycleContracts, ExecutionFailureIsPermanentAndRetainsTypedEngineDiagnostic) {
    backend->script = Script::ExecutionFailure;
    query->submit_tasks({0, 1}, {request(0)});
    const auto events = terminal(); ASSERT_EQ(events.size(), 1u);
    const auto &event = events[0]; EXPECT_EQ(event.kind, TaskSetEventKind::Failed);
    EXPECT_EQ(event.reason.kind, TaskFailureKind::TaskError); EXPECT_TRUE(event.results.empty());
    ASSERT_TRUE(event.failure.has_value()); EXPECT_EQ(event.failure->category, TaskFailureCategory::Execution);
    ASSERT_TRUE(event.failure->engine.has_value()); EXPECT_EQ(event.failure->engine->phase, EngineErrorPhase::Fetch);
    EXPECT_EQ(event.failure->engine->code, 2u); EXPECT_EQ(event.failed_attempts, 1u);
    EXPECT_EQ(event.retried_attempts, 0u); EXPECT_EQ(backend->sends, 1u); EXPECT_EQ(selected, 0u); EXPECT_EQ(reads, 0u);
}

TEST_F(SchedulerLifecycleContracts, InfrastructureLossRetriesWithFreshAttemptWithinConfiguredBudget) {
    backend->script = Script::LostFirst;
    query->submit_tasks({0, 1}, {request(0)});
    const auto events = terminal(); ASSERT_EQ(events.size(), 1u);
    const auto &event = events[0]; EXPECT_EQ(event.kind, TaskSetEventKind::Completed);
    ASSERT_EQ(event.results.size(), 1u); EXPECT_EQ(event.results[0].identity.attempt_id, 1u);
    EXPECT_EQ(event.execution.round, 1u); EXPECT_EQ(event.failed_attempts, 1u); EXPECT_EQ(event.retried_attempts, 1u);
    EXPECT_EQ(backend->sends, 2u); EXPECT_EQ(selected, 1u); EXPECT_EQ(reads, 1u);
}


TEST_F(SchedulerLifecycleContracts, UnknownSubmissionReleasesConfirmedTerminalAndRetriesRegisteredWorker) {
    backend->script = Script::UnknownFirst;
    backend->before_unknown_terminal = [this] {
        EXPECT_EQ(released_initial,0u); // The terminal reply has not returned yet.
    };
    query->submit_tasks({0,1},{request(0)});
    const auto events=terminal(); ASSERT_EQ(events.size(),1u);
    EXPECT_EQ(events[0].kind,TaskSetEventKind::Completed);
    ASSERT_EQ(events[0].results.size(),1u);
    EXPECT_EQ(events[0].results.front().identity.attempt_id,1u);
    EXPECT_EQ(events[0].failed_attempts,1u); EXPECT_EQ(events[0].retried_attempts,1u);
    // The backend fixture retries transport twice for Attempt0; Attempt1 is
    // the new execution attempt and sends once. No task is executed here.
    EXPECT_EQ(backend->sends,3u);
    EXPECT_TRUE(backend->nodes.front().alive);
    EXPECT_EQ(released_initial,1u); EXPECT_EQ(released_retry,1u);
    EXPECT_EQ(selected,1u); EXPECT_EQ(reads,1u); EXPECT_EQ(confirmations,1u);
}

TEST_F(SchedulerLifecycleContracts, RepeatedInfrastructureLossStopsAtConfiguredAttemptBudget) {
    backend->script = Script::LostAlways;
    query->submit_tasks({0, 1}, {request(0)});
    const auto events = terminal(); ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events[0].kind, TaskSetEventKind::Failed);
    EXPECT_EQ(events[0].reason.kind, TaskFailureKind::ExecutorLost);
    EXPECT_EQ(events[0].failed_attempts, 2u); EXPECT_EQ(events[0].retried_attempts, 1u);
    ASSERT_TRUE(events[0].failed_task.has_value());
    EXPECT_EQ(events[0].failed_task->spec.identity.attempt_id, 1u);
    ASSERT_TRUE(events[0].failure.has_value());
    EXPECT_EQ(events[0].failure->category, TaskFailureCategory::Infrastructure);
    EXPECT_TRUE(events[0].results.empty()); EXPECT_EQ(backend->sends, 2u);
    EXPECT_EQ(selected, 0u); EXPECT_EQ(reads, 0u); EXPECT_EQ(confirmations, 0u);
}

TEST_F(SchedulerLifecycleContracts, FetchFailureReportsExactInputAndRequiresCallerToSubmitNextStageRound) {
    backend->script = Script::FetchFailure;
    query->submit_tasks({0, 1}, {request(0)});
    const auto events = terminal(); ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events[0].kind, TaskSetEventKind::FetchFailed); EXPECT_EQ(events[0].reason.kind, TaskFailureKind::FetchFailed);
    ASSERT_TRUE(events[0].failed_task.has_value());
    EXPECT_EQ(events[0].failed_task->spec.identity, (TaskIdentity{"lifecycle-ut", 0, 0, 0}));
    EXPECT_EQ(events[0].failed_input, 0u); ASSERT_TRUE(events[0].failure.has_value());
    EXPECT_EQ(events[0].failure->category, TaskFailureCategory::Fetch);
    EXPECT_TRUE(events[0].results.empty()); EXPECT_EQ(selected, 0u); EXPECT_EQ(backend->sends, 1u);
    EXPECT_EQ(events[0].failed_attempts, 1u); EXPECT_EQ(events[0].retried_attempts, 0u);
    query->acknowledge_events(); backend->script = Script::Success;
    query->submit_tasks({0, 2}, {request(0)});
    const auto repaired = terminal(); ASSERT_EQ(repaired.size(), 1u);
    EXPECT_EQ(repaired[0].kind, TaskSetEventKind::Completed); EXPECT_EQ(repaired[0].execution.round, 2u);
    ASSERT_EQ(repaired[0].results.size(), 1u); EXPECT_EQ(repaired[0].results[0].identity.attempt_id, 1u);
    EXPECT_EQ(selected, 1u); EXPECT_EQ(backend->sends, 2u);
}

TEST_F(SchedulerLifecycleContracts, InvalidResultNeverEntersSelectionOrTaskRetry) {
    invalid_hashes = true;
    query->submit_tasks({0, 1}, {request(0)});
    const auto events = terminal(); ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events[0].kind, TaskSetEventKind::Failed); EXPECT_EQ(events[0].reason.kind, TaskFailureKind::InvalidResult);
    EXPECT_TRUE(events[0].results.empty()); EXPECT_EQ(events[0].failed_attempts, 1u);
    EXPECT_EQ(events[0].retried_attempts, 0u); EXPECT_EQ(selected, 0u); EXPECT_EQ(confirmations, 0u);
    EXPECT_EQ(reads, 1u); EXPECT_EQ(backend->sends, 1u);
}

TEST_F(SchedulerLifecycleContracts, MetricsRetryKeepsCandidateAndHashesWithoutRepeatingResultReads) {
    retry_metrics_once = true;
    query->submit_tasks({0, 1}, {request(0)});
    const auto events = terminal();
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events[0].kind, TaskSetEventKind::Completed);
    ASSERT_EQ(events[0].results.size(), 1u);
    EXPECT_EQ(events[0].results[0].identity, request(0).spec.identity);
    EXPECT_EQ(metrics_preparations, 2u);
    EXPECT_EQ(metrics_checks, 2u);
    EXPECT_EQ(confirmations, 1u);
    EXPECT_EQ(selected, 1u);
    EXPECT_EQ(reads, 1u);
    EXPECT_EQ(backend->sends, 1u);
    EXPECT_EQ(events[0].retried_attempts, 0u);
}

TEST_F(SchedulerLifecycleContracts, BusySelectionFenceKeepsCandidateWithoutRepeatingResultReads) {
    allow_selection = false;
    query->submit_tasks({0, 1}, {request(0)});
    ASSERT_EQ(confirmation.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(selected, 0u); EXPECT_EQ(reads, 1u); EXPECT_EQ(confirmations, 1u);
    allow_selection = true;
    auto events = query->poll(); // The wakeup may already consume the completed event.
    if (events.empty()) events = terminal();
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events[0].kind, TaskSetEventKind::Completed);
    EXPECT_EQ(selected, 1u); EXPECT_EQ(reads, 1u); EXPECT_EQ(confirmations, 1u); EXPECT_EQ(backend->sends, 1u);
}

class SchedulerRetirementContracts : public SchedulerLifecycleContracts {
protected:
    void abandon_prepared(bool is_cancelled) {
        allow_selection = false;
        query->submit_tasks({0, 1}, {request(0)});
        ASSERT_EQ(confirmation.wait_for(3s), std::future_status::ready);
        query->abandon(is_cancelled); allow_selection = true;
        query->detach();
        EXPECT_EQ(selected, 0u); EXPECT_EQ(reads, 1u); EXPECT_EQ(confirmations, 1u); EXPECT_EQ(backend->sends, 1u);
        ASSERT_EQ(query->attempts().size(), 1u);
        EXPECT_EQ(query->attempts()[0].state, is_cancelled ? "cancelled" : "abandoned");
        EXPECT_THROW(query->submit_tasks({0, 2}, {request(0)}), std::runtime_error);
        query->abandon(is_cancelled); query->detach();
        EXPECT_EQ(selected, 0u); EXPECT_EQ(query->last_stage_round(0), 1u);
        ASSERT_EQ(query->cleanup_workers().size(), 1u);
        EXPECT_EQ(query->cleanup_workers()[0].registration, "registration");
    }
    SchedulingWorker use_status_notices() {
        auto lock = query->lock_state();
        backend->nodes[0].task_status_updates = true;
        return backend->nodes[0].descriptor();
    }
};

TEST_F(SchedulerRetirementContracts, CancellationFencesPreparedSelectionAndPreservesCleanupOwner) {
    ASSERT_NO_FATAL_FAILURE(abandon_prepared(true));
}

TEST_F(SchedulerRetirementContracts, AbandonmentFencesPreparedSelectionWithoutInventingCancellation) {
    ASSERT_NO_FATAL_FAILURE(abandon_prepared(false));
}

TEST_F(SchedulerRetirementContracts, RetiredCandidateCannotSelectIntoReplacementStageRound) {
    allow_selection = false;
    const auto old_set = query->submit_tasks({0, 1}, {request(0)});
    ASSERT_EQ(confirmation.wait_for(3s), std::future_status::ready);
    uint64_t replacement = 0;
    {
        auto handoff = query->access_dag();
        query->retire_stages({0}); allow_selection = true;
        replacement = query->submit_tasks({0, 2}, {request(0)});
    }
    const auto events = terminal(); ASSERT_EQ(events.size(), 1u);
    EXPECT_GT(replacement, old_set); EXPECT_EQ(events[0].task_set, replacement);
    EXPECT_EQ(events[0].execution.round, 2u); EXPECT_EQ(events[0].kind, TaskSetEventKind::Completed);
    ASSERT_EQ(events[0].results.size(), 1u); EXPECT_EQ(events[0].results[0].identity.attempt_id, 1u);
    query->detach();
    EXPECT_EQ(selected, 1u); EXPECT_EQ(backend->sends, 2u); EXPECT_EQ(confirmations, 2u);
    EXPECT_EQ(query->cleanup_workers().size(), 1u);
}

TEST_F(SchedulerRetirementContracts, PreCancelledAdmissionLeavesRoundAvailableForLegalSubmission) {
    cancel_admission = true;
    EXPECT_THROW(query->submit_tasks({0, 1}, {request(0)}), Cancelled);
    EXPECT_EQ(query->last_stage_round(0), 0u); EXPECT_EQ(backend->sends, 0u);
    cancel_admission = false;
    query->submit_tasks({0, 1}, {request(0)});
    const auto events = terminal(); ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events[0].kind, TaskSetEventKind::Completed); EXPECT_EQ(events[0].execution.round, 1u);
    EXPECT_EQ(selected, 1u); EXPECT_EQ(backend->sends, 1u);
}

TEST_F(SchedulerRetirementContracts, ForeignWorkerAndAttemptNoticesCannotStartResultRead) {
    const auto worker = use_status_notices();
    auto submitted = backend->submitted.get_future(); auto observed = backend->status_observed.get_future();
    query->submit_tasks({0, 1}, {request(0)});
    ASSERT_EQ(submitted.wait_for(3s), std::future_status::ready);
    auto foreign = worker; foreign.registration = "other-registration";
    owner->status_updates(foreign, {{1, {"lifecycle-ut", 0, 0, 0}, "succeeded"}});
    foreign = worker; foreign.incarnation = "other-incarnation";
    owner->status_updates(foreign, {{2, {"lifecycle-ut", 0, 0, 0}, "succeeded"}});
    owner->status_updates(worker, {{3, {"lifecycle-ut", 0, 0, 99}, "succeeded"}});
    EXPECT_EQ(observed.wait_for(25ms), std::future_status::timeout);
    EXPECT_EQ(selected, 0u); EXPECT_EQ(reads, 0u);
    owner->status_updates(worker, {{4, {"lifecycle-ut", 0, 0, 0}, "succeeded"}});
    const auto events = terminal(); ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events[0].kind, TaskSetEventKind::Completed);
    EXPECT_EQ(backend->statuses, 1u); EXPECT_EQ(selected, 1u); EXPECT_EQ(reads, 1u);
}

TEST_F(SchedulerRetirementContracts, TerminalNoticeCannotRegressToNewerRunningOrQueuedNotice) {
    const auto worker = use_status_notices(); auto submitted = backend->submitted.get_future();
    query->submit_tasks({0, 1}, {request(0)});
    ASSERT_EQ(submitted.wait_for(3s), std::future_status::ready);
    {
        auto handoff = query->access_dag();
        owner->status_updates(worker, {{10, {"lifecycle-ut", 0, 0, 0}, "succeeded"}});
        owner->status_updates(worker, {{11, {"lifecycle-ut", 0, 0, 0}, "running"},
            {12, {"lifecycle-ut", 0, 0, 0}, "queued"}});
    }
    const auto events = terminal(); ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(events[0].kind, TaskSetEventKind::Completed); EXPECT_EQ(backend->statuses, 1u);
    EXPECT_EQ(selected, 1u); EXPECT_EQ(backend->sends, 1u);
}

class SchedulerCleanupContracts : public SchedulerLifecycleContracts {
protected:
    std::vector<SchedulingWorker> workers(size_t count) const {
        std::vector<SchedulingWorker> result;
        for (size_t index = 0; index < count; ++index)
            result.push_back({{"127.0.0.1", static_cast<uint16_t>(9001 + index)},
                "incarnation-" + std::to_string(index), "registration-" + std::to_string(index), 2});
        return result;
    }
};

TEST_F(SchedulerCleanupContracts, BatchRequiresDetachAndObserverEvenWhenThereAreNoWorkers) {
    unsigned observed = 0;
    const auto observe = [&](const auto &, bool, auto) { ++observed; };
    EXPECT_THROW(query->close_queries({}, observe), std::runtime_error);
    query->detach();
    EXPECT_THROW(query->close_queries({}, {}), std::runtime_error);
    EXPECT_NO_THROW(query->close_queries({}, observe));
    EXPECT_EQ(observed, 0u); EXPECT_EQ(backend->closes, 0u);
    EXPECT_NO_THROW(query->close_queries(workers(1), observe));
    EXPECT_EQ(observed, 1u); EXPECT_EQ(backend->closes, 1u);
}

TEST_F(SchedulerCleanupContracts, BatchReportsClosedDrainingAndUnknownOnCallerAndSkipsAbsentIncarnation) {
    query->detach();
    auto owned = workers(4); owned.back().incarnation.clear();
    const auto unknown = std::make_exception_ptr(std::runtime_error("unknown close outcome"));
    backend->close_handler = [unknown](const auto &worker, const auto &name) {
        if (name != "lifecycle-ut") throw std::logic_error("cleanup changed query identity");
        if (worker.endpoint.port == 9003) std::rethrow_exception(unknown);
        return worker.endpoint.port == 9001;
    };
    const auto caller = std::this_thread::get_id();
    std::map<uint16_t, std::pair<bool, std::exception_ptr>> outcomes;
    query->close_queries(owned, [&](const auto &worker, bool closed, auto error) {
        EXPECT_EQ(std::this_thread::get_id(), caller);
        EXPECT_EQ(worker.registration, owned.at(worker.endpoint.port - 9001).registration);
        EXPECT_TRUE(outcomes.emplace(worker.endpoint.port, std::make_pair(closed, error)).second);
    });
    ASSERT_EQ(outcomes.size(), 3u); EXPECT_EQ(backend->closes, 3u);
    EXPECT_TRUE(outcomes.at(9001).first); EXPECT_FALSE(bool(outcomes.at(9001).second));
    EXPECT_FALSE(outcomes.at(9002).first); EXPECT_FALSE(bool(outcomes.at(9002).second));
    EXPECT_FALSE(outcomes.at(9003).first); EXPECT_EQ(outcomes.at(9003).second, unknown);
}


TEST_F(SchedulerCleanupContracts, DetachedQueryRetainsBackendAndCleanupPoolAfterSchedulerOwnerStops) {
    query->detach(); owner.reset();
    unsigned observed = 0;
    EXPECT_NO_THROW(query->close_queries(workers(2), [&](const auto &, bool closed, auto error) {
        EXPECT_TRUE(closed); EXPECT_FALSE(bool(error)); ++observed;
    }));
    EXPECT_EQ(observed, 2u); EXPECT_EQ(backend->closes, 2u);
}

TEST_F(SchedulerCleanupContracts, ObserverFailureWaitsForAllClosesAndKeepsFourCallFanoutBound) {
    query->detach();
    std::promise<void> release; const auto gate = release.get_future().share();
    std::mutex mutex; std::condition_variable changed;
    unsigned entered = 0, active = 0, maximum = 0;
    backend->close_handler = [&](const auto &, const auto &) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            ++entered; maximum = std::max(maximum, ++active); changed.notify_all();
        }
        const auto ready = gate.wait_for(3s);
        { std::lock_guard<std::mutex> lock(mutex); --active; }
        if (ready != std::future_status::ready) throw std::runtime_error("close gate deadline");
        return true;
    };
    const auto failure = std::make_exception_ptr(std::runtime_error("observer failure"));
    unsigned observations = 0;
    auto closing = std::async(std::launch::async, [&]() -> std::exception_ptr {
        try {
            query->close_queries(workers(6), [&](const auto &, bool closed, auto error) {
                EXPECT_TRUE(closed); EXPECT_FALSE(bool(error));
                if (++observations == 1) std::rethrow_exception(failure);
            });
        } catch (...) { return std::current_exception(); }
        return {};
    });
    struct Unblock {
        std::promise<void> &release;
        ~Unblock() { try { release.set_value(); } catch (...) {} }
    } unblock{release}; // Release before the future joins on any assertion failure.
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(changed.wait_for(lock, 3s, [&] { return entered == 4; }));
        EXPECT_EQ(maximum, 4u);
    }
    EXPECT_EQ(closing.wait_for(25ms), std::future_status::timeout);
    EXPECT_EQ(backend->closes, 4u);
    release.set_value();
    ASSERT_EQ(closing.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(closing.get(), failure); EXPECT_EQ(observations, 6u); EXPECT_EQ(backend->closes, 6u);
    { std::lock_guard<std::mutex> lock(mutex); EXPECT_EQ(entered, 6u); EXPECT_EQ(active, 0u); EXPECT_EQ(maximum, 4u); }
}

} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
