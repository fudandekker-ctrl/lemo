#include "../scheduler_backend_fixture.hpp"
#include <atomic>
#include "../saved_artifact_fixture.hpp"
#include "../schema_fixture.hpp"
#include "../expression_builders.hpp"
#include "../selected_partition_fixture.hpp"
#include "../native_task_plan_fixture.hpp"
#include "../native_resource_fixture.hpp"
#include <limits>
#include "cspark/master/aqe_telemetry.hpp"
#include <sstream>
#include "cspark/worker/task_execution.hpp"
#include "process_scheduler_fixture.hpp"
#include "cspark/master/task_scheduler.hpp"
#include "cspark/master/registry.hpp"
#include "cspark/master/control_timings.hpp"
#include "cspark/executor/executor.hpp"

#include <chrono>
#include <cerrno>
#include <csignal>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <thread>
#include <sys/wait.h>
#include <unistd.h>

namespace fs = std::filesystem;
using cspark::test::TaskState;
using cspark::test::FailureKind;
namespace {
void require(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error(message);
}

void rejects(const std::function<void()> &action, const std::string &label) {
    bool failed = false;
    try { action(); } catch (const std::exception &) { failed = true; }
    require(failed, "accepted " + label);
}

std::string scan(const std::vector<fs::path> &paths) {
    std::string result = "read_parquet([";
    for (size_t i = 0; i < paths.size(); ++i) {
        if (i) result += ",";
        result += cspark::sql_string(paths[i].string());
    }
    return result + "])";
}

int64_t scalar(cspark::DuckDBExecutor &executor, const std::string &sql) {
    int64_t value = -1;
    executor.query(sql, [&](duckdb_data_chunk chunk) {
        value = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0)));
        return true;
    });
    return value;
}

// This test executable doubles as a worker harness. Fault injection stays out of
// production: all successful/failed task execution still uses the real DuckDB path.
int worker(const fs::path &file) {
    try {
        auto spec = cspark::test::read_task_spec(file);
        const auto &query = spec.identity.query_id;
        if (query == "exit-once" && spec.identity.attempt_id == 0) return 1;
        const bool kill_attempt = spec.identity.task_id == 0 && spec.identity.stage_id == 0 &&
            (query == "always-kill" || (query == "kill-once" && spec.identity.attempt_id == 0));
        if (kill_attempt) {
            const auto temporary=fs::path(spec.output_directory.string()+".tmp");
            fs::create_directories(temporary);
            std::ofstream(temporary/"abandoned.parquet") << "incomplete output from a killed worker";
            kill(getpid(),SIGKILL);
        }
        cspark::execute_task(spec);
        if (query == "invalid-result") {
            std::ofstream(spec.output_directory / "manifest.txt") << "broken manifest\n";
        }
        if (query == "die-after-commit" && spec.identity.attempt_id == 0) kill(getpid(), SIGKILL);
        return 0;
    } catch (const std::exception &error) {
        std::cerr << "test worker: " << error.what() << '\n';
        return cspark::test::worker_task_error_exit_code;
    }
}

cspark::NativeTaskFragment aggregate_fragment(bool final = false, bool expensive = false, bool fail = false) {
    using namespace cspark;
    const auto schema=final?partial_sum_schema():raw_schema();
    const TableDefinition source({"/fixture/input.parquet"},schema);
    auto query=test::grouped_sum_query_fixture("task_input",source,final);
    const auto key=test::query_column(query,1,schema[0].name);
    const DataType decimal{TypeKind::Decimal,38,0};
    auto sum=query.native_blocks.front().projections[1].expression;
    if(fail)sum=cast_expression(arithmetic_expression(ExpressionKind::Add,cast_expression(sum,DataType{}),
        integer_expression(std::numeric_limits<int64_t>::max())),decimal);
    test::query_outputs(query,{{"user_id",key},{final?"total":"partial_sum",sum}});
    if(expensive)query=test::delayed_query_fixture(std::move(query),5000000);
    return test::fixed_task_fragment(query,{{"task_input",source}});
}

cspark::TaskSpec map_task(const fs::path &root, const std::string &query, uint32_t task,
                         const fs::path &input, bool expensive = false, bool fail = false) {
    const auto job = root / query;
    fs::create_directories(job);
    cspark::TaskSpec spec;
    spec.identity = {query, 0, task, 0};
    spec.inputs = {{input, fs::file_size(input)}};
    spec.output_directory = job / cspark::task_name(spec.identity);
    spec.native_fragment=aggregate_fragment(false,expensive,fail);
    spec.input_ports={{spec.native_fragment->sources.at(0).port,{0}}};spec.output_ports={{0,cspark::OutputLayout::Hash,2,0,1}};
    return spec;
}

constexpr int partitions=2;
cspark::TaskSpec make_task(const fs::path &job, bool final, uint32_t task,
                          const std::vector<cspark::TaskInput> &inputs, uint32_t attempt = 0) {
    cspark::TaskSpec spec;
    const bool partial = !final;
    spec.identity = {job.filename().string(), partial ? 0U : 1U, task, attempt};
    spec.inputs = inputs;
    spec.native_fragment=aggregate_fragment(final);
    cspark::TaskInputPort port;port.port=spec.native_fragment->sources.at(0).port;for(uint32_t i=0;i<inputs.size();++i)port.inputs.push_back(i);
    spec.input_ports={port};spec.output_ports={{0,partial?cspark::OutputLayout::Hash:cspark::OutputLayout::Single,
        partial?static_cast<uint32_t>(partitions):1u,0,partial?1u:0u}};
    spec.output_directory = job / cspark::task_name(spec.identity);
    return spec;
}

std::vector<cspark::ResultManifest> run_stage(const fs::path &executable,
                                             const std::vector<cspark::TaskSpec> &specs) {
    cspark::test::ProcessSchedulerFixture scheduler(executable);
    return scheduler.run(specs);
}

void test_selected_outputs(const fs::path &executable,const fs::path &root,cspark::DuckDBExecutor &fixture) {
    const auto job = root / "attempt-selection";
    fs::create_directory(job);
    const auto first = root / "selection-a.parquet";
    const auto second = root / "selection-b.parquet";
    fixture.query("COPY (SELECT (i%3)::BIGINT user_id,1::BIGINT amount FROM range(100000) t(i)) TO " + cspark::sql_string(first.string()) + " (FORMAT PARQUET)");
    fixture.query("COPY (SELECT (i%3)::BIGINT user_id,2::BIGINT amount FROM range(100000) t(i)) TO " + cspark::sql_string(second.string()) + " (FORMAT PARQUET)");
    const auto stale = make_task(job, false, 0, {{second, fs::file_size(second)}});
    run_stage(executable, {stale});
    const auto current = make_task(job, false, 0, {{first, fs::file_size(first)}}, 1);
    const auto other = make_task(job, false, 1, {{second, fs::file_size(second)}});
    const auto selected = run_stage(executable, {current, other});
    fixture.query("COPY (SELECT 0::BIGINT AS user_id,999999::DECIMAL(38,0) AS partial_sum) TO " +
        cspark::sql_string((current.output_directory / "unlisted.parquet").string()) + " (FORMAT PARQUET)");
    std::vector<cspark::TaskSpec> reducers;
    for (int partition = 0; partition < partitions; ++partition) {
        reducers.push_back(make_task(job, true, partition,
                                    cspark::test::selected_partition(selected, partition)));
    }
    const auto reduced = run_stage(executable, reducers);
    std::vector<fs::path> files;
    for (const auto &manifest : reduced) {
        for (const auto &file : manifest.outputs) files.push_back(file.path);
    }
    const auto combined = job / "selected-result.parquet";
    fixture.query("COPY (SELECT * FROM " + scan(files) + ") TO " + cspark::sql_string(combined.string()) + " (FORMAT PARQUET)");
    const auto expected="SELECT user_id,CAST(SUM(amount) AS DECIMAL(38,0)) AS total FROM "+scan({first,second})+" GROUP BY user_id";
    const auto actual="SELECT * FROM "+scan({combined});
    require(scalar(fixture,"SELECT COUNT(*)::BIGINT FROM (("+expected+" EXCEPT ALL "+actual+") UNION ALL ("+actual+" EXCEPT ALL "+expected+")) differences")==0,
        "selected attempt result differs from single DuckDB baseline");
    std::cout << "PASS multiprocess selected attempt excludes stale and unlisted files\n";
}

void test_recovery(const fs::path &self, const fs::path &production, const fs::path &root,
                   cspark::DuckDBExecutor &fixture, const fs::path &a, const fs::path &b) {
    auto first = map_task(root, "kill-once", 0, a, true);
    auto second = map_task(root, "kill-once", 1, b, true);
    cspark::test::ProcessSchedulerFixture scheduler(self);
    const auto maps = scheduler.run({first, second});
    const auto &reports = scheduler.reports();
    require(reports[0].state == TaskState::Succeeded && reports[0].attempts.size() == 2 &&
            reports[0].attempts[0].state == TaskState::Failed &&
            reports[0].attempts[0].failure == FailureKind::WorkerLost &&
            reports[0].attempts[0].detail == "worker killed by signal " + std::to_string(SIGKILL) &&
            maps[0].identity.attempt_id == 1, "killed worker did not select a new successful attempt");
    require(reports[1].state == TaskState::Succeeded && reports[1].attempts.size() == 1,
            "successful peer was rerun");
    const fs::path abandoned = first.output_directory.string() + ".tmp";
    require(fs::exists(abandoned / "abandoned.parquet") && !fs::exists(abandoned / "manifest.txt") &&
            !fs::exists(first.output_directory), "killed attempt did not leave isolated incomplete output");
    std::vector<cspark::TaskSpec> reducers;
    for (uint32_t partition = 0; partition < 2; ++partition) {
        cspark::TaskSpec spec;
        spec.identity = {"kill-once", 1, partition, 0};

        spec.inputs = cspark::test::selected_partition(maps, partition);
        spec.output_directory = first.output_directory.parent_path() / cspark::task_name(spec.identity);
        spec.native_fragment=aggregate_fragment(true);
        cspark::TaskInputPort port;port.port=spec.native_fragment->sources.at(0).port;for(uint32_t i=0;i<spec.inputs.size();++i)port.inputs.push_back(i);
        spec.input_ports={port};spec.output_ports={{0,cspark::OutputLayout::Single,1,0,0}};
        reducers.push_back(spec);
    }
    cspark::test::ProcessSchedulerFixture reduce(production);
    const auto reduced = reduce.run(reducers);
    std::vector<fs::path> outputs;
    for (const auto &manifest : reduced) for (const auto &file : manifest.outputs) outputs.push_back(file.path);
    fixture.query("CREATE OR REPLACE TEMP VIEW input AS SELECT * FROM " + scan({a, b}));
    const auto expected = "SELECT user_id, CAST(SUM(amount) AS DECIMAL(38,0)) AS total FROM input GROUP BY user_id";
    const auto actual = "SELECT * FROM " + scan(outputs);
    require(scalar(fixture, "SELECT COUNT(*)::BIGINT FROM ((" + std::string(expected) + " EXCEPT ALL " + actual +
                   ") UNION ALL (" + actual + " EXCEPT ALL " + expected + ")) differences") == 0,
            "recovered multiprocess result differs from single DuckDB baseline");
    std::cout << "PASS SIGKILL recovery, peer reuse, abandoned output isolation and full-query baseline\n";
}

void test_failures(const fs::path &self, const fs::path &production, const fs::path &root,
                   cspark::DuckDBExecutor &fixture, const fs::path &input) {
    cspark::test::ProcessSchedulerFixture scheduler(self, 3);
    auto killed = map_task(root, "always-kill", 0, input, true);
    rejects([&] { scheduler.run({killed}); }, "permanently killed worker");
    require(scheduler.reports()[0].state == TaskState::Failed && scheduler.reports()[0].attempts.size() == 3 &&
            !scheduler.reports()[0].selected, "retry limit was not enforced");
    for (const auto &attempt : scheduler.reports()[0].attempts) {
        require(attempt.failure == FailureKind::WorkerLost && !fs::exists(attempt.spec.output_directory),
                "failed attempts published selected output");
    }
    auto killed_peer = map_task(root, "terminal-peer", 0, input);
    killed_peer.identity.query_id = "always-kill";
    killed_peer.native_fragment = killed.native_fragment;
    auto terminal_peer = map_task(root, "terminal-peer", 1, input, false, true);
    terminal_peer.identity.query_id = "always-kill";
    rejects([&] { scheduler.run({killed_peer, terminal_peer}); }, "stage with terminal peer failure");
    require(scheduler.reports()[0].attempts.size() == 1 && scheduler.reports()[0].state == TaskState::Failed &&
            scheduler.reports()[1].attempts.size() == 1 && scheduler.reports()[1].state == TaskState::Failed,
            "stage continued retrying after a terminal peer error");
    cspark::test::ProcessSchedulerFixture no_retry(self, 1);
    auto once = map_task(root, "always-kill-single", 0, input);
    // Use the abnormal-exit harness while explicitly disabling retries.
    once.identity.query_id = "exit-once";
    rejects([&] { no_retry.run({once}); }, "abnormal exit with retry disabled");
    require(no_retry.reports()[0].attempts.size() == 1, "max_attempts=1 was ignored");

    cspark::test::ProcessSchedulerFixture actual(production);
    auto bad_sql = map_task(root, "bad-sql", 0, input, false, true);
    rejects([&] { actual.run({bad_sql}); }, "typed execution error");
    require(actual.reports()[0].attempts.size() == 1 &&
            actual.reports()[0].attempts[0].failure == FailureKind::TaskError, "computation error was retried");
    const auto invalid_input = root / "invalid-schema.parquet";
    fixture.query("COPY (SELECT 1.5::DOUBLE AS user_id, 1::BIGINT AS amount) TO " +
                  cspark::sql_string(invalid_input.string()) + " (FORMAT PARQUET)");
    auto bad_schema = map_task(root, "bad-schema", 0, invalid_input);
    rejects([&] { actual.run({bad_schema}); }, "invalid input schema");
    require(actual.reports()[0].attempts.size() == 1 && !actual.reports()[0].selected,
            "input schema error was retried or selected");
    auto invalid_result = map_task(root, "invalid-result", 0, input);
    rejects([&] { scheduler.run({invalid_result}); }, "invalid successful manifest");
    require(scheduler.reports()[0].attempts.size() == 1 &&
            scheduler.reports()[0].attempts[0].failure == FailureKind::InvalidResult,
            "invalid manifest was retried");

    auto exits = map_task(root, "exit-once", 0, input);
    require(scheduler.run({exits})[0].identity.attempt_id == 1, "unexpected exit was not retried");
    auto post_commit = map_task(root, "die-after-commit", 0, input);
    const auto selected = scheduler.run({post_commit});
    require(fs::exists(post_commit.output_directory / "manifest.txt") && selected[0].identity.attempt_id == 1,
            "dead worker's committed attempt was selected");
    auto missing = map_task(root, "missing-executable", 0, input);
    cspark::test::ProcessSchedulerFixture unavailable(root / "no-such-worker");
    rejects([&] { unavailable.run({missing}); }, "missing executable");
    require(unavailable.reports()[0].attempts.size() == 1 &&
            unavailable.reports()[0].attempts[0].failure == FailureKind::LaunchError,
            "nontransient launch error was retried");
    rejects([&] { cspark::test::ProcessSchedulerFixture invalid(self, 0); }, "zero attempt limit");
    auto overflow = map_task(root, "overflow", 0, input);
    overflow.identity.attempt_id = UINT32_MAX;
    rejects([&] { scheduler.run({overflow}); }, "attempt overflow");
    int status = 0;
    errno = 0;
    require(waitpid(-1, &status, WNOHANG) == -1 && errno == ECHILD, "scheduler left an unreaped child");
    std::cout << "PASS retry cap, permanent errors, abnormal exit, post-commit death, launch failure and child reaping\n";
}
} // namespace

void test_scheduling_boundary() {
    using namespace cspark;
    validate_task_set({});
    validate_task_set({{"query", 3, 7, 0}, {"query", 3, 9, 2}});
    rejects([] { validate_task_set({{"q", 1, 0, 0}, {"other", 1, 1, 0}}); }, "mixed queries");
    rejects([] { validate_task_set({{"q", 1, 0, 0}, {"q", 2, 1, 0}}); }, "mixed stages");
    rejects([] { validate_task_set({{"q", 1, 0, 0}, {"q", 1, 0, 1}}); }, "duplicate task attempts");
    rejects([] { validate_task_set({{"", 1, 0, 0}}); }, "empty query");
    const TaskIdentity identity{"q", 1, 0, 0};
    SchedulingWorker worker{{"127.0.0.1", 1}, "instance", "registration", 1};
    std::vector<SchedulingCandidate> candidates{
        {worker, false, 0}, {worker, true, 1}, {worker, true, 0}, {worker, true, 0}};
    SchedulingHooks hooks;
    int reservations = 0;
    hooks.reserve = [&](const SchedulingWorker &w, const TaskIdentity &task) {
        require(w.registration == "registration" && task == identity, "reservation identity changed");
        return ++reservations == 2;
    };
    SchedulingOfferBatch offers(candidates), empty(std::vector<SchedulingCandidate>{});
    require(reserve_worker(offers, 0, identity, hooks) == 3 && reservations == 2,
        "placement did not skip unavailable/full/rejected workers");
    require(reserve_worker(offers, 3, identity, {}) == 3, "placement rotation changed");
    require(reserve_worker(offers, 4, identity, {}) == 2, "placement wrap changed");
    hooks.reserve = [](const SchedulingWorker &, const TaskIdentity &) { return false; };
    require(!reserve_worker(offers, 0, identity, hooks), "admitted without reservation");
    require(!reserve_worker(empty, 0, identity, {}), "admitted without workers");
}

void test_task_scheduler_query_boundary() {
    using namespace cspark;
    std::vector<RemoteAttempt> events;
    std::atomic<bool> cancelled{false};
    NetworkSchedulingCallbacks callbacks;
    callbacks.check_cancelled = [&] { if (cancelled) throw std::runtime_error("cancelled"); };
    callbacks.submit_fenced = [](const std::function<void()> &submit) { submit(); };
    callbacks.read_result = [](const auto &, const auto &, const auto &) { return std::vector<std::string>{}; };
    callbacks.confirm_result = [](const RemoteTask &, const SchedulingWorker &, const ResultManifest &, const auto &) {
        throw std::runtime_error("unexpected result");
        return PreparedTaskResult{ {}};
    };
    callbacks.event = [&](const RemoteAttempt &attempt) { events.push_back(attempt); };
    rejects([] { TaskSchedulerImpl scheduler_owner; auto scheduler_context = scheduler_owner.create_query("q", {}, {}, {}); auto &scheduler = *scheduler_context; }, "missing scheduler callbacks");
    SchedulingHooks incomplete;
    incomplete.discover = [] { return std::vector<SchedulingWorker>{}; };
    rejects([&] { TaskSchedulerImpl scheduler_owner; auto scheduler_context = scheduler_owner.create_query("q", {}, incomplete,cspark::test::with_dispatch(callbacks)); auto &scheduler = *scheduler_context; }, "partial resource hooks");
    ClusterRegistry registry;
    TaskSchedulerImpl scheduler_owner; auto scheduler_context = scheduler_owner.create_query("q", {}, registry.scheduling(),cspark::test::with_dispatch(callbacks)); auto &scheduler = *scheduler_context;
    rejects([&] { scheduler.submit_tasks({0, 1}, {}); }, "dispatch before initialization");
    scheduler.initialize();
    rejects([&] { scheduler.initialize(); }, "repeated initialization");
    require(scheduler.attempts().empty(), "new query inherited attempt history");
    const auto empty_set = scheduler.submit_tasks({0, 1}, {});
    const auto completed = scheduler.poll();
    require(completed.size() == 1 && completed[0].task_set == empty_set &&
            completed[0].execution.stage_id == 0 && completed[0].execution.round == 1 &&
            completed[0].kind == TaskSetEventKind::Completed && completed[0].results.empty(),
            "empty task set completion identity or results changed");
    require(scheduler.poll().empty(), "empty task set completion repeated");
    RemoteTask foreign;
    foreign.spec.identity = {"other", 1, 0, 0};
    rejects([&] { scheduler.submit_tasks({1, 1}, {foreign}); }, "dispatch foreign query");
    scheduler.abandon(true);
    require(events.empty() && scheduler.attempts().empty(), "empty query abort invented attempts");
    scheduler.abandon(true);
    require(events.empty(), "duplicate abort emitted another terminal transition");
    rejects([&] { scheduler.submit_tasks({0, 1}, {}); }, "dispatch after abandonment without a cancellation callback");
    scheduler.invalidate({"q", 1, 1, 0}, "lost output");
    require(events.empty() && scheduler.attempts().empty(), "unknown output invalidation invented attempts");
    cancelled = true;
    rejects([&] { scheduler.submit_tasks({0, 1}, {}); }, "dispatch after cancellation");
}

int main(int argc, char **argv) {
    if (argc == 3 && std::string(argv[1]) == "worker") return worker(argv[2]);
    const auto root = fs::temp_directory_path() / ("cspark retry 'quoted'-" + std::to_string(getpid()));
    try {
        using Aqe = cspark::AqeTelemetry;
        Aqe observed(true, 1);
        observed.context(7, 3);
        {
            Aqe::Scope root(&observed, Aqe::Activation);
            try {
                Aqe::Scope child(&observed, Aqe::ContractEncodeCompare);
                throw std::runtime_error("expected telemetry unwind");
            } catch (const std::runtime_error &) {}
        }
        require(observed.metrics()[Aqe::Activation].calls == 1 &&
            observed.metrics()[Aqe::Activation].errors == 0 &&
            observed.metrics()[Aqe::ContractEncodeCompare].errors == 1 && observed.dropped() == 1,
            "AQE bounded trace must retain complete metrics and unwind outcome");
        std::ostringstream trace, metrics;
        observed.write_trace(trace); observed.write_metrics(metrics);
        require(trace.str().find("\"parent_span_id\":1") != std::string::npos &&
            trace.str().find("\"revision\":3") != std::string::npos &&
            trace.str().find("\"stage\":7") != std::string::npos &&
            trace.str().find("\"error\":true") != std::string::npos &&
            metrics.str().find("cspark_aqe_phase_seconds_count{phase=\"activation\"} 1") != std::string::npos,
            "AQE export lost context, hierarchy, errors or metric counts");
        Aqe disabled(false);
        { Aqe::Scope ignored(&disabled, Aqe::Activation); }
        require(disabled.metrics()[Aqe::Activation].calls == 0, "disabled AQE telemetry recorded work");
        using Timing = cspark::ControlTimings;
        const auto distribution = Timing::summarize({
            {Timing::AqeDecision, 0, 10}, {Timing::TaskPrepare, 5, 15},
            {Timing::TaskSubmit, 6, 9}, {Timing::ResultValidate, 12, 18}}, 2, 20);
        require(distribution.coverage_ns == std::array<uint64_t, 8>{2,3,2,5,3,0,3,0},
            "control timing overlap partition or window clipping");
        require(distribution.elapsed_ns[Timing::AqeDecision] == 8 &&
            distribution.elapsed_ns[Timing::TaskPrepare] == 10 &&
            distribution.elapsed_ns[Timing::TaskSubmit] == 3 &&
            distribution.elapsed_ns[Timing::ResultValidate] == 6,
            "control timing cumulative duration differs from union coverage");
        require(Timing::summarize({}, 2, 20).coverage_ns[0] == 18,
            "empty control timing window lost unmeasured time");
        test_scheduling_boundary();
        test_task_scheduler_query_boundary();
        require(argc == 1, "unexpected scheduler fixture arguments");
        require(fs::create_directory(root), "test root already exists");
        cspark::DuckDBExecutor fixture((root / "fixture-spill").string());
        const auto a = root / "a.parquet";
        const auto b = root / "b.parquet";
        fixture.query("COPY (SELECT * FROM (VALUES (0::BIGINT,10::BIGINT),(1,20),(NULL,30)) t(user_id,amount)) TO " +
                      cspark::sql_string(a.string()) + " (FORMAT PARQUET)");
        fixture.query("COPY (SELECT * FROM (VALUES (0::BIGINT,40::BIGINT),(1,50),(NULL,60)) t(user_id,amount)) TO " +
                      cspark::sql_string(b.string()) + " (FORMAT PARQUET)");
        const auto self = fs::canonical(argv[0]);
        const auto production = self; // Same production executor; faults are selected by query identity.
        test_recovery(self, production, root, fixture, a, b);
        test_selected_outputs(production,root,fixture);
        test_failures(self, production, root, fixture, a);
    } catch (const std::exception &error) {
        std::cerr << error.what() << "\nArtifacts: " << root << '\n';
        return 1;
    }
    fs::remove_all(root);
    return 0;
}
