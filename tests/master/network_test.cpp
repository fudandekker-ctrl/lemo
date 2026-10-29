#include "cspark/worker/server.hpp"
#include "network_plan_fixture.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/master/registry.hpp"
#include "cspark/master/fifo_queue.hpp"
#include "cspark/master/attempt_checkpoint.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/master/stage_statistics.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/plan/dataset.hpp"
#include "cspark/table/table.hpp"

#include <arpa/inet.h>
#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <csignal>
#include <fcntl.h>
#include <fstream>
#include <future>
#include <iomanip>
#include <iostream>
#include <map>
#include <spawn.h>
#include <poll.h>
#include <sstream>
#include <set>
#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <tuple>
#include <unistd.h>

extern char **environ;
namespace fs = std::filesystem;
using namespace std::chrono_literals;
namespace {
void check(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error(message);
}
cspark::ExecutionPlan effective_execution_plan(const fs::path &directory,const std::string &query) {
    auto plan=cspark::load_plan(directory/"execution.plan",query);
    if(auto adapted=cspark::load_coalesced_result_plan(directory,plan,query,
        cspark::load_attempt_checkpoints(directory/"tasks",query)))plan=std::move(*adapted);
    return plan;
}
size_t effective_task_count(const fs::path &directory,const std::string &query) {
    const auto plan=effective_execution_plan(directory,query);
    size_t count=0;
    for(const auto &stage:plan.stages)count+=stage.tasks.size();
    return count;
}
void rejects(const std::function<void()> &action, const std::string &message) {
    bool failed = false;
    try { action(); } catch (const std::exception &) { failed = true; }
    check(failed, "accepted " + message);
}

void verify_statistics(const fs::path &job, const cspark::NetworkCoordinator &query) {
    std::ifstream input(job/"stage-statistics.txt");std::string line;
    check(bool(std::getline(input,line)) && line=="cspark_stage_statistics 1","missing live stage statistics");
    check(bool(std::getline(input,line)) && line=="validity published_query_only","statistics without successful publication");
    const auto digest=cspark::fingerprint_local_file(job/"execution.plan").sha256;
    std::set<std::tuple<uint32_t,uint32_t,uint32_t>> selected,expected;
    uint32_t stage=0;
    while(std::getline(input,line)) {
        std::istringstream row(line);std::string kind;row>>kind;
        if(kind=="stage") {
            std::string key,id,hash;row>>stage>>key>>std::quoted(id)>>key>>hash;
            check(id==query.query_id() && hash==digest,"statistics identity changed");
        } else if(kind=="selected") {
            uint32_t task,attempt;check(bool(row>>task>>attempt),"invalid selected statistics");
            check(selected.emplace(stage,task,attempt).second,"duplicate live selected task");
        }
    }
    for(const auto &attempt:query.attempts())if(attempt.state=="selected")
        expected.emplace(attempt.identity.stage_id,attempt.identity.task_id,attempt.identity.attempt_id);
    check(!selected.empty() && selected==expected,"statistics differ from live selected attempts");
    check(!fs::exists(job/"tasks") && !fs::exists(job/"result-coalescing.plan"),"query persisted restart state");
}
void verify_statistics(const fs::path &job, const std::string &query, bool success = true) {
    const auto path = job / "stage-statistics.txt";
    if (!success) { check(!fs::exists(path), "failed query retained valid statistics"); return; }
    // The successful in-process Coordinator still holds its directory lease.
    // Inspect immutable plan/selections directly; do not acquire a recovery lease.
    auto plan = cspark::load_plan(job / "execution.plan", query);
    const auto attempts = cspark::load_attempt_checkpoints(job / "tasks", query);
    if (auto adapted = cspark::load_coalesced_result_plan(job, plan, query, attempts)) plan = std::move(*adapted);
    check(cspark::read_query_fence(job, query) == cspark::QueryFence::Publishing,
        "statistics without query publication intent");
    const auto digest = cspark::fingerprint_local_file(job / "execution.plan").sha256;
    std::ostringstream expected;
    expected << "cspark_stage_statistics 1\nvalidity published_query_only\n";
    for (const auto &stage : plan.stages) {
        if (stage.operation == cspark::TaskOperation::WriteTable) {
            expected << "stage " << stage.id << " unsupported write_table\n"; continue;
        }
        std::vector<cspark::ResultManifest> outputs;
        for (const auto &attempt : attempts)
            if (attempt.identity.stage_id == stage.id && attempt.selected && !attempt.invalidated)
                outputs.push_back(*attempt.selected);
        expected << cspark::encode_stage_statistics(cspark::summarize_stage(plan, query, digest, stage.id, outputs));
    }
    std::ifstream in(path);
    const std::string actual{std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
    check(actual == expected.str(), "statistics differ from final durable selected manifests");
}

void drop_submit_reply(const cspark::Endpoint &endpoint, const std::string &session, const cspark::RemoteTask &task) {
    std::ostringstream payload;
    payload << std::quoted(session) << '\n' << cspark::encode_remote_task(task);
    const auto text = payload.str();
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    check(fd >= 0, "cannot create lost-reply test socket");
    struct Close { int fd; ~Close() { close(fd); } } cleanup{fd};
    sockaddr_in address{};
    address.sin_family = AF_INET; address.sin_port = htons(endpoint.port);
    check(inet_pton(AF_INET, endpoint.host.c_str(), &address.sin_addr) == 1 &&
          connect(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) == 0, "cannot connect lost-reply socket");
    unsigned char header[13] = {'C', 'S', 'P', '1', 2};
    for (int i = 0; i < 8; ++i) header[5 + i] = static_cast<unsigned char>(static_cast<uint64_t>(text.size()) >> (56 - i * 8));
    auto send_bytes = [&](const void *buffer, size_t bytes) {
        auto p = static_cast<const char *>(buffer);
        while (bytes) {
            const auto count = send(fd, p, bytes, 0);
            check(count > 0, "cannot send lost-reply request");
            p += count; bytes -= static_cast<size_t>(count);
        }
    };
    send_bytes(header, sizeof(header)); send_bytes(text.data(), text.size());
    shutdown(fd, SHUT_WR); // The submit is complete; deliberately discard its response.
}

void run_cli(const fs::path &executable, const fs::path &job, const fs::path &a, const fs::path &b,
             const std::vector<cspark::Endpoint> &nodes, const std::string &command = "cluster",
             const cspark::BoundPlan *bound = nullptr) {
    std::vector<std::string> args{executable.string(), command, job.string(), a.string(), b.string(), nodes[0].str(), nodes[1].str()};
    if (command == "run-aggregate" || command == "run-join") {
        args = {executable.string(), command, job.string(), "--partitions", "4",
                command == "run-join" ? "--left" : "--input", a.string(),
                command == "run-join" ? "--right" : "--input", b.string(),
                "--worker", nodes[0].str(), "--worker", nodes[1].str()};
    }
    if (command == "sql" || command == "explain") {
        args = {executable.string(), command};
        if (command == "sql") args.push_back(job.string());
        check(bound != nullptr, "bound-plan CLI fixture required");
        const auto path = fs::path(job.string() + ".bound");
        { std::ofstream out(path); out << cspark::encode_bound_plan(*bound); check(bool(out), "cannot write CLI plan"); }
        const std::vector<std::string> options{"--table", "orders=" + a.string(), "--table", "orders=" + b.string(),
            "--partitions", "4", "--bound-plan", path.string()};
        args.insert(args.end(), options.begin(), options.end());
        if (command == "sql") {
            args.insert(args.end(), {"--worker", nodes[0].str(), "--worker", nodes[1].str()});
        }
    }
    std::vector<char *> argv;
    for (auto &arg : args) argv.push_back(arg.data());
    argv.push_back(nullptr);
    pid_t pid;
    check(posix_spawn(&pid, executable.c_str(), nullptr, nullptr, argv.data(), environ) == 0, "cannot launch coordinator CLI");
    int status = 0;
    pid_t waited;
    do { waited = waitpid(pid, &status, 0); } while (waited < 0 && errno == EINTR);
    check(waited == pid && WIFEXITED(status) && WEXITSTATUS(status) == 0, "network coordinator CLI failed");
}

struct Worker {
    pid_t pid = -1;
    fs::path root;
    cspark::Endpoint endpoint;
    Worker(const fs::path &executable, fs::path directory) : root(std::move(directory)) {
        fs::create_directories(root);
        std::vector<std::string> args = {executable.string(), "serve", "127.0.0.1", "0", root.string()};
        std::vector<char *> argv;
        for (auto &arg : args) argv.push_back(arg.data());
        argv.push_back(nullptr);
        posix_spawn_file_actions_t actions;
        posix_spawn_file_actions_init(&actions);
        posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, (root / "worker.log").c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
        posix_spawn_file_actions_adddup2(&actions, STDOUT_FILENO, STDERR_FILENO);
        const int status = posix_spawn(&pid, executable.c_str(), &actions, nullptr, argv.data(), environ);
        posix_spawn_file_actions_destroy(&actions);
        check(status == 0, "cannot launch network worker");
        const auto deadline = std::chrono::steady_clock::now() + 10s;
        while (std::chrono::steady_clock::now() < deadline) {
            std::ifstream ready(root / "endpoint");
            std::string address, session;
            if (ready >> address >> session) {
                endpoint = cspark::Endpoint::parse(address);
                try { if (cspark::NetworkClient(endpoint).health() == session) return; } catch (...) {}
            }
            std::this_thread::sleep_for(10ms);
        }
        stop();
        throw std::runtime_error("worker did not become ready: " + root.string());
    }
    void stop() {
        if (pid <= 0) return;
        kill(pid, SIGKILL);
        while (waitpid(pid, nullptr, 0) < 0 && errno == EINTR) {}
        pid = -1;
    }
    ~Worker() { stop(); }
};

std::string scan(const std::vector<fs::path> &files) {
    std::string sql = "read_parquet([";
    for (size_t i = 0; i < files.size(); ++i) {
        if (i) sql += ',';
        sql += cspark::sql_string(files[i].string());
    }
    return sql + "])";
}
int64_t scalar(cspark::DuckDBExecutor &executor, const std::string &sql) {
    int64_t value = -1;
    executor.query(sql, [&](duckdb_data_chunk chunk) {
        value = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0)));
        return true;
    });
    return value;
}
void verify(cspark::DuckDBExecutor &executor, const std::vector<fs::path> &inputs, const fs::path &result,
            const std::string &map_sql = {}) {
    executor.query("CREATE OR REPLACE TEMP VIEW input AS SELECT * FROM " + scan(inputs));
    const auto expected = map_sql.empty() ?
        "SELECT user_id, CAST(SUM(amount) AS DECIMAL(38,0)) AS total FROM input GROUP BY user_id" : map_sql;
    const auto actual = "SELECT * FROM " + scan({result});
    check(scalar(executor, "WITH expected AS MATERIALIZED (" + std::string(expected) +
                 "), actual AS MATERIALIZED (" + actual + ") "
                 "SELECT COUNT(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) "
                 "UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences") == 0,
          "network query differs from single DuckDB");
}

void verify_join(cspark::DuckDBExecutor &executor, const std::vector<fs::path> &left,
                 const std::vector<fs::path> &right, const fs::path &result) {
    const auto expected = "SELECT l.user_id, l.amount AS left_amount, r.amount AS right_amount FROM " +
        scan(left) + " l JOIN " + scan(right) + " r ON l.user_id = r.user_id";
    const auto actual = "SELECT * FROM " + scan({result});
    check(scalar(executor, "WITH expected AS MATERIALIZED (" + expected + "), actual AS MATERIALIZED (" + actual + ") "
          "SELECT COUNT(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) "
          "UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences") == 0,
          "distributed join differs from DuckDB including duplicate multiplicity");
}

cspark::RemoteTask simple_task(const std::string &query, const cspark::RemoteFile &file) {
    cspark::RemoteTask task;
    task.spec.identity = {query, 0, 0, 0};
    task.spec.inputs = {{"/network/input.parquet", file.bytes}};
    task.spec.legacy.local_sql = "SELECT user_id, CAST(SUM(amount) AS DECIMAL(38,0)) AS partial_sum FROM input GROUP BY user_id";
    task.spec.output_directory = "/network/output";
    task.files = {file};
    return task;
}

void wait_running(Worker &worker, const cspark::TaskIdentity &id) {
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    auto client = cspark::NetworkClient(worker.endpoint);
    const auto session = client.health();
    while (std::chrono::steady_clock::now() < deadline) {
        try { if (client.status(session, id).state == "running") return; } catch (const cspark::NetworkError &) {}
        std::this_thread::sleep_for(1ms);
    }
    throw std::runtime_error("task did not start on expected worker");
}

void wait_selected(const fs::path &job, const cspark::TaskIdentity &identity) {
    const auto marker = job / "tasks" / (cspark::task_name(identity) + ".selected");
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    while (!fs::is_regular_file(marker)) {
        check(std::chrono::steady_clock::now() < deadline, "producer selection did not become durable");
        std::this_thread::sleep_for(1ms);
    }
}

void run(const fs::path &executable, const fs::path &root, const fs::path &test_executable,
         bool execution = true, int recovery_source_only = -1) {
    auto phase_started = std::chrono::steady_clock::now();
    const auto phase = [&](const char *name) {
        const auto now = std::chrono::steady_clock::now();
        std::cout << "TIMING " << name << " "
                  << std::chrono::duration<double>(now - phase_started).count() << "s" << std::endl;
        phase_started = now;
    };
    cspark::DuckDBExecutor fixture((root / "fixture-spill").string());
    const auto a = root / "a.parquet", b = root / "b.parquet", alternate = root / "alternate.parquet";
    fixture.query("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(-1,20),(NULL,30),(3,NULL),(-9223372036854775808,2)) t(user_id,amount)) TO " +
                  cspark::sql_string(a.string()) + " (FORMAT PARQUET)");
    fixture.query("COPY (SELECT * FROM (VALUES (1::BIGINT,40::BIGINT),(-1,50),(NULL,60),(3,NULL),(-9223372036854775808,3)) t(user_id,amount)) TO " +
                  cspark::sql_string(b.string()) + " (FORMAT PARQUET)");
    fixture.query("COPY (SELECT 2::BIGINT AS user_id, 9007199254740993::BIGINT AS amount) TO " +
                  cspark::sql_string(alternate.string()) + " (FORMAT PARQUET)");
    Worker first(executable, root / "worker-a"), second(executable, root / "worker-b");
    const std::vector<cspark::Endpoint> nodes{first.endpoint, second.endpoint};
    // Kill a real coordinator after a producer was selected and a consumer started.
    for (int recovery_source = 0; recovery_source < 6; ++recovery_source) {
    if (recovery_source_only != -1 && recovery_source != recovery_source_only) continue;
    const auto interrupted_job = root / ("interrupted-coordinator-" + std::to_string(recovery_source));
    std::vector<std::string> child_args{test_executable.string(), recovery_source == 5 ? "--resume-table-fixture" : (recovery_source == 4 ? "--resume-fixture-budget" : "--resume-fixture"), interrupted_job.string(), a.string(), first.endpoint.str()};
    std::vector<char *> child_argv; for (auto &arg : child_args) child_argv.push_back(arg.data()); child_argv.push_back(nullptr);
    pid_t interrupted = -1;
    check(posix_spawn(&interrupted, child_args[0].c_str(), nullptr, nullptr, child_argv.data(), environ) == 0, "cannot spawn coordinator");
    std::string interrupted_query;
    try {
        const auto limit = std::chrono::steady_clock::now() + 15s;
        bool ready = false;
        while (std::chrono::steady_clock::now() < limit) {
            if (fs::exists(interrupted_job / "execution.context")) {
                std::ifstream marker(interrupted_job / "coordinator.lock"); std::string header;
                std::getline(marker, header); marker >> std::quoted(interrupted_query);
                const auto consumer = cspark::TaskIdentity{interrupted_query, 1, 0, 0};
                if (fs::exists(interrupted_job / "tasks" / (cspark::task_name(consumer) + ".remote"))) {
                    wait_running(first, consumer); ready = true; break;
                }
            }
            std::this_thread::sleep_for(5ms);
        }
        check(ready, "coordinator never reached interruption point");
        check(kill(interrupted, SIGKILL) == 0, "cannot interrupt coordinator");
        int killed = 0; check(waitpid(interrupted, &killed, 0) == interrupted && WIFSIGNALED(killed), "coordinator not killed"); interrupted = -1;
    } catch (...) { if (interrupted > 0) { kill(interrupted, SIGKILL); waitpid(interrupted, nullptr, 0); } throw; }
    { std::ofstream stale(interrupted_job / "stage-statistics.txt"); stale << "fake complete statistics"; }
    { std::ofstream stale(interrupted_job / "stage-statistics.tmp"); stale << "crash leftover"; }
    const auto publisher_staging = interrupted_job / "tasks/.cspark-publish-123-456";
    fs::create_hard_link(interrupted_job / "tasks/stage-1-task-0-attempt-0.remote", publisher_staging);
    {
        auto saved = cspark::load_coordinator_checkpoint(interrupted_job, interrupted_query);
        check(saved.fence == cspark::QueryFence::None && saved.next_attempt.at({1, 0}) >= 1,
              "interrupted query lost identity/attempt allocation");
        check(!fs::exists(interrupted_job / "mirror"), "Master mirrored intermediate output");
        const auto selected = cspark::NetworkClient(first.endpoint).status(
            cspark::NetworkClient(first.endpoint).health(), {interrupted_query, 0, 0, 0});
        check(selected.result.has_value(), "selected producer missing before resume");
        check(cspark::NetworkClient(first.endpoint).output_hashes(
            cspark::NetworkClient(first.endpoint).health(), *selected.result).size() == selected.result->outputs.size(),
            "Worker output metadata missing");
    }
    const auto profile_setting = std::getenv("CSPARK_PROFILE_TASKS");
    const bool profile_recovery = profile_setting && std::string(profile_setting) == "1" && recovery_source == 0;
    const auto producer_profile = interrupted_job / "profiles/stage-0-task-0-attempt-0.json";
    if (profile_recovery) {
        // Model a crash after durable selection but before diagnostic collection.
        std::error_code ignored;
        fs::remove(producer_profile, ignored);
        auto client = cspark::NetworkClient(first.endpoint);
        const auto identity = cspark::TaskIdentity{interrupted_query, 0, 0, 0};
        rejects([&] { client.profile("wrong-incarnation", identity); }, "profile from wrong Worker incarnation");
        rejects([&] { client.profile(client.health(), {interrupted_query, 0, 0, 999}); }, "profile for unknown attempt");
        check(!client.profile(client.health(), identity).empty(), "successful original attempt profile missing");
    }
    const auto interrupted_staging = interrupted_job / "tasks/stage-1-task-1-attempt-0.reservation.tmp";
    if (!fs::exists(interrupted_staging)) { std::ofstream unfinished(interrupted_staging); }
    if (recovery_source > 0) {
        const auto key = cspark::remote_task_key({interrupted_query, 0, 0, 0});
        check(!fs::exists(interrupted_job / "mirror"), "recovery retained Master mirror");
        if (recovery_source == 2) {
            const auto session = cspark::NetworkClient(first.endpoint).health();
            const auto output = first.root / ("session-" + session) / "tasks" / key / "output";
            check(fs::remove(output / "part-0.parquet") && fs::remove(output / "part-1.parquet"), "could not remove remote producer outputs");
        }
    }
    if (recovery_source == 5) {
        fs::create_directory(interrupted_job / "table-output");
        { std::ofstream partial(interrupted_job / "table-output/unfinished-copy"); partial << "partial handoff"; }
        { std::ofstream partial(interrupted_job / "stage-1-task-0-attempt-0.manifest.tmp"); partial << "unfinished manifest"; }
    }
    std::vector<std::string> resume_args{executable.string(), recovery_source == 5 ? "resume-table-handoff" : "resume-query", interrupted_job.string(), interrupted_query, first.endpoint.str()};
    std::vector<char *> resume_argv; for (auto &arg : resume_args) resume_argv.push_back(arg.data()); resume_argv.push_back(nullptr);
    pid_t resumed = -1;
    check(posix_spawn(&resumed, resume_args[0].c_str(), nullptr, nullptr, resume_argv.data(), environ) == 0, "cannot spawn resume CLI");
    if (recovery_source == 3 || recovery_source == 4) {
        try {
            wait_running(first, {interrupted_query, 1, 0, 1});
            check(kill(resumed, SIGKILL) == 0, "cannot interrupt resumed coordinator");
            int killed = 0; check(waitpid(resumed, &killed, 0) == resumed && WIFSIGNALED(killed), "resumed coordinator not killed");
            resumed = -1;
        } catch (...) { if (resumed > 0) { kill(resumed, SIGKILL); waitpid(resumed, nullptr, 0); } throw; }
        {
            auto saved = cspark::load_coordinator_checkpoint(interrupted_job, interrupted_query);
            check(saved.fence == cspark::QueryFence::None && saved.next_attempt.at({1, 0}) == 2,
                  "second crash reset attempt water mark or introduced terminal state");
            check(saved.context->options.max_attempts == (recovery_source == 4 ? 2u : 3u), "original retry budget changed");
        }
        check(posix_spawn(&resumed, resume_args[0].c_str(), nullptr, nullptr, resume_argv.data(), environ) == 0, "cannot spawn second resume CLI");
    }
    int resumed_status = 0;
    check(waitpid(resumed, &resumed_status, 0) == resumed && WIFEXITED(resumed_status), "resume CLI did not exit normally");
    check((WEXITSTATUS(resumed_status) == 0) == (recovery_source != 4), "resume success/retry budget result incorrect");
    if (recovery_source == 5) {
        const auto outputs = cspark::read_table_outputs(interrupted_job / "table-output", cspark::total_schema());
        check(outputs.size() == 2, "table handoff lost selected task outputs");
        std::string inputs;
        for (const auto &output : outputs) {
            if (!inputs.empty()) inputs += ',';
            inputs += cspark::sql_string(output.outputs.front().path.string());
        }
        const auto combined = interrupted_job / "verified-handoff.parquet";
        fixture.query("COPY (SELECT * FROM read_parquet([" + inputs + "])) TO " + cspark::sql_string(combined.string()) + " (FORMAT PARQUET)");
        verify(fixture, {a}, combined);
        check(!fs::exists(interrupted_job / "result.parquet"), "table handoff published ordinary result");
        bool partial_preserved = false;
        for (const auto &entry : fs::directory_iterator(interrupted_job))
            if (entry.path().filename().string().find("recovery-handoff-") == 0)
                partial_preserved |= fs::exists(entry.path() / "table-output/unfinished-copy") &&
                    fs::exists(entry.path() / "stage-1-task-0-attempt-0.manifest.tmp");
        check(partial_preserved && !fs::exists(interrupted_job / "table-output/unfinished-copy"), "partial handoff not isolated and preserved");
    } else if (recovery_source != 4) verify(fixture, {a}, interrupted_job / "result.parquet");
    else check(!fs::exists(interrupted_job / "result.parquet"), "exhausted resume published a result");
    {
        auto saved = cspark::load_coordinator_checkpoint(interrupted_job, interrupted_query);
        size_t producer_attempts = 0; bool retried_consumer = false;
        for (const auto &attempt : saved.attempts) {
            producer_attempts += attempt.identity.stage_id == 0;
            retried_consumer |= attempt.identity.stage_id == 1 && attempt.identity.task_id == 0 && attempt.identity.attempt_id > 0 && attempt.selected.has_value();
        }
        check(producer_attempts == (recovery_source == 2 ? 2u : 1u) && (recovery_source == 4 || retried_consumer),
              "resume producer reuse/recompute or attempt identity incorrect");
        if (recovery_source == 3) {
            size_t consumer_attempts = 0; bool last_selected = false;
            for (const auto &attempt : saved.attempts) if (attempt.identity.stage_id == 1 && attempt.identity.task_id == 0) {
                ++consumer_attempts; last_selected |= attempt.identity.attempt_id == 2 && attempt.selected.has_value();
            }
            check(consumer_attempts == 3 && last_selected, "repeated resume did not preserve attempts 0/1/2");
        }
        if (recovery_source == 4) {
            check(saved.fence == cspark::QueryFence::Failed && saved.next_attempt.at({1, 0}) == 2,
                  "exhausted recovery reset budget or was not fenced");
            for (const auto &attempt : saved.attempts) check(attempt.identity.attempt_id < 2, "attempt exceeded original budget");
        } else {
            const auto publication = cspark::check_query_publication(interrupted_job, saved);
            check(publication.artifact && publication.artifact->table_handoff == (recovery_source == 5), "resumed publication kind not verified");
        }
    }
    verify_statistics(interrupted_job, interrupted_query, recovery_source != 4);
    check(!fs::exists(interrupted_job / "recovered"), "completed resumed query retained fetched cache");
    if (profile_recovery) {
        check(fs::is_regular_file(producer_profile) && fs::file_size(producer_profile) > 0,
              "resume did not collect selected original attempt profile before cleanup");
    }
    check(!fs::exists(interrupted_staging), "unpublished attempt staging blocked recovery namespace");
    bool quarantined = false;
    for (const auto &entry : fs::directory_iterator(interrupted_job))
        if (entry.path().filename().string().find("recovery-staging-") == 0)
            quarantined |= fs::exists(entry.path() / interrupted_staging.filename());
    check(quarantined, "recovery deleted unpublished staging evidence");
    check(!fs::exists(publisher_staging), "immutable publisher leftover still in active log directory");
    bool publisher_preserved = false;
    for (const auto &entry : fs::directory_iterator(interrupted_job))
        if (entry.path().filename().string().find("recovery-staging-") == 0)
            publisher_preserved |= fs::exists(entry.path() / publisher_staging.filename());
    check(publisher_preserved, "immutable publisher leftover was not preserved");
    }
    if (recovery_source_only != -2)
        std::cout << "PASS real coordinator SIGKILL, same-query CLI resume, producer reuse and monotonic attempts\n";
    phase("fixtures and optional coordinator recovery");
    if (!execution) return;

    cspark::NetworkServer depot({"127.0.0.1", 0}, "127.0.0.1", root / "input-depot");
    depot.publish("source-a", a); depot.publish("input-duplicate-0", a); depot.start();
    auto request = simple_task("duplicate", {depot.endpoint(), "input-duplicate-0", fs::file_size(a), {}, {}});
    auto classified = request;
    classified.files[0].origin = cspark::InputOrigin::CoordinatorSource;
    const auto classified_text = cspark::encode_remote_task(classified);
    check(classified_text.find("CSPARK_REMOTE 4") == 0 &&
          cspark::decode_remote_task(classified_text).files[0].origin == cspark::InputOrigin::CoordinatorSource,
          "classified source protocol round trip");
    classified.files[0].origin = cspark::InputOrigin::ExchangeOutput;
    check(cspark::decode_remote_task(cspark::encode_remote_task(classified)).files[0].origin == cspark::InputOrigin::ExchangeOutput,
          "exchange protocol round trip");
    check(cspark::decode_remote_task(cspark::encode_remote_task(request)).files[0].origin == cspark::InputOrigin::Unknown,
          "legacy input was silently classified");
    auto malformed_origin = classified_text;
    malformed_origin.replace(malformed_origin.find("file source"), 11, "file guessed");
    rejects([&] { cspark::decode_remote_task(malformed_origin); }, "unknown input origin");
    classified.files[0].origin = static_cast<cspark::InputOrigin>(99);
    rejects([&] { cspark::encode_remote_task(classified); }, "invalid origin enum");
    auto client = cspark::NetworkClient(first.endpoint);
    const auto incarnation = client.health();
    client.submit(incarnation, request);
    client.submit(incarnation, request);
    auto deadline = std::chrono::steady_clock::now() + 10s;
    cspark::RemoteStatus status;
    do {
        status = client.status(incarnation, request.spec.identity);
        if (status.state == "succeeded") break;
        check(status.state != "failed" && std::chrono::steady_clock::now() < deadline, "duplicate task failed/timed out");
        std::this_thread::sleep_for(5ms);
    } while (true);
    client.submit(incarnation, request);
    check(client.status(incarnation, request.spec.identity).executions == 1, "same attempt executed more than once");
    auto conflicting = request; conflicting.spec.legacy.local_sql += " LIMIT 1";
    rejects([&] { client.submit(incarnation, conflicting); }, "conflicting repeated attempt");
    rejects([&] { client.submit("old-incarnation", request); }, "stale worker incarnation");
    rejects([&] { client.download("missing-key", 10, root / "missing.bin"); }, "unknown artifact");
    check(cspark::NetworkClient(depot.endpoint()).stats().bytes_sent >= fs::file_size(a), "input did not cross TCP");
    const auto fetch_job = root / "recovery-fetch"; fs::create_directory(fetch_job);
    std::vector<std::string> selected_hashes;
    const auto worker_output = first.root / ("session-" + incarnation) / "tasks" /
        cspark::remote_task_key(request.spec.identity) / "output";
    for (const auto &file : status.result->outputs)
        selected_hashes.push_back(cspark::fingerprint_local_file(worker_output / ("part-" + std::to_string(file.partition) + ".parquet")).sha256);
    {
        cspark::QueryDirectoryLease owner(fetch_job, "duplicate", true);
        cspark::save_plan(fetch_job / "execution.plan", cspark::aggregate_plan({a}, 2, request.spec.legacy.local_sql), "duplicate");
        cspark::reserve_attempt(fetch_job / "tasks", request.spec.identity, first.endpoint, incarnation);
        cspark::save_attempt_request(fetch_job / "tasks", request);
        cspark::save_attempt_selection(fetch_job / "tasks", *status.result, {}, selected_hashes);
    }
    {
        auto checkpoint = cspark::load_coordinator_checkpoint(fetch_job, "duplicate");
        check(!cspark::check_local_selection(fetch_job, checkpoint, request.spec.identity).result, "unexpected local recovery mirror");
        const auto fetched = cspark::fetch_remote_selection(fetch_job, checkpoint, request.spec.identity);
        check(fetched.result.has_value(), "remote selected output not recovered: " + fetched.reason);
        for (size_t i = 0; i < fetched.result->outputs.size(); ++i)
            check(cspark::fingerprint_local_file(fetched.result->outputs[i].path).sha256 == selected_hashes[i], "recovered bytes changed");
        checkpoint.attempts[0].incarnation = "stale-incarnation";
        check(!cspark::fetch_remote_selection(fetch_job, checkpoint, request.spec.identity).result, "stale Worker accepted");
        checkpoint.attempts[0].incarnation = incarnation;
        const auto part = worker_output / ("part-" + std::to_string(status.result->outputs[0].partition) + ".parquet");
        std::fstream damaged(part, std::ios::binary | std::ios::in | std::ios::out);
        const auto byte = static_cast<char>(damaged.get()); damaged.seekp(0); damaged.put(byte ^ 1); damaged.flush();
        check(!cspark::fetch_remote_selection(fetch_job, checkpoint, request.spec.identity).result, "same-size damaged remote output accepted");
        damaged.seekp(0); damaged.put(byte); damaged.close();
        fs::rename(part, part.string() + ".hidden");
        check(!cspark::fetch_remote_selection(fetch_job, checkpoint, request.spec.identity).result, "missing remote output accepted");
        fs::rename(part.string() + ".hidden", part);
        checkpoint.attempts[0].invalidated = true;
        check(!cspark::fetch_remote_selection(fetch_job, checkpoint, request.spec.identity).result, "invalidated remote result recovered");
        check(client.status(incarnation, request.spec.identity).executions == 1, "recovery reran selected task");
        size_t recovered_directories = 0;
        for (const auto &entry : fs::directory_iterator(fetch_job / "recovered")) {
            check(fs::exists(entry.path() / "manifest.txt"), "failed recovery retained partial result"); ++recovered_directories;
        }
        check(recovered_directories == 1, "failed fetch published a recovered result");
    }
    std::vector<cspark::RemoteTask> table_tasks;
    std::vector<std::string> table_sessions;
    for (size_t i = 0; i < nodes.size(); ++i) {
        auto sink = simple_task("table-write-workers", {depot.endpoint(), "source-a", fs::file_size(a), {}, {}});
        sink.spec.identity.task_id = static_cast<uint32_t>(i);
        sink.spec.operation = cspark::TaskOperation::WriteTable;
        sink.spec.legacy.input_schema = cspark::raw_schema(); sink.spec.legacy.output_schema = cspark::raw_schema();
        sink.spec.legacy.output_schema[0].id = 17; sink.spec.legacy.output_schema[1].id = 29;
        sink.spec.legacy.local_sql = "SELECT * FROM input";
        cspark::NetworkClient node(nodes[i]); const auto session = node.health();
        node.submit(session, sink); node.submit(session, sink);
        table_tasks.push_back(std::move(sink)); table_sessions.push_back(session);
    }
    for (size_t i = 0; i < nodes.size(); ++i) {
        cspark::NetworkClient node(nodes[i]);
        const auto end = std::chrono::steady_clock::now() + 10s;
        cspark::RemoteStatus written;
        do {
            written = node.status(table_sessions[i], table_tasks[i].spec.identity);
            check(written.state != "failed" && std::chrono::steady_clock::now() < end, "remote table sink failed/timed out");
            if (written.state == "succeeded") break;
            std::this_thread::sleep_for(5ms);
        } while (true);
        check(written.executions == 1 && written.result && written.result->outputs.size() == 1, "duplicate table attempt executed");
        const auto &output = written.result->outputs[0];
        const auto destination = root / ("table-worker-" + std::to_string(i) + ".parquet");
        node.download(output.path.filename().string(), output.bytes, destination);
        const auto path = cspark::sql_string(destination.string());
        check(output.rows == 5 && scalar(fixture, "SELECT COUNT(*)::BIGINT FROM parquet_schema(" + path +
            ") WHERE (name='user_id' AND field_id=17) OR (name='amount' AND field_id=29)") == 2, "remote table field IDs/count wrong");
        const auto expected = "SELECT * FROM read_parquet(" + cspark::sql_string(a.string()) + ")";
        const auto actual = "SELECT * FROM read_parquet(" + path + ")";
        check(scalar(fixture, "SELECT COUNT(*)::BIGINT FROM ((" + expected + " EXCEPT ALL " + actual + ") UNION ALL (" +
            actual + " EXCEPT ALL " + expected + ")) d") == 0, "remote table sink changed rows");
        check(node.close_query(table_sessions[i], "table-write-workers"), "table sink cleanup failed");
    }
    std::cout << "PASS two Worker table sinks, field IDs, NULL/BIGINT rows and duplicate delivery\n";
    phase("two Worker table sinks, field IDs, NULL/BIGINT rows and duplicate delivery");
    auto write_plan = cspark::legacy::scan_plan({a, b}, 2);
    write_plan.stages[0].operation = cspark::TaskOperation::WriteTable;
    write_plan.stages[0].legacy.output_schema[0].id = 17; write_plan.stages[0].legacy.output_schema[1].id = 29;
    const auto handoff_job = root / "table-handoff";
    std::vector<cspark::ResultManifest> handed;
    {
        cspark::NetworkCoordinator coordinator(handoff_job, nodes);
        handed = coordinator.execute_table(write_plan);
        check(!coordinator.request_cancel(), "finished table handoff accepted cancellation");
        check(coordinator.request_cancel(true), "successful handoff did not allow pre-commit cancellation");
        check(coordinator.attempts().size() == 2, "table handoff duplicated task attempts");
    }
    check(handed.size() == 2 && !fs::exists(handoff_job / "result.parquet") &&
        !fs::exists(handoff_job / "mirror") && fs::exists(handoff_job / "table-output/selected.txt"), "handoff not retained across cleanup");
    std::ifstream selected_file(handoff_job / "table-output/selected.txt");
    std::ostringstream selected_text; selected_text << selected_file.rdbuf();
    uint64_t total_table_rows = 0;
    for (const auto &manifest : handed) {
        check(manifest.operation == cspark::TaskOperation::WriteTable && manifest.outputs.size() == 1, "wrong handoff operation");
        const auto &file = manifest.outputs[0]; total_table_rows += file.rows;
        const auto fingerprint = cspark::fingerprint_local_file(file.path);
        check(fingerprint.bytes == file.bytes && selected_text.str().find(fingerprint.sha256) != std::string::npos, "handoff digest mismatch");
        const auto stored = cspark::read_result_manifest(handoff_job / "table-output" / (cspark::task_name(manifest.identity) + ".manifest"));
        check(stored.identity == manifest.identity && stored.outputs[0].path == file.path, "handoff lost selected attempt identity");
        check(scalar(fixture, "SELECT COUNT(*)::BIGINT FROM parquet_schema(" + cspark::sql_string(file.path.string()) +
            ") WHERE (name='user_id' AND field_id=17) OR (name='amount' AND field_id=29)") == 2, "handoff rewrote field IDs");
    }
    check(total_table_rows == 10, "handoff lost or duplicated rows");
    const auto handoff_directory = handoff_job / "table-output";
    const auto &target_schema = write_plan.stages[0].legacy.output_schema;
    auto restored = cspark::read_table_outputs(handoff_directory, target_schema);
    check(restored.size() == handed.size() && restored[0].identity == handed[0].identity, "handoff restore changed selected identity");
    fs::copy_file(a, handoff_directory / "unlisted.parquet");
    check(cspark::read_table_outputs(handoff_directory, target_schema).size() == 2, "restore scanned unlisted files");
    auto wrong_schema = target_schema; wrong_schema[0].id = 99;
    rejects([&] { cspark::read_table_outputs(handoff_directory, wrong_schema); }, "wrong target handoff schema");
    const auto marker = handoff_directory / "selected.txt";
    const auto marker_text = selected_text.str();
    const auto replace_text = [&](const fs::path &path, const std::string &value) {
        fs::permissions(path, fs::perms::owner_write, fs::perm_options::add);
        std::ofstream out(path, std::ios::binary | std::ios::trunc); out << value; out.close(); check(bool(out), "cannot mutate handoff test fixture");
        fs::permissions(path, fs::perms::owner_write, fs::perm_options::remove);
    };
    const auto first_record = marker_text.find("\ntask ") + 1;
    const auto next_record = marker_text.find('\n', first_record) + 1;
    for (const auto &bad_index : {marker_text + "trailing\n",
            marker_text.substr(0, first_record) + marker_text.substr(first_record, next_record - first_record) + marker_text.substr(first_record, next_record - first_record),
            marker_text.substr(0, first_record) + "task \"../outside.manifest\" 1 \"" + std::string(64, '0') + "\"\n"}) {
        replace_text(marker, bad_index);
        rejects([&] { cspark::read_table_outputs(handoff_directory, target_schema); }, "malformed/duplicate/path-escaping handoff");
    }
    replace_text(marker, marker_text);
    const auto result_path = handoff_directory / (cspark::task_name(handed[0].identity) + ".manifest");
    auto changed_manifest = handed[0]; ++changed_manifest.outputs[0].rows;
    replace_text(result_path, cspark::encode_result_manifest(changed_manifest));
    rejects([&] { cspark::read_table_outputs(handoff_directory, target_schema); }, "changed selected row count");
    replace_text(result_path, cspark::encode_result_manifest(handed[0]));
    auto legacy_marker = marker_text;
    legacy_marker.replace(legacy_marker.find("CSPARK_TABLE_OUTPUTS 2"), std::string("CSPARK_TABLE_OUTPUTS 2").size(), "CSPARK_TABLE_OUTPUTS 1");
    replace_text(marker, legacy_marker);
    rejects([&] { cspark::read_table_outputs(handoff_directory, target_schema); }, "unbound legacy handoff");
    replace_text(marker, marker_text);
    const auto data_path = handed[0].outputs[0].path;
    std::ifstream data_in(data_path, std::ios::binary); std::ostringstream data_stream; data_stream << data_in.rdbuf();
    const auto original_data = data_stream.str(); auto changed_data = original_data; changed_data.at(4) ^= 1;
    replace_text(data_path, changed_data);
    rejects([&] { cspark::read_table_outputs(handoff_directory, target_schema); }, "same-size changed handoff data");
    replace_text(data_path, original_data);
    const auto saved = handoff_directory / "saved.parquet";
    fs::rename(data_path, saved); fs::create_symlink(saved, data_path);
    rejects([&] { cspark::read_table_outputs(handoff_directory, target_schema); }, "symlink handoff data");
    fs::remove(data_path); fs::rename(saved, data_path);
    fs::rename(marker, handoff_directory / "incomplete.txt");
    rejects([&] { cspark::read_table_outputs(handoff_directory, target_schema); }, "unpublished handoff");
    fs::rename(handoff_directory / "incomplete.txt", marker);
    check(cspark::read_table_outputs(handoff_directory, target_schema).size() == 2, "restored valid handoff failed");

    {
        auto invalid = write_plan; invalid.result_sql = "SELECT user_id,SUM(amount) FROM input GROUP BY user_id";
        cspark::NetworkCoordinator coordinator(root / "table-invalid-final", nodes);
        rejects([&] { coordinator.execute_table(invalid); }, "nonidentity table final SQL");
        check(coordinator.attempts().empty(), "invalid table projection dispatched work");
    }
    {
        auto slow = write_plan;
        slow.stages[0].legacy.local_sql = "SELECT user_id,amount FROM input WHERE (SELECT SUM(SIN(i::DOUBLE)) FROM range(1000000000) t(i)) IS NOT NULL";
        const auto cancelled_job = root / "table-handoff-cancel";
        cspark::NetworkCoordinator coordinator(cancelled_job, nodes);
        auto pending = std::async(std::launch::async, [&] { return coordinator.execute_table(slow); });
        wait_running(first, {coordinator.query_id(), 0, 0, 0});
        check(coordinator.request_cancel(), "table cancellation not accepted");
        rejects([&] { pending.get(); }, "cancelled table handoff succeeded");
        check(!fs::exists(cancelled_job / "table-output/selected.txt"), "cancelled handoff published marker");
    }
    std::cout << "PASS selected table file handoff, preserved IDs/digests, no final merge and cancellation fence\n";
    phase("selected table file handoff, preserved IDs/digests, no final merge and cancellation fence");
    auto lost_reply = request; lost_reply.spec.identity.query_id = "lost-submit-reply";
    drop_submit_reply(first.endpoint, incarnation, lost_reply);
    deadline = std::chrono::steady_clock::now() + 5s;
    while (true) {
        try { client.status(incarnation, lost_reply.spec.identity); break; } catch (const cspark::NetworkError &) {}
        check(std::chrono::steady_clock::now() < deadline, "dropped submit was not received");
        std::this_thread::sleep_for(1ms);
    }
    client.submit(incarnation, lost_reply);
    deadline = std::chrono::steady_clock::now() + 5s;
    while (client.status(incarnation, lost_reply.spec.identity).state != "succeeded") {
        check(std::chrono::steady_clock::now() < deadline, "repeated lost-reply task did not finish");
        std::this_thread::sleep_for(5ms);
    }
    check(client.status(incarnation, lost_reply.spec.identity).executions == 1, "lost reply caused duplicate execution");
    const auto blob = root / "multi-chunk.bin", downloaded = root / "multi-chunk.downloaded";
    { std::ofstream out(blob, std::ios::binary); for (int i = 0; i < 40; ++i) out << std::string(65536, static_cast<char>('a' + i % 26)); }
    depot.publish("multi-chunk", blob);
    cspark::NetworkClient(depot.endpoint(), 3000).download("multi-chunk", fs::file_size(blob), downloaded);
    { std::ifstream left(blob, std::ios::binary), right(downloaded, std::ios::binary);
      check(std::equal(std::istreambuf_iterator<char>(left), std::istreambuf_iterator<char>(),
                       std::istreambuf_iterator<char>(right), std::istreambuf_iterator<char>()),
            "multi-chunk stream changed bytes"); }
    rejects([&] { client.download(status.result->outputs[0].path.filename().string(), 1, root / "wrong-size"); }, "wrong artifact size");
    check(!fs::exists(root / "wrong-size"), "size mismatch published a file");
    std::cout << "PASS persistent worker, duplicate delivery, conflicting payload and incarnation fencing\n";
    phase("persistent worker, duplicate delivery, conflicting payload and incarnation fencing");

    cspark::NetworkCoordinator normal(root / "normal", nodes);
    const auto normal_result = normal.aggregate({a, b});
    verify(fixture, {a, b}, normal_result);
    check(cspark::read_query_fence(root / "normal", normal.query_id()) == cspark::QueryFence::Publishing,
          "successful query lacks publication intent");
    for (const auto &name : {"mirror", "depot", "spill", "result.tmp.parquet"})
        check(!fs::exists(root / "normal" / name), "successful query retained coordinator intermediates");
    check(fs::exists(root / "normal/plan.txt") && fs::exists(root / "normal/events.log") &&
          fs::exists(root / "normal/cleanup.log"), "cleanup removed query diagnostics");
    for (const auto &attempt : normal.attempts()) {
        auto owner = cspark::NetworkClient(attempt.worker);
        const auto session = owner.health();
        rejects([&] { owner.status(session, attempt.identity); }, "successful query attempt retained");
        const auto worker_root = attempt.worker.str() == first.endpoint.str() ? first.root : second.root;
        check(!fs::exists(worker_root / ("session-" + session) / "tasks" / cspark::remote_task_key(attempt.identity)),
              "successful query retained worker directory");
    }
    rejects([&] { cspark::load_coordinator_checkpoint(root / "normal", normal.query_id()); },
            "recovery while original coordinator still owns query directory");
    const auto saved_attempts = cspark::load_attempt_checkpoints(root / "normal/tasks", normal.query_id());
    check(saved_attempts.size() == normal.attempts().size(), "missing durable attempt reservations");
    for (const auto &saved : saved_attempts) {
        check(saved.request && saved.selected && !saved.invalidated && saved.request->spec.identity == saved.identity && !saved.incarnation.empty(),
              "incomplete dispatched checkpoint");
        const auto original = std::find_if(normal.attempts().begin(), normal.attempts().end(),
            [&](const auto &attempt) { return attempt.identity == saved.identity; });
        check(original != normal.attempts().end() && original->worker.str() == saved.worker.str(),
              "attempt worker changed on restore");
    }
    rejects([&] { cspark::load_attempt_checkpoints(root / "normal/tasks", "wrong-query"); }, "foreign query checkpoints");
    const auto ledger = root / "reservation-window";
    auto reserved_request = *saved_attempts.front().request;
    reserved_request.spec.identity.query_id = "reservation-window";
    const auto &identity = reserved_request.spec.identity;
    cspark::reserve_attempt(ledger, identity, nodes[0], "original-incarnation");
    auto reserved = cspark::load_attempt_checkpoints(ledger, identity.query_id);
    check(reserved.size() == 1 && reserved[0].identity == identity && !reserved[0].request,
          "reservation without request lost consumed attempt identity");
    rejects([&] { cspark::reserve_attempt(ledger, identity, nodes[1], "another-incarnation"); }, "attempt reservation replacement");
    { std::ofstream partial(ledger / "interrupted.remote.tmp"); partial << "partial request"; }
    check(cspark::load_attempt_checkpoints(ledger, identity.query_id).size() == 1, "temporary request treated as submitted");
    cspark::save_attempt_request(ledger, reserved_request);
    reserved = cspark::load_attempt_checkpoints(ledger, identity.query_id);
    check(reserved[0].request && cspark::encode_remote_task(*reserved[0].request) == cspark::encode_remote_task(reserved_request),
          "saved request differs from dispatched payload");
    rejects([&] { cspark::save_attempt_request(ledger, reserved_request); }, "request replacement");
    const auto request_path = ledger / (cspark::task_name(identity) + ".remote");
    const auto reservation_path = ledger / (cspark::task_name(identity) + ".reservation");
    const auto original_reservation = [&] { std::ifstream in(reservation_path); return std::string(std::istreambuf_iterator<char>(in), {}); }();
    fs::remove(reservation_path);
    rejects([&] { cspark::load_attempt_checkpoints(ledger, identity.query_id); }, "orphan dispatched request");
    { std::ofstream out(reservation_path); out << original_reservation; }
    auto altered = reserved_request; ++altered.spec.identity.attempt_id;
    fs::remove(request_path);
    { std::ofstream out(request_path); out << cspark::encode_remote_task(altered); }
    rejects([&] { cspark::load_attempt_checkpoints(ledger, identity.query_id); }, "mismatched reserved and dispatched identity");
    fs::remove(request_path);
    { std::ofstream out(request_path); out << cspark::encode_remote_task(reserved_request); }
    fs::remove(reservation_path);
    { std::ofstream out(reservation_path); out << original_reservation << "trailing"; }
    rejects([&] { cspark::load_attempt_checkpoints(ledger, identity.query_id); }, "malformed reservation");
    fs::remove_all(ledger);
    size_t local_inputs = 0;
    for (const auto &item : fs::recursive_directory_iterator(first.root)) {
        if (item.path().filename() != "execution.task") continue;
        const auto spec = cspark::read_task_spec(item.path());
        for (const auto &input : spec.inputs) {
            // Input staging is reclaimed after execution; the persisted task
            // still proves that its paths were private to this Worker root.
            check(input.path.string().find(first.root.string()) == 0 && !fs::exists(input.path), "worker input path escaped its root or was not reclaimed");
            ++local_inputs;
        }
    }
    check(local_inputs > 0 && client.stats().files_sent > 0 && cspark::NetworkClient(second.endpoint).stats().files_sent > 0,
          "missing network shuffle transfers");
    std::cout << "PASS network aggregate, isolated downloaded inputs, streamed shuffle and baseline\n";
    phase("network aggregate, isolated downloaded inputs, streamed shuffle and baseline");
    run_cli(executable, root / "cli-query", a, b, nodes);
    verify(fixture, {a, b}, root / "cli-query/result.parquet");
    std::cout << "PASS public three-process cluster CLI\n";
    phase("public three-process cluster CLI");

    cspark::NetworkCoordinator concurrent_a(root / "concurrent-a", nodes), concurrent_b(root / "concurrent-b", nodes);
    auto future_a = std::async(std::launch::async, [&] { return concurrent_a.aggregate({a, b}); });
    auto future_b = std::async(std::launch::async, [&] { return concurrent_b.aggregate({alternate, alternate}); });
    verify(fixture, {a, b}, future_a.get());
    verify(fixture, {alternate, alternate}, future_b.get());
    check(concurrent_a.query_id() != concurrent_b.query_id(), "concurrent query identities collided");
    std::cout << "PASS concurrent query isolation on the same two workers\n";
    phase("concurrent query isolation on the same two workers");

    const std::vector<fs::path> many_inputs(40, a);
    cspark::NetworkOptions single_attempt; single_attempt.max_attempts = 1;
    cspark::NetworkCoordinator bounded(root / "bounded", {first.endpoint}, single_attempt);
    verify(fixture, many_inputs, bounded.execute(cspark::legacy::aggregate_plan(many_inputs,2)));
    check(bounded.attempts().size() == 42, "bounded scheduler duplicated attempts");
    std::ifstream capacity_events(root / "bounded/events.log");
    std::string line; int outstanding = 0, peak = 0;
    while (std::getline(capacity_events, line)) {
        std::istringstream event(line); std::string query, task, node, state;
        event >> std::quoted(query) >> task >> node >> state;
        if (state == "pending") { ++outstanding; peak = std::max(peak, outstanding); }
        if (state == "selected" || state == "lost") --outstanding;
    }
    check(outstanding == 0 && peak <= 2, "coordinator exceeded advertised task slots");
    check(client.capacity(incarnation).running == 0, "completed tasks retained execution slots");
    std::cout << "PASS 40-source bounded dispatch without retry-budget consumption\n";
    phase("40-source bounded dispatch without retry-budget consumption");

    for (uint32_t count : {1u, 2u, 4u}) {
        for (size_t files : {1u, 3u}) {
            const std::vector<fs::path> inputs = files == 1 ? std::vector<fs::path>{a} : std::vector<fs::path>{a, b, alternate};
            cspark::NetworkCoordinator flexible(root / ("aggregate-" + std::to_string(count) + "-" + std::to_string(files)), nodes);
            verify(fixture, inputs, flexible.aggregate(inputs, {}, count));
            check(flexible.attempts().size()==effective_task_count(root/("aggregate-"+std::to_string(count)+"-"+std::to_string(files)),flexible.query_id()), "aggregation attempts differ from effective task plan");
        }
    }
    run_cli(executable, root / "flexible-aggregate-cli", a, b, nodes, "run-aggregate");
    verify(fixture, {a, b}, root / "flexible-aggregate-cli/result.parquet");

    const auto empty = root / "empty.parquet", duplicates = root / "duplicates.parquet";
    fixture.query("COPY (SELECT user_id, amount FROM " + scan({a}) + " WHERE false) TO " +
                  cspark::sql_string(empty.string()) + " (FORMAT PARQUET)");
    fixture.query("COPY (SELECT * FROM (VALUES (1::BIGINT,9007199254740993::BIGINT),(1,9007199254740993),"
                  "(1,NULL),(NULL,9),(-1,7),(-9223372036854775808,8)) t(user_id,amount)) TO " +
                  cspark::sql_string(duplicates.string()) + " (FORMAT PARQUET)");
    cspark::TableCatalog catalog{{"orders", {a, duplicates}}, {"users", {b}}, {"empty_table", {empty}}};
    for (const auto &entry : catalog)
        fixture.query("CREATE TEMP VIEW " + entry.first + " AS SELECT * FROM " + scan(entry.second.files));
    using Raw = network_fixture::Raw;
    using Typed = network_fixture::Typed;
    struct RawScenario { Raw shape; const char *source; std::string sql; };
    const std::vector<RawScenario> sql_cases{
        {Raw::Rows, "orders", "SELECT * FROM orders"},
        {Raw::QuotedFilter, "orders", R"SQL(/* PG comment */ SELECT o."user_id" AS "Key", o.amount AS "a""b" FROM orders o WHERE ((o.amount >= 10)))SQL"},
        {Raw::GroupCount, "orders", "SELECT o.user_id, COUNT(*) AS n FROM orders o -- line comment\n GROUP BY o.user_id"},
        {Raw::SumAmount, "orders", "SELECT SUM(amount) AS total FROM orders"},
        {Raw::SumKey, "orders", "SELECT SUM(user_id) AS total FROM orders"},
        {Raw::CountAll, "empty_table", "SELECT COUNT(*) AS n FROM empty_table"},
        {Raw::SumAmount, "empty_table", "SELECT SUM(amount) AS total FROM empty_table"},
        {Raw::EmptyCountAmount, "orders", "SELECT COUNT(amount) AS n FROM orders WHERE amount < -999"},
        {Raw::SwapFilter, "orders", "SELECT amount AS value, user_id AS key FROM orders WHERE (amount >= 10 AND user_id < 2) OR amount IS NULL"},
        {Raw::MinimumKey, "orders", "SELECT user_id FROM orders WHERE user_id = -9223372036854775808"},
        {Raw::GroupSumNonNull, "orders", "SELECT user_id, SUM(amount) AS total FROM orders WHERE amount IS NOT NULL GROUP BY user_id"},
        {Raw::CountBeforeGroup, "orders", "SELECT COUNT(*) AS n, user_id FROM orders GROUP BY user_id"},
        {Raw::GroupCountAmount, "orders", "SELECT user_id, COUNT(amount) AS n FROM orders GROUP BY user_id"},
        {Raw::GroupNullKey, "orders", "SELECT user_id, COUNT(user_id) AS n FROM orders WHERE user_id IS NULL GROUP BY user_id"},
        {Raw::GroupSum, "empty_table", "SELECT user_id, SUM(amount) AS total FROM empty_table GROUP BY user_id"},
        {Raw::PositiveAmount, "empty_table", "SELECT amount FROM empty_table WHERE amount > 0"},

    };
    auto compare_sql = [&](const std::string &sql, const fs::path &result) {
        const auto actual = "SELECT * FROM " + scan({result});
        check(scalar(fixture, "SELECT COUNT(*)::BIGINT FROM ((" + sql + " EXCEPT ALL " + actual +
              ") UNION ALL (" + actual + " EXCEPT ALL " + sql + ")) differences") == 0,
              "planned SQL differs from DuckDB: " + sql);
    };
    size_t sql_index = 0;
    for (const auto &scenario : sql_cases) {
        const auto &sql = scenario.sql;
        const std::string source = scenario.source;
        const cspark::TableCatalog single_source{{source,catalog.at(source)}};
        const auto bound = network_fixture::raw(scenario.shape,source,catalog.at(source));
        for (uint32_t count : {1u,4u}) {
            const auto plan = cspark::lower_bound_plan(bound,single_source,count);
            cspark::NetworkCoordinator query(root / ("sql-" + std::to_string(sql_index++)), nodes);
            compare_sql(sql, query.execute(plan));
        }
    }

    const auto raw_cli = network_fixture::raw(Raw::GroupCountAmount,"orders",cspark::discover_parquet_table({a,duplicates}));
    run_cli(executable, root / "sql-cli", a, duplicates, nodes, "sql", &raw_cli);
    compare_sql("SELECT user_id, COUNT(amount) AS n FROM orders GROUP BY user_id", root / "sql-cli/result.parquet");
    run_cli(executable, root / "explain-unused", a, duplicates, nodes, "explain", &raw_cli);
    check(!fs::exists(root / "explain-unused"), "EXPLAIN created job directory");
    std::cout << "PASS owned scans, filters, projection, SUM/COUNT, empty inputs and bound-plan CLI\n";
    phase("owned scans, filters, projection, SUM/COUNT, empty inputs and bound-plan CLI");

    const auto typed_file = root / "typed.parquet";
    fixture.query("COPY (SELECT * FROM (VALUES (1::BIGINT, 'alpha'::VARCHAR, TRUE::BOOLEAN, 125::BIGINT),"
                  "(2,'beta',FALSE,250),(3,NULL,NULL,NULL),(1,'alpha',TRUE,125)) t(id,label,enabled,price)) TO " +
                  cspark::sql_string(typed_file.string()) + " (FORMAT PARQUET)");
    const cspark::Schema typed_schema{{10, "id", {}, false}, {20, "label", {cspark::TypeKind::Varchar}, true},
        {30, "enabled", {cspark::TypeKind::Boolean}, true}, {40, "price", {cspark::TypeKind::BigInt}, true}};
    cspark::TableCatalog typed_catalog{{"products", cspark::TableDefinition({typed_file, typed_file}, typed_schema)}};
    fixture.query("CREATE TEMP VIEW products AS SELECT * FROM " + scan({typed_file, typed_file}));
    cspark::NetworkCoordinator typed_query(root / "typed-query", nodes);
    const std::string typed_sql = "SELECT label AS name, price, enabled FROM products WHERE id >= 2 OR label IS NULL";
    const auto typed_bound = network_fixture::typed(Typed::Full,"products",typed_catalog.at("products"));
    const auto typed_plan = cspark::lower_bound_plan(typed_bound, typed_catalog, 4);
    compare_sql(typed_sql, typed_query.execute(typed_plan));
    verify_statistics(root / "typed-query", typed_query.query_id());
    check(typed_query.attempts().size() == 1, "small typed source files did not share a scan task");
    {
        const auto configured = cspark::lower_bound_plan(typed_bound,typed_catalog,4,cspark::JoinStrategy::Auto,{1,0,0});
        check(configured.partition_count == 1 && configured.stages[0].tasks.size() == 2,"typed scan metadata or whole-file isolation changed");
        cspark::NetworkCoordinator query(root/"typed-query-scan-size",nodes);
        compare_sql(typed_sql,query.execute(configured));
        check(query.attempts().size() == 2,"configured scan grouping was not executed");
    }
    for (const bool empty : {false, true}) {
        const auto job = root / (empty ? "single-empty-result" : "single-result");
        const cspark::TableCatalog catalog{{"products", cspark::TableDefinition({typed_file}, typed_schema)}};
        const auto plan = cspark::lower_bound_plan(network_fixture::typed(empty?Typed::EmptyPair:Typed::Pair,"products",catalog.at("products")),catalog,4);
        check(plan.result_sql == "SELECT * FROM input", "single result fixture needs identity finalization");
        cspark::NetworkCoordinator query(job, nodes);
        const auto result = query.execute(plan);
        // Compare against the single-source bag, including nullable and empty output.
        compare_sql("SELECT label, price FROM " + scan({typed_file}) +
            (empty ? " WHERE id < 0" : " WHERE id >= 2 OR label IS NULL"), result);
        size_t inputs = 0;
        const auto published = cspark::fingerprint_local_file(result);
        for(const auto &receipt:cspark::load_attempt_checkpoints(job/"tasks",query.query_id())) {
            if(!receipt.selected || receipt.invalidated || receipt.identity.stage_id!=plan.result_stage)continue;
            for(size_t i=0;i<receipt.selected->outputs.size();++i) {
                const auto &selected=receipt.selected->outputs[i];if(selected.port!=plan.result_port)continue;
                ++inputs;
                check(published.bytes==selected.bytes && published.sha256==receipt.output_sha256.at(i),
                    "identity finalization rewrote selected payload");
            }
        }
        check(inputs == 1 && !fs::exists(job / "spill"), "single result unnecessarily materialized through DuckDB");
        check(!query.request_cancel(), "single result publication accepted late cancellation");
    }
    {
        const auto blocked_job = root / "statistics-unavailable";
        cspark::NetworkCoordinator query(blocked_job, nodes);
        // A diagnostic I/O failure cannot undo a successfully published query.
        fs::create_directory(blocked_job / "stage-statistics.tmp");
        { std::ofstream blocker(blocked_job / "stage-statistics.tmp/blocker"); blocker << "blocked"; }
        compare_sql(typed_sql, query.execute(typed_plan));
        check(!fs::exists(blocked_job / "stage-statistics.txt"), "failed diagnostic published statistics");
        check(!query.request_cancel(), "diagnostic failure changed terminal publication");
    }
    const auto cli_source = cspark::discover_parquet_table({typed_file,typed_file});
    const auto typed_cli = network_fixture::typed(Typed::Full,"orders",cli_source);
    run_cli(executable, root / "typed-cli", typed_file, typed_file, nodes, "sql", &typed_cli);
    compare_sql(typed_sql, root / "typed-cli/result.parquet");
    const auto explain_cli = network_fixture::typed(Typed::ExplainPair,"orders",cli_source);
    run_cli(executable, root / "typed-explain", typed_file, typed_file, nodes, "explain", &explain_cli);
    check(!fs::exists(root / "typed-explain"), "EXPLAIN created a query directory");
    for (const auto &attempt : typed_query.attempts()) {
        std::ifstream in(root / "typed-query/tasks" / (cspark::task_name(attempt.identity) + ".remote"));
        std::ostringstream text; text << in.rdbuf();
        const auto request = cspark::decode_remote_task(text.str());
        check(request.spec.local_plan && request.spec.local_plan->inputs[0].schema==typed_schema &&
            cspark::encode_local_plan(*request.spec.local_plan)==cspark::encode_local_plan(*typed_plan.stages[0].local_plan),
              "network schema roundtrip lost type/ID/nullability");
        auto malformed = request;
        malformed.spec.local_plan->inputs[0].schema[0].id = 0;
        rejects([&] { cspark::encode_remote_task(malformed); }, "zero schema column ID");
        auto broken = text.str();
        auto offset = broken.find("schema 4");
        check(offset != std::string::npos, "missing schema wire fields");
        broken.replace(offset, std::string("schema 4").size(), "schema 0");
        rejects([&] { cspark::decode_remote_task(broken); }, "empty wire schema");
    }
    const std::vector<std::pair<Typed,std::string>> typed_aggregates{
        {Typed::LabelSum, "SELECT label, SUM(id) AS total FROM products GROUP BY label"},
        {Typed::PriceCount, "SELECT price, COUNT(label) AS n FROM products GROUP BY price"},
        {Typed::BooleanCount, "SELECT enabled, COUNT(*) AS n FROM products GROUP BY enabled"},
        {Typed::NullCount, "SELECT COUNT(label) AS n FROM products WHERE label IS NULL"},
        {Typed::EmptySum, "SELECT SUM(id) AS total FROM products WHERE id < 0"},
    };
    size_t aggregate_index = 0;
    for (uint32_t count : {1u, 4u}) for (const auto &scenario : typed_aggregates) {
        const auto &sql = scenario.second;
        cspark::NetworkCoordinator query(root / ("typed-aggregate-" + std::to_string(aggregate_index++)), nodes);
        const auto plan = cspark::lower_bound_plan(network_fixture::typed(scenario.first,"products",typed_catalog.at("products")),typed_catalog,count);
        for(const auto &stage:plan.stages)check(stage.operation==cspark::TaskOperation::LocalPlan && stage.local_plan && stage.legacy.local_sql.empty(),
              "typed aggregate retained compute SQL");
        compare_sql(sql, query.execute(plan));
    }
    const auto aggregate_cli = network_fixture::typed(Typed::LabelSum,"orders",cli_source);
    run_cli(executable, root / "typed-aggregate-cli", typed_file, typed_file, nodes, "sql", &aggregate_cli);
    compare_sql("SELECT label, SUM(id) AS total FROM products GROUP BY label", root / "typed-aggregate-cli/result.parquet");
    {
        cspark::NetworkCoordinator query(root / "typed-self-join", nodes);
        const std::string sql = "SELECT p.id FROM products p JOIN products d ON p.id=d.id";
        compare_sql(sql, query.execute(cspark::lower_bound_plan(network_fixture::typed(Typed::Join,"products",typed_catalog.at("products")),typed_catalog)));
    }
    {
        const auto directory = root / "typed-self-join-coalesced";
        cspark::NetworkCoordinator query(directory, nodes);
        const std::string sql = "SELECT p.id FROM products p JOIN products d ON p.id=d.id";
        const auto plan = cspark::lower_bound_plan(network_fixture::typed(Typed::Join,"products",typed_catalog.at("products")),typed_catalog,4,cspark::JoinStrategy::Shuffle);
        compare_sql(sql, query.execute(plan));
        const auto join = std::find_if(plan.stages.begin(), plan.stages.end(), [](const auto &stage) {
            return stage.local_plan && std::any_of(stage.local_plan->nodes.begin(), stage.local_plan->nodes.end(),
                [](const auto &node) { return node.kind == cspark::LocalNodeKind::InnerJoin; });
        });
        check(join != plan.stages.end(), "coalesced Join fixture lacks Join stage");
        size_t selected = 0;
        for (const auto &attempt : query.attempts()) selected += attempt.identity.stage_id == join->id && attempt.state == "selected";
        check(selected == join->tasks.size(), "runtime broadcast lost probe task ownership");
        std::ifstream record(directory / "result-coalescing.plan");
        std::string header; std::getline(record, header);
        check(header == "CSPARK_RESULT_COALESCING 4", "Join did not publish runtime strategy activation record");
        for (const auto &attempt : query.attempts()) if (attempt.identity.stage_id == join->id && attempt.state == "selected") {
            std::ifstream in(directory / "tasks" / (cspark::task_name(attempt.identity) + ".remote"));
            const std::string wire{std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
            const auto request = cspark::decode_remote_task(wire);
            check(request.broadcast_inputs.size() >= 4, "runtime Join did not bind complete selected broadcast blocks");
        }
        verify_statistics(directory, query.query_id());
    }
    for (const bool grouped : {false, true}) {
        const auto directory = root / (grouped ? "broadcast-join-grouped" : "broadcast-join-global");
        const std::string sql = grouped ?
            "SELECT p.id,COUNT(d.id) AS n FROM products p JOIN products d ON p.id=d.id GROUP BY p.id" :
            "SELECT COUNT(d.id) AS n FROM products p JOIN products d ON p.id=d.id";
        const auto plan = cspark::lower_bound_plan(network_fixture::typed(grouped?Typed::JoinGroupedCount:Typed::JoinCount,"products",typed_catalog.at("products")),typed_catalog,4,cspark::JoinStrategy::Shuffle);
        cspark::NetworkCoordinator query(directory, nodes);
        compare_sql(sql, query.execute(plan));
        std::ifstream record(directory / "result-coalescing.plan"); std::string header; std::getline(record, header);
        check(header == "CSPARK_RESULT_COALESCING 4", "Join aggregate did not activate broadcast reads");
        const auto join = std::find_if(plan.stages.begin(), plan.stages.end(), [](const auto &stage) {
            return stage.local_plan && std::any_of(stage.local_plan->nodes.begin(), stage.local_plan->nodes.end(),
                [](const auto &node) { return node.kind == cspark::LocalNodeKind::InnerJoin; });
        });
        check(join != plan.stages.end(), "Join aggregate fixture lacks Join");
        size_t selected = 0;
        for (const auto &attempt : query.attempts()) selected += attempt.identity.stage_id == join->id && attempt.state == "selected";
        check(selected == join->tasks.size(), "Join aggregate changed task ownership");
        verify_statistics(directory, query.query_id());
    }
    auto false_contract = typed_catalog;
    false_contract["products"].schema[1].nullable = false;
    cspark::NetworkCoordinator null_contract(root / "null-contract", nodes);
    compare_sql("SELECT id FROM products", null_contract.execute(cspark::lower_bound_plan(network_fixture::typed(Typed::Id,"products",false_contract.at("products")),false_contract)));
    cspark::NetworkCoordinator null_output(root / "null-output-contract", nodes);
    rejects([&] { null_output.execute(cspark::lower_bound_plan(network_fixture::typed(Typed::Label,"products",false_contract.at("products")),false_contract)); }, "NULL output violates schema");
    check(!fs::exists(root / "null-output-contract/result.parquet"), "NULL contract failure published output");
    auto wrong_type = typed_catalog;
    wrong_type["products"].schema[3].type = {cspark::TypeKind::Integer};
    cspark::NetworkCoordinator schema_contract(root / "schema-contract", nodes);
    rejects([&] { schema_contract.execute(cspark::lower_bound_plan(network_fixture::typed(Typed::Price,"products",wrong_type.at("products")),wrong_type)); }, "wrong declared input type");
    check(!fs::exists(root / "schema-contract/result.parquet"), "type contract failure published output");
    std::cout << "PASS generic network scan/project, VARCHAR/BOOLEAN/DECIMAL, duplicate inputs and schema contracts\n";
    phase("generic network scan/project, VARCHAR/BOOLEAN/DECIMAL, duplicate inputs and schema contracts");

    cspark::NetworkCoordinator joined(root / "join", nodes);
    verify_join(fixture, {a, duplicates}, {b, duplicates}, joined.inner_join({a, duplicates}, {b, duplicates}));
    verify_statistics(root / "join", joined.query_id());
    for (uint32_t count : {1u, 2u, 4u}) {
        cspark::NetworkCoordinator flexible(root / ("join-partitions-" + std::to_string(count)), nodes);
        verify_join(fixture, {a, duplicates, alternate}, {b, duplicates},
                    flexible.inner_join({a, duplicates, alternate}, {b, duplicates}, count));
        check(flexible.attempts().size()==effective_task_count(root/("join-partitions-"+std::to_string(count)),flexible.query_id()), "Join attempts differ from effective task plan");
    }
    run_cli(executable, root / "flexible-join-cli", duplicates, b, nodes, "run-join");
    verify_join(fixture, {duplicates}, {b}, root / "flexible-join-cli/result.parquet");

    // Three-stage branched DAG, unordered stages, non-contiguous task/stage IDs.
    auto graph = cspark::legacy::inner_join_plan({a}, {b}, 4);
    auto left_stage = graph.stages[0], right_stage = graph.stages[0], sink = graph.stages[1];
    left_stage.id = 10; left_stage.tasks = {left_stage.tasks[0]}; left_stage.tasks[0].id = 7;
    right_stage.id = 20; right_stage.tasks = {right_stage.tasks[1]}; right_stage.tasks[0].id = 9;
    sink.id = 30;
    for (auto &task : sink.tasks) {
        task.inputs[0].producer = cspark::ProducerPartition{10, 7, task.legacy.output_partition};
        task.inputs[1].producer = cspark::ProducerPartition{20, 9, task.legacy.output_partition};
    }
    graph.stages = {sink, right_stage, left_stage}; graph.result_stage = 30;
    check(cspark::validate_plan(graph) == std::vector<uint32_t>({10, 20, 30}), "wrong graph order");
    cspark::NetworkCoordinator dag(root / "dag", nodes);
    verify_join(fixture, {a}, {b}, dag.execute(graph));
    check(fs::is_regular_file(root / "dag/plan.txt"), "execution plan not saved");
    {
        std::ifstream in(root / "dag/events.log");
        std::set<std::string> running;
        std::string line;
        while (std::getline(in, line)) {
            std::istringstream event(line); std::string query, task, worker, state;
            check(bool(event >> std::quoted(query) >> task >> worker >> state), "invalid Attempt event");
            if (state == "running") running.insert(task);
            if (state == "selected") {
                check(running.count(cspark::task_name({dag.query_id(),10,7,0})) &&
                      running.count(cspark::task_name({dag.query_id(),20,9,0})),
                      "independent real Worker branches were serialized");
                break;
            }
        }
        check(!running.empty(), "missing real Worker dispatch events");
    }
    const auto restored_graph = cspark::load_plan(root / "dag/execution.plan", dag.query_id());
    check(cspark::describe_plan(restored_graph) == cspark::describe_plan(graph), "checkpoint changed branched graph");
    std::string replay_query;
    {
        cspark::NetworkCoordinator replay(root / "dag-replay", nodes);
        replay_query = replay.query_id();
        verify_join(fixture, {a}, {b}, replay.execute(restored_graph));
    }
    {
        auto checkpoint = cspark::load_coordinator_checkpoint(root / "dag-replay", replay_query);
        check(checkpoint.context && checkpoint.context->mode == cspark::QueryExecutionMode::Query &&
              checkpoint.context->options.max_attempts == 3 && checkpoint.context->local_inputs.size() == 2,
              "real query execution context missing");
        cspark::verify_execution_inputs(*checkpoint.context);
        const auto outcome = cspark::check_query_publication(root / "dag-replay", checkpoint);
        check(outcome.artifact && !outcome.artifact->table_handoff && outcome.artifact->path == root / "dag-replay/result.parquet",
              "completed distributed query publication not confirmed");
        size_t bound_edges = 0;
        for (const auto &entry : checkpoint.input_attempts)
            for (const auto &input : entry.second) bound_edges += input.has_value();
        check(bound_edges == 8, "branched DAG lost recovered producer edges");
    }
    // A real long-running sibling stage gives the test driver time to remove
    // already-selected shuffle data. No fault hook is installed in the engine.
    for (int loss = 0; loss < 3; ++loss) {
        auto recovery_plan = cspark::legacy::aggregate_plan({a, b}, 1);
        auto producer = recovery_plan.stages[0], barrier = recovery_plan.stages[0], consumer = recovery_plan.stages[1];
        producer.tasks = {producer.tasks[0]};
        barrier.id = 1; barrier.tasks = {barrier.tasks[1]}; barrier.tasks[0].id = 0;
        barrier.legacy.local_sql = "SELECT user_id, CAST(SUM(amount) AS DECIMAL(38,0)) AS partial_sum FROM input "
            "WHERE (SELECT SUM(SIN(i::DOUBLE)) FROM range(100000000) t(i)) IS NOT NULL GROUP BY user_id";
        consumer.id = 2;
        consumer.tasks[0].inputs[1].producer = cspark::ProducerPartition{1, 0, 0};
        recovery_plan.stages = {producer, barrier, consumer}; recovery_plan.result_stage = 2;
        cspark::NetworkOptions recovery_options;
        if (loss == 2) recovery_options.max_attempts = 1;
        const auto job = root / ("shuffle-loss-" + std::to_string(loss));
        cspark::NetworkCoordinator recovery(job, {first.endpoint}, recovery_options);
        auto future = std::async(std::launch::async, [&] { return recovery.execute(recovery_plan); });
        wait_running(first, {recovery.query_id(), 1, 0, 0});
        // Independent branches now start together; running a sibling no longer
        // proves the producer has completed and been selected.
        wait_selected(job, {recovery.query_id(), 0, 0, 0});
        const auto key = cspark::remote_task_key({recovery.query_id(), 0, 0, 0});
        check(fs::remove(first.root / ("session-" + incarnation) / "tasks" / key / "output/part-0.parquet"),
              "test could not remove producer shuffle file");
        check(!fs::exists(job / "mirror"), "shuffle created Master mirror");
        if (loss == 2) {
            rejects([&] { future.get(); }, "shuffle recovery beyond attempt budget");
            check(!fs::exists(job / "result.parquet"), "exhausted shuffle recovery published result");
            check(cspark::read_query_fence(job, recovery.query_id()) == cspark::QueryFence::Failed,
                  "failed query lacks terminal fence");
        } else verify(fixture, {a, b}, future.get());
        verify_statistics(job, recovery.query_id(), loss != 2);
        size_t producer_attempts = 0, barrier_attempts = 0, consumer_attempts = 0;
        bool fetch_failed = false, invalidated = false;
        for (const auto &attempt : recovery.attempts()) {
            check(attempt.worker.str() == first.endpoint.str(), "healthy fetch worker was replaced");
            producer_attempts += attempt.identity.stage_id == 0;
            barrier_attempts += attempt.identity.stage_id == 1;
            consumer_attempts += attempt.identity.stage_id == 2;
            fetch_failed |= attempt.state == "fetch_failed";
            invalidated |= attempt.state == "invalidated";
        }
        check(barrier_attempts == 1, "unrelated producer was recomputed");
        check(producer_attempts == (loss != 2 ? 2u : 1u) && consumer_attempts == (loss != 2 ? 2u : 1u),
              "unexpected lineage retry count");
        check(fetch_failed && invalidated == (loss != 2), "shuffle recovery states missing");
        const auto checkpoints = cspark::load_attempt_checkpoints(job / "tasks", recovery.query_id());
        size_t durable_invalidations = 0;
        for (const auto &saved : checkpoints) durable_invalidations += saved.invalidated;
        check(durable_invalidations == (loss != 2 ? 1u : 0u), "shuffle invalidation not persisted");
        check(client.health() == incarnation, "shuffle loss killed a healthy worker");
    }
    std::cout << "PASS Worker shuffle loss, producer lineage recomputation and bounded failure\n";
    phase("shuffle mirror fallback, producer lineage recomputation and bounded failure");

    {
        auto chain = cspark::legacy::aggregate_plan({a, b}, 1);
        auto source = chain.stages[0], barrier = chain.stages[0], consumers = chain.stages[1];
        source.tasks = {source.tasks[0]};
        cspark::PlanStage middle{1, cspark::TaskOperation::ScanProject, {cspark::partial_sum_schema(),
            cspark::partial_sum_schema(), "SELECT * FROM input"}, {{0, {{{}, cspark::ProducerPartition{0, 0, 0}}}, {0, 0}}}};
        barrier.id = 2; barrier.tasks = {barrier.tasks[1]}; barrier.tasks[0].id = 0;
        barrier.legacy.local_sql = "SELECT user_id, CAST(SUM(amount) AS DECIMAL(38,0)) AS partial_sum FROM input "
            "WHERE (SELECT SUM(SIN(i::DOUBLE)) FROM range(100000000) t(i)) IS NOT NULL GROUP BY user_id";
        consumers.id = 3;
        consumers.tasks[0].inputs = {{{}, cspark::ProducerPartition{1, 0, 0}}, {{}, cspark::ProducerPartition{2, 0, 0}}};
        auto second_consumer = consumers.tasks[0]; second_consumer.id = 1;
        consumers.tasks.push_back(second_consumer);
        chain.stages = {source, middle, barrier, consumers}; chain.result_stage = 3;
        chain.result_sql = "SELECT user_id, SUM(total) AS total FROM input GROUP BY user_id";
        const auto job = root / "cascade-shared-producer";
        cspark::NetworkCoordinator cascade(job, {first.endpoint});
        auto future = std::async(std::launch::async, [&] { return cascade.execute(chain); });
        wait_running(first, {cascade.query_id(), 2, 0, 0});
        wait_selected(job, {cascade.query_id(), 1, 0, 0});
        for (uint32_t stage : {0u, 1u}) {
            const auto key = cspark::remote_task_key({cascade.query_id(), stage, 0, 0});
            check(fs::remove(first.root / ("session-" + incarnation) / "tasks" / key / "output/part-0.parquet"),
                  "cannot remove cascading producer output");
            check(!fs::exists(job / "mirror"), "cascade created Master mirror");
        }
        verify(fixture, {a, b, a, b}, future.get());
        std::map<uint32_t, size_t> attempt_counts;
        std::map<std::pair<uint32_t, uint32_t>, uint32_t> expected_attempt;
        size_t failures = 0, invalidations = 0;
        for (const auto &attempt : cascade.attempts()) {
            ++attempt_counts[attempt.identity.stage_id];
            const auto identity = std::make_pair(attempt.identity.stage_id, attempt.identity.task_id);
            check(attempt.identity.attempt_id == expected_attempt[identity]++, "cascade reused or skipped an Attempt ID");
            check(attempt.state != "lost", "cascade quarantined healthy worker");
            failures += attempt.state == "fetch_failed";
            invalidations += attempt.state == "invalidated";
        }
        check(attempt_counts[0] == 2 && attempt_counts[1] == 3 && attempt_counts[2] == 1 && attempt_counts[3] == 4,
              "shared consumers duplicated producer recomputation or reran independent work");
        // The first FetchFailed retires this Stage Attempt. Its in-flight
        // peer is fenced instead of reporting a second duplicate fetch failure.
        check(failures == 2 && invalidations == 2, "cascade failure/selection history incomplete");
        size_t retired = 0;
        for (const auto &attempt : cascade.attempts())
            retired += attempt.identity.stage_id == 3 && attempt.identity.attempt_id == 0 && attempt.state == "cancelled";
        check(retired == 1, "failed Stage Attempt peer was not retired");
        for (uint32_t task : {0u, 1u}) {
            const cspark::TaskIdentity id{cascade.query_id(), 3, task, 1};
            std::ifstream in(job / "tasks" / (cspark::task_name(id) + ".remote"));
            std::ostringstream text; text << in.rdbuf();
            const auto request = cspark::decode_remote_task(text.str());
            check(request.files[0].key == cspark::remote_task_key({cascade.query_id(), 1, 0, 2}) + "-part-0",
                  "consumer did not rebind to the repaired shared producer");
        }
        check(client.health() == incarnation && !fs::exists(job / "mirror"), "cascade failed lifecycle cleanup");
        std::cout << "PASS two-level cascading recovery and shared producer replacement\n";
    phase("two-level cascading recovery and shared producer replacement");
    }

    for (int loss = 0; loss < 3; ++loss) {
        auto final_plan = cspark::legacy::aggregate_plan({a, b}, 1);
        auto output = final_plan.stages[0];
        output.operation = cspark::TaskOperation::ScanProject; output.legacy.output_schema = cspark::total_schema();
        output.legacy.local_sql = "SELECT user_id, CAST(SUM(amount) AS DECIMAL(38,0)) AS total FROM input WHERE "
            "(SELECT SUM(SIN(i::DOUBLE)) FROM range(CASE WHEN (SELECT MAX(amount) FROM input)>30 "
            "THEN 100000000 ELSE 1 END) t(i)) IS NOT NULL GROUP BY user_id";
        final_plan.stages = {output}; final_plan.result_stage = 0;
        final_plan.result_sql = "SELECT user_id, SUM(total) AS total FROM input GROUP BY user_id";
        const auto job = root / ("final-mirror-loss-" + std::to_string(loss));
        cspark::NetworkOptions options; if (loss == 2) options.max_attempts = 1;
        cspark::NetworkCoordinator recovery(job, {first.endpoint}, options);
        auto future = std::async(std::launch::async, [&] { return recovery.execute(final_plan); });
        const auto key = cspark::remote_task_key({recovery.query_id(), 0, 0, 0});
        auto ready_deadline = std::chrono::steady_clock::now() + 5s;
        // Inject after durable metadata selection while the other final task runs.
        const auto selected = [&] {
            std::ifstream events(job / "events.log");
            std::string line;
            while (std::getline(events, line)) {
                std::istringstream fields(line);
                std::string query, task, worker, state, detail;
                if (fields >> std::quoted(query) >> task >> worker >> state >> std::quoted(detail))
                    if (query == recovery.query_id() && task == "stage-0-task-0-attempt-0" && state == "selected") return true;
            }
            return false;
        };
        while (!selected()) {
            check(std::chrono::steady_clock::now() < ready_deadline, "final task metadata not selected");
            std::this_thread::sleep_for(5ms);
        }
        check(!fs::exists(job / "result.parquet"), "final loss injection missed merge boundary");
        check(!fs::exists(job / "mirror"), "final task created Master mirror");
        if (loss) check(fs::remove(first.root / ("session-" + incarnation) / "tasks" / key / "output/part-0.parquet"),
                        "cannot remove final remote output");
        if (loss == 2) {
            rejects([&] { future.get(); }, "final recovery beyond attempt budget");
            check(!fs::exists(job / "result.parquet"), "failed final recovery published output");
        } else verify(fixture, {a, b}, future.get());
        verify_statistics(job, recovery.query_id(), loss != 2);
        size_t first_attempts = 0, other_attempts = 0, invalidations = 0;
        for (const auto &attempt : recovery.attempts()) {
            first_attempts += attempt.identity.task_id == 0;
            other_attempts += attempt.identity.task_id == 1;
            invalidations += attempt.state == "invalidated";
        }
        // Known loss invalidates the selection immediately, including when
        // the retry budget is exhausted and no replacement can be launched.
        check(first_attempts == (loss == 1 ? 2u : 1u) && other_attempts == 1 && invalidations == (loss ? 1u : 0u),
              "final recovery reran unnecessary tasks or retained a known-lost selection");
        check(!fs::exists(job / "mirror"), "final recovery retained intermediate mirror");
    }
    std::cout << "PASS final Worker fetch, output task recomputation and bounded failure\n";
    phase("final mirror redownload, output task recomputation and bounded failure");

    auto invalid_graph = [&](const std::function<void(cspark::ExecutionPlan &)> &change) {
        auto broken = graph; change(broken);
        rejects([&] { cspark::validate_plan(broken); }, "invalid execution graph");
    };
    invalid_graph([](auto &g) { g.partition_count = 0; });
    invalid_graph([](auto &g) { g.partition_count = 10001; });
    invalid_graph([](auto &g) { g.stages[1].id = 10; });
    invalid_graph([](auto &g) { g.result_stage = 999; });
    invalid_graph([](auto &g) { g.stages[0].tasks[0].inputs[0].producer->task_id = 99; });
    invalid_graph([](auto &g) { g.stages[0].tasks[0].inputs[0].producer->partition = 4; });
    invalid_graph([](auto &g) { g.stages[0].tasks[0].inputs[0].producer->partition = 1; });
    invalid_graph([](auto &g) { g.stages[0].legacy.input_schema = cspark::total_schema(); });
    invalid_graph([](auto &g) { g.stages[0].tasks[0].legacy.left_input_count = 0; });
    invalid_graph([](auto &g) { g.stages[0].tasks[0].inputs[0].file = "/ambiguous"; });
    invalid_graph([](auto &g) { g.stages[2].tasks[0].inputs[0] = {{}, cspark::ProducerPartition{20, 9, 0}};
                              g.stages[1].tasks[0].inputs[0] = {{}, cspark::ProducerPartition{10, 7, 0}}; });
    invalid_graph([](auto &g) { auto unused = g.stages[2]; unused.id = 40; g.stages.push_back(unused); });
    // Invalid graph and missing sources cannot dispatch any task.
    cspark::NetworkCoordinator preflight(root / "preflight", nodes);
    auto missing = cspark::aggregate_plan({a, root / "absent.parquet"}, 4);
    rejects([&] { preflight.execute(missing); }, "missing source");
    check(preflight.attempts().empty() && !fs::exists(root / "preflight/result.parquet"), "preflight dispatched work");
    std::cout << "PASS configurable partitions/files, graph topology, CLI and preflight rejection\n";
    phase("configurable partitions/files, graph topology, CLI and preflight rejection");
    const auto joined_plan=effective_execution_plan(root/"join",joined.query_id());
    for (const auto &attempt : joined.attempts()) {
        auto in = std::ifstream(root / "join/tasks" / (cspark::task_name(attempt.identity) + ".remote"));
        std::ostringstream text; text << in.rdbuf();
        auto request = cspark::decode_remote_task(text.str());
        if (request.spec.input_ports.size() != 2) continue;
        const auto stage=std::find_if(joined_plan.stages.begin(),joined_plan.stages.end(),[&](const auto &s){return s.id==attempt.identity.stage_id;});
        const auto task=std::find_if(stage->tasks.begin(),stage->tasks.end(),[&](const auto &t){return t.id==attempt.identity.task_id;});
        check(request.spec.input_ports[0].inputs.size() == task->input_ports[0].inputs.size() &&
              request.spec.input_ports[1].inputs.size() == task->input_ports[1].inputs.size(),
              "lost Join side boundary in typed ports");
        for (size_t side = 0; side < 2; ++side) {
            auto broken = request; broken.spec.input_ports[side].inputs.clear();
            rejects([&] { cspark::encode_remote_task(broken); }, "Join without input side");
        }
    }
    cspark::NetworkCoordinator empty_left(root / "empty-left", nodes), empty_right(root / "empty-right", nodes);
    verify_join(fixture, {empty}, {b}, empty_left.inner_join({empty}, {b}));
    verify_join(fixture, {a}, {empty}, empty_right.inner_join({a}, {empty}));
    cspark::NetworkCoordinator no_match(root / "no-match", nodes);
    verify_join(fixture, {alternate}, {b}, no_match.inner_join({alternate}, {b}));
    run_cli(executable, root / "join-cli", duplicates, b, nodes, "cluster-join");
    verify_join(fixture, {duplicates}, {b}, root / "join-cli/result.parquet");
    const auto invalid = root / "invalid-join.parquet";
    fixture.query("COPY (SELECT '1'::VARCHAR AS user_id, 2::BIGINT AS amount) TO " +
                  cspark::sql_string(invalid.string()) + " (FORMAT PARQUET)");
    cspark::NetworkCoordinator bad_join(root / "bad-join", nodes);
    rejects([&] { bad_join.inner_join({invalid}, {b}); }, "scan schema differs from contract");
    check(!fs::exists(root / "bad-join/result.parquet"), "invalid join published output");
    for (const auto &attempt : bad_join.attempts()) check(attempt.identity.attempt_id == 0, "schema error retried");
    std::cout << "PASS join duplicates, NULLs, wide payload, multiple shards, empty sides, CLI and schema rejection\n";
    phase("join duplicates, NULLs, wide payload, multiple shards, empty sides, CLI and schema rejection");

    // Dedicated victim leaves the existing aggregation failure tests independent.
    Worker join_victim(executable, root / "join-victim");
    const auto large = root / "large-join.parquet";
    fixture.query("COPY (SELECT 1::BIGINT AS user_id, i::BIGINT AS amount FROM range(1000000) t(i)) TO " +
                  cspark::sql_string(large.string()) + " (FORMAT PARQUET)");
    cspark::NetworkCoordinator join_retry(root / "join-retry", {join_victim.endpoint, second.endpoint});
    const auto retry_join_plan = cspark::inner_join_plan({large},{b});
    const auto retry_source = cspark::validate_plan(retry_join_plan).front();
    auto join_future = std::async(std::launch::async, [&] { return join_retry.execute(retry_join_plan); });
    wait_running(join_victim, {join_retry.query_id(), retry_source, 0, 0});
    join_victim.stop();
    verify_join(fixture, {large}, {b}, join_future.get());
    bool join_recovered = false;
    for (const auto &attempt : join_retry.attempts()) {
        if (attempt.identity.stage_id == retry_source && attempt.identity.task_id == 0 && attempt.identity.attempt_id > 0 &&
            attempt.state == "selected" && attempt.worker.str() == second.endpoint.str()) join_recovered = true;
    }
    check(join_recovered, "join failed to retry on surviving worker");
    std::cout << "PASS skewed join with real worker kill and cross-node retry\n";
    phase("skewed join with real worker kill and cross-node retry");

    // A successful producer may disappear before its shuffle is consumed. Explicitly
    // use an unreachable primary and the coordinator-owned fallback through TCP.
    const auto output = status.result->outputs[0];
    const auto backup = root / "backup.parquet";
    client.download(output.path.filename().string(), output.bytes, backup);
    depot.publish("fallback-a", backup);
    auto fallback = simple_task("fallback", {{"127.0.0.1", 1}, "unavailable", output.bytes, depot.endpoint(), "fallback-a"});
    fallback.spec.operation = cspark::TaskOperation::FinalSum;
    fallback.spec.legacy.local_sql = "SELECT user_id, SUM(partial_sum) AS total FROM input GROUP BY user_id";
    auto peer = cspark::NetworkClient(second.endpoint);
    const auto peer_session = peer.health();
    peer.submit(peer_session, fallback);
    deadline = std::chrono::steady_clock::now() + 10s;
    while (true) {
        const auto current = peer.status(peer_session, fallback.spec.identity);
        if (current.state == "succeeded") break;
        check(current.state != "failed" && current.state != "lost" && std::chrono::steady_clock::now() < deadline,
              "fallback shuffle failed");
        std::this_thread::sleep_for(5ms);
    }
    std::cout << "PASS network fallback after producer endpoint loss\n";
    phase("network fallback after producer endpoint loss");

    const auto expensive = "SELECT user_id, CAST(SUM(amount + CAST(SIN(i::DOUBLE)*1000 AS BIGINT)) AS DECIMAL(38,0)) AS partial_sum "
                           "FROM input CROSS JOIN range(3000000) t(i) GROUP BY user_id";
    const auto expected = "SELECT user_id, CAST(SUM(amount + CAST(SIN(i::DOUBLE)*1000 AS BIGINT)) AS DECIMAL(38,0)) AS total "
                          "FROM input CROSS JOIN range(3000000) t(i) GROUP BY user_id";
    auto remote_cancel = simple_task("remote-cancel", {depot.endpoint(), "source-a", fs::file_size(a), {}, {}});
    remote_cancel.spec.legacy.local_sql = "SELECT user_id, CAST(SUM(amount + CAST(SIN(i::DOUBLE)*1000 AS BIGINT)) AS DECIMAL(38,0)) AS partial_sum FROM input CROSS JOIN range(1000000000000) t(i) GROUP BY user_id";
    client.submit(incarnation, remote_cancel);
    wait_running(first, remote_cancel.spec.identity);
    const auto cancelled_folder = first.root / ("session-" + incarnation) / "tasks" /
                                  cspark::remote_task_key(remote_cancel.spec.identity);
    deadline = std::chrono::steady_clock::now() + 5s;
    while (!fs::exists(cancelled_folder / "output.tmp")) {
        check(std::chrono::steady_clock::now() < deadline, "remote task never entered DuckDB execution");
        std::this_thread::sleep_for(5ms);
    }
    check(client.cancel(incarnation, remote_cancel.spec.identity), "remote cancel not accepted");
    check(client.cancel(incarnation, remote_cancel.spec.identity), "remote cancel not idempotent");
    deadline = std::chrono::steady_clock::now() + 5s;
    while (client.status(incarnation, remote_cancel.spec.identity).state != "cancelled" || fs::exists(cancelled_folder)) {
        check(std::chrono::steady_clock::now() < deadline, "remote cancel failed to stop computation and clean files");
        std::this_thread::sleep_for(5ms);
    }
    client.submit(incarnation, remote_cancel);
    const auto cancelled_status = client.status(incarnation, remote_cancel.spec.identity);
    check(cancelled_status.state == "cancelled" && cancelled_status.executions == 1 && !cancelled_status.result,
          "cancelled attempt restarted or published a result");
    check(!client.cancel(incarnation, request.spec.identity), "cancel accepted for succeeded task");
    check(client.capacity(incarnation).running == 0, "cancelled task retained execution slot");
    std::cout << "PASS remote compute cancellation, persistent deduplication and private file cleanup\n";
    phase("remote compute cancellation, persistent deduplication and private file cleanup");

    auto fenced = simple_task(" never submitted 'query' ", {depot.endpoint(), "source-a", fs::file_size(a), {}, {}});
    check(client.close_query(incarnation, fenced.spec.identity.query_id), "empty query did not close");
    rejects([&] { client.submit(incarnation, fenced); }, "late first submit after query closure");
    rejects([&] { client.close_query("stale-incarnation", "other-query"); }, "stale query closure");

    auto lifecycle = simple_task("query-lifecycle", {depot.endpoint(), "source-a", fs::file_size(a), {}, {}});
    client.submit(incarnation, lifecycle);
    deadline = std::chrono::steady_clock::now() + 5s;
    while (client.status(incarnation, lifecycle.spec.identity).state != "succeeded") {
        check(std::chrono::steady_clock::now() < deadline, "lifecycle first task did not finish");
        std::this_thread::sleep_for(5ms);
    }
    const auto published = client.status(incarnation, lifecycle.spec.identity).result->outputs.front();
    auto active_lifecycle = lifecycle;
    active_lifecycle.spec.identity.task_id = 1;
    active_lifecycle.spec.legacy.local_sql = remote_cancel.spec.legacy.local_sql;
    const auto timings_before_close = client.timings();
    client.submit(incarnation, active_lifecycle);
    wait_running(first, active_lifecycle.spec.identity);
    const auto executions_before_close = client.stats().executions;
    client.close_query(incarnation, lifecycle.spec.identity.query_id);
    deadline = std::chrono::steady_clock::now() + 5s;
    while (!client.close_query(incarnation, lifecycle.spec.identity.query_id)) {
        check(std::chrono::steady_clock::now() < deadline, "query close did not drain running task");
        std::this_thread::sleep_for(5ms);
    }
    for (const auto &task : {lifecycle, active_lifecycle}) {
        rejects([&] { client.status(incarnation, task.spec.identity); }, "reclaimed attempt status");
        rejects([&] { client.submit(incarnation, task); }, "resubmit after query cleanup");
        check(!fs::exists(first.root / ("session-" + incarnation) / "tasks" /
                         cspark::remote_task_key(task.spec.identity)), "closed query retained task files");
    }
    auto late_first = lifecycle; late_first.spec.identity.task_id = 99;
    rejects([&] { client.submit(incarnation, late_first); }, "new task in closed query");
    rejects([&] { client.download(published.path.filename().string(), published.bytes, root / "closed-artifact.parquet"); },
            "download of reclaimed query output");
    check(client.stats().executions == executions_before_close, "cleanup reset cumulative execution count");
    const auto timings_after_close = client.timings();
    check(timings_after_close.completed_attempts > timings_before_close.completed_attempts &&
          timings_after_close.total_ns >= timings_before_close.total_ns &&
          timings_after_close.task_execute_ns > 0 && timings_after_close.input_fetch_ns > 0,
          "cancelled/drained attempt missing from cumulative timings");
    check(timings_before_close.process_cpu_available && timings_after_close.process_cpu_available &&
          timings_after_close.process_user_ns >= timings_before_close.process_user_ns &&
          timings_after_close.process_system_ns >= timings_before_close.process_system_ns &&
          timings_after_close.process_user_ns + timings_after_close.process_system_ns >
              timings_before_close.process_user_ns + timings_before_close.process_system_ns,
          "Worker process CPU counters unavailable or not cumulative across cleanup");
    check(client.status(incarnation, request.spec.identity).state == "succeeded", "closure affected unrelated query");
    std::cout << "PASS query fence, active drain, completed artifact cleanup and query isolation\n";
    phase("query fence, active drain, completed artifact cleanup and query isolation");

    cspark::NetworkCoordinator before_start(root / "cancel-before-start", nodes);
    check(before_start.request_cancel() && before_start.request_cancel(), "pre-start cancel not idempotent");
    check(cspark::read_query_fence(root / "cancel-before-start", before_start.query_id()) == cspark::QueryFence::Cancelled,
          "accepted cancellation not durable");
    bool cancelled = false;
    try { before_start.aggregate({a}); } catch (const cspark::Cancelled &) { cancelled = true; }
    check(cancelled && before_start.attempts().empty(), "pre-start cancellation submitted work");
    verify_statistics(root / "cancel-before-start", before_start.query_id(), false);

    cspark::NetworkCoordinator cancelling(root / "cancel-running", {first.endpoint});
    auto cancel_future = std::async(std::launch::async, [&] { return cancelling.aggregate({a}, expensive); });
    const cspark::TaskIdentity cancel_id{cancelling.query_id(), 0, 0, 0};
    wait_running(first, cancel_id);
    check(kill(first.pid, SIGSTOP) == 0, "cannot pause cancellation worker");
    try {
        check(cancelling.request_cancel() && cancelling.request_cancel(), "running cancel not accepted");
        check(cspark::read_query_fence(root / "cancel-running", cancelling.query_id()) == cspark::QueryFence::Cancelled,
              "running cancellation not durable before acknowledgement");
        check(cancel_future.wait_for(3s) == std::future_status::ready, "cancel did not stop coordinator polling");
        cancelled = false;
        try { cancel_future.get(); } catch (const cspark::Cancelled &) { cancelled = true; }
        check(cancelled, "running cancellation did not report Cancelled");
    } catch (...) { kill(first.pid, SIGCONT); throw; }
    check(kill(first.pid, SIGCONT) == 0, "cannot resume cancellation worker");
    verify_statistics(root / "cancel-running", cancelling.query_id(), false);
    check(cancelling.attempts().size() == 1 && cancelling.attempts()[0].state == "cancelled",
          "cancelled query dispatched more stages or lost cancellation state");
    deadline = std::chrono::steady_clock::now() + 10s;
    while (true) {
        // A delivered close may already have reclaimed the attempt after resume.
        try {
            const auto state = client.status(incarnation, cancel_id).state;
            if (state == "succeeded" || state == "cancelled") break;
        } catch (const cspark::NetworkError &) {
            check(client.health() == incarnation, "cancel worker became unreachable");
            break;
        }
        check(std::chrono::steady_clock::now() < deadline, "cancelled coordinator's remote attempt did not finish");
        std::this_thread::sleep_for(10ms);
    }
    check(!fs::exists(root / "cancel-running/result.parquet") &&
          !fs::exists(root / "cancel-running/result.tmp.parquet"), "cancelled query published a late result");
    cspark::NetworkCoordinator completed_cancel(root / "cancel-after-success", {first.endpoint});
    const auto completed_path = completed_cancel.aggregate({a});
    check(!completed_cancel.request_cancel() && fs::exists(completed_path), "cancel accepted after publication");
    std::cout << "PASS coordinator cancel before start, during execution and after publication\n";
    phase("coordinator cancel before start, during execution and after publication");

    auto merge_plan = cspark::legacy::aggregate_plan({a}, 1);
    merge_plan.result_sql = "SELECT SUM(SIN(i::DOUBLE)) FROM input CROSS JOIN range(1000000000000) t(i)";
    cspark::NetworkCoordinator merge_cancel(root / "cancel-merge", {first.endpoint});
    auto merge_future = std::async(std::launch::async, [&] { return merge_cancel.execute(merge_plan); });
    deadline = std::chrono::steady_clock::now() + 5s;
    while (!fs::exists(root / "cancel-merge/spill") && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(5ms);
    const bool entered_merge = fs::exists(root / "cancel-merge/spill");
    check(merge_cancel.request_cancel(), "merge cancellation not accepted");
    check(merge_future.wait_for(5s) == std::future_status::ready, "final computation was not interrupted");
    cancelled = false;
    try { merge_future.get(); } catch (const cspark::Cancelled &) { cancelled = true; }
    check(entered_merge && cancelled, "query did not cancel in final computation phase");
    verify_statistics(root / "cancel-merge", merge_cancel.query_id(), false);
    for (const auto &name : {"result.parquet", "result.tmp.parquet", "mirror", "depot", "spill"})
        check(!fs::exists(root / "cancel-merge" / name), "cancelled merge retained output/intermediates");
    std::cout << "PASS final computation cancellation and coordinator cleanup\n";
    phase("final computation cancellation and coordinator cleanup");

    cspark::NetworkCoordinator late(root / "late-result", nodes);
    auto late_future = std::async(std::launch::async, [&] { return late.aggregate({a, b}, expensive); });
    const cspark::TaskIdentity late_id{late.query_id(), 0, 0, 0};
    wait_running(first, late_id);
    check(kill(first.pid, SIGSTOP) == 0, "cannot pause worker");
    fs::path late_result;
    try { late_result = late_future.get(); }
    catch (...) { kill(first.pid, SIGCONT); throw; }
    check(kill(first.pid, SIGCONT) == 0, "cannot resume worker");
    verify(fixture, {a, b}, late_result, expected);
    deadline = std::chrono::steady_clock::now() + 10s;
    while (true) {
        // Success closes the query too: the resumed old attempt must drain and
        // remain fenced even if the first close reply was lost while paused.
        if (client.close_query(incarnation, late.query_id())) break;
        check(std::chrono::steady_clock::now() < deadline, "old paused attempt did not drain");
        std::this_thread::sleep_for(10ms);
    }
    bool replaced = false;
    for (const auto &attempt : late.attempts()) {
        if (attempt.identity.stage_id == 0 && attempt.identity.task_id == 0) {
            if (attempt.identity.attempt_id == 0) check(attempt.state == "lost", "old timed-out attempt was selected");
            else if (attempt.state == "selected") replaced = true;
        }
    }
    check(replaced, "paused attempt was not retried elsewhere");
    verify_statistics(root / "late-result", late.query_id());
    verify(fixture, {a, b}, late_result, expected);
    std::cout << "PASS status timeout, cross-node retry and late-result rejection\n";
    phase("status timeout, cross-node retry and late-result rejection");

    cspark::NetworkCoordinator killed(root / "killed-node", nodes);
    auto killed_future = std::async(std::launch::async, [&] { return killed.aggregate({a, b}, expensive); });
    wait_running(first, {killed.query_id(), 0, 0, 0});
    first.stop();
    const auto recovered = killed_future.get();
    verify_statistics(root / "killed-node", killed.query_id());
    verify(fixture, {a, b}, recovered, expected);
    bool recovered_on_second = false;
    for (const auto &attempt : killed.attempts()) {
        if (attempt.identity.stage_id == 0 && attempt.identity.task_id == 0 && attempt.identity.attempt_id > 0 &&
            attempt.state == "selected" && attempt.worker.str() == second.endpoint.str()) recovered_on_second = true;
    }
    check(recovered_on_second, "killed node did not recover on surviving worker");
    std::cout << "PASS real Worker SIGKILL, surviving-node recovery and final-query baseline\n";
    phase("real Worker SIGKILL, surviving-node recovery and final-query baseline");

    cspark::NetworkCoordinator bad_sql(root / "bad-sql", {second.endpoint});
    rejects([&] { bad_sql.aggregate({a, b}, "SELECT missing_column FROM input"); }, "invalid remote SQL");
    check(!fs::exists(root / "bad-sql/result.parquet"), "failed network query published final output");
    check(!bad_sql.request_cancel(true), "failed execution accepted pre-commit cancellation");
    for (const auto &attempt : bad_sql.attempts()) check(attempt.identity.attempt_id == 0, "SQL error was retried");
    cspark::NetworkOptions short_deadline; short_deadline.task_timeout_ms = 1; short_deadline.max_attempts = 1;
    cspark::NetworkCoordinator timeout(root / "bounded-timeout", {second.endpoint}, short_deadline);
    rejects([&] { timeout.aggregate({a, b}, expensive); }, "task deadline/attempt cap");
    check(!fs::exists(root / "bounded-timeout/result.parquet"), "timed-out query published final output");
    check(timeout.attempts().size() <= 2, "network attempt cap was ignored");
    std::cout << "PASS permanent SQL error and bounded network failure\n";
    phase("permanent SQL error and bounded network failure");
}
void run_bound_contract(const fs::path &executable, const fs::path &root) {
    using namespace cspark;
    Worker first(executable, root / "first"), second(executable, root / "second");
    DuckDBExecutor db((root / "fixture-spill").string());
    const auto a = root / "a.parquet", b = root / "b.parquet", empty = root / "empty.parquet";
    db.query("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(11,20),(12,NULL),(11,20)) t(user_id,amount)) TO " + sql_string(a.string()) + " (FORMAT PARQUET)");
    db.query("COPY (SELECT * FROM (VALUES (15::BIGINT,30::BIGINT),(NULL,50),(16,-5)) t(user_id,amount)) TO " + sql_string(b.string()) + " (FORMAT PARQUET)");
    db.query("COPY (SELECT NULL::BIGINT user_id,NULL::BIGINT amount WHERE false) TO " + sql_string(empty.string()) + " (FORMAT PARQUET)");
    BoundPlan p; p.source_name="orders"; p.source_schema=raw_schema();
    PlanExpression key{BoundExprKind::Column,{},1,{},{}}, value{BoundExprKind::Column,{},2,{},{}}, ten{BoundExprKind::Integer,{},0,"10",{}};
    p.nodes={{1,BoundNodeKind::Scan,0,{},{}},
        {2,BoundNodeKind::Filter,1,PlanExpression{BoundExprKind::Compare,{TypeKind::Boolean},0,">",{key,ten}},{}},
        {3,BoundNodeKind::Aggregate,2,{},{{{1,"total",{TypeKind::Decimal,38,0},true},value}}}};
    const TableDefinition source({a,b},p.source_schema);
    const std::vector<Endpoint> workers{first.endpoint,second.endpoint};
    for (unsigned n : {1u,4u}) {
        NetworkCoordinator query(root / ("sum-"+std::to_string(n)),workers);
        const auto graph=lower_bound_plan(decode_bound_plan(encode_bound_plan(p)),{{"orders",source}},n);
        check(std::find_if(graph.stages.begin(),graph.stages.end(),[&](const auto &s){return s.id==graph.result_stage;})->tasks.size()==1,"global SUM was partitioned into multiple consumers");
        verify(db,{a,b},query.execute(graph),"SELECT CAST(SUM(amount) AS DECIMAL(38,0)) AS total FROM input WHERE user_id>10");
    }
    auto projected=p;projected.nodes.back().kind=BoundNodeKind::Project;
    projected.nodes.back().outputs={{{9,"id",{},true},key}};
    NetworkCoordinator projection(root / "projection",workers);
    verify(db,{a,b},projection.execute(lower_bound_plan(projected,{{"orders",source}},4)),"SELECT user_id AS id FROM input WHERE user_id>10");
    auto no_values=p;no_values.nodes[1].predicate=PlanExpression{BoundExprKind::IsNull,{TypeKind::Boolean},0,{}, {value}};
    NetworkCoordinator nulls(root / "nulls",workers);
    const auto null_result=nulls.execute(lower_bound_plan(no_values,{{"orders",source}},4));
    check(scalar(db,"SELECT COUNT(*)::BIGINT FROM read_parquet("+sql_string(null_result.string())+") WHERE total IS NULL")==1,"all-NULL SUM is not one NULL row");
    for (int kind=0;kind<2;++kind) {
        auto empty_source=source;empty_source.files={empty};
        if(kind) {empty_source.files.clear();empty_source.empty_source=true;}
        NetworkCoordinator query(root / ("empty-"+std::to_string(kind)),workers);
        const auto result=query.execute(lower_bound_plan(p,{{"orders",empty_source}},4));
        check(scalar(db,"SELECT COUNT(*)::BIGINT FROM read_parquet("+sql_string(result.string())+") WHERE total IS NULL")==1,"empty SUM is not one NULL row");
    }
    // Exact large integer arithmetic, above DOUBLE's exact range.
    const auto large=root / "large.parquet";
    db.query("COPY (SELECT * FROM (VALUES (11::BIGINT,9223372036854775807::BIGINT),(12,9223372036854775807)) t(user_id,amount)) TO "+sql_string(large.string())+" (FORMAT PARQUET)");
    NetworkCoordinator precise(root / "precise",workers);
    verify(db,{large},precise.execute(lower_bound_plan(p,{{"orders",TableDefinition({large},p.source_schema)}})),"SELECT CAST(SUM(amount) AS DECIMAL(38,0)) AS total FROM input WHERE user_id>10");
    // A DECIMAL input lets a tiny fixture hit the same checked SUM state boundary.
    const auto overflow=root / "overflow.parquet";
    db.query("COPY (SELECT 11::BIGINT user_id, CAST('90000000000000000000000000000000000000' AS DECIMAL(38,0)) amount FROM range(2)) TO "+sql_string(overflow.string())+" (FORMAT PARQUET)");
    auto wide=p;wide.source_schema[1].type={TypeKind::Decimal,38,0};wide.nodes.back().outputs[0].expression.type={TypeKind::Decimal,38,0};
    NetworkCoordinator failure(root / "overflow",workers);
    bool huge_overflow=false;
    try {failure.execute(lower_bound_plan(wide,{{"orders",TableDefinition({overflow},wide.source_schema)}}));}
    catch(const std::exception &e) {huge_overflow=std::string(e.what()).find("Overflow")!=std::string::npos;}
    check(huge_overflow,"SUM did not report backing integer overflow");
    check(!fs::exists(root / "overflow/result.parquet"),"overflow published result");
    const auto edge_a=root / "edge-a.parquet", edge_b=root / "edge-b.parquet";
    for(const auto &path : {edge_a,edge_b})
        db.query("COPY (SELECT 11::BIGINT user_id, CAST('60000000000000000000000000000000000000' AS DECIMAL(38,0)) amount) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
    NetworkCoordinator decimal_failure(root / "decimal-overflow",workers);
    bool decimal_overflow=false;
    try {decimal_failure.execute(lower_bound_plan(wide,{{"orders",TableDefinition({edge_a,edge_b},wide.source_schema)}}));}
    catch(const std::exception &e) {const std::string detail=e.what();decimal_overflow=detail.find("exceeds declared DECIMAL precision")!=std::string::npos || detail.find("Overflow in SUM of DECIMAL: the result does not fit in DECIMAL(38)")!=std::string::npos;}
    check(decimal_overflow,"SUM did not enforce DECIMAL range across partial states");
    check(!fs::exists(root / "decimal-overflow/result.parquet"),"DECIMAL range overflow published result");
    NetworkCoordinator retry(root / "retry",workers);
    first.stop(); // Real owned process dies after discovery, before its first submit.
    const auto result=retry.execute(lower_bound_plan(p,{{"orders",source}},4));
    verify(db,{a,b},result,"SELECT CAST(SUM(amount) AS DECIMAL(38,0)) AS total FROM input WHERE user_id>10");
    bool replaced=false;
    for(const auto &a : retry.attempts()) if(a.identity.attempt_id>0 && a.state=="selected") replaced=true;
    check(replaced,"public SUM did not retry after real Worker SIGKILL");
    verify_statistics(root / "retry",retry);
    std::cout<<"PASS public plan network projection/filter/SUM, empty/NULL, exact BIGINT, overflow and real Worker death retry\n";
}

void run_aggregation_v2(const fs::path &executable, const fs::path &root) {
    using namespace cspark;
    Worker first(executable,root/"first"), second(executable,root/"second");
    const std::vector<Endpoint> workers{first.endpoint,second.endpoint};
    DuckDBExecutor db((root/"spill").string());
    const auto a=root/"a.parquet",b=root/"b.parquet",empty=root/"empty.parquet";
    db.query("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(1,20),(2,NULL),(NULL,50),(2,NULL)) t(user_id,amount)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT * FROM (VALUES (1::BIGINT,20::BIGINT),(NULL,-5),(3,-9),(3,NULL)) t(user_id,amount)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT NULL::BIGINT user_id,NULL::BIGINT amount WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
    PlanExpression key{BoundExprKind::Column,{},1,{},{}},value{BoundExprKind::Column,{},2,{}, {}};
    PlanExpression gref{BoundExprKind::Column,{},101,{},{}},sref{BoundExprKind::Column,{TypeKind::Decimal,38,0},102,{}, {}};
    BoundPlan p;p.format_version=2;p.source_name="orders";p.source_schema=raw_schema();
    BoundPlanNode aggregate{2,BoundNodeKind::AggregateSet,1,{},{}};
    aggregate.group=PlanOutput{{101,"__g",{},true},key};
    aggregate.aggregates={{BoundAggregateFunction::Sum,{102,"__sum",{TypeKind::Decimal,38,0},true},value},
        {BoundAggregateFunction::CountStar,{103,"__n",{},false},{}},
        {BoundAggregateFunction::Count,{104,"__nn",{},false},value},
        {BoundAggregateFunction::Min,{105,"__lo",{},true},value},
        {BoundAggregateFunction::Max,{106,"__hi",{},true},value}};
    aggregate.outputs={{{1,"user_id",{},true},gref},{{2,"total",{TypeKind::Decimal,38,0},true},sref}};
    for (uint32_t i=103;i<=106;++i)
        aggregate.outputs.push_back({{i-100,i==103?"n":i==104?"nn":i==105?"lo":"hi",{},i>=105},{BoundExprKind::Column,{},i,{},{}}});
    p.nodes={{1,BoundNodeKind::Scan,0,{},{}},aggregate};
    TableDefinition source({a,b},p.source_schema);
    const auto oracle="SELECT user_id,CAST(SUM(amount) AS DECIMAL(38,0)) AS total,COUNT(*) AS n,COUNT(amount) AS nn,MIN(amount) AS lo,MAX(amount) AS hi FROM input GROUP BY user_id";
    for (unsigned partitions : {1u,4u}) {
        NetworkCoordinator query(root/("grouped-"+std::to_string(partitions)),workers);
        auto graph=lower_bound_plan(decode_bound_plan(encode_bound_plan(p)),{{"orders",source}},partitions);
        verify(db,{a,b},query.execute(graph),oracle);
        if (partitions == 4) {
            check(!fs::exists(root/"grouped-4"/"result-coalescing.plan"), "normal query persisted AQE restart state");
            size_t selected = 0;
            for (const auto &attempt : query.attempts())
                selected += attempt.identity.stage_id == graph.result_stage && attempt.state == "selected";
            check(selected == 1, "normal query retained uncoalesced final tasks");
            const auto shuffle = std::find_if(graph.stages.begin(), graph.stages.end(), [](const auto &stage) {
                return !stage.tasks.empty() && !stage.tasks[0].input_ports.empty() && stage.tasks[0].input_ports[0].kind == PartitionReadKind::Shuffle;
            });
            check(shuffle != graph.stages.end(), "grouped fixture lacks a Shuffle consumer");
            size_t reduced = 0;
            for (const auto &attempt : query.attempts()) reduced += attempt.identity.stage_id == shuffle->id && attempt.state == "selected";
            check(reduced == 1, "normal query only coalesced the final projection");
            verify_statistics(root/"grouped-4", query);
        }
        check(graph.stages.size()==2 && std::find_if(graph.stages.begin(),graph.stages.end(),[&](const auto &s){return s.id==graph.result_stage;})->tasks.size()==partitions,"v2 aggregate graph incomplete");
        for(const auto &stage:graph.stages) check(stage.operation==TaskOperation::LocalPlan && stage.legacy.local_sql.empty(),"aggregate retained a compute SQL task");
    }
    auto global=p;global.nodes.back().group.reset();global.nodes.back().outputs.erase(global.nodes.back().outputs.begin());
    NetworkCoordinator qglobal(root/"global",workers);
    verify(db,{a,b},qglobal.execute(lower_bound_plan(global,{{"orders",source}},4)),
        "SELECT CAST(SUM(amount) AS DECIMAL(38,0)) AS total,COUNT(*) AS n,COUNT(amount) AS nn,MIN(amount) AS lo,MAX(amount) AS hi FROM input");
    auto hidden=p;hidden.nodes.back().outputs.erase(hidden.nodes.back().outputs.begin()+1);
    hidden.nodes.back().having=PlanExpression{BoundExprKind::Compare,{TypeKind::Boolean},0,">",{sref,{BoundExprKind::Integer,{},0,"0",{}}}};
    NetworkCoordinator qhidden(root/"hidden-having",workers);
    verify(db,{a,b},qhidden.execute(lower_bound_plan(hidden,{{"orders",source}},4)),
        "SELECT user_id,COUNT(*) AS n,COUNT(amount) AS nn,MIN(amount) AS lo,MAX(amount) AS hi FROM input GROUP BY user_id HAVING SUM(amount)>0");
    for(int no_snapshot=0;no_snapshot<2;++no_snapshot) {
        auto esource=source;esource.files={empty};
        if(no_snapshot){esource.files.clear();esource.empty_source=true;}
        NetworkCoordinator qg(root/("empty-group-"+std::to_string(no_snapshot)),workers);
        const auto grouped=qg.execute(lower_bound_plan(p,{{"orders",esource}},4));
        check(scalar(db,"SELECT COUNT(*) FROM read_parquet("+sql_string(grouped.string())+")")==0,"empty grouping invented rows");
        NetworkCoordinator qn(root/("empty-global-"+std::to_string(no_snapshot)),workers);
        const auto result=qn.execute(lower_bound_plan(global,{{"orders",esource}},4));
        check(scalar(db,"SELECT COUNT(*) FROM read_parquet("+sql_string(result.string())+") WHERE total IS NULL AND n=0 AND nn=0 AND lo IS NULL AND hi IS NULL")==1,"empty aggregate NULL/COUNT contract");
    }
    // Tiny DECIMAL fixtures exercise the public API's same scale-zero SUM states.
    auto wide=p;wide.source_schema[1].type={TypeKind::Decimal,38,0};
    auto &root_node=wide.nodes.back();root_node.aggregates.resize(1);root_node.aggregates[0].argument->type={TypeKind::Decimal,38,0};
    root_node.outputs.resize(1); // SUM is hidden behind a false HAVING; still must overflow.
    root_node.having=PlanExpression{BoundExprKind::Compare,{TypeKind::Boolean},0,"<",{sref,{BoundExprKind::Decimal,{TypeKind::Decimal,38,0},0,"0",{}}}};
    const auto edge_a=root/"edge-a.parquet",edge_b=root/"edge-b.parquet",local=root/"local-overflow.parquet";
    for(const auto &path:{edge_a,edge_b}) db.query("COPY (SELECT 1::BIGINT user_id,CAST('60000000000000000000000000000000000000' AS DECIMAL(38,0)) amount) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT 1::BIGINT user_id,CAST('60000000000000000000000000000000000000' AS DECIMAL(38,0)) amount FROM range(2)) TO "+sql_string(local.string())+" (FORMAT PARQUET)");
    for (int kind=0;kind<2;++kind) {
        const auto job=root/(kind?"local-overflow":"merge-overflow");
        NetworkCoordinator query(job,workers);
        const auto files=kind?std::vector<fs::path>{local}:std::vector<fs::path>{edge_a,edge_b};
        bool overflow=false;
        try {query.execute(lower_bound_plan(wide,{{"orders",TableDefinition(files,wide.source_schema)}},4));}
        catch(const std::exception &e){const std::string detail=e.what();overflow=detail.find("exceeds declared DECIMAL precision")!=std::string::npos || detail.find("Overflow in SUM of DECIMAL: the result does not fit in DECIMAL(38)")!=std::string::npos;}
        check(overflow && !fs::exists(job/"result.parquet"),"hidden aggregate overflow was masked/published");
    }
    // Exercise the same public graph builder with fixed 4-to-2 reads and a
    // deterministic test-driver data loss after all map outputs are selected.
    for (bool loss : {false, true}) {
        auto definition=build_bound_rdds(p,{{"orders",source}},4);
        if(!loss) {
            for(auto &dataset:definition.rdds)if(dataset.partitions==std::vector<uint32_t>({0,1,2,3}))dataset.partitions={0,1};
            for(auto &op:definition.operators)for(auto &dependency:op.inputs)
                if(dependency.kind==DependencyKind::HashExchange)dependency.partition_map={{0,{0,2}},{1,{1,3}}};
        }
        const auto graph=compile_rdd_graph(definition);
        const auto map=std::find_if(graph.stages.begin(),graph.stages.end(),[](const auto &s){return !s.exchanges.empty();});
        const auto merge=std::find_if(graph.stages.begin(),graph.stages.end(),[](const auto &s){
            for(const auto &port:s.tasks[0].input_ports)if(port.kind==PartitionReadKind::Shuffle)return true;
            return false;
        });
        check(map!=graph.stages.end() && merge!=graph.stages.end(),"native aggregate lacks Shuffle boundary");
        const auto job=root/(loss?"coalesced-loss":"coalesced");
        ClusterRegistry registry(3600000);FifoTaskQueue fifo;const auto ticket=fifo.admit("lineage");
        SchedulingHooks hooks;bool removed=false;
        if(loss) {
            NetworkClient client(second.endpoint);const auto instance=client.health();
            registry.register_worker(client.inventory(instance).worker_id,instance,second.endpoint);
            hooks=fifo.scheduling(ticket,registry.scheduling());const auto place=hooks.place;
            hooks.place=[&,place,instance](const auto &candidates,size_t start,const TaskIdentity &id) {
                auto assigned=place(candidates,start,id);
                if(assigned && id.stage_id==merge->id && !removed) {
                    const auto key=remote_task_key({id.query_id,map->id,0,0});
                    const auto name=output_file_name(TaskOperation::LocalPlan,map->local_plan->outputs[0].id,0);
                    check(fs::remove(second.root/("session-"+instance)/"tasks"/key/"output"/name),"cannot remove typed coalesced producer block");
                    check(!fs::exists(job/"mirror"),"typed shuffle created Master mirror");removed=true;
                }
                return assigned;
            };
        }
        NetworkCoordinator query(job,loss?std::vector<Endpoint>{}:std::vector<Endpoint>{second.endpoint},{},hooks);
        verify(db,{a,b},query.execute(graph),oracle);
        if(loss) {
            std::ifstream events(job/"materializations.log");const std::string text{std::istreambuf_iterator<char>(events),std::istreambuf_iterator<char>()};
            check(removed && text.find("invalidated "+std::to_string(map->id)+" 0 0")!=std::string::npos &&
                text.find("ready "+std::to_string(map->id)+" generation 2")!=std::string::npos,"materialization repair lifecycle missing");
            bool repaired=false;
            for(const auto &attempt:query.attempts())repaired|=attempt.identity.stage_id==map->id && attempt.identity.task_id==0 &&
                attempt.identity.attempt_id==1 && attempt.state=="selected";
            check(repaired,"native coalesced lost producer not recomputed");
            check(registry.members().at(0).reserved==0,"lineage repair retained reservations");
            for(const auto &attempt:query.attempts())check(attempt.stage_round>0,"Attempt missing Stage round");
            std::cout<<"PASS shared FIFO typed lineage repair with pending consumer peers and global reservations\n";
        }
        check(merge->tasks.size()==(loss?4u:2u) && std::find_if(graph.stages.begin(),graph.stages.end(),[&](const auto &s){return s.id==graph.result_stage;})->tasks.size()==(loss?4u:2u),
            "coalesced task count did not remain independent of physical buckets");
        verify_statistics(job,query);
    }
    std::cout << "PASS dataset 4-to-2 bucket reads, narrow projection, missing block recomputation and materialization generation\n";
    NetworkCoordinator retry(root/"retry",workers);
    first.stop(); // Real Worker dies after discovery, before first submission.
    verify(db,{a,b},retry.execute(lower_bound_plan(p,{{"orders",source}},4)),oracle);
    bool replaced=false;
    for(const auto &attempt:retry.attempts()) if(attempt.identity.attempt_id>0 && attempt.state=="selected") replaced=true;
    check(replaced,"v2 grouped aggregate did not replace dead Worker attempt");
    std::cout<<"PASS v2 multi-aggregate, grouped/global/hidden HAVING, NULL/empty, local/merge overflow and real Worker retry\n";
}

void run_concurrent_recovery(const fs::path &executable, const fs::path &root) {
    fs::create_directories(root);
    cspark::DuckDBExecutor db((root/"spill").string());
    const auto a=root/"a.parquet", b=root/"b.parquet";
    db.query("COPY (SELECT i%4::BIGINT user_id,i::BIGINT amount FROM range(32) t(i)) TO "+cspark::sql_string(a.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT i%4::BIGINT user_id,(i+1)::BIGINT amount FROM range(32) t(i)) TO "+cspark::sql_string(b.string())+" (FORMAT PARQUET)");
    Worker worker(executable,root/"worker");
    cspark::NetworkClient client(worker.endpoint);
    const auto instance=client.health();
    auto plan=cspark::legacy::aggregate_plan({a,b},1);
    auto source=plan.stages[0], sibling=plan.stages[0], sink=plan.stages[1];
    source.tasks={source.tasks[0]};
    sibling.id=2; sibling.tasks={sibling.tasks[1]}; sibling.tasks[0].id=0;
    sibling.legacy.local_sql="SELECT user_id, CAST(SUM(amount) AS DECIMAL(38,0)) AS partial_sum FROM input "
        "WHERE (SELECT SUM(SIN(i::DOUBLE)) FROM range(200000000) t(i)) IS NOT NULL GROUP BY user_id";
    cspark::PlanStage middle;
    middle.id=1; middle.operation=cspark::TaskOperation::ScanProject;
    middle.legacy.input_schema=middle.legacy.output_schema=cspark::partial_sum_schema(); middle.legacy.local_sql="SELECT * FROM input";
    cspark::PlanTask task;task.id=0;task.inputs={{{},cspark::ProducerPartition{0,0,0}}};middle.tasks={task};
    sink.id=3;sink.tasks[0].inputs={{{},cspark::ProducerPartition{1,0,0}},{{},cspark::ProducerPartition{2,0,0}}};
    plan.stages={source,middle,sibling,sink};plan.result_stage=3;
    cspark::ClusterRegistry registry(3600000);cspark::FifoTaskQueue fifo;
    registry.register_worker(client.inventory(instance).worker_id,instance,worker.endpoint);
    const auto ticket=fifo.admit("concurrent-repair");
    auto hooks=fifo.scheduling(ticket,registry.scheduling());const auto place=hooks.place;
    bool removed=false, repair_started=false, repair_completed=false;
    const auto job=root/"query";
    hooks.place=[&](const auto &candidates,size_t start,const cspark::TaskIdentity &id) {
        auto assigned=place(candidates,start,id);
        if(!assigned)return assigned;
        if(id.stage_id==1 && id.attempt_id==0 && !removed) {
            const auto key=cspark::remote_task_key({id.query_id,0,0,0});
            check(fs::remove(worker.root/("session-"+instance)/"tasks"/key/"output/part-0.parquet"),"cannot remove concurrent producer output");
            check(!fs::exists(job/"mirror"),"concurrent shuffle created Master mirror");
            removed=true;
        }
        if((id.stage_id==0 || id.stage_id==1) && id.attempt_id==1) {
            check(client.status(instance,{id.query_id,2,0,0}).state=="running","input repair waited for unrelated sibling to finish");
            if(id.stage_id==0)repair_started=true;
            else {
                check(fs::is_regular_file(job/"tasks"/(cspark::task_name({id.query_id,0,0,1})+".selected")),"producer repair was not selected before downstream retry");
                repair_completed=true;
            }
        }
        return assigned;
    };
    cspark::NetworkCoordinator query(job,{}, {},hooks);
    verify(db,{a,b},query.execute(plan));
    check(removed && repair_started && repair_completed,"concurrent real Worker repair was not exercised");
    std::map<uint32_t,size_t> attempts;
    for(const auto &attempt:query.attempts())++attempts[attempt.identity.stage_id];
    check(attempts[0]==2 && attempts[1]==2 && attempts[2]==1 && attempts[3]==1,"concurrent repair reran an unrelated branch");
    verify_statistics(job,query.query_id());
    fifo.close(ticket);
    std::cout<<"PASS real Worker producer repair completes while unrelated sibling remains running\n";
}

// Use the public framing here so an old peer can be emulated independently.
std::string test_frame(int fd, uint8_t command, const std::string &payload) {
    unsigned char bytes[13] = {'C', 'S', 'P', '1', command};
    for (int i = 0; i < 8; ++i) bytes[5+i] = static_cast<unsigned char>(uint64_t(payload.size()) >> (56-i*8));
    auto transfer = [&](void *data, size_t size, bool sending) {
        auto cursor = static_cast<char *>(data);
        while (size) {
            const auto n = sending ? send(fd, cursor, size, 0) : recv(fd, cursor, size, 0);
            if (n < 0 && errno == EINTR) continue;
            check(n > 0, "test frame transfer failed");
            cursor += n; size -= static_cast<size_t>(n);
        }
    };
    transfer(bytes, sizeof(bytes), true);
    auto text = payload; transfer(text.data(), text.size(), true);
    transfer(bytes, sizeof(bytes), false);
    check(bytes[4] == 0, "test frame rejected");
    uint64_t size = 0;
    for (int i = 0; i < 8; ++i) size = (size << 8) | bytes[5+i];
    check(size < 4096, "test reply too large");
    text.resize(size); transfer(text.data(), text.size(), false); return text;
}
void run_legacy_rpc() {
    const int listener = socket(AF_INET, SOCK_STREAM, 0);
    check(listener >= 0, "legacy listener failed");
    struct Close { int fd; ~Close() { close(fd); } } cleanup{listener};
    sockaddr_in address{}; address.sin_family = AF_INET; address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    check(bind(listener, reinterpret_cast<sockaddr *>(&address), sizeof(address)) == 0 &&
          listen(listener, 2) == 0, "legacy bind failed");
    socklen_t length = sizeof(address); getsockname(listener, reinterpret_cast<sockaddr *>(&address), &length);
    auto peer = std::async(std::launch::async, [&] {
        std::vector<uint8_t> commands;
        for (int i = 0; i < 2; ++i) {
            pollfd event{listener, POLLIN, 0};
            check(poll(&event, 1, 2000) == 1, "legacy accept timed out");
            const int fd = accept(listener, nullptr, nullptr); check(fd >= 0, "legacy accept failed");
            Close connection{fd}; timeval timeout{2, 0};
            setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
            unsigned char header[13];
            check(recv(fd, header, sizeof(header), MSG_WAITALL) == 13, "legacy header failed");
            commands.push_back(header[4]); uint64_t size = 0;
            for (int j = 0; j < 8; ++j) size = (size << 8) | header[5+j];
            check(size < 4096, "legacy payload too large");
            std::string payload(size, '\0');
            check(recv(fd, payload.data(), size, MSG_WAITALL) == static_cast<ssize_t>(size), "legacy payload failed");
            const std::string reply = i == 0 ? "old-session" : "legacy-ok";
            header[4] = 0;
            for (int j = 0; j < 8; ++j) header[5+j] = static_cast<unsigned char>(uint64_t(reply.size()) >> (56-j*8));
            std::string frame(reinterpret_cast<char *>(header), 13); frame += reply;
            check(send(fd, frame.data(), frame.size(), 0) == static_cast<ssize_t>(frame.size()), "legacy reply failed");
        }
        check(commands == std::vector<uint8_t>({1, 6}), "legacy fallback replayed user request");
    });
    cspark::RpcClient client({"127.0.0.1", ntohs(address.sin_port)}, 1000);
    check(client.service("once") == "legacy-ok", "legacy peer fallback failed"); peer.get();
}

void run_rpc_reuse(const fs::path &root) {
    std::atomic<int> calls{0};
    cspark::NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root / "reuse",
        [&](const std::string &payload) -> std::string {
            ++calls;
            if (payload == "drop") throw cspark::NetworkError("lost reply");
            if (payload == "error") throw std::runtime_error("application error");
            return payload;
        });
    server.start();
    cspark::RpcClient client(server.endpoint(), 500);
    // Exceeds Darwin's entire ephemeral port range. One-shot RPC exhausted it
    // around request 16138; this also checks every reply is fully consumed.
    for (int i = 0; i < 20000; ++i)
        check(client.health() == server.incarnation(), "reused health mismatch");
    rejects([&] { client.service("error"); }, "application error");
    check(client.service("ok") == "ok", "application error corrupted stream");
    rejects([&] { client.service("drop"); }, "lost reply");
    check(calls == 3, "user request was replayed after lost reply");
    check(client.health() == server.incarnation(), "broken stream was reused");
    const auto file = root / "payload";
    { std::ofstream out(file); out << "payload"; }
    server.publish("payload", file);
    client.download("payload", 7, root / "downloaded");
    check(client.health() == server.incarnation() && client.stats().files_sent == 1,
          "file reply did not preserve frame alignment");
    struct Sockets { std::vector<int> fds; ~Sockets() { for (int fd : fds) close(fd); } } sockets;
    // Idle connections must not occupy all six RPC workers.
    for (int i = 0; i < 8; ++i) {
        const int fd = socket(AF_INET, SOCK_STREAM, 0); check(fd >= 0, "test socket failed");
        sockets.fds.push_back(fd);
        timeval timeout{1, 0}; setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
        sockaddr_in address{}; address.sin_family = AF_INET; address.sin_port = htons(server.endpoint().port);
        inet_pton(AF_INET, "127.0.0.1", &address.sin_addr);
        check(connect(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) == 0, "test connect failed");
        check(test_frame(fd, 1, "CSPARK_RPC_REUSE 1") == "CSPARK_RPC_REUSE 1", "reuse negotiation failed");
    }
    check(client.health() == server.incarnation(), "idle streams blocked RPC workers");
    std::cout << "PASS persistent RPC stress, idle multiplexing, errors, no replay and file framing\n";
}

void run_lifecycle(const fs::path &root) {
    run_legacy_rpc();
    run_rpc_reuse(root);
    // Exercise both RPC and task waiters, including stop immediately after
    // thread creation and after a completed request. CTest bounds any hang.
    for (int i = 0; i < 40; ++i) {
        const auto exercise = [&](auto &server) {
            server.start();
            if (i % 4 >= 2)
                check(cspark::RpcClient(server.endpoint(), 3000).health() == server.incarnation(),
                      "lifecycle server health mismatch");
        };
        if (i % 2 == 0) {
            cspark::WorkerServer server({"127.0.0.1", 0}, "127.0.0.1", root / ("lifecycle-" + std::to_string(i)));
            exercise(server);
        } else {
            cspark::NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root / ("lifecycle-" + std::to_string(i)));
            exercise(server);
        }
    }
}

}

void run_memory_state(const fs::path &root) {
    cspark::DuckDBExecutor db((root/"fixture-spill").string());
    const auto source=root/"input.parquet";
    db.query("COPY (SELECT i::BIGINT user_id, i::BIGINT amount FROM range(100) t(i)) TO "+cspark::sql_string(source.string())+" (FORMAT PARQUET)");
    cspark::WorkerServer server({"127.0.0.1",0},"127.0.0.1",root/"worker");server.start();
    cspark::NetworkCoordinator query(root/"query",{server.endpoint()});
    const auto output=query.aggregate({source},"",4);
    int64_t value=0;db.query("SELECT SUM(total)::BIGINT FROM read_parquet("+cspark::sql_string(output.string())+")",[&](duckdb_data_chunk chunk){value=*static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)));return true;});
    check(value==4950 && !query.attempts().empty(),"memory query lost result or task state");
    check(!query.request_cancel(),"late cancellation overwrote successful publication");
    for(const auto &entry:fs::recursive_directory_iterator(root/"query")) {
        const auto name=entry.path().filename().string(),ext=entry.path().extension().string();
        check(ext!=".reservation" && ext!=".remote" && ext!=".selected" && name!="execution.context" && name!="stage-rounds" && name!="coordinator.lock","memory query persisted recovery state");
    }
    cspark::NetworkCoordinator failed(root/"failed",{server.endpoint()});
    rejects([&]{failed.aggregate({root/"missing.parquet"});},"missing input");
    check(!fs::exists(root/"failed/query.failed") && !fs::exists(root/"failed/tasks"),"failed query wrote recovery authority");
    check(!failed.request_cancel(true),"pre-commit cancellation overwrote failed execution");
    cspark::NetworkServer depot({"127.0.0.1",0},"127.0.0.1",root/"replay-source");
    depot.publish("source",source);depot.start();
    const auto request=simple_task("dispatch-replay",{depot.endpoint(),"source",fs::file_size(source),{},{},cspark::InputOrigin::Unknown});
    cspark::NetworkClient client(server.endpoint());const auto session=client.health();
    drop_submit_reply(server.endpoint(),session,request);
    client.submit(session,request);
    const auto deadline=std::chrono::steady_clock::now()+10s;
    do {
        const auto status=client.status(session,request.spec.identity);
        if(status.state=="succeeded") {check(status.executions==1,"lost reply executed same Attempt twice");break;}
        check(status.state!="failed" && std::chrono::steady_clock::now()<deadline,"lost reply task failed/timed out");
        std::this_thread::sleep_for(5ms);
    } while(true);
    check(client.close_query(session,"dispatch-replay"),"replayed query did not close");
    std::cout<<"PASS memory-only outcomes, lost submit reply deduplication and no restart state\n";
}
int main(int argc, char **argv) {
    const auto root = fs::temp_directory_path() / ("cspark network 'quoted'-" + std::to_string(getpid()));
    try {
        if (argc == 3 && std::string(argv[1]) == "--memory") {check(fs::create_directory(root),"fresh memory directory required");run_memory_state(root);fs::remove_all(root);return 0;}
        if (argc == 3 && std::string(argv[1]) == "--lifecycle") {
            check(fs::create_directory(root), "fresh lifecycle test directory required");
            run_lifecycle(root); fs::remove_all(root); return 0;
        }
        if (argc == 3 && std::string(argv[1]) == "--execution") {
            check(fs::create_directory(root), "fresh execution test directory required");
            run(fs::canonical(argv[2]), root, fs::canonical(argv[0]), true, -2);
            fs::remove_all(root); return 0;
        }
        if (argc == 4 && std::string(argv[1]) == "--coordinator-recovery") {
            const std::string scenario = argv[2];
            check(scenario.size() == 1 && scenario[0] >= '0' && scenario[0] <= '5',
                  "coordinator recovery scenario must be 0..5");
            check(fs::create_directory(root), "fresh coordinator recovery test directory required");
            run(fs::canonical(argv[3]), root, fs::canonical(argv[0]), false, scenario[0] - '0');
            fs::remove_all(root); return 0;
        }
        if (argc == 3 && std::string(argv[1]) == "--dag-recovery") {
            check(fs::create_directory(root), "fresh recovery test directory required");
            run_concurrent_recovery(fs::canonical(argv[2]),root/"concurrent-repair"); fs::remove_all(root); return 0;
        }
        if (argc == 3 && std::string(argv[1]) == "--aggregate-v2") {
            check(fs::create_directory(root), "fresh aggregate test directory required");
            run_aggregation_v2(fs::canonical(argv[2]),root); fs::remove_all(root); return 0;
        }
        if (argc == 3 && std::string(argv[1]) == "--bound-plan") {
            check(fs::create_directory(root), "fresh bound test directory required");
            run_bound_contract(fs::canonical(argv[2]),root); fs::remove_all(root); return 0;
        }
        if (argc == 4 && std::string(argv[1]) == "--consumer-state") {
            cspark::NetworkClient client(cspark::Endpoint::parse(argv[2]));
            std::cout << client.status(client.health(), {argv[3], 1, 0, 0}).state << '\n';
            return 0;
        }
        if ((argc == 5 || argc == 6) && (std::string(argv[1]) == "--resume-fixture" || std::string(argv[1]) == "--resume-fixture-budget" || std::string(argv[1]) == "--resume-table-fixture")) {
            auto plan = cspark::legacy::aggregate_plan({argv[3]}, 2);
            // A larger real computation leaves time to observe and stop an
            // external Worker; no delay/fault behavior is added to production.
            const std::string iterations = argc == 6 ? "1000000000" : "100000000";
            plan.stages.back().legacy.local_sql = "SELECT user_id, CAST(SUM(partial_sum) AS DECIMAL(38,0)) AS total FROM input "
                "WHERE (SELECT SUM(SIN(i::DOUBLE)) FROM range(" + iterations + ") t(i)) IS NOT NULL GROUP BY user_id";
            cspark::NetworkOptions settings;
            if (argc == 6) settings.advertise_host = argv[5];
            if (std::string(argv[1]) == "--resume-fixture-budget") settings.max_attempts = 2;
            cspark::NetworkCoordinator coordinator(argv[2], {cspark::Endpoint::parse(argv[4])}, settings);
            if (std::string(argv[1]) == "--resume-table-fixture") {
                plan.stages.back().operation = cspark::TaskOperation::WriteTable;
                coordinator.execute_table(plan);
            } else coordinator.execute(plan);
            return 0;
        }
        check(argc == 2 && fs::create_directory(root), "expected executable and fresh test directory");
        run_lifecycle(root);
        run_concurrent_recovery(fs::canonical(argv[1]),root/"concurrent-repair");
        run(fs::canonical(argv[1]), root, fs::canonical(argv[0]));
    } catch (const std::exception &error) {
        std::cerr << error.what() << "\nArtifacts: " << root << '\n';
        return 1;
    }
    fs::remove_all(root);
    return 0;
}
