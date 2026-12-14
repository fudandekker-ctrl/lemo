#pragma once

#include "shared_fixture_channel.hpp"
#include "lemo/common/async_log.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/worker/server.hpp"
#include <chrono>
#include <algorithm>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <regex>
#include <set>
#include <sstream>
#include <thread>
#include <fcntl.h>

namespace lemo::test {

class FixtureDirectory {
public:
    explicit FixtureDirectory(const char *prefix) {
        auto value = (std::filesystem::temp_directory_path() / (std::string(prefix) + "XXXXXX")).string();
        if (!mkdtemp(value.data())) throw std::runtime_error("cannot create shared IT directory");
        path = value;
    }
    ~FixtureDirectory() {
        if (!removed_) std::cerr << "Shared IT fixture retained: " << path << '\n';
    }
    void remove() {
        std::error_code error;
        std::filesystem::remove_all(path, error);
        if (error) throw std::runtime_error("cannot remove successful shared IT artifacts: " + error.message());
        removed_ = true;
    }
    std::filesystem::path path;
private:
    bool removed_ = false;
};

class FixtureDiagnostics {
public:
    explicit FixtureDiagnostics(const std::filesystem::path &path) {
        saved_ = fcntl(STDERR_FILENO, F_DUPFD_CLOEXEC, 0);
        if (saved_ < 0) throw std::runtime_error("cannot preserve shared fixture diagnostics");
        const int output = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
        if (output < 0) { ::close(saved_); throw std::runtime_error("cannot open shared case diagnostics"); }
        const int result = dup2(output, STDERR_FILENO);
        ::close(output);
        if (result < 0) { ::close(saved_); throw std::runtime_error("cannot capture shared case diagnostics"); }
    }
    ~FixtureDiagnostics() {
        if (saved_ >= 0) {
            try { drain_logging(); } catch (...) {}
            dup2(saved_, STDERR_FILENO); ::close(saved_);
        }
    }
    void finish() {
        drain_logging();
        std::cerr.flush();
        if (dup2(saved_, STDERR_FILENO) < 0) throw std::runtime_error("cannot restore shared fixture diagnostics");
        ::close(saved_); saved_ = -1;
    }
private:
    int saved_ = -1;
};

// Used by both the original fresh-process path and a run-local shared host.
class FixtureWorkers {
public:
    explicit FixtureWorkers(const std::filesystem::path &root)
        : first_({"127.0.0.1",0}, "127.0.0.1", root/"worker-a"),
          second_({"127.0.0.1",0}, "127.0.0.1", root/"worker-b") {
        first_.start(); second_.start();
    }
    std::vector<Endpoint> endpoints() const { return {first_.endpoint(), second_.endpoint()}; }
    void check_drained() const {
        for (const auto *worker : {&first_, &second_}) {
            const auto inventory = worker->inventory_value();
            const auto capacity = NetworkClient(worker->endpoint(), 3000).capacity(worker->incarnation());
            if (!inventory.active_attempts.empty() || inventory.retiring_attempts || capacity.running || capacity.queued)
                throw std::runtime_error("shared IT Worker has unfinished work");
        }
    }
    void confirm_query_close(const std::string &query) const {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        for (const auto *worker : {&first_, &second_}) {
            for (;;) {
                const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
                    deadline - std::chrono::steady_clock::now()).count();
                if (remaining <= 0)
                    throw std::runtime_error("shared IT query close deadline: " + query);
                NetworkClient client(worker->endpoint(), int(std::min<int64_t>(3000, remaining)));
                const bool closed = client.close_query(worker->incarnation(), query);
                if (std::chrono::steady_clock::now() >= deadline)
                    throw std::runtime_error("shared IT query close deadline: " + query);
                if (closed) break;
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
        }
    }
private:
    WorkerServer first_, second_;
};

class SharedWorkerFixture {
public:
    using Prepare = std::function<void(SharedWorkerFixture &)>;
    SharedWorkerFixture(const std::filesystem::path &root, const Prepare &prepare, bool with_workers = true)
        : inputs(root) {
        prepare(*this);
        baseline_ = fingerprint_inputs();
        if (with_workers) workers_ = std::make_unique<FixtureWorkers>(root);
    }
    std::vector<Endpoint> endpoints() const { if (!workers_) throw std::logic_error("data-only fixture has no Workers"); return workers_->endpoints(); }
    void check_clean() const {
        if (workers_) workers_->check_drained();
        if (fingerprint_inputs() != baseline_) throw std::runtime_error("shared IT immutable input changed");
    }
    void confirm_query_close(const std::string &query) const {
        if (!workers_) throw std::runtime_error("shared IT query has no owning Workers");
        workers_->confirm_query_close(query);
    }
    const std::filesystem::path inputs;
    // Only the serial fixture controller calls this accessor. Source-free
    // scenarios retain their own reference engine and never create this one.
    DuckDBExecutor &oracle() {
        if(!oracle_)oracle_=std::make_unique<DuckDBExecutor>((inputs/"oracle").string());
        return *oracle_;
    }
    void release_preparation_oracle() {
        if(workers_)throw std::logic_error("preparation engine can only be retired before Worker startup");
        oracle_.reset();
    }
private:
    std::map<std::string, std::pair<uint64_t,std::string>> fingerprint_inputs() const {
        std::map<std::string, std::pair<uint64_t,std::string>> files;
        for (const auto &entry : std::filesystem::directory_iterator(inputs)) {
            if (!entry.is_regular_file() || entry.path().extension() != ".parquet") continue;
            const auto fingerprint = fingerprint_local_file(entry.path());
            files.emplace(entry.path().filename().string(), std::make_pair(fingerprint.bytes, fingerprint.sha256));
        }
        return files;
    }
    std::unique_ptr<DuckDBExecutor> oracle_;
    std::map<std::string, std::pair<uint64_t,std::string>> baseline_;
    std::unique_ptr<FixtureWorkers> workers_;
};

using SharedWorkerCase = std::function<void(SharedWorkerFixture &, const std::filesystem::path &)>;

inline void serve_shared_worker_cases(const SharedWorkerFixture::Prepare &prepare,
        const std::map<std::string,SharedWorkerCase> &cases, bool with_workers = true) {
    const char *descriptor = std::getenv("LEMO_E2E_SHARED_FD");
    if (!descriptor) throw std::runtime_error("shared IT fixture requires its run-local owner");
    SharedFixtureChannel channel(std::stoi(descriptor));
    unsetenv("LEMO_E2E_SHARED_FD");
    FixtureDirectory inputs("lemo-shared-it-");
    channel.send("{\"status\": \"preparing\", \"root\": " + fixture_json_string(inputs.path.string()) + "}");
    {
        SharedWorkerFixture fixture(inputs.path, prepare, with_workers);
        fixture.check_clean();
        channel.send("{\"status\": \"ready\", \"root\": " + fixture_json_string(inputs.path.string()) + "}");
        for (;;) {
            const auto request = channel.receive();
            if (request == "{\"shutdown\": true}") { fixture.check_clean(); break; }
            auto selected = cases.end();
            for (auto item = cases.begin(); item != cases.end(); ++item)
                if (request == "{\"case\": " + fixture_json_string(item->first) + "}") { selected = item; break; }
            if (selected == cases.end()) throw std::invalid_argument("case is not approved for shared IT execution");
            const auto started = std::chrono::steady_clock::now();
            fixture.check_clean();
            std::set<std::string> draining_queries;
            FixtureDirectory work("lemo-shared-it-case-");
            std::cout << "SHARED_IT case=" << selected->first << " root=" << work.path << std::endl;
            FixtureDiagnostics diagnostics(work.path/"case-diagnostics.log");
            const auto prepared = std::chrono::steady_clock::now();
            selected->second(fixture, work.path);
            const auto executed = std::chrono::steady_clock::now();
            diagnostics.finish();
            for (const auto &entry : std::filesystem::recursive_directory_iterator(work.path)) {
                if (!entry.is_regular_file() || entry.path().extension() != ".log") continue;
                std::ifstream file(entry.path());
                if (!file) throw std::runtime_error("shared IT cleanup diagnostics are unreadable");
                const std::string text((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
                if (text.find("cleanup_failed") != std::string::npos ||
                    text.find("_unconfirmed") != std::string::npos ||
                    text.find("\"state\":\"unconfirmed\"") != std::string::npos)
                    throw std::runtime_error("shared IT query cleanup is unconfirmed");
                std::istringstream records(text);
                for (std::string line; std::getline(records, line);) {
                    if (line.find("\"event\":\"worker_query_close\"") == std::string::npos ||
                        line.find("\"state\":\"draining\"") == std::string::npos) continue;
                    std::smatch match;
                    if (!std::regex_search(line, match, std::regex("\"query_id\":\"([^\"]+)\"")))
                        throw std::runtime_error("shared IT draining query identity is missing");
                    draining_queries.insert(match[1].str());
                }
            }
            // Data-only cases own their Workers inside the case callback; returning
            // has already joined their destructors. Only persistent fixture Workers
            // need an additional close acknowledgement before reuse.
            for (const auto &query : draining_queries) {
                if (!with_workers) continue;
                fixture.confirm_query_close(query);
                std::cout << "SHARED_IT query_close_confirmed query=" << query << std::endl;
            }
            fixture.check_clean();
            work.remove();
            const auto finished = std::chrono::steady_clock::now();
            auto seconds = [](auto begin, auto end) { return std::chrono::duration<double>(end - begin).count(); };
            channel.send("{\"case\": " + fixture_json_string(selected->first) +
                ", \"status\": \"passed\", \"seconds_by_phase\": {\"case_preparation\": " + std::to_string(seconds(started, prepared)) +
                ", \"case_execution\": " + std::to_string(seconds(prepared, executed)) +
                ", \"case_cleanup\": " + std::to_string(seconds(executed, finished)) + "}}");
        }
    }
    inputs.remove();
}

} // namespace lemo::test
