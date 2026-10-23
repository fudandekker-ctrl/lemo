#include "cspark/executor/executor.hpp"

#include <chrono>
#include <filesystem>
#include <future>
#include <iostream>
#include <thread>
#include <unistd.h>

namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}
}

int main() {
    const auto temp = std::filesystem::temp_directory_path() / ("cspark-executor-" + std::to_string(getpid()));
    try {
        cspark::DuckDBExecutor executor(temp.string());
        auto settings = [](cspark::DuckDBExecutor &db, uint64_t threads, uint64_t bytes) {
            return db.query("SELECT 1 WHERE current_setting('threads') = " + std::to_string(threads) +
                " AND current_setting('memory_limit') = format_bytes(" + std::to_string(bytes) + ")").rows == 1;
        };
        require(settings(executor, 2, 256000000), "default resource settings changed");
        {
            cspark::DuckDBExecutor first((temp / "first").string(), {1, 64000000});
            cspark::DuckDBExecutor second((temp / "second").string(), {3, 96000000});
            require(settings(first, 1, 64000000) && settings(second, 3, 96000000), "explicit settings not independent");
            first.query("SET threads=2");
            require(settings(second, 3, 96000000), "instance configuration leaked");
        }
        for (const auto resources : {cspark::ExecutorResources{0, 1}, {1, 0},
                                     {uint64_t(INT32_MAX) + 1, 1}, {1, uint64_t(INT64_MAX) + 1},
                                     {UINT64_MAX, UINT64_MAX}, {1, 64000000, uint64_t(INT64_MAX) + 1}}) {
            bool rejected = false;
            try { cspark::DuckDBExecutor invalid((temp / "invalid").string(), resources); }
            catch (const std::invalid_argument &) { rejected = true; }
            require(rejected, "invalid resource configuration accepted");
        }
        {
            cspark::DuckDBExecutor small((temp / "small").string(), {1, 1000000});
            bool rejected = false;
            try { small.query("SELECT i, count(*) FROM range(1000000) t(i) GROUP BY i"); }
            catch (const std::runtime_error &error) {
                rejected = std::string(error.what()).find("Out of Memory") != std::string::npos;
            }
            require(rejected, "low-memory query did not fail with memory exhaustion");
            require(small.query("SELECT 42").rows == 1, "low-memory instance unusable after failure");
        }
        uint64_t rows = 0;
        int64_t sum = 0;
        const auto stats = executor.query("SELECT i::BIGINT FROM range(10000) t(i)", [&](duckdb_data_chunk chunk) {
            auto values = static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0)));
            for (idx_t i = 0; i < duckdb_data_chunk_get_size(chunk); ++i) sum += values[i];
            rows += duckdb_data_chunk_get_size(chunk);
            return true;
        });
        require(rows == 10000 && stats.rows == rows && stats.batches > 1 && sum == 49995000,
                "batch iteration lost or duplicated data");
        require(executor.query("SELECT 1 WHERE false").rows == 0, "empty query returned rows");
        bool failed = false;
        try { executor.query("SELECT missing_column"); }
        catch (const cspark::DuckDBQueryError &error) {
            failed = error.phase() == cspark::DuckDBQueryPhase::Prepare && !error.type() &&
                     std::string(error.what()).find("missing_column") != std::string::npos;
        }
        require(failed, "binding failure did not propagate");

        failed = false;
        try {
            executor.query("SELECT CAST(CASE WHEN i=900000 THEN 'bad' ELSE '1' END AS BIGINT) FROM range(1000000) t(i)");
        } catch (const cspark::DuckDBQueryError &error) {
            failed = error.phase() == cspark::DuckDBQueryPhase::Fetch &&
                     error.type() == DUCKDB_ERROR_CONVERSION;
        }
        require(failed, "execution/fetch failure did not propagate");

        bool cancelled = false;
        try { executor.query("SELECT * FROM range(100000)", [](duckdb_data_chunk) { return false; }); }
        catch (const cspark::Cancelled &) { cancelled = true; }
        require(cancelled, "consumer cancellation did not propagate");

        failed = false;
        try {
            executor.query("SELECT * FROM range(10000)", [](duckdb_data_chunk) -> bool {
                throw std::runtime_error("consumer error");
            });
        } catch (const std::runtime_error &) { failed = true; }
        require(failed, "callback failure did not propagate");
        require(executor.query("SELECT 42").rows == 1, "executor unusable after error/cancel");

        // Keep cancelling until completion to avoid racing query startup. The expensive
        // aggregate produces no callback before finishing, so this tests compute cancellation.
        auto running = std::async(std::launch::async, [&] {
            try {
                executor.query("SELECT SUM(SIN(i::DOUBLE)) FROM range(1000000000000) t(i)");
                return false;
            } catch (const cspark::Cancelled &) { return true; }
        });
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (running.wait_for(std::chrono::milliseconds(2)) != std::future_status::ready) {
            executor.request_cancel();
            if (std::chrono::steady_clock::now() > deadline) {
                std::cerr << "compute cancellation deadline exceeded\n";
                std::_Exit(1);
            }
        }
        require(running.get(), "compute cancellation did not propagate");
        require(executor.query("SELECT 42").rows == 1, "executor unusable after compute cancellation");
        // Cancelled task-local connections can be destroyed while an exception
        // unwinds. Keep the database alive and verify all background tasks drain.
        auto shared = std::make_shared<cspark::DuckDBInstance>((temp / "unwind").string(),
            cspark::ExecutorResources{4, 512000000});
        for (int attempt = 0; attempt < 100; ++attempt) {
            bool interrupted = false;
            try {
                cspark::DuckDBExecutor local(shared);
                std::atomic<bool> done{false};
                std::thread interrupt([&] {
                    std::this_thread::sleep_for(std::chrono::milliseconds(3));
                    while (!done.load()) {
                        std::this_thread::sleep_for(std::chrono::milliseconds(1));
                        local.request_cancel();
                    }
                });
                try { local.query("SELECT SUM(sin(i)) FROM range(100000000) t(i)"); }
                catch (...) { done = true; interrupt.join(); throw; }
                done = true; interrupt.join();
            } catch (const cspark::Cancelled &) { interrupted = true; }
            require(interrupted, "unwind query was not cancelled");
            cspark::DuckDBExecutor healthy(shared);
            require(healthy.query("SELECT 1").rows == 1, "shared database failed after connection unwind");
        }
        int stops = 0;
        executor.set_stop_handler([&] { ++stops; });
        executor.request_stop();
        require(stops == 1, "permanent stop did not reach resource handler");
        executor.set_stop_handler([&] { stops += 10; });
        require(stops == 11, "late resource registration missed permanent stop");
        executor.set_stop_handler({});
        executor.request_stop();
        require(stops == 11, "detached resource handler was invoked");
        for (int i = 0; i < 2; ++i) {
            cancelled = false;
            try { executor.query("SELECT 42"); } catch (const cspark::Cancelled &) { cancelled = true; }
            require(cancelled, "permanent stop was reset by a new statement");
        }
        require(cspark::sql_string("a'b") == "'a''b'", "SQL path escaping failed");
        std::cout << "PASS batches, empty input, errors, callback cleanup, cancellation; DuckDB "
                  << cspark::DuckDBExecutor::version() << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    std::filesystem::remove_all(temp);
    return 0;
}
