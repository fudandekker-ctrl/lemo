#include "gtest_runner.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/executor/native_plan.hpp"
#include <duckdb/planner/logical_operator.hpp>
#include <duckdb.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/main/http/http_transport_manager.hpp>
#include <duckdb/main/http/http_retry_budget.hpp>
#include <duckdb/common/exception.hpp>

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
void http_cancellation_contracts() {
    duckdb::DuckDB database(nullptr);
    duckdb::Connection cancelled(database), survivor(database), auxiliary(database);
    cancelled.BeginTransaction(); survivor.BeginTransaction(); auxiliary.BeginTransaction();
    auto permanent = std::make_shared<std::atomic<bool>>(false);
    duckdb::HTTPTransportManager::SetInterruptFlag(*cancelled.context, permanent);
    duckdb::HTTPTransportManager::SetInterruptOwner(*auxiliary.context, *cancelled.context);
    auto &manager = duckdb::DBConfig::GetConfig(*cancelled.context).GetHTTPTransportManager();
    auto a = manager.CreateSession(*cancelled.context, "http://localhost/fixture");
    auto b = manager.CreateSession(*survivor.context, "http://localhost/fixture");
    auto child = manager.CreateSession(*auxiliary.context, "http://localhost/fixture");
    auto unbound = manager.CreateSession(*database.instance, "http://localhost/fixture");
    duckdb::Connection nested(database);
    nested.BeginTransaction();
    duckdb::HTTPTransportManager::SetInterruptOwner(*nested.context, *auxiliary.context);
    auto grandchild = manager.CreateSession(*nested.context, "http://localhost/fixture");
    bool rebind_rejected = false;
    try { duckdb::HTTPTransportManager::SetInterruptOwner(*auxiliary.context, *survivor.context); }
    catch (const duckdb::InvalidInputException &) { rebind_rejected = true; }
    require(rebind_rejected, "auxiliary HTTP cancellation owner was silently replaced");
    require(!a.Parameters().IsInterrupted() && !child.Parameters().IsInterrupted() && !b.Parameters().IsInterrupted(), "fresh HTTP session interrupted");
    a.Parameters().retry_wait_ms = 10000;
    duckdb::HTTPRetryBudget budget(a.Parameters());
    std::promise<void> entered;
    auto ready = entered.get_future();
    unsigned attempts = 0;
    bool backoff_entered = false;
    auto retry = std::async(std::launch::async, [&] {
        try {
            budget.RunInterruptible([&] {
                ++attempts;
                return duckdb::HTTPRetryDecision::Throttled("10");
            }, [&] {
                a.Parameters().CheckInterrupt();
                if (!backoff_entered && budget.RetriesUsed() == 1) {
                    backoff_entered = true;
                    entered.set_value();
                }
            });
        } catch (const duckdb::InterruptException &) { return true; }
        return false;
    });
    ready.wait();
    cancelled.Interrupt();
    const bool prompt = retry.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
    const bool interrupted = retry.get();
    require(prompt && interrupted && attempts == 1 && budget.RetriesUsed() == 1,
            "HTTP retry cancellation waited for backoff or dispatched another attempt");
    require(a.Parameters().IsInterrupted() && child.Parameters().IsInterrupted() && grandchild.Parameters().IsInterrupted() && !b.Parameters().IsInterrupted() && !unbound.Parameters().IsInterrupted(),
            "HTTP cancellation crossed Connection/session boundary");
    cancelled.context->ClearInterrupt(); auxiliary.context->ClearInterrupt(); nested.context->ClearInterrupt();
    permanent->store(true);
    require(a.Parameters().IsInterrupted() && child.Parameters().IsInterrupted() && grandchild.Parameters().IsInterrupted() &&
            !b.Parameters().IsInterrupted(), "clearing engine interrupt erased permanent Task stop");
    permanent.reset();
    require(a.Parameters().IsInterrupted(), "expired permanent stop owner allowed a request");
    // Moving a Session must retain its cancellation owner.
    auto moved = std::move(a);
    require(moved.Parameters().IsInterrupted(), "moved HTTP session lost cancellation");
    auto temporary = std::make_unique<duckdb::Connection>(database);
    temporary->BeginTransaction();
    auto expired = manager.CreateSession(*temporary->context, "http://localhost/fixture");
    temporary.reset();
    require(expired.Parameters().IsInterrupted(), "expired HTTP context allowed another request");
    duckdb::Connection orphan(database);
    orphan.BeginTransaction();
    auto owner = std::make_unique<duckdb::Connection>(database);
    owner->BeginTransaction();
    duckdb::HTTPTransportManager::SetInterruptOwner(*orphan.context, *owner->context);
    auto orphan_session = manager.CreateSession(*orphan.context, "http://localhost/fixture");
    owner.reset();
    require(orphan_session.Parameters().IsInterrupted(), "expired task owner allowed auxiliary HTTP request");
    require(!survivor.Query("SELECT 42")->HasError(), "cancelled HTTP task damaged shared database");
}
void permanent_stop_during_binding(const std::filesystem::path &root) {
    lemo::DuckDBExecutor executor(root.string());
    std::promise<void> entered, resume;
    auto ready = entered.get_future(), proceed = resume.get_future();
    bool observed = false;
    lemo::DuckDBPlan plan{[&](duckdb::Connection &connection) -> duckdb::unique_ptr<duckdb::LogicalOperator> {
        connection.BeginTransaction();
        auto &manager = duckdb::DBConfig::GetConfig(*connection.context).GetHTTPTransportManager();
        auto session = manager.CreateSession(*connection.context, "http://localhost/fixture");
        connection.context->SuppressInterrupts();
        entered.set_value(); proceed.wait();
        // Pinned transaction/query entry points may clear the engine flag.
        // The existing Executor's permanent stop must remain authoritative.
        connection.context->ClearInterrupt();
        observed = session.Parameters().IsInterrupted();
        session.Parameters().CheckInterrupt();
        throw std::runtime_error("stopped Task started another HTTP request");
    }};
    auto pending = std::async(std::launch::async, [&] {
        try { executor.query(plan); } catch (const lemo::Cancelled &) { return true; }
        return false;
    });
    require(ready.wait_for(std::chrono::seconds(2)) == std::future_status::ready, "native binding did not enter cancellation fixture");
    executor.request_stop(); resume.set_value();
    require(pending.get() && observed, "native binding lost stop across suppressed/reset engine interrupt");
}
}

static int run_contract() {
    const auto temp = std::filesystem::temp_directory_path() / ("lemo-executor-" + std::to_string(getpid()));
    try {
        http_cancellation_contracts();
        permanent_stop_during_binding(temp / "permanent-bind");
        lemo::DuckDBExecutor executor(temp.string());
        lemo::configure_httpfs(executor);
        require(executor.query("SELECT extension_name FROM duckdb_extensions() WHERE extension_name='httpfs' "
                               "AND loaded AND install_mode='STATICALLY_LINKED'").rows == 1,
                "cancellation-aware httpfs was not statically linked");
        require(executor.query("SELECT 1 WHERE NOT current_setting('allow_unsigned_extensions')").rows == 1,
                "httpfs initialization disabled extension signature checks");
        auto settings = [](lemo::DuckDBExecutor &db, uint64_t threads, uint64_t bytes) {
            return db.query("SELECT 1 WHERE current_setting('threads') = " + std::to_string(threads) +
                " AND current_setting('memory_limit') = format_bytes(" + std::to_string(bytes) + ")").rows == 1;
        };
        require(settings(executor, 2, 256000000), "default resource settings changed");
        {
            lemo::DuckDBExecutor first((temp / "first").string(), {1, 64000000});
            lemo::DuckDBExecutor second((temp / "second").string(), {3, 96000000});
            require(settings(first, 1, 64000000) && settings(second, 3, 96000000), "explicit settings not independent");
            first.query("SET threads=2");
            require(settings(second, 3, 96000000), "instance configuration leaked");
        }
        for (const auto resources : {lemo::ExecutorResources{0, 1}, {1, 0},
                                     {uint64_t(INT32_MAX) + 1, 1}, {1, uint64_t(INT64_MAX) + 1},
                                     {UINT64_MAX, UINT64_MAX}, {1, 64000000, uint64_t(INT64_MAX) + 1}}) {
            bool rejected = false;
            try { lemo::DuckDBExecutor invalid((temp / "invalid").string(), resources); }
            catch (const std::invalid_argument &) { rejected = true; }
            require(rejected, "invalid resource configuration accepted");
        }
        {
            lemo::DuckDBExecutor small((temp / "small").string(), {1, 1000000});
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
        catch (const lemo::DuckDBQueryError &error) {
            failed = error.phase() == lemo::DuckDBQueryPhase::Prepare && !error.type() &&
                     std::string(error.what()).find("missing_column") != std::string::npos;
        }
        require(failed, "binding failure did not propagate");

        failed = false;
        try {
            executor.query("SELECT CAST(CASE WHEN i=900000 THEN 'bad' ELSE '1' END AS BIGINT) FROM range(1000000) t(i)");
        } catch (const lemo::DuckDBQueryError &error) {
            failed = error.phase() == lemo::DuckDBQueryPhase::Fetch &&
                     error.type() == DUCKDB_ERROR_CONVERSION;
        }
        require(failed, "execution/fetch failure did not propagate");

        bool cancelled = false;
        try { executor.query("SELECT * FROM range(100000)", [](duckdb_data_chunk) { return false; }); }
        catch (const lemo::Cancelled &) { cancelled = true; }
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
            } catch (const lemo::Cancelled &) { return true; }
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
        auto shared = std::make_shared<lemo::DuckDBInstance>((temp / "unwind").string(),
            lemo::ExecutorResources{4, 512000000});
        for (int attempt = 0; attempt < 100; ++attempt) {
            bool interrupted = false;
            try {
                lemo::DuckDBExecutor local(shared);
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
            } catch (const lemo::Cancelled &) { interrupted = true; }
            require(interrupted, "unwind query was not cancelled");
            lemo::DuckDBExecutor healthy(shared);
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
            try { executor.query("SELECT 42"); } catch (const lemo::Cancelled &) { cancelled = true; }
            require(cancelled, "permanent stop was reset by a new statement");
        }
        require(lemo::sql_string("a'b") == "'a''b'", "SQL path escaping failed");
        std::cout << "PASS batches, empty input, errors, callback cleanup, cancellation; DuckDB "
                  << lemo::DuckDBExecutor::version() << '\n';
    } catch (const std::exception &error) {
        ADD_FAILURE() << error.what() << '\n';
        return 1;
    }
    std::filesystem::remove_all(temp);
    return 0;
    return 0;
}

TEST(Executor, ComputeCancellationAndBackgroundResourceDrain) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
