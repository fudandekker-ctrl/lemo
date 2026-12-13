#include "gtest_runner.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/executor/native_plan.hpp"
#include <duckdb/planner/logical_operator.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/parser/parser.hpp>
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
#include <cstdlib>
#include <exception>
#include <vector>

namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}
struct ExecutorDirectory {
    std::filesystem::path path;
    ExecutorDirectory() {
        auto pattern=(std::filesystem::temp_directory_path()/"lemo-executor-XXXXXX").string();
        std::vector<char> name(pattern.begin(),pattern.end());name.push_back('\0');
        const auto *created=::mkdtemp(name.data());
        if(!created)throw std::runtime_error("cannot create executor fixture");
        path=created;
    }
    ~ExecutorDirectory() {
        if(std::uncaught_exceptions() || ::testing::Test::HasFailure()) {
            std::cerr<<"retained executor fixture: "<<path<<'\n';return;
        }
        std::error_code error;std::filesystem::remove_all(path,error);
        if(error)ADD_FAILURE()<<"cannot remove executor fixture "<<path<<": "<<error.message();
    }
};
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
    struct InterruptOnExit {duckdb::Connection &connection;~InterruptOnExit(){connection.Interrupt();}} interrupt{cancelled};
    require(ready.wait_for(std::chrono::seconds(2))==std::future_status::ready,"HTTP retry did not enter its backoff");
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
    struct ResumeOnExit {
        std::promise<void> &resume;lemo::DuckDBExecutor &executor;bool released=false;
        void open(){if(!released){resume.set_value();released=true;}}
        ~ResumeOnExit(){executor.request_stop();open();}
    } resume_guard{resume,executor};
    require(ready.wait_for(std::chrono::seconds(2)) == std::future_status::ready, "native binding did not enter cancellation fixture");
    executor.request_stop(); resume_guard.open();
    require(pending.get() && observed, "native binding lost stop across suppressed/reset engine interrupt");
}
}

static int run_contract() {
    try {
        ExecutorDirectory directory;const auto &temp=directory.path;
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
    return 0;
}

TEST(Executor, HttpCancellationOwnershipAndBackoff) {
    EXPECT_NO_THROW(http_cancellation_contracts());
}

TEST(Executor, PermanentStopDuringBinding) {
    ExecutorDirectory directory;
    EXPECT_NO_THROW(permanent_stop_during_binding(directory.path/"permanent-bind"));
}

TEST(Executor, ComputeCancellationAndBackgroundResourceDrain) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

namespace {
class ExecutorLifecycle : public ::testing::Test {
protected:
    void SetUp() override {
        auto pattern = (std::filesystem::temp_directory_path() / "lemo-executor-ut-XXXXXX").string();
        const auto created = mkdtemp(pattern.data());
        ASSERT_NE(created, nullptr);
        directory_ = created;
        executor_ = std::make_shared<lemo::DuckDBExecutor>((directory_ / "spill").string());
    }
    void TearDown() override {
        executor_.reset();
        std::error_code error;
        if(directory_.empty())return;
        if(HasFailure()){std::cerr<<"retained executor lifecycle fixture: "<<directory_<<'\n';return;}
        std::filesystem::remove_all(directory_, error);
        EXPECT_FALSE(error)<<"cannot remove executor lifecycle fixture "<<directory_<<": "<<error.message();
    }
    static lemo::DuckDBPlan plan(const std::string &sql = "SELECT i::BIGINT FROM range(9000) t(i) ORDER BY i") {
        // SQL constructs fixture input; the production entry consumes a bound native tree.
        return {[sql](duckdb::Connection &connection) {
            duckdb::Parser parser(*connection.context);
            parser.ParseQuery(sql);
            duckdb::unique_ptr<duckdb::LogicalOperator> root;
            connection.context->RunFunctionInTransaction([&] {
                auto binder = duckdb::Binder::CreateBinder(*connection.context);
                root = binder->Bind(*parser.statements.at(0)).plan;
            });
            return root;
        }};
    }
    void expect_reusable() {
        int64_t value = 0;
        const auto stats = executor_->query("SELECT 42::BIGINT", [&](duckdb_data_chunk chunk) {
            value = reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0, 0).GetValue<int64_t>();
            return true;
        });
        EXPECT_EQ(value, 42);
        EXPECT_EQ(stats.rows, 1u);
    }
    std::filesystem::path directory_;
    std::shared_ptr<lemo::DuckDBExecutor> executor_;
};

TEST_F(ExecutorLifecycle, InvalidPlansReleaseQueryGuard) {
    EXPECT_THROW(lemo::NativeQueryStream::open(executor_, {}), std::invalid_argument);
    for (bool null_statement : {false, true}) {
        auto invalid = null_statement ? plan() : lemo::DuckDBPlan{
            [](duckdb::Connection &) { return duckdb::unique_ptr<duckdb::LogicalOperator>{}; }};
        if (null_statement) invalid.statement = [](duckdb::Connection &,
                duckdb::unique_ptr<duckdb::LogicalOperator>) {
            return duckdb::unique_ptr<duckdb::SQLStatement>{};
        };
        try {
            auto stream = lemo::NativeQueryStream::open(executor_, invalid);
            FAIL() << "invalid native plan accepted";
        } catch (const lemo::DuckDBQueryError &error) {
            EXPECT_EQ(error.phase(), lemo::DuckDBQueryPhase::Prepare);
            EXPECT_FALSE(error.type().has_value());
            EXPECT_EQ(std::string(error.what()), null_statement ?
                "missing native write statement" : "native plan binder returned no root");
        }
        expect_reusable();
    }
}

TEST_F(ExecutorLifecycle, RejectedSecondCursorLeavesFirstUsable) {
    auto first = lemo::NativeQueryStream::open(executor_, plan());
    EXPECT_THROW(lemo::NativeQueryStream::open(executor_, plan()), std::logic_error);
    EXPECT_THROW(executor_->query("SELECT 0"), std::logic_error);
    int64_t next = 0;
    while (auto chunk = first->fetch()) {
        for (duckdb::idx_t row = 0; row < chunk->size(); ++row)
            ASSERT_EQ(chunk->GetValue(0, row).GetValue<int64_t>(), next++);
    }
    EXPECT_EQ(next, 9000);
    EXPECT_EQ(first->stats().rows, 9000u);
    expect_reusable();
}

TEST_F(ExecutorLifecycle, CloseBeforeFetchIsIdempotentAndDoesNotCountRows) {
    auto stream = lemo::NativeQueryStream::open(executor_, plan());
    stream->close();
    stream->close();
    EXPECT_FALSE(stream->fetch());
    EXPECT_EQ(stream->stats().rows, 0u);
    EXPECT_EQ(stream->stats().batches, 0u);
    expect_reusable();
}

TEST_F(ExecutorLifecycle, EarlyClosePreservesDeliveredStatisticsAndBatch) {
    auto stream = lemo::NativeQueryStream::open(executor_, plan());
    auto batch = stream->fetch();
    ASSERT_TRUE(batch);
    const auto rows = batch->size();
    ASSERT_GT(rows, 0u);
    ASSERT_LT(rows, 9000u);
    stream->close();
    expect_reusable();
    EXPECT_EQ(stream->stats().rows, rows);
    EXPECT_EQ(stream->stats().batches, 1u);
    EXPECT_FALSE(stream->fetch());
    for (duckdb::idx_t row = 0; row < rows; ++row)
        EXPECT_EQ(batch->GetValue(0, row).GetValue<int64_t>(), int64_t(row));
}

TEST_F(ExecutorLifecycle, DrainedBatchesRetainNullsDuplicatesAndNativeOwnership) {
    auto stream = lemo::NativeQueryStream::open(executor_, plan(
        "SELECT i::BIGINT, CASE WHEN i%7=0 THEN NULL ELSE repeat('z',1024) END, (i%3)::BIGINT "
        "FROM range(9000) t(i) ORDER BY i"));
    std::shared_ptr<duckdb::DataChunk> retained;
    int64_t next = 0;
    uint64_t batches = 0;
    while (auto chunk = stream->fetch()) {
        if (!retained) retained = chunk;
        ++batches;
        for (duckdb::idx_t row = 0; row < chunk->size(); ++row, ++next) {
            ASSERT_EQ(chunk->GetValue(0, row).GetValue<int64_t>(), next);
            EXPECT_EQ(chunk->GetValue(1, row).IsNull(), next % 7 == 0);
            if (next % 7) EXPECT_EQ(chunk->GetValue(1, row).GetValue<std::string>(), std::string(1024, 'z'));
            EXPECT_EQ(chunk->GetValue(2, row).GetValue<int64_t>(), next % 3);
        }
    }
    EXPECT_EQ(next, 9000);
    EXPECT_GT(batches, 1u);
    EXPECT_EQ(stream->stats().rows, 9000u);
    EXPECT_EQ(stream->stats().batches, batches);
    EXPECT_FALSE(stream->fetch());
    expect_reusable();
    std::weak_ptr<lemo::DuckDBExecutor> owner = executor_;
    executor_.reset();
    stream.reset();
    ASSERT_TRUE(retained);
    ASSERT_GT(retained->size(), 1u);
    EXPECT_FALSE(owner.expired());
    EXPECT_TRUE(retained->GetValue(1, 0).IsNull());
    EXPECT_EQ(retained->GetValue(1, 1).GetValue<std::string>(), std::string(1024, 'z'));
    retained.reset();
    EXPECT_TRUE(owner.expired());
}

TEST_F(ExecutorLifecycle, EmptyEofAndUnfetchedDestructionReleaseGuard) {
    auto empty = lemo::NativeQueryStream::open(executor_, plan("SELECT NULL::BIGINT WHERE false"));
    EXPECT_FALSE(empty->fetch());
    EXPECT_FALSE(empty->fetch());
    EXPECT_EQ(empty->stats().rows, 0u);
    EXPECT_EQ(empty->stats().batches, 0u);
    expect_reusable();
    {
        auto abandoned = lemo::NativeQueryStream::open(executor_, plan());
    }
    expect_reusable();
}

TEST_F(ExecutorLifecycle, CancellationBeforeFirstFetchClosesCursor) {
    auto stream = lemo::NativeQueryStream::open(executor_, plan());
    executor_->request_cancel();
    EXPECT_THROW(stream->fetch(), lemo::Cancelled);
    EXPECT_FALSE(stream->fetch());
    EXPECT_EQ(stream->stats().rows, 0u);
    EXPECT_EQ(stream->stats().batches, 0u);
    stream->close();
    expect_reusable();
}

TEST_F(ExecutorLifecycle, IdleCancellationDoesNotPoisonNextQuery) {
    executor_->request_cancel();
    expect_reusable();
    executor_->request_cancel();
    auto stream = lemo::NativeQueryStream::open(executor_, plan("SELECT 7::BIGINT"));
    auto batch = stream->fetch();
    ASSERT_TRUE(batch);
    ASSERT_EQ(batch->size(), 1u);
    EXPECT_EQ(batch->GetValue(0, 0).GetValue<int64_t>(), 7);
    EXPECT_FALSE(stream->fetch());
}

TEST_F(ExecutorLifecycle, PermanentStopRejectsBindingAndLeavesSharedInstanceHealthy) {
    auto instance = std::make_shared<lemo::DuckDBInstance>((directory_ / "shared").string(), lemo::ExecutorResources{});
    executor_ = std::make_shared<lemo::DuckDBExecutor>(instance);
    lemo::DuckDBExecutor sibling(instance);
    executor_->request_stop();
    bool bound = false;
    auto stopped_plan = plan();
    const auto bind = stopped_plan.bind;
    stopped_plan.bind = [&](duckdb::Connection &connection) {
        bound = true;
        return bind(connection);
    };
    for (int attempt = 0; attempt < 2; ++attempt) {
        EXPECT_THROW(lemo::NativeQueryStream::open(executor_, stopped_plan), lemo::Cancelled);
        EXPECT_THROW(executor_->query("SELECT 42"), lemo::Cancelled);
    }
    EXPECT_FALSE(bound);
    int64_t value = 0;
    sibling.query("SELECT 17::BIGINT", [&](duckdb_data_chunk chunk) {
        value = reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0, 0).GetValue<int64_t>();
        return true;
    });
    EXPECT_EQ(value, 17);
}

TEST_F(ExecutorLifecycle, ConsumerExceptionRetainsIdentityAndReleasesQuery) {
    struct ConsumerFailure {};
    unsigned callbacks = 0;
    EXPECT_THROW(executor_->query(plan(), [&](duckdb_data_chunk) -> bool {
        ++callbacks;
        throw ConsumerFailure{};
    }), ConsumerFailure);
    EXPECT_EQ(callbacks, 1u);
    expect_reusable();
}
TEST_F(ExecutorLifecycle, NativeCreateTableStatementConsumesBoundSource) {
    auto source = plan("SELECT i::BIGINT k FROM range(3) t(i)");
    source.statement = [](duckdb::Connection &connection,
            duckdb::unique_ptr<duckdb::LogicalOperator> root) {
        return lemo::native_create_table_statement(connection,
            "CREATE TABLE native_output AS SELECT * FROM lemo_native_write_source()",
            std::move(root), {duckdb::Identifier("k")});
    };
    executor_->query(source);
    std::vector<int64_t> values;
    executor_->query("SELECT k FROM native_output ORDER BY k", [&](duckdb_data_chunk chunk) {
        auto &batch = *reinterpret_cast<duckdb::DataChunk *>(chunk);
        for (duckdb::idx_t row=0;row<batch.size();++row)
            values.push_back(batch.GetValue(0,row).GetValue<int64_t>());
        return true;
    });
    EXPECT_EQ(values, (std::vector<int64_t>{0,1,2}));
    expect_reusable();
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
