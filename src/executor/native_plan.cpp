#include "cspark/executor/executor.hpp"
#include "cspark/executor/native_plan.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <thread>

namespace cspark {
QueryStats DuckDBExecutor::query(const DuckDBPlan &plan,
                                const std::function<bool(duckdb_data_chunk)> &consume) {
    if (!plan.bind) throw std::invalid_argument("missing native plan binder");
    if (version() != "v1.4.3") throw std::runtime_error("native plans require pinned DuckDB v1.4.3");
    if (active_.exchange(true)) throw std::logic_error("executor already has an active query");
    struct ActiveGuard {
        std::atomic<bool> &active;
        ~ActiveGuard() { active.store(false); }
    } guard{active_};
    cancelled_.store(false);
    auto check = [&] { if (cancelled_.load() || stopped_.load()) throw Cancelled(); };
    auto fail = [&](const std::string &message, DuckDBQueryPhase phase) {
        check(); throw DuckDBQueryError(message, phase);
    };
    check();
    // Pinned v1.4.3 C API creates the handle as a Connection*, in duckdb-c.cpp.
    auto &connection = *reinterpret_cast<duckdb::Connection *>(connection_);
    duckdb::unique_ptr<duckdb::LogicalOperator> root;
    try {
        root = plan.bind(connection);
        if (!root) throw std::invalid_argument("native plan binder returned no root");
        root->ResolveOperatorTypes();
    } catch (const Cancelled &) { throw; }
    catch (const std::exception &error) { fail(error.what(), DuckDBQueryPhase::Prepare); }
    check();
    auto pending = connection.PendingQuery(duckdb::make_uniq<duckdb::LogicalPlanStatement>(std::move(root)), true);
    if (pending->HasError()) fail(pending->GetError(), DuckDBQueryPhase::Pending);
    while (true) {
        check();
        const auto state = pending->ExecuteTask();
        if (state == duckdb::PendingExecutionResult::EXECUTION_ERROR)
            fail(pending->GetError(), DuckDBQueryPhase::Pending);
        if (duckdb::PendingQueryResult::IsResultReady(state)) break;
        std::this_thread::yield();
    }
    check();
    auto result = pending->Execute();
    if (result->HasError()) fail(result->GetError(), DuckDBQueryPhase::Execute);
    QueryStats stats;
    while (true) {
        check();
        duckdb::unique_ptr<duckdb::DataChunk> chunk;
        try { chunk = result->Fetch(); }
        catch (const duckdb::Exception &error) { fail(error.what(), DuckDBQueryPhase::Fetch); }
        if (!chunk || !chunk->size()) break;
        stats.rows += chunk->size(); ++stats.batches;
        // C API chunk handles are borrowed DataChunk*, matching duckdb_fetch_chunk.
        if (consume && !consume(reinterpret_cast<duckdb_data_chunk>(chunk.get()))) {
            request_cancel(); throw Cancelled();
        }
    }
    if (result->HasError()) fail(result->GetError(), DuckDBQueryPhase::Fetch);
    check(); return stats;
}
} // namespace cspark
