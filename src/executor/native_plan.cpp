#include "cspark/executor/executor.hpp"
#include "cspark/executor/native_plan.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/client_config.hpp>
#include <thread>

namespace cspark {
namespace {
bool contains_union(const duckdb::LogicalOperator &node) {
    if (node.type == duckdb::LogicalOperatorType::LOGICAL_UNION) return true;
    for (const auto &child : node.children) if (contains_union(*child)) return true;
    return false;
}
// v1.4.3's ordered streaming collector can lose the last branch of a
// right-nested Union: PhysicalUnion assigns the RHS batch index after building
// that subtree. Optimizers can expose such a shape through Filter/Project, so
// reassociating the incoming logical tree alone is insufficient.
// These partition results have bag semantics, not implicit insertion order.
// Select the ordinary streaming collector with a connection-local override;
// never SET the shared database option or materialize the entire result.
class UnionResultOrder {
public:
    UnionResultOrder(duckdb::Connection &connection, bool enabled)
        : config_(enabled ? &duckdb::ClientConfig::GetConfig(*connection.context) : nullptr) {
        if (!config_) return;
        const auto found = config_->set_variables.find("preserve_insertion_order");
        if (found != config_->set_variables.end()) prior_ = found->second;
        config_->set_variables["preserve_insertion_order"] = duckdb::Value::BOOLEAN(false);
    }
    ~UnionResultOrder() {
        if (!config_) return;
        if (prior_) config_->set_variables.at("preserve_insertion_order") = std::move(*prior_);
        else config_->set_variables.erase("preserve_insertion_order");
    }
private:
    duckdb::ClientConfig *config_;
    std::optional<duckdb::Value> prior_;
};
}
DuckDBExecutor::~DuckDBExecutor() {
    if (connection_) {
        // v1.4.3 skips ClientContext::Destroy during exception unwinding. Drain
        // its tasks explicitly before disconnecting, including cancelled sinks.
        try {
            auto &connection = *reinterpret_cast<duckdb::Connection *>(connection_);
            connection.context->Destroy();
        } catch (...) {
            // Destruction cannot replace the original task error.
        }
        duckdb_disconnect(&connection_);
    }
}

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
    UnionResultOrder result_order(connection, contains_union(*root));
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

namespace cspark {
void validate_chunk(duckdb_data_chunk chunk, const Schema &schema) {
    auto &native = *reinterpret_cast<duckdb::DataChunk *>(chunk);
    if (native.ColumnCount() != schema.size()) throw std::runtime_error("native chunk schema width mismatch");
    for (size_t column = 0; column < schema.size(); ++column) {
        const auto &field = schema[column];
        if (native.data[column].GetType().ToString() != type_sql(field.type))
            throw std::runtime_error("native chunk type differs from contract");
        for (duckdb::idx_t row = 0; row < native.size(); ++row) {
            auto value = native.GetValue(column, row);
            if (value.IsNull()) {
                if (!field.nullable) throw std::runtime_error("NULL violates task schema contract");
                continue;
            }
            if (field.type.kind == TypeKind::Decimal) {
                auto text = value.ToString();
                auto first = text.find_first_not_of("-0.");
                // DuckDB DECIMAL(38) uses HUGEINT backing storage whose range
                // exceeds 38 decimal digits. Check the declared decimal range.
                if (first != std::string::npos) {
                    auto dot = text.find('.');
                    const auto end = dot == std::string::npos ? text.size() : dot;
                    if (first < end && end - first > field.type.precision - field.type.scale)
                        throw std::runtime_error("native value exceeds declared DECIMAL precision");
                }
            }
        }
    }
}
std::shared_ptr<DuckDBExecutor> DuckDBExecutor::materialize(const DuckDBPlan &plan, const Schema &schema,
    const std::function<void(const std::shared_ptr<DuckDBExecutor> &)> &register_sink) {
    validate_schema(schema);
    auto sink = std::make_shared<DuckDBExecutor>(instance_);
    if (register_sink) register_sink(sink);
    check_stopped();
    std::string create = "CREATE TEMP TABLE computed (";
    for (size_t i = 0; i < schema.size(); ++i) {
        if (i) create += ',';
        create += sql_identifier(schema[i].name) + " " + type_sql(schema[i].type);
        if (!schema[i].nullable) create += " NOT NULL";
    }
    sink->query(create + ")");
    struct Appender {
        duckdb_appender value = nullptr;
        ~Appender() { duckdb_appender_destroy(&value); }
    } appender;
    if (duckdb_appender_create(sink->connection_, nullptr, "computed", &appender.value) == DuckDBError)
        throw std::runtime_error("cannot create native output appender");
    query(plan, [&](duckdb_data_chunk chunk) {
        validate_chunk(chunk, schema);
        if (duckdb_append_data_chunk(appender.value, chunk) == DuckDBError)
            throw std::runtime_error(duckdb_appender_error(appender.value));
        return true;
    });
    check_stopped();
    if (duckdb_appender_close(appender.value) == DuckDBError)
        throw std::runtime_error(duckdb_appender_error(appender.value));
    check_stopped(); return sink;
}
} // namespace cspark
