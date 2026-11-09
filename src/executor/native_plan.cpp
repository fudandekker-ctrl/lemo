#include "cspark/executor/executor.hpp"
#include "cspark/executor/native_plan.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/client_config.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/main/query_result_stream.hpp>
#include <duckdb/common/error_data.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <algorithm>
#include <limits>
#include <stdexcept>
#include <vector>

namespace cspark {
namespace {
std::optional<duckdb_error_type> native_error_type(duckdb::ExceptionType type) {
    // v2.0.0's ExceptionType and duckdb_error_type have identical numeric
    // values, as mapped by capi/v1/helper-c.cpp::ErrorTypeToC. Avoid linking
    // that private, non-DUCKDB_API helper. query() enforces the pinned version.
    const auto value = static_cast<unsigned>(type);
    if (value == 0 || value > static_cast<unsigned>(duckdb::ExceptionType::RESOURCE_IN_USE))
        return std::nullopt;
    return static_cast<duckdb_error_type>(value);
}

bool contains_union(const duckdb::LogicalOperator &node) {
    if (node.type == duckdb::LogicalOperatorType::LOGICAL_UNION) return true;
    for (const auto &child : node.children) if (contains_union(*child)) return true;
    return false;
}
// SQL SELECT planning keeps a final projection above operators whose local
// rewrites may add internal columns (e.g. WindowSelfJoinOptimizer). A Task may
// instead supply that operator as its root. Keep its exported bindings just as
// PlanSelectNode does, before Submit runs DuckDB's ordinary optimizer.
duckdb::unique_ptr<duckdb::LogicalOperator> preserve_output_bindings(
    duckdb::unique_ptr<duckdb::LogicalOperator> root) {
    namespace d = duckdb;
    if (root->type == d::LogicalOperatorType::LOGICAL_PROJECTION || root->types.empty()) return root;
    const auto bindings = root->GetColumnBindings();
    if (bindings.size() != root->types.size())
        throw std::invalid_argument("native root output binding width mismatch");
    d::idx_t next_index = 0;
    auto remember_index = [&](d::TableIndex index) {
        if (index.index == std::numeric_limits<d::idx_t>::max())
            throw std::invalid_argument("native root table index exhausted");
        next_index = std::max(next_index, index.index + 1);
    };
    std::vector<d::LogicalOperator *> pending{root.get()};
    while (!pending.empty()) {
        auto &node = *pending.back(); pending.pop_back();
        for (const auto index : node.GetTableIndex()) remember_index(index);
        // EmptyResult retains bindings even though it has no owned table index.
        for (const auto &binding : node.GetColumnBindings()) remember_index(binding.table_index);
        for (const auto &child : node.children) pending.push_back(child.get());
    }
    d::vector<d::unique_ptr<d::Expression>> expressions;
    for (size_t index = 0; index < bindings.size(); ++index)
        expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(root->types[index], bindings[index]));
    auto projection = d::make_uniq<d::LogicalProjection>(d::TableIndex(next_index), std::move(expressions));
    projection->children.push_back(std::move(root));
    projection->ResolveOperatorTypes();
    return projection;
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
        const auto index = duckdb::PreserveInsertionOrderSetting::SettingIndex;
        if (config_->user_settings.IsSet(index)) {
            duckdb::Value value;
            connection.context->TryGetCurrentSetting("preserve_insertion_order", value);
            prior_ = std::move(value);
        }
        config_->user_settings.SetUserSetting(index, duckdb::Value::BOOLEAN(false));
    }
    ~UnionResultOrder() {
        if (!config_) return;
        const auto index = duckdb::PreserveInsertionOrderSetting::SettingIndex;
        if (prior_) config_->user_settings.SetUserSetting(index, std::move(*prior_));
        else config_->user_settings.ClearSetting(index);
    }
private:
    duckdb::ClientConfig *config_;
    std::optional<duckdb::Value> prior_;
};
}
DuckDBExecutor::~DuckDBExecutor() {
    if (connection_) {
        // The pinned ClientContext still skips Destroy during exception unwinding. Drain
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
    if (version() != "v2.0.0") throw std::runtime_error("native plans require pinned DuckDB v2.0.0");
    if (active_.exchange(true)) throw std::logic_error("executor already has an active query");
    struct ActiveGuard {
        std::atomic<bool> &active;
        ~ActiveGuard() { active.store(false); }
    } guard{active_};
    cancelled_.store(false);
    auto check = [&] { if (cancelled_.load() || stopped_->load()) throw Cancelled(); };
    auto fail = [&](const std::string &message, DuckDBQueryPhase phase,
                    std::optional<duckdb_error_type> type = std::nullopt) {
        check(); throw DuckDBQueryError(message, phase, type);
    };
    check();
    // Pinned v2.0.0 C API creates the handle as a Connection*, in capi/v1/duckdb-c.cpp.
    auto &connection = *reinterpret_cast<duckdb::Connection *>(connection_);
    duckdb::unique_ptr<duckdb::LogicalOperator> root;
    try {
        root = plan.bind(connection);
        if (!root) throw std::invalid_argument("native plan binder returned no root");
        root->ResolveOperatorTypes();
        root = preserve_output_bindings(std::move(root));
    } catch (const Cancelled &) { throw; }
    catch (const duckdb::Exception &error) {
        fail(error.what(), DuckDBQueryPhase::Prepare, native_error_type(duckdb::ErrorData(error).Type()));
    }
    catch (const std::exception &error) { fail(error.what(), DuckDBQueryPhase::Prepare); }
    check();
    UnionResultOrder result_order(connection, contains_union(*root));
    auto handle = connection.Submit(duckdb::make_uniq<duckdb::LogicalPlanStatement>(std::move(root)));
    if (handle->HasError())
        fail(handle->GetError(), DuckDBQueryPhase::Pending, native_error_type(handle->GetErrorType()));
    duckdb::QueryResultStream<> result(std::move(handle));
    QueryStats stats;
    while (true) {
        check();
        duckdb::unique_ptr<duckdb::DataChunk> chunk;
        try { chunk = result.Fetch(); }
        catch (const duckdb::Exception &error) {
            fail(error.what(), DuckDBQueryPhase::Fetch, native_error_type(duckdb::ErrorData(error).Type()));
        }
        if (!chunk || !chunk->size()) break;
        stats.rows += chunk->size(); ++stats.batches;
        // C API chunk handles are borrowed DataChunk*, matching duckdb_fetch_chunk.
        if (consume && !consume(reinterpret_cast<duckdb_data_chunk>(chunk.get()))) {
            request_cancel(); throw Cancelled();
        }
    }
    if (result.HasError())
        fail(result.GetError(), DuckDBQueryPhase::Fetch, native_error_type(result.GetErrorType()));
    check(); return stats;
}
} // namespace cspark

namespace cspark {
void validate_chunk(duckdb_data_chunk chunk, const Schema &schema) {
    validate_chunk(chunk, decode_duckdb_schema(schema));
}
void validate_chunk(duckdb_data_chunk chunk, const DuckDBSchema &schema) {
    auto &native = *reinterpret_cast<duckdb::DataChunk *>(chunk);
    if (native.ColumnCount() != schema.size())
        throw std::runtime_error("native chunk schema width mismatch: actual=" + std::to_string(native.ColumnCount()) +
            " expected=" + std::to_string(schema.size()));
    for (size_t column = 0; column < schema.size(); ++column) {
        const auto &field = schema[column];
        if (!native.data[column].GetType().EqualsIncludingCollation(field.type))
            throw std::runtime_error("native chunk type differs from contract: column=" + std::to_string(column) +
                " actual=" + native.data[column].GetType().ToString() + " expected=" + field.type.ToString());
        // Values and DECIMAL range checks belong to DuckDB's operators and
        // casts. Only the output's declared NOT NULL contract is ours.
        if (!field.nullable) {
            duckdb::UnifiedVectorFormat format;
            native.data[column].ToUnifiedFormat(native.size(), format);
            if (!format.validity.AllValid()) {
                for (duckdb::idx_t row = 0; row < native.size(); ++row)
                    if (!format.validity.RowIsValid(format.sel->get_index(row)))
                        throw std::runtime_error("NULL violates task schema contract");
            }
        }
    }
}
} // namespace cspark
