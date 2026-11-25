#include "lemo/executor/executor.hpp"
#include "lemo/executor/native_plan.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/client_config.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/main/query_result_stream.hpp>
#include <duckdb/common/error_data.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/parser/parsed_data/create_table_function_info.hpp>
#include <duckdb/parser/parsed_data/create_table_info.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/statement/create_statement.hpp>
#include <duckdb/parser/tableref/table_function_ref.hpp>
#include <duckdb/planner/binder.hpp>
#include <mutex>
#include <algorithm>
#include <limits>
#include <stdexcept>
#include <vector>

namespace lemo {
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
// A checked Tail computation explicitly requires insertion order and overrides
// this bag-result adaptation for the lifetime of its own native stream.
class UnionResultOrder {
public:
    UnionResultOrder(duckdb::Connection &connection, bool enabled, bool tail)
        : config_((enabled || tail) ? &duckdb::ClientConfig::GetConfig(*connection.context) : nullptr) {
        if (!config_) return;
        const auto index = duckdb::PreserveInsertionOrderSetting::SettingIndex;
        if (config_->user_settings.IsSet(index)) {
            duckdb::Value value;
            connection.context->TryGetCurrentSetting("preserve_insertion_order", value);
            prior_ = std::move(value);
        }
        config_->user_settings.SetUserSetting(index, duckdb::Value::BOOLEAN(tail));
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
namespace {
namespace d = duckdb;

struct NativeWriteSource : d::TableFunctionInfo {
    d::unique_ptr<d::LogicalOperator> plan;
    d::vector<d::Identifier> names;
};

d::unique_ptr<d::LogicalOperator> bind_write_source(d::ClientContext &,
    d::TableFunctionBindInput &input, d::TableIndex index, d::vector<d::Identifier> &names) {
    if (!input.ref.bind_info) throw std::invalid_argument("missing native write source");
    auto &source = input.ref.bind_info->Cast<NativeWriteSource>();
    if (!source.plan) throw std::invalid_argument("native write source already bound");
    auto root = std::move(source.plan);
    auto highest = index.index;
    std::vector<d::LogicalOperator *> pending{root.get()};
    while (!pending.empty()) {
        auto *node = pending.back();
        pending.pop_back();
        for (const auto table : node->GetTableIndex())
            if (table.IsValid()) highest = std::max(highest, table.index);
        for (const auto binding : node->GetColumnBindings())
            if (binding.table_index.IsValid()) highest = std::max(highest, binding.table_index.index);
        for (auto &child : node->children) pending.push_back(child.get());
    }
    // Future allocations by the enclosing CTAS binder must follow the imported indices.
    if (highest > 1000000) throw std::invalid_argument("native write source table index exceeds bind limit");
    while (input.binder->GenerateTableIndex().index <= highest) {}
    const auto bindings = root->GetColumnBindings();
    if (bindings.size() != root->types.size() || bindings.size() != source.names.size())
        throw std::invalid_argument("native write source width mismatch");
    d::vector<d::unique_ptr<d::Expression>> columns;
    for (size_t i = 0; i < bindings.size(); ++i)
        columns.push_back(d::make_uniq<d::BoundColumnRefExpression>(root->types[i], bindings[i]));
    auto projection = d::make_uniq<d::LogicalProjection>(index, std::move(columns));
    projection->children.push_back(std::move(root));
    names = source.names;
    return projection;
}
}

d::unique_ptr<d::SQLStatement> native_create_table_statement(
    d::Connection &connection, const std::string &sql,
    d::unique_ptr<d::LogicalOperator> source, d::vector<d::Identifier> names) {
    static std::mutex registration;
    {
        std::lock_guard<std::mutex> lock(registration);
        connection.context->RunFunctionInTransaction([&] {
            d::TableFunction function(d::Identifier("lemo_native_write_source"), {}, nullptr);
            function.bind_operator = bind_write_source;
            d::CreateTableFunctionInfo info(std::move(function));
            info.on_conflict = d::OnCreateConflict::IGNORE_ON_CONFLICT;
            d::Catalog::GetSystemCatalog(*connection.context).CreateTableFunction(*connection.context, info);
        });
    }
    auto statements = connection.ExtractStatements(sql);
    auto &create = statements.at(0)->Cast<d::CreateStatement>().info->Cast<d::CreateTableInfo>();
    auto &ref = create.query->node->Cast<d::SelectNode>().from_table->Cast<d::TableFunctionRef>();
    auto state = d::make_shared_ptr<NativeWriteSource>();
    state->plan = std::move(source);
    state->names = std::move(names);
    ref.bind_info = std::move(state);
    return std::move(statements.front());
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

namespace executor_detail {
// Shared native engine path for the synchronous consumer and owned pull cursor.
// The synchronous path retains unique chunks and adds no per-batch lease work.
class NativeQueryState {
public:
    NativeQueryState(DuckDBExecutor &owner, const DuckDBPlan &plan)
        : owner_(owner), guard_(validate(owner, plan)) {
        owner_.cancelled_.store(false);
        check();
        auto &connection = *reinterpret_cast<duckdb::Connection *>(owner_.connection_);
        duckdb::unique_ptr<duckdb::LogicalOperator> root;
        duckdb::unique_ptr<duckdb::SQLStatement> statement;
        bool unordered = false;
        try {
            root = plan.bind(connection);
            if (!root) throw std::invalid_argument("native plan binder returned no root");
            root->ResolveOperatorTypes();
            root = preserve_output_bindings(std::move(root));
            unordered = contains_union(*root);
            if (plan.statement) {
                statement = plan.statement(connection, std::move(root));
                if (!statement) throw std::invalid_argument("missing native write statement");
            } else {
                statement = duckdb::make_uniq<duckdb::LogicalPlanStatement>(std::move(root));
            }
        } catch (const Cancelled &) { throw; }
        catch (const duckdb::Exception &error) {
            fail(error.what(), DuckDBQueryPhase::Prepare, native_error_type(duckdb::ErrorData(error).Type()));
        } catch (const std::exception &error) { fail(error.what(), DuckDBQueryPhase::Prepare); }
        check();
        order_ = std::make_unique<UnionResultOrder>(connection, unordered, plan.preserve_input_order);
        auto handle = connection.Submit(std::move(statement));
        if (handle->HasError())
            fail(handle->GetError(), DuckDBQueryPhase::Pending, native_error_type(handle->GetErrorType()));
        result_ = duckdb::make_uniq<duckdb::QueryResultStream<>>(std::move(handle));
    }
    ~NativeQueryState() {
        // Explicit close surfaces errors. Destruction during a consumer/fetch
        // failure must not replace that original error. In pinned DuckDB,
        // EndQuery clears active_query before QueryEnd callbacks: a retry of
        // Close after such a callback fails is idempotent.
        try { close(); } catch (...) {}
    }
    duckdb::unique_ptr<duckdb::DataChunk> fetch() {
        if (finished_) return {};
        check();
        duckdb::unique_ptr<duckdb::DataChunk> chunk;
        try { chunk = result_->Fetch(); }
        catch (const duckdb::Exception &error) {
            fail(error.what(), DuckDBQueryPhase::Fetch, native_error_type(duckdb::ErrorData(error).Type()));
        }
        if (!chunk || !chunk->size()) {
            if (result_->HasError())
                fail(result_->GetError(), DuckDBQueryPhase::Fetch, native_error_type(result_->GetErrorType()));
            check(); finished_ = true; return {};
        }
        stats_.rows += chunk->size(); ++stats_.batches;
        return chunk;
    }
    QueryStats stats() const { return stats_; }
    void close() {
        if (!result_) return;
        try { result_->Close(); }
        catch (const duckdb::Exception &error) {
            fail(error.what(), DuckDBQueryPhase::Execute, native_error_type(duckdb::ErrorData(error).Type()));
        } catch (const std::exception &error) { fail(error.what(), DuckDBQueryPhase::Execute); }
        result_.reset();
    }
private:
    struct ActiveGuard {
        explicit ActiveGuard(std::atomic<bool> &active) : active_(active) {
            if (active_.exchange(true)) throw std::logic_error("executor already has an active query");
        }
        ~ActiveGuard() { active_.store(false); }
        std::atomic<bool> &active_;
    };
    static std::atomic<bool> &validate(DuckDBExecutor &owner, const DuckDBPlan &plan) {
        if (!plan.bind) throw std::invalid_argument("missing native plan binder");
        if (DuckDBExecutor::version() != "v2.0.0") throw std::runtime_error("native plans require pinned DuckDB v2.0.0");
        return owner.active_;
    }
    void check() const {
        if (owner_.cancelled_.load() || owner_.stopped_->load()) throw Cancelled();
    }
    [[noreturn]] void fail(const std::string &message, DuckDBQueryPhase phase,
                          std::optional<duckdb_error_type> type = {}) const {
        check(); throw DuckDBQueryError(message, phase, type);
    }
    DuckDBExecutor &owner_;
    ActiveGuard guard_;
    // Reverse destruction closes result, restores settings, then releases the
    // one-query guard. The owning cursor keeps the executor alive throughout.
    std::unique_ptr<UnionResultOrder> order_;
    duckdb::unique_ptr<duckdb::QueryResultStream<>> result_;
    QueryStats stats_;
    bool finished_ = false;
};
} // namespace executor_detail

QueryStats DuckDBExecutor::query(const DuckDBPlan &plan,
                                const std::function<bool(duckdb_data_chunk)> &consume) {
    executor_detail::NativeQueryState state(*this, plan);
    while (auto chunk = state.fetch()) {
        if (consume && !consume(reinterpret_cast<duckdb_data_chunk>(chunk.get()))) {
            request_cancel(); throw Cancelled();
        }
    }
    return state.stats();
}

struct NativeQueryStream::Impl {
    std::shared_ptr<DuckDBExecutor> owner;
    executor_detail::NativeQueryState state;
    Impl(std::shared_ptr<DuckDBExecutor> executor, const DuckDBPlan &plan)
        : owner(std::move(executor)), state(*owner, plan) {}
};
NativeQueryStream::NativeQueryStream(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
std::unique_ptr<NativeQueryStream> NativeQueryStream::open(std::shared_ptr<DuckDBExecutor> owner, const DuckDBPlan &plan) {
    if (!owner) throw std::invalid_argument("native query stream requires an owned executor");
    return std::unique_ptr<NativeQueryStream>(new NativeQueryStream(std::make_unique<Impl>(std::move(owner), plan)));
}
NativeQueryStream::~NativeQueryStream() { close_no_throw(); }
std::shared_ptr<duckdb::DataChunk> NativeQueryStream::fetch() {
    if (!impl_) return {};
    try {
        auto chunk = impl_->state.fetch(); stats_ = impl_->state.stats();
        if (!chunk) { close(); return {}; }
        // ChunkFormat already copied into its owned native buffers. Only retain
        // the native chunk and executor lease here; never copy values or keep
        // the query open just because a consumer retains an earlier batch.
        struct BatchLease {
            std::shared_ptr<DuckDBExecutor> owner;
            duckdb::unique_ptr<duckdb::DataChunk> chunk;
        };
        auto lease = std::make_shared<BatchLease>();
        lease->owner = impl_->owner; lease->chunk = std::move(chunk);
        return std::shared_ptr<duckdb::DataChunk>(lease, lease->chunk.get());
    } catch (...) { close_no_throw(); throw; }
}
void NativeQueryStream::close() {
    auto impl = std::move(impl_);
    if (!impl) return;
    stats_ = impl->state.stats();
    impl->state.close();
}
void NativeQueryStream::close_no_throw() noexcept {
    try { close(); } catch (...) {}
}

} // namespace lemo

namespace lemo {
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
} // namespace lemo
