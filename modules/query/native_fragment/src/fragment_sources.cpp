#include "fragment_internal.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/main/database.hpp>
#include "lemo/native_planning/row_domain_binding.hpp"
#include "lemo/native_planning/detail/row_domains.hpp"
#include "builtin_identity.hpp"
#include <duckdb/storage/statistics/numeric_stats.hpp>
#include <duckdb/storage/statistics/base_statistics.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <duckdb/planner/operator/logical_column_data_get.hpp>
#include <duckdb/planner/logical_operator_deep_copy.hpp>
#include <limits>
#include <iomanip>
#include <sstream>
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/operator/logical_sample.hpp>
#include <duckdb/planner/operator/logical_delim_get.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_unnest.hpp>
#include <duckdb/planner/expression/bound_unnest_expression.hpp>
#include "lemo/native_planning/detail/window_limit.hpp"
#include "lemo/native_planning/state.hpp"
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include "lemo/plan/native_aggregate.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/execution/execution_context.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/parsed_data/create_table_function_info.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/window_range_info.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/expression/cast_expression.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_any_join.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_distinct.hpp>
#include <duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/planner.hpp>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <functional>
namespace lemo {
namespace d = duckdb;
using namespace native_fragment_detail;
namespace native_fragment_detail {
struct SourceInfo : d::TableFunctionInfo {
    explicit SourceInfo(uint32_t port_p) : port(port_p) {}
    uint32_t port;
};
struct SourceState : d::ClientContextState {
    std::map<uint32_t, NativeFragmentSource> sources;
    std::map<uint32_t, uint64_t> estimated_rows;
    std::map<uint32_t, NativeSourceRanges> ranges;
    std::map<uint32_t,NativeInputFactory> readers;
};
struct InputGlobal : d::GlobalTableFunctionState {
    std::shared_ptr<NativeInputScan> scan;
    d::unique_ptr<d::GlobalTableFunctionState> native;
    d::idx_t MaxThreads() const override {return native?native->MaxThreads():1;}
};
struct InputLocal : d::LocalTableFunctionState { d::unique_ptr<d::LocalTableFunctionState> native; };
SourceData::SourceData(NativeFragmentSource source_p) : source(std::move(source_p)) {}

d::unique_ptr<d::FunctionData> SourceData::Copy() const {
        auto result=d::make_uniq<SourceData>(source);result->slice=slice;return result;
    }

bool SourceData::Equals(const d::FunctionData &other) const {
        const auto &rhs = other.Cast<SourceData>().source;
        return slice == other.Cast<SourceData>().slice && source.port == rhs.port && source.identity == rhs.identity && source.names == rhs.names &&
            same_types(source.types, rhs.types);
    }

}

namespace native_fragment_detail {
// Task inputs already occupy their immutable connection-local ports. Range
// projection proxies are eliminated before execution and use another local
// port; external region input ports retain the existing >=1024 namespace.
uint32_t unused_native_fragment_port(d::Connection &connection) {
    const auto state=connection.context->registered_state->Get<SourceState>("lemo_native_sources_v1");
    for(uint32_t port=1;port<1024;++port) {
        if(!state || !state->sources.count(port))return port;
    }
    throw std::invalid_argument("native Range projection exhausted local source ports");
}
const NativeFragmentSource &registered_source(d::ClientContext &context, uint32_t port) {
    auto state = context.registered_state->Get<SourceState>("lemo_native_sources_v1");
    require(state && state->sources.count(port), "native source not registered on this connection");
    return state->sources.at(port);
}
}

namespace native_fragment_detail {
d::unique_ptr<d::FunctionData> bind_source(d::ClientContext &context, d::TableFunctionBindInput &input,
    d::vector<d::LogicalType> &types, d::vector<d::Identifier> &names) {
    const auto &source = registered_source(context, input.info->Cast<SourceInfo>().port);
    types.assign(source.types.begin(), source.types.end());
    for (const auto &name : source.names) names.emplace_back(name);
    auto result=d::make_uniq<SourceData>(source);
    if(!input.inputs.empty())result->slice=d::BigIntValue::Get(input.inputs[0]);
    return result;
}
}

namespace native_fragment_detail {
d::unique_ptr<d::GlobalTableFunctionState> init_input(d::ClientContext &context,d::TableFunctionInitInput &input) {
    auto state=context.registered_state->Get<SourceState>("lemo_native_sources_v1");
    const auto &binding=input.bind_data->Cast<SourceData>();
    require(state && state->readers.count(binding.source.port),"native fragment source must be replaced before execution");
    auto result=d::make_uniq<InputGlobal>();result->scan=state->readers.at(binding.source.port)(context,binding.slice);
    result->native=result->scan->init_global(context,input);return result;
}
}

namespace native_fragment_detail {
d::unique_ptr<d::LocalTableFunctionState> init_input_local(d::ExecutionContext &context,d::TableFunctionInitInput &input,d::GlobalTableFunctionState *global) {
    auto &state=global->Cast<InputGlobal>();
    auto result=d::make_uniq<InputLocal>();result->native=state.scan->init_local(context,input,state.native.get());return result;
}
}

namespace native_fragment_detail {
void execute_source(d::ClientContext &context, d::TableFunctionInput &input, d::DataChunk &output) {
    context.InterruptCheck();
    auto &global=input.global_state->Cast<InputGlobal>();
    d::TableFunctionInput native(input.bind_data,input.local_state->Cast<InputLocal>().native.get(),global.native.get());
    native.results_execution_mode=input.results_execution_mode;native.interrupt_state=input.interrupt_state;
    global.scan->scan(context,native,output);input.async_result=std::move(native.async_result);
    context.InterruptCheck();
}
}

namespace native_fragment_detail {
d::unique_ptr<d::NodeStatistics> source_cardinality(d::ClientContext &context, const d::FunctionData *data) {
    auto state = context.registered_state->Get<SourceState>("lemo_native_sources_v1");
    if (state && data) {
        const auto port = data->Cast<SourceData>().source.port;
        const auto found = state->estimated_rows.find(port);
        if (found != state->estimated_rows.end())
            return d::make_uniq<d::NodeStatistics>(found->second);
    }
    return d::make_uniq<d::NodeStatistics>(); // Unknown, never an empty proxy table.
}
}

namespace native_fragment_detail {
d::unique_ptr<d::BaseStatistics> source_statistics(d::ClientContext &context, const d::FunctionData *data,
        d::column_t column) {
    const auto state = context.registered_state->Get<SourceState>("lemo_native_sources_v1");
    if (!state || !data) return nullptr;
    const auto port = data->Cast<SourceData>().source.port;
    const auto source = state->ranges.find(port);
    if (source == state->ranges.end()) return nullptr;
    const auto found = source->second.find(column);
    if (found == source->second.end()) return nullptr;
    auto stats = d::NumericStats::CreateUnknown(found->second.first.type());
    d::NumericStats::SetMin(stats, found->second.first);
    d::NumericStats::SetMax(stats, found->second.second);
    // Bounds do not prove absence/presence of NULL or exact cardinality.
    return stats.ToUnique();
}
}

namespace native_fragment_detail {
void serialize_source(d::Serializer &serializer, const d::optional_ptr<d::FunctionData> data,
    const d::BoundTableFunction &) {
    const auto &source = data->Cast<SourceData>().source;
    serializer.WriteProperty(100, "port", source.port);
    serializer.WriteProperty(101, "identity", source.identity);
    serializer.WriteProperty(102, "names", d::vector<d::string>(source.names.begin(), source.names.end()));
    serializer.WriteProperty(103, "types", d::vector<d::LogicalType>(source.types.begin(), source.types.end()));
    serializer.WriteProperty(104,"slice",data->Cast<SourceData>().slice);
}
}

namespace native_fragment_detail {
d::unique_ptr<d::FunctionData> deserialize_source(d::Deserializer &deserializer, d::BoundTableFunction &function) {
    NativeFragmentSource source;
    source.port = deserializer.ReadProperty<uint32_t>(100, "port");
    source.identity = deserializer.ReadProperty<d::string>(101, "identity");
    const auto names = deserializer.ReadProperty<d::vector<d::string>>(102, "names");
    const auto types = deserializer.ReadProperty<d::vector<d::LogicalType>>(103, "types");
    source.names.assign(names.begin(), names.end()); source.types.assign(types.begin(), types.end());
    validate_source(source);
    require(source.port == function.function_info->Cast<SourceInfo>().port, "native source function port mismatch");
    check_source(source, registered_source(deserializer.Get<d::ClientContext &>(), source.port));
    auto result=d::make_uniq<SourceData>(std::move(source));
    result->slice=deserializer.ReadPropertyWithExplicitDefault<uint64_t>(104,"slice",UINT64_MAX);
    return result;
}
}

std::string native_source_function(uint32_t port) { return "lemo_fragment_input_" + std::to_string(port); }

std::vector<NativeFragmentSource> native_fragment_sources(d::LogicalOperator &root) {
    // Source enumeration does not grant an execution capability. Sampled
    // UNNEST is admitted only by the exact Range serializer/restorer proof.
    validate_fragment(root,0,{},true,state_window_graph(root),true);
    std::map<uint32_t, NativeFragmentSource> sources;
    std::function<void(d::LogicalOperator &)> visit = [&](d::LogicalOperator &op) {
        if (op.type == d::LogicalOperatorType::LOGICAL_GET) {
            const auto &get=op.Cast<d::LogicalGet>();
            if(validate_if_integer_series(get)){for(auto &child:op.children)visit(*child);return;}
            require(get.function.bind==bind_source && get.bind_data,"native source collection requires source proxy");
            const auto &source = get.bind_data->Cast<SourceData>().source;
            const auto inserted = sources.emplace(source.port, source);
            if (!inserted.second) check_source(inserted.first->second, source);
        }
        for (auto &child : op.children) visit(*child);
    };
    visit(root);
    std::vector<NativeFragmentSource> result;
    for (const auto &entry : sources) result.push_back(entry.second);
    return result;
}

namespace {
d::TableFunction source_function(uint32_t port) {
    d::TableFunction function(d::Identifier(native_source_function(port)),
        d::vector<d::LogicalType>{}, execute_source, bind_source, init_input, init_input_local);
    function.function_info = d::make_shared_ptr<SourceInfo>(port);
    function.projection_pushdown = true;
    function.filter_pushdown = port>=1024;
    function.filter_prune = port>=1024;
    function.supports_pushdown_type=[](const d::FunctionData &data,d::idx_t column) {
        const auto &types=data.Cast<SourceData>().source.types;
        return column<types.size() && !native_value_codec_type(types[column]);
    };
    function.cardinality = source_cardinality;
    function.statistics = source_statistics;
    function.serialize = serialize_source; function.deserialize = deserialize_source;
    return function;
}
} // namespace

static d::unique_ptr<d::LogicalOperator> projection_proxy(d::LogicalOperator &node,
        const NativeFragmentSource &source) {
    validate_source(source);
    const auto &scan = node.Cast<d::LogicalGet>();
    require(scan.GetTable() && !scan.bind_info && !scan.GetColumnIds().empty() &&
        scan.projection_ids.empty() && !scan.table_filters.HasFilters() && scan.projected_input.empty() &&
        scan.returned_types.size() == source.types.size() && scan.names.size() == source.names.size(),
        "expected an unoptimized frontend table");
    for (size_t i = 0; i < source.types.size(); ++i)
        require(scan.names[i].GetIdentifierName() == source.names[i] &&
            scan.returned_types[i].EqualsIncludingCollation(source.types[i]), "frontend scan signature mismatch");

    // Keep DuckDB's original table index AND binding order (including
    // filter-only columns). No SQL, catalog handle or temporary table name
    // is needed in the receiving database.
    auto function = source_function(source.port);
    function.SetQualifiedName(d::QualifiedName("system", "main", d::Identifier(native_source_function(source.port))));
    auto proxy = d::make_uniq<d::LogicalGet>(scan.table_index, d::BoundTableFunction(function),
        d::make_uniq<SourceData>(source), scan.returned_types, scan.names);
    for (const auto &column : scan.GetColumnIds()) {
        require(column.HasPrimaryIndex() && !column.IsVirtualColumn() && !column.HasChildren() &&
            column.GetPrimaryIndex() < source.types.size(), "invalid frontend scan column");
        proxy->AddColumnId(column.GetPrimaryIndex());
    }
    return std::move(proxy);
}

d::vector<d::unique_ptr<d::LogicalOperator>> &native_fragment_detail::projection_scans(
        d::LogicalOperator &root, bool paired) {
    using Op = d::LogicalOperatorType;
    // CTE readers remain local bindings. Only the producer owns a scan.
    const bool shared = root.type == Op::LOGICAL_MATERIALIZED_CTE;
    if (shared) require(!paired && root.children.size() == 2, "expected a single shared definition");
    auto &projection = shared ? *root.children.front() : root;
    require(projection.type == Op::LOGICAL_PROJECTION && projection.children.size() == 1,
            "expected a bound projection");
    auto *parent = &projection;
    if (!shared) {
        if (parent->children.front()->type == Op::LOGICAL_AGGREGATE_AND_GROUP_BY) {
            parent = parent->children.front().get();
            require(parent->children.size() == 1, "expected a unary aggregate");
        }
        while (parent->children.front()->type == Op::LOGICAL_FILTER) {
            parent = parent->children.front().get();
            require(parent->children.size() == 1, "expected a unary filter");
        }
        if (paired) {
            parent = parent->children.front().get();
            require(parent->type == Op::LOGICAL_COMPARISON_JOIN && parent->children.size() == 2,
                    "expected two join inputs");
        }
    }
    for (const auto &scan : parent->children)
        require(scan->type == Op::LOGICAL_GET && scan->children.empty(), "expected a direct scan");
    return parent->children;
}

NativeProjectionPlan::NativeProjectionPlan(d::LogicalOperator &root, const NativeFragmentSource &source,
        LogicalSchema output, std::string environment, const NativeFragmentSource *right)
    : output_(std::move(output)), environment_(std::move(environment)) {
    validate_schema(output_);
    check_version();
    require(!environment_.empty(), "missing projection environment");
    auto &slots = projection_scans(root, right != nullptr);
    const bool grouped = root.children.front()->type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY;
    // Validate both scans before changing either. Restore the original
    // children even if a later SUM conversion or serialization fails.
    d::vector<d::unique_ptr<d::LogicalOperator>> proxies;
    proxies.push_back(projection_proxy(*slots.front(), source));
    if (right) proxies.push_back(projection_proxy(*slots.back(), *right));
    struct RestoreScans {
        decltype(proxies) &slots, &original;
        ~RestoreScans() { slots.swap(original); }
    } scans{slots, proxies};
    slots.swap(proxies);
    // SUM(BIGINT) computes in HUGEINT. Use DuckDB's checked result cast
    // for the public DECIMAL(38,0) signature. Leave the original Binder
    // untouched even if export fails or the caller declines the payload.
    struct RestoreOutputs {
        d::LogicalOperator &root;
        std::vector<std::pair<size_t, d::unique_ptr<d::Expression>>> saved;
        ~RestoreOutputs() {
            for (auto &item : saved) root.expressions[item.first] = std::move(item.second);
        }
    } outputs{root, {}};
    if (grouped) {
        require(root.expressions.size() == output_.size(), "invalid aggregate output width");
        for (size_t i = 0; i < output_.size(); ++i) {
            auto &value = root.expressions[i];
            if (value->GetReturnType() != d::LogicalType::HUGEINT) continue;
            require(output_[i].type == LogicalType{LogicalTypeId::Decimal, 38, 0}, "invalid SUM output");
            auto cast = d::BoundCastExpression::AddDefaultCastToType(value->Copy(), d::LogicalType::DECIMAL(38, 0));
            outputs.saved.emplace_back(i, std::move(value));
            value = std::move(cast);
        }
    }
    bytes_ = encode_plan_bytes(root);
}

void validate_native_fragment_source(const NativeFragmentSource &source, const NativeSourceRanges &ranges) {
    check_version(); validate_source(source);
    for (const auto &entry : ranges) {
        const auto &low = entry.second.first, &high = entry.second.second;
        require(entry.first < source.types.size() && !low.IsNull() && !high.IsNull() &&
            low.type().EqualsIncludingCollation(source.types[entry.first]) &&
            high.type().EqualsIncludingCollation(source.types[entry.first]) && low <= high,
            "native source range differs from its physical column");
    }
}

void register_native_fragment_source(d::Connection &connection, const NativeFragmentSource &source,
        std::optional<uint64_t> estimated_rows, const NativeSourceRanges &ranges) {
    validate_native_fragment_source(source, ranges);
    // A shared Worker database stores immutable function definitions; source contracts
    // belong to the task connection. Serialize only our registration DDL, never execution.
    static std::mutex registration_mutex;
    std::lock_guard<std::mutex> guard(registration_mutex);
    connection.context->RunFunctionInTransaction([&] {
        // Only the function definition belongs to the shared database. Use
        // the transaction's catalog view, never a process-local port registry.
        const d::QualifiedName name("system", "main", d::Identifier(native_source_function(source.port)));
        auto entry = d::Catalog::GetEntry<d::TableFunctionCatalogEntry>(
            *connection.context, name, d::OnEntryNotFound::RETURN_NULL);
        if (!entry) {
            auto function = source_function(source.port);
            d::TableFunctionSet functions(function.name);functions.AddFunction(function);
            function.GetSignature()=d::FunctionSignature(d::vector<d::LogicalType>{d::LogicalType::BIGINT},function.GetSignature().GetReturnType());functions.AddFunction(std::move(function));
            d::CreateTableFunctionInfo info(std::move(functions));
            info.on_conflict = d::OnCreateConflict::IGNORE_ON_CONFLICT;
            d::Catalog::GetSystemCatalog(*connection.context).CreateTableFunction(*connection.context, info);
            entry = &d::Catalog::GetEntry<d::TableFunctionCatalogEntry>(*connection.context, name);
        }
        require(entry->functions.GetFunctionByArguments(*connection.context, {})->bind == bind_source,
            "native source function registration conflict");
        auto state = connection.context->registered_state->GetOrCreate<SourceState>("lemo_native_sources_v1");
        const auto found = state->sources.find(source.port);
        if (found != state->sources.end()) check_source(source, found->second);
        const auto previous_rows = state->estimated_rows.find(source.port);
        require(!estimated_rows || previous_rows == state->estimated_rows.end() ||
            previous_rows->second == *estimated_rows, "native source row estimate changed on this connection");
        const auto previous_ranges = state->ranges.find(source.port);
        require(ranges.empty() || previous_ranges == state->ranges.end() || previous_ranges->second == ranges,
            "native source ranges changed on this connection");
        if (found == state->sources.end()) state->sources.emplace(source.port, source);
        if (estimated_rows) state->estimated_rows.emplace(source.port, *estimated_rows);
        if (!ranges.empty()) state->ranges.emplace(source.port, ranges);
    });
}

void inherit_native_fragment_inputs(d::Connection &from,d::Connection &to) {
    adopt_native_binding_environment(to,capture_native_binding_environment(from));
    auto prior=from.context->registered_state->Get<SourceState>("lemo_native_sources_v1");
    if(!prior)return;
    for(const auto &entry:prior->sources)if(entry.first>=1024)register_native_fragment_source(to,entry.second);
    auto state=to.context->registered_state->GetOrCreate<SourceState>("lemo_native_sources_v1");
    for(const auto &entry:prior->readers)state->readers.emplace(entry.first,entry.second);
}

void register_native_fragment_input(d::Connection &connection,const NativeFragmentSource &source,
        NativeInputFactory factory) {
    register_native_fragment_source(connection,source);
    auto state=connection.context->registered_state->Get<SourceState>("lemo_native_sources_v1");
    require(state->readers.emplace(source.port,std::move(factory)).second,"duplicate native input reader");
}

} // namespace lemo
