#include "lemo/native_planning/row_domain_binding.hpp"
#include "row_domains.hpp"
#include "builtin_identity.hpp"
#include "lemo/common/startup_trace.hpp"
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
#include "lemo/native_planning/fragment.hpp"
#include "lemo/native_planning/metrics.hpp"
#include "lemo/native_planning/offset.hpp"
#include "lemo/native_planning/rank.hpp"
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_unnest.hpp>
#include <duckdb/planner/expression/bound_unnest_expression.hpp>
#include "window_limit.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/native_planning/range.hpp"
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include "lemo/plan/native_aggregate.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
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
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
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
namespace {
namespace d = duckdb;
constexpr size_t max_payload = 8 * 1024 * 1024;

void require(bool condition, const char *message) {
    if (!condition) throw std::invalid_argument(message);
}
void check_version() {
    require(std::string(d::DuckDB::LibraryVersion()) == "v2.0.0", "native planning requires DuckDB v2.0.0");
}
void validate_source(const NativeFragmentSource &source) {
    require(source.port && !source.identity.empty(), "native source requires port and fixed identity");
    require(!source.types.empty() && source.types.size() == source.names.size() && source.types.size() <= 10000,
        "native source schema width mismatch");
    std::set<std::string> names;
    for (const auto &name : source.names)
        require(!name.empty() && names.insert(name).second, "native source names must be unique and nonempty");
}
bool same_types(const std::vector<d::LogicalType> &left, const std::vector<d::LogicalType> &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i)
        if (!left[i].EqualsIncludingCollation(right[i])) return false;
    return true;
}
void check_source(const NativeFragmentSource &actual, const NativeFragmentSource &expected) {
    require(actual.port == expected.port && actual.identity == expected.identity,
        ("native fragment source identity mismatch: "+std::to_string(actual.port)+":"+actual.identity+" versus "+std::to_string(expected.port)+":"+expected.identity).c_str());
    require(actual.names == expected.names && same_types(actual.types, expected.types),
        "native fragment source schema mismatch");
}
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
const NativeFragmentSource &registered_source(d::ClientContext &context, uint32_t port) {
    auto state = context.registered_state->Get<SourceState>("lemo_native_sources_v1");
    require(state && state->sources.count(port), "native source not registered on this connection");
    return state->sources.at(port);
}
struct SourceData : d::FunctionData {
    explicit SourceData(NativeFragmentSource source_p) : source(std::move(source_p)) {}
    NativeFragmentSource source;
    uint64_t slice=UINT64_MAX;
    d::unique_ptr<d::FunctionData> Copy() const override {
        auto result=d::make_uniq<SourceData>(source);result->slice=slice;return result;
    }
    bool Equals(const d::FunctionData &other) const override {
        const auto &rhs = other.Cast<SourceData>().source;
        return slice == other.Cast<SourceData>().slice && source.port == rhs.port && source.identity == rhs.identity && source.names == rhs.names &&
            same_types(source.types, rhs.types);
    }
};
d::unique_ptr<d::FunctionData> bind_source(d::ClientContext &context, d::TableFunctionBindInput &input,
    d::vector<d::LogicalType> &types, d::vector<d::Identifier> &names) {
    const auto &source = registered_source(context, input.info->Cast<SourceInfo>().port);
    types.assign(source.types.begin(), source.types.end());
    for (const auto &name : source.names) names.emplace_back(name);
    auto result=d::make_uniq<SourceData>(source);
    if(!input.inputs.empty())result->slice=d::BigIntValue::Get(input.inputs[0]);
    return result;
}
struct InputGlobal : d::GlobalTableFunctionState {
    std::shared_ptr<NativeInputScan> scan;
    d::unique_ptr<d::GlobalTableFunctionState> native;
    d::idx_t MaxThreads() const override {return native?native->MaxThreads():1;}
};
struct InputLocal : d::LocalTableFunctionState { d::unique_ptr<d::LocalTableFunctionState> native; };
d::unique_ptr<d::GlobalTableFunctionState> init_input(d::ClientContext &context,d::TableFunctionInitInput &input) {
    auto state=context.registered_state->Get<SourceState>("lemo_native_sources_v1");
    const auto &binding=input.bind_data->Cast<SourceData>();
    require(state && state->readers.count(binding.source.port),"native fragment source must be replaced before execution");
    auto result=d::make_uniq<InputGlobal>();result->scan=state->readers.at(binding.source.port)(context,binding.slice);
    result->native=result->scan->init_global(context,input);return result;
}
d::unique_ptr<d::LocalTableFunctionState> init_input_local(d::ExecutionContext &context,d::TableFunctionInitInput &input,d::GlobalTableFunctionState *global) {
    auto &state=global->Cast<InputGlobal>();
    auto result=d::make_uniq<InputLocal>();result->native=state.scan->init_local(context,input,state.native.get());return result;
}
void execute_source(d::ClientContext &context, d::TableFunctionInput &input, d::DataChunk &output) {
    context.InterruptCheck();
    auto &global=input.global_state->Cast<InputGlobal>();
    d::TableFunctionInput native(input.bind_data,input.local_state->Cast<InputLocal>().native.get(),global.native.get());
    native.results_execution_mode=input.results_execution_mode;native.interrupt_state=input.interrupt_state;
    global.scan->scan(context,native,output);input.async_result=std::move(native.async_result);
    context.InterruptCheck();
}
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
void serialize_source(d::Serializer &serializer, const d::optional_ptr<d::FunctionData> data,
    const d::BoundTableFunction &) {
    const auto &source = data->Cast<SourceData>().source;
    serializer.WriteProperty(100, "port", source.port);
    serializer.WriteProperty(101, "identity", source.identity);
    serializer.WriteProperty(102, "names", d::vector<d::string>(source.names.begin(), source.names.end()));
    serializer.WriteProperty(103, "types", d::vector<d::LogicalType>(source.types.begin(), source.types.end()));
    serializer.WriteProperty(104,"slice",data->Cast<SourceData>().slice);
}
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

const d::Expression &range_operand(const d::Expression &expression) {
    const d::Expression *current=&expression;
    while(d::BoundCastExpression::IsCast(*current)) {
        const auto &cast=current->Cast<d::BoundFunctionExpression>();
        require(d::BoundCastExpression::HasValidBindData(cast),"native RANGE cast binding");
        if(d::BoundCastExpression::IsTryCast(cast))break;
        current=&d::BoundCastExpression::Child(cast);
    }
    return *current;
}
void validate_range_boundary_shape(const d::BoundWindowExpression &window,bool start) {
    const auto boundary=start?window.WindowStart():window.WindowEnd();
    const auto &endpoint=start?window.StartExpr():window.EndExpr();
    const auto &origin=start?window.SQLRangeStartBoundary():window.SQLRangeEndBoundary();
    require(window.OrderBy().size()==1 && endpoint,"native RANGE boundary order/endpoint");
    const auto &order=window.OrderBy()[0];
    if(origin)require(origin->boundary==boundary && origin->direction==order.type,"native RANGE boundary direction");
    const bool ascending=order.type==d::OrderType::ASCENDING;
    require(ascending || order.type==d::OrderType::DESCENDING,"native RANGE order direction");
    require(endpoint->GetReturnType().EqualsIncludingCollation(order.expression->GetReturnType()),"native RANGE endpoint type");
    const auto validate_offset=[](const d::Expression &offset) {
        require(offset.IsFoldable() && !offset.IsVolatile(),"native RANGE offset must be initialization-time value");
        require(offset.GetReturnType().IsNumeric() || offset.GetReturnType()==d::LogicalType::INTERVAL,"native RANGE offset type");
    };
    // SQL-export metadata is a precise fast path when it survived native
    // optimization. It is not required for execution (notably typed NULL).
    if(origin) {
        auto original_order=d::WindowRangeCast::Match(*order.expression,window.SQLRangeOrderCasts());
        if(original_order && (!window.SQLRangeOrderType().IsComplete() ||
            original_order->GetReturnType().EqualsIncludingCollation(window.SQLRangeOrderType()))) {
            if(auto offset=origin->Match(*endpoint,*original_order)) {validate_offset(*offset);return;}
        }
    }
    const auto &actual_order=range_operand(*order.expression);
    const auto &actual_endpoint=range_operand(*endpoint);
    if(actual_endpoint.GetExpressionClass()==d::ExpressionClass::BOUND_CONSTANT) {
        const auto &value=actual_endpoint.Cast<d::BoundConstantExpression>().GetValue();
        if(value.IsNull() || actual_order.IsFoldable())return;
    }
    // Algebraic simplification may replace order +/- zero by order itself.
    if(d::Expression::Equals(actual_endpoint,actual_order))return;
    require(actual_endpoint.GetExpressionClass()==d::ExpressionClass::BOUND_FUNCTION,"native RANGE endpoint shape");
    const auto &call=actual_endpoint.Cast<d::BoundFunctionExpression>();
    const auto name=call.Function().GetName().GetIdentifierName();
    // Binding/inlining can express subtraction as addition of a negated offset.
    // The native range kernel checks the resulting endpoint against its boundary.
    require((name=="-" || name=="+") && call.GetChildren().size()==2,"native RANGE endpoint arithmetic");
    const auto matches_order=[&](const d::Expression &input) {
        return d::Expression::Equals(range_operand(input),actual_order);
    };
    if(matches_order(*call.GetChildren()[0])) {validate_offset(*call.GetChildren()[1]);return;}
    // Addition can be commuted by native expression rewriting; subtraction cannot.
    if(name=="+" && matches_order(*call.GetChildren()[1])) {validate_offset(*call.GetChildren()[0]);return;}
    throw std::invalid_argument("native RANGE endpoint order identity mismatch");
}

void validate_range_boundary(const d::BoundWindowExpression &window,bool start) {
    try {validate_range_boundary_shape(window,start);}
    catch(const std::invalid_argument &error) {
        const auto &endpoint=start?window.StartExpr():window.EndExpr();
        const auto &origin=start?window.SQLRangeStartBoundary():window.SQLRangeEndBoundary();
        const auto &retained=start?window.SQLRangeStart():window.SQLRangeEnd();
        std::string detail=std::string(error.what())+" ["+(start?"start":"end")+" boundary="+
            std::to_string(unsigned(start?window.WindowStart():window.WindowEnd()))+" order_count="+std::to_string(window.OrderBy().size());
        for(const auto &order:window.OrderBy())detail+=" order="+order.expression->ToString()+":"+order.expression->GetReturnType().ToString()+
            " direction="+std::to_string(unsigned(order.type));
        detail+=" endpoint="+(endpoint?endpoint->ToString()+":"+endpoint->GetReturnType().ToString():"<none>")+
            " retained="+(retained?retained->ToString():"<none>")+" origin="+(origin?origin->function_name.ToString():"<none>");
        if(origin)detail+=" origin_types="+origin->order_type.ToString()+","+origin->offset_type.ToString()+"->"+origin->return_type.ToString()+
            " origin_boundary="+std::to_string(unsigned(origin->boundary))+" origin_direction="+std::to_string(unsigned(origin->direction))+
            " order_casts="+std::to_string(origin->order_casts.size())+" result_casts="+std::to_string(origin->result_casts.size());
        throw std::invalid_argument(detail+"]");
    }
}

// Fixed definitions are captured from the existing engine before publication.
bool integer_series_get(const d::LogicalGet &get) {
    ensure_native_builtin_identities();
    const auto &actual=get.function;
    const auto matches=[&](const d::TableFunction &expected) {
        if(actual.GetName()!=expected.GetName() || actual.bind!=expected.bind || actual.in_out_function!=expected.in_out_function ||
            actual.init_local!=expected.init_local || actual.init_global!=expected.init_global || actual.function!=expected.function ||
            actual.cardinality!=expected.cardinality || actual.parallelism!=expected.parallelism || static_cast<const d::BaseTableFunction &>(actual).return_type!=static_cast<const d::BaseTableFunction &>(expected).return_type)return false;
        const auto &signature=actual.GetSignature();
        if(signature.GetPositionalParameterCount()!=3)return false;
        for(size_t i=0;i<3;++i)if(signature.GetParameter(i).GetType()!=d::LogicalType::BIGINT)return false;
        return true;
    };
    // The fixed kernel has distinct inclusive/exclusive bind and execution
    // callbacks. Preserve both exact identities; a name cannot supply proof.
    return matches(fixed_integer_series_identity()) || matches(fixed_integer_range_identity());
}
bool validate_if_integer_series(const d::LogicalGet &get) {
    if (!integer_series_get(get)) return false;
    require(!get.bind_data && !get.bind_info && get.parameters.empty() && get.named_parameters.empty() && get.children.size()==1 &&
        get.input_table_types==d::vector<d::LogicalType>(3,d::LogicalType::BIGINT),"native generator requires three-column streaming input");
    require(get.children[0]->types.size()>=3,"native generator seed width");
    for(size_t i=0;i<3;++i)require(get.children[0]->types[i]==d::LogicalType::BIGINT,"native generator seed type");
    const bool ordinal=get.ordinality_idx.IsValid();
    require(get.returned_types==d::vector<d::LogicalType>(ordinal?2:1,d::LogicalType::BIGINT) && (!ordinal || get.ordinality_idx.GetIndex()==1),"native generator output/ordinality type");
    require(!get.table_filters.HasFilters() && !get.at_clause,"native generator scan metadata");
    for(const auto &column:get.GetColumnIds())require(!column.IsVirtualColumn() && column.HasPrimaryIndex() && column.GetPrimaryIndex()<get.returned_types.size() && !column.HasChildren(),"native generator output column");
    for(auto column:get.projected_input)require(column<get.children[0]->types.size(),"native generator projected input");
    return true;
}
bool generators_graph(d::LogicalOperator &root) {
    bool found = root.type == d::LogicalOperatorType::LOGICAL_GET &&
        validate_if_integer_series(root.Cast<d::LogicalGet>());
    for(auto &child:root.children)found=generators_graph(*child)||found;return found;
}

// Explicit first-slice surface, not a claim to support every native operator/CTE/Delim region.
bool state_window_graph(const d::LogicalOperator &op) {
    for(const auto &e:op.expressions)if(e->GetExpressionClass()==d::ExpressionClass::BOUND_WINDOW) {
        const auto &w=e->Cast<d::BoundWindowExpression>();
        if(w.AggregateFunction() && w.AggregateFunction()->GetName().GetIdentifierName()=="combine_aggr")return true;
    }
    for(const auto &child:op.children)if(state_window_graph(*child))return true;
    return false;
}
void prove_state_windows(d::ClientContext &context,d::LogicalOperator &op) {
    for(const auto &e:op.expressions)if(e->GetExpressionClass()==d::ExpressionClass::BOUND_WINDOW) {
        const auto &w=e->Cast<d::BoundWindowExpression>();
        if(!w.AggregateFunction() || w.AggregateFunction()->GetName().GetIdentifierName()!="combine_aggr")continue;
        require(w.GetReturnType().IsAggregateState() && w.GetChildren().size()==1 &&
            w.GetChildren()[0]->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF &&
            w.GetChildren()[0]->GetReturnType()==w.GetReturnType() && !w.Filter(),"state Window type/argument");
        (void)native_boundary_storage_type(w.GetReturnType());
        auto &entry=d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(context,
            d::QualifiedName("system","main",d::Identifier("combine_aggr")));
        d::vector<std::pair<d::Identifier,d::unique_ptr<d::Expression>>> args;
        args.emplace_back(d::Identifier(),w.GetChildren()[0]->Copy());
        d::FunctionBinder binder(context);d::ErrorData error;
        auto expected=binder.BindAggregateFunction(entry,std::move(args),error);
        if(!expected)error.Throw();
        require(*w.AggregateFunction()==expected->Function() &&
            d::FunctionData::Equals(w.BindInfo().get(),expected->BindInfo().get()),"state Window native callback/bind proof");
    }
    for(auto &child:op.children)prove_state_windows(context,*child);
}
void validate_fragment(d::LogicalOperator &op, size_t depth = 0, std::vector<d::vector<d::LogicalType>> domains = {}, bool extended_nested_loop=true, bool state_window=false, bool sampled_range=false, bool expand=false) {
    require(depth < 128, "native fragment depth limit");
    using K = d::LogicalOperatorType;
    switch (op.type) {
    case K::LOGICAL_DELIM_JOIN: {
        const auto &join=op.Cast<d::LogicalComparisonJoin>();
        require(op.children.size()==2 && !join.duplicate_eliminated_columns.empty() && !join.conditions.empty(),"native DelimJoin shape/domain");
        const auto domain_side=join.delim_flipped?1u:0u;
        d::vector<d::LogicalType> types;
        for(const auto &column:join.duplicate_eliminated_columns) {require(bool(column),"missing native Delim domain column");types.push_back(column->GetReturnType());}
        validate_fragment(*op.children[domain_side],depth+1,domains,extended_nested_loop,state_window,sampled_range,expand);
        domains.push_back(std::move(types));
        validate_fragment(*op.children[1-domain_side],depth+1,domains,extended_nested_loop,state_window,sampled_range,expand);
        return;
    }
    case K::LOGICAL_DELIM_GET: {
        const auto &get=op.Cast<d::LogicalDelimGet>();
        require(op.children.empty() && !get.chunk_types.empty(),"native DelimGet shape");
        bool matched=false;for(const auto &domain:domains)if(domain==get.chunk_types)matched=true;
        require(matched,"native DelimGet outside matching closed domain");
        break;
    }
    case K::LOGICAL_CHUNK_GET: {
        const auto &values=op.Cast<d::LogicalColumnDataGet>();
        require(op.children.empty() && values.collection && !values.chunk_types.empty() &&
            values.chunk_types.size()<=10000 && values.collection->Types()==values.chunk_types &&
            values.collection->Count()<=10000/values.chunk_types.size(),"native constant collection shape/budget");
        break;
    }
    case K::LOGICAL_EXPRESSION_GET: {
        const auto &values=op.Cast<d::LogicalExpressionGet>();
        require(op.children.size()==1 && !values.expr_types.empty() && values.expr_types.size()<=10000 &&
            values.expressions.size()<=10000 && values.expressions.size()*values.expr_types.size()<=10000,"native VALUES input shape/budget");
        for(const auto &row:values.expressions) {
            require(row.size()==values.expr_types.size(),"native VALUES row width");
            for(size_t i=0;i<row.size();++i)require(row[i] && row[i]->GetReturnType()==values.expr_types[i],"native VALUES cell type");
        }
        break;
    }
    case K::LOGICAL_GET: {
        auto &get = op.Cast<d::LogicalGet>();
        if (!validate_if_integer_series(get)) {
            require(get.function.bind == bind_source && get.bind_data && get.children.empty(),"native fragment requires registered source proxies or builtin generator");
            require(!get.table_filters.HasFilters() && get.projected_input.empty(),"unsupported native scan pushdown");
        }
        break;
    }
    case K::LOGICAL_UNNEST:
        require(sampled_range || expand,"UNNEST requires exact sampled Range or Expand proof");break;
    case K::LOGICAL_PROJECTION: case K::LOGICAL_FILTER: case K::LOGICAL_COMPARISON_JOIN:
    case K::LOGICAL_CROSS_PRODUCT: case K::LOGICAL_ORDER_BY: case K::LOGICAL_LIMIT:
    case K::LOGICAL_TOP_N: case K::LOGICAL_EMPTY_RESULT: case K::LOGICAL_DUMMY_SCAN:
    case K::LOGICAL_AGGREGATE_AND_GROUP_BY:
    case K::LOGICAL_UNION: case K::LOGICAL_DISTINCT:
    case K::LOGICAL_MATERIALIZED_CTE: case K::LOGICAL_CTE_REF:
        break;
    case K::LOGICAL_INTERSECT: case K::LOGICAL_EXCEPT: {
        const auto &set=op.Cast<d::LogicalSetOperation>();
        require(op.children.size()==2 && set.column_count==op.types.size() && !op.types.empty(),"native set operation shape");
        for(const auto &child:op.children)require(child->types==op.types,"native set operation branch type mismatch");
        break;
    }
    case K::LOGICAL_ANY_JOIN: {
        const auto &join=op.Cast<d::LogicalAnyJoin>();
        require(op.children.size()==2 && join.condition && join.condition->GetReturnType()==d::LogicalType::BOOLEAN,
            "native arbitrary Join condition");
        using J=d::JoinType;
        require(join.join_type==J::INNER || join.join_type==J::LEFT || join.join_type==J::RIGHT || join.join_type==J::OUTER || (extended_nested_loop && (join.join_type==J::SEMI || join.join_type==J::ANTI)),
            "unsupported native arbitrary Join type");
        break;
    }
    case K::LOGICAL_WINDOW: {
        require(op.children.size()==1 && !op.expressions.empty(),"native window shape");
        for(const auto &expression:op.expressions) {
            require(expression->GetExpressionClass()==d::ExpressionClass::BOUND_WINDOW,"native window expression");
            const auto &window=expression->Cast<d::BoundWindowExpression>();
            require(bool(window.AggregateFunction())!=bool(window.WindowFunction()),"native window function binding");
            const auto name=window.AggregateFunction()?window.AggregateFunction()->GetName().GetIdentifierName():
                window.WindowFunction()->GetName().GetIdentifierName();
            const auto public_name=name=="sum_no_overflow"?"sum":name=="rank_dense"?"dense_rank":
                name=="count" && window.GetChildren().empty()?"count_star":name;
            try {if(!(state_window && name=="combine_aggr"))native_window_contract(public_name,window.GetChildren().size(),bool(window.Filter()));}
            catch(const std::invalid_argument &error) {
                throw std::invalid_argument(std::string(error.what())+": bound window "+name+" arguments="+
                    std::to_string(window.GetChildren().size()));
            }
            require(!window.Filter() || window.Filter()->GetReturnType()==d::LogicalType::BOOLEAN,"native window FILTER type");
            require(!window.Distinct() && !window.IgnoreNulls() && window.ArgOrders().empty(),
                "unsupported native window modifiers");
            using X=d::WindowExcludeMode;
            require(window.WindowExclude()==X::NO_OTHER || window.WindowExclude()==X::CURRENT_ROW ||
                window.WindowExclude()==X::GROUP || window.WindowExclude()==X::TIES,"unsupported native window exclusion");
            using B=d::WindowBoundary;
            const auto unit=[](B boundary) {
                switch(boundary) {
                case B::UNBOUNDED_PRECEDING:case B::UNBOUNDED_FOLLOWING:return 0;
                case B::CURRENT_ROW_ROWS:case B::EXPR_PRECEDING_ROWS:case B::EXPR_FOLLOWING_ROWS:return 1;
                case B::CURRENT_ROW_RANGE:case B::EXPR_PRECEDING_RANGE:case B::EXPR_FOLLOWING_RANGE:return 2;
                case B::CURRENT_ROW_GROUPS:case B::EXPR_PRECEDING_GROUPS:case B::EXPR_FOLLOWING_GROUPS:return 3;
                default:throw std::invalid_argument("native RANGE offsets are unsupported");
                }
            };
            const auto start_unit=unit(window.WindowStart()),end_unit=unit(window.WindowEnd());
            require(!start_unit || !end_unit || start_unit==end_unit,"native window frame unit mismatch");
            bool consumes_frame = true;
            if (window.WindowFunction() && window.WindowFunction()->HasBoundsCallback()) {
                d::WindowBoundsSet bounds;
                window.WindowFunction()->GetBounds(bounds, window);
                consumes_frame = bounds.count(d::FRAME_BEGIN) || bounds.count(d::FRAME_END);
            }
            const auto offset=[&](B boundary,const d::unique_ptr<d::Expression> &value,bool start) {
                if(boundary==B::EXPR_PRECEDING_RANGE || boundary==B::EXPR_FOLLOWING_RANGE) {
                    require(window.OrderBy().size()==1 && value,"native RANGE boundary order/endpoint");
                    // Match the native executor's bounds demand. An unused frame
                    // can retain differently typed arithmetic after optimization;
                    // only consumers of frame bounds need the RANGE proof.
                    if (consumes_frame) validate_range_boundary(window,start);
                    return;
                }
                const bool bounded=boundary==B::EXPR_PRECEDING_ROWS || boundary==B::EXPR_FOLLOWING_ROWS ||
                    boundary==B::EXPR_PRECEDING_GROUPS || boundary==B::EXPR_FOLLOWING_GROUPS;
                require(bool(value)==bounded,"native window boundary expression mismatch");
                if(!bounded)return;
                require(value->GetReturnType()==d::LogicalType::BIGINT,
                    "native window offset requires BIGINT");
                // DuckDB owns NULL/negative frame evaluation, including frame
                // attributes ignored by ranking and offset functions.
            };
            offset(window.WindowStart(),window.StartExpr(),true);offset(window.WindowEnd(),window.EndExpr(),false);

        }
        break;
    }
    default: throw std::invalid_argument("unsupported native fragment operator: " + op.GetName());
    }
    for (auto &child : op.children) validate_fragment(*child, depth + 1, domains,extended_nested_loop,state_window,sampled_range,expand);
}

void replace_sources(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder,
    const std::map<uint32_t, const NativeFragmentInput *> &inputs, std::set<uint32_t> &used,
    d::ColumnBindingReplacer &replacer, std::map<d::TableIndex,uint32_t> *shared_references) {
    if (op->type != d::LogicalOperatorType::LOGICAL_GET) {
        for (auto &child : op->children) replace_sources(child, binder, inputs, used, replacer, shared_references);
        return;
    }
    auto &get = op->Cast<d::LogicalGet>();
    if(validate_if_integer_series(get)){for(auto &child:op->children)replace_sources(child,binder,inputs,used,replacer,shared_references);return;}
    require(get.function.bind==bind_source && get.bind_data,"native replacement requires source proxy");
    const auto &source = get.bind_data->Cast<SourceData>().source;
    const auto found = inputs.find(source.port);
    require(found != inputs.end(), "missing native fragment input");
    const auto &input = *found->second;
    check_source(input.source, source);
    require(bool(input.query) != bool(input.logical), "native input requires one query or owned plan");
    auto child_binder = d::Binder::CreateBinder(binder.context, &binder);
    d::BoundStatement bound;
    if (input.logical) {
        auto copied = copy_native_logical_plan(*child_binder, *input.logical);
        require(shared_references || copied.shared_references.empty(), "shared input outside execution region");
        if (shared_references) shared_references->insert(copied.shared_references.begin(), copied.shared_references.end());
        bound.plan = std::move(copied.root);
        bound.types = input.logical->types;
        bound.names = input.logical->names;
    } else {
        auto query = input.query->Copy();
        bound = child_binder->Bind(*query);
    }
    require(same_types(std::vector<d::LogicalType>(bound.types.begin(), bound.types.end()), source.types),
        "native fragment input type mismatch");
    require(bound.names.size() == source.names.size(), "native fragment input field mapping mismatch");
    for (size_t i = 0; i < source.names.size(); ++i)
        require(bound.names[i].GetIdentifierName() == source.names[i], "native fragment input field mapping mismatch");
    bound.plan->ResolveOperatorTypes();
    const auto actual_bindings = bound.plan->GetColumnBindings();
    const auto old_bindings = get.GetColumnBindings();
    d::vector<d::unique_ptr<d::Expression>> expressions;
    for (const auto &binding : old_bindings) {
        const auto &column = get.GetColumnIds().at(binding.column_index.GetIndexUnsafe());
        require(column.HasPrimaryIndex() && !column.IsVirtualColumn() && !column.HasChildren(),
            "unsupported native source column");
        const auto index = column.GetPrimaryIndex();
        require(index < actual_bindings.size(), "native fragment input column mismatch");
        expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(source.types[index], actual_bindings[index]));
    }
    auto projection = d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(), std::move(expressions));
    projection->children.push_back(std::move(bound.plan));
    projection->ResolveOperatorTypes();
    require(same_types(std::vector<d::LogicalType>(projection->types.begin(), projection->types.end()),
        std::vector<d::LogicalType>(get.types.begin(), get.types.end())), "native fragment projected schema mismatch");
    replacer.AddReplacements(old_bindings, projection->GetColumnBindings());
    used.insert(source.port);
    op = std::move(projection);
}

// The incoming tree is already owned: seed indices without deserializing its
// old proxies in this connection, then bind only the replacement queries.
void rebind_owned_sources(d::Connection &connection, d::unique_ptr<d::LogicalOperator> &root,
    const std::map<uint32_t, const NativeFragmentInput *> &by_port, const std::vector<d::LogicalType> &types,
    std::map<d::TableIndex,uint32_t> *shared_references = nullptr) {
    auto binder = d::Binder::CreateBinder(*connection.context);
    d::LogicalPlanStatement statement(std::move(root));
    auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
    root = std::move(bound.plan);
    d::ColumnBindingReplacer replacer;
    std::set<uint32_t> used;
    replace_sources(root, *binder, by_port, used, replacer, shared_references);
    require(used.size() == by_port.size(), "unused native fragment input");
    replacer.VisitOperator(*root);
    root->ResolveOperatorTypes();
    d::Planner::VerifyPlan(*connection.context, root);
    require(same_types(std::vector<d::LogicalType>(root->types.begin(), root->types.end()), types),
        "native fragment rebuilt result type mismatch");
}
} // namespace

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

void register_native_fragment_source(d::Connection &connection, const NativeFragmentSource &source,
        std::optional<uint64_t> estimated_rows, const NativeSourceRanges &ranges) {
    check_version(); validate_source(source);
    for (const auto &entry : ranges) {
        const auto &low = entry.second.first, &high = entry.second.second;
        require(entry.first < source.types.size() && !low.IsNull() && !high.IsNull() &&
            low.type().EqualsIncludingCollation(source.types[entry.first]) &&
            high.type().EqualsIncludingCollation(source.types[entry.first]) && low <= high,
            "native source range differs from its physical column");
    }
    // A shared Worker database stores immutable function definitions; source contracts
    // belong to the task connection. Serialize only our registration DDL, never execution.
    static std::mutex registration_mutex;
    std::lock_guard<std::mutex> guard(registration_mutex);
    connection.context->RunFunctionInTransaction([&] {
        d::TableFunction function(d::Identifier(native_source_function(source.port)),
            d::vector<d::LogicalType>{}, execute_source, bind_source, init_input, init_input_local);
        function.function_info = d::make_shared_ptr<SourceInfo>(source.port);
        function.projection_pushdown = true;
        function.filter_pushdown = source.port>=1024;
        function.filter_prune = source.port>=1024;
        function.supports_pushdown_type=[](const d::FunctionData &data,d::idx_t column) {
            const auto &types=data.Cast<SourceData>().source.types;
            return column<types.size() && !native_value_codec_type(types[column]);
        };
        function.cardinality = source_cardinality;
        function.statistics = source_statistics;
        function.serialize = serialize_source; function.deserialize = deserialize_source;
        d::TableFunctionSet functions(function.name);functions.AddFunction(function);
        function.GetSignature()=d::FunctionSignature(d::vector<d::LogicalType>{d::LogicalType::BIGINT},function.GetSignature().GetReturnType());functions.AddFunction(std::move(function));
        d::CreateTableFunctionInfo info(std::move(functions));
        info.on_conflict = d::OnCreateConflict::IGNORE_ON_CONFLICT;
        d::Catalog::GetSystemCatalog(*connection.context).CreateTableFunction(*connection.context, info);
        auto &entry = d::Catalog::GetEntry<d::TableFunctionCatalogEntry>(*connection.context,
            d::QualifiedName("system", "main", d::Identifier(native_source_function(source.port))));
        require(entry.functions.GetFunctionByArguments(*connection.context, {})->bind == bind_source,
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
namespace {
struct PayloadSource {
    NativeFragmentSource value;
    void Serialize(d::Serializer &s) const {
        s.WriteProperty(100,"port",value.port);s.WriteProperty(101,"identity",value.identity);
        s.WriteProperty(102,"names",d::vector<d::string>(value.names.begin(),value.names.end()));
        s.WriteProperty(103,"types",d::vector<d::LogicalType>(value.types.begin(),value.types.end()));
    }
    static PayloadSource Deserialize(d::Deserializer &s) {
        PayloadSource result;auto &v=result.value;v.port=s.ReadProperty<uint32_t>(100,"port");
        v.identity=s.ReadProperty<d::string>(101,"identity");
        auto names=s.ReadProperty<d::vector<d::string>>(102,"names");v.names.assign(names.begin(),names.end());
        auto types=s.ReadProperty<d::vector<d::LogicalType>>(103,"types");v.types.assign(types.begin(),types.end());
        validate_source(v);return result;
    }
};
struct Payload {
    d::vector<PayloadSource> sources;
    d::vector<d::LogicalType> outputs;
    std::string plan;
    void Serialize(d::Serializer &s) const {
        s.WriteProperty(100,"version",uint32_t(1));s.WriteProperty(101,"sources",sources);
        s.WriteProperty(102,"outputs",outputs);s.WriteProperty(103,"plan",plan);
    }
    static Payload Deserialize(d::Deserializer &s) {
        require(s.ReadProperty<uint32_t>(100,"version")==1,"native I/O layout version mismatch");
        Payload result;result.sources=s.ReadProperty<d::vector<PayloadSource>>(101,"sources");
        result.outputs=s.ReadProperty<d::vector<d::LogicalType>>(102,"outputs");
        result.plan=s.ReadProperty<d::string>(103,"plan");return result;
    }
};
}
NativeFragmentLayout native_fragment_layout(d::Connection &connection,const std::string &bytes) {
    require(!bytes.empty() && bytes.size()<=max_payload,"native I/O payload size limit");
    d::MemoryStream stream(reinterpret_cast<d::data_ptr_t>(const_cast<char *>(bytes.data())),bytes.size());
    d::BinaryDeserializer decoder(stream);decoder.Begin();auto payload=Payload::Deserialize(decoder);decoder.End();
    require(stream.GetPosition()==bytes.size(),"trailing native fragment payload");
    require(payload.sources.size()<=128 && !payload.outputs.empty() && payload.outputs.size()<=10000 && !payload.plan.empty(),"invalid native I/O layout");
    NativeFragmentLayout result;result.outputs.assign(payload.outputs.begin(),payload.outputs.end());result.plan=std::move(payload.plan);
    auto binder=d::Binder::CreateBinder(*connection.context);
    for(auto &source:payload.sources) {
        for(auto &type:source.value.types)binder->BindLogicalType(type);
        result.sources.push_back(std::move(source.value));
    }
    for(auto &type:result.outputs)binder->BindLogicalType(type);
    return result;
}

NativeLogicalPlan copy_native_logical_plan(d::Binder &binder, NativeLogicalPlan &source) {
    NativeLogicalPlan result;
    // An unused aggregate index can legally overlap an imported child's active
    // index. The pinned deep copier maps all three aggregate indices, including
    // unused ones, and would overwrite that child's replacement. Give only
    // conflicting unused slots fresh identities in a private copy first.
    std::set<d::TableIndex> active;
    d::idx_t next_index=0;
    const auto remember=[&](d::TableIndex index) {
        if(!index.IsValid())return;
        require(index.index<std::numeric_limits<d::idx_t>::max()-1,"native copy table index exhausted");
        next_index=std::max(next_index,index.index+1);
    };
    const auto collect=[&](const auto &self,d::LogicalOperator &op)->void {
        for(const auto index:op.GetTableIndex())remember(index);
        for(const auto &binding:op.GetColumnBindings()) {remember(binding.table_index);active.insert(binding.table_index);}
        for(auto &child:op.children)self(self,*child);
    };collect(collect,*source.root);
    const auto unused=[&](d::LogicalOperator &op,const auto &visit) {
        if(op.type!=d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY)return;
        auto &aggregate=op.Cast<d::LogicalAggregate>();
        if(aggregate.groups.empty())visit(aggregate.group_index);
        if(aggregate.expressions.empty())visit(aggregate.aggregate_index);
        if(aggregate.grouping_functions.empty())visit(aggregate.groupings_index);
    };
    bool conflict=false;
    const auto detect=[&](const auto &self,d::LogicalOperator &op)->void {
        unused(op,[&](d::TableIndex &index){conflict|=index.IsValid() && active.count(index);});
        for(auto &child:op.children)self(self,*child);
    };detect(detect,*source.root);
    d::unique_ptr<d::LogicalOperator> normalized;
    if(conflict) {
        normalized=source.root->Copy(binder.context);
        const auto normalize=[&](const auto &self,d::LogicalOperator &op)->void {
            unused(op,[&](d::TableIndex &index){if(index.IsValid() && active.count(index)) {
                require(next_index<std::numeric_limits<d::idx_t>::max(),"native copy table index exhausted");
                index=d::TableIndex(next_index++);
            }});
            for(auto &child:op.children)self(self,*child);
        };normalize(normalize,*normalized);
    }
    d::LogicalOperatorDeepCopy copy(binder, nullptr);
    result.root = copy.DeepCopy(conflict?normalized:source.root);
    result.names = source.names; result.types = source.types;
    if (source.shared_references.empty()) return result;
    // DeepCopy remaps relation indexes and may restore projection maps with
    // projections. Native CTERef occurrences retain traversal order.
    const auto references = [](d::LogicalOperator &root) {
        std::vector<d::LogicalCTERef *> refs;
        const auto visit = [&](const auto &self, d::LogicalOperator &op) -> void {
            if (op.type == d::LogicalOperatorType::LOGICAL_CTE_REF) refs.push_back(&op.Cast<d::LogicalCTERef>());
            for (auto &child : op.children) self(self,*child);
        };
        visit(visit,root); return refs;
    };
    const auto before = references(*source.root), after = references(*result.root);
    require(before.size() == after.size(), "native shared copy changed reference count");
    for (size_t i = 0; i < before.size(); ++i) {
        const auto found = source.shared_references.find(before[i]->table_index);
        if (found != source.shared_references.end())
            result.shared_references.emplace(after[i]->table_index, found->second);
    }
    require(result.shared_references.size() == source.shared_references.size(), "native shared copy lost reference");
    return result;
}
NativeLogicalPlan plan_native_query(d::Connection &connection, d::unique_ptr<d::SQLStatement> statement,
    const std::function<void(d::unique_ptr<d::LogicalOperator> &, d::Binder &)> &prepare) {
    check_version();

    require(statement && statement->type == d::StatementType::SELECT_STATEMENT,
        "native planning first slice accepts SELECT only");
    NativeLogicalPlan result;
    connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*connection.context);
        { StartupTrace timing("master","native.binder"); planner.CreatePlan(std::move(statement)); }

        require(planner.properties.bound_all_parameters && planner.plan, "native query has unresolved parameters");
        if (prepare) {
            prepare(planner.plan, *planner.binder);
            planner.plan->ResolveOperatorTypes();
            d::Planner::VerifyPlan(*connection.context, planner.plan);
        }
        { StartupTrace timing("master","native.optimizer"); planner.Optimize(); }
        { StartupTrace timing("master","native.resolve_types"); planner.plan->ResolveOperatorTypes(); }
        { StartupTrace timing("master","native.fragment_validate"); validate_fragment(*planner.plan); }
        result.names = std::move(planner.names); result.types = std::move(planner.types);
        result.root = std::move(planner.plan);
    });
    return result;
}

namespace {
bool row_local(d::LogicalOperator &op, std::vector<uint32_t> &ports, bool ordered_source=false) {
    if (op.type == d::LogicalOperatorType::LOGICAL_GET) {
        auto &get = op.Cast<d::LogicalGet>();
        if (!get.bind_data || get.function.bind != bind_source) return false;
        ports.push_back(get.bind_data->Cast<SourceData>().source.port);
        return true;
    }
    if ((op.type != d::LogicalOperatorType::LOGICAL_PROJECTION && op.type != d::LogicalOperatorType::LOGICAL_FILTER &&
        !(ordered_source && op.type==d::LogicalOperatorType::LOGICAL_ORDER_BY)) ||
        op.children.size() != 1) return false;
    return row_local(*op.children[0], ports,ordered_source);
}
std::optional<NativeHashKey> source_key(d::LogicalOperator &op, d::ColumnBinding binding,bool ordered_source=false) {
    const auto bindings = op.GetColumnBindings();
    const auto found = std::find(bindings.begin(), bindings.end(), binding);
    if (found == bindings.end()) return {};
    const auto index = static_cast<size_t>(found - bindings.begin());
    if (op.type == d::LogicalOperatorType::LOGICAL_GET) {
        auto &get = op.Cast<d::LogicalGet>();
        if(get.function.bind!=bind_source || !get.bind_data)return {};
        auto scan = get.projection_ids.empty() ? index : get.projection_ids.at(index).GetIndex();
        const auto &column = get.GetColumnIds().at(scan);
        if (!column.HasPrimaryIndex() || column.IsVirtualColumn()) return {};
        return NativeHashKey{get.bind_data->Cast<SourceData>().source.port,
            static_cast<uint32_t>(column.GetPrimaryIndex())};
    }
    if (op.type == d::LogicalOperatorType::LOGICAL_PROJECTION) {
        const d::Expression *expr = op.expressions.at(index).get();
        if (expr->GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return {};
        const auto &ref = expr->Cast<d::BoundColumnRefExpression>();
        if (ref.Depth()) return {};
        binding = ref.Binding();
    } else if (op.type != d::LogicalOperatorType::LOGICAL_FILTER &&
        !(ordered_source && op.type==d::LogicalOperatorType::LOGICAL_ORDER_BY)) return {};
    return source_key(*op.children.at(0), binding,ordered_source);
}
std::optional<NativeHashKey> local_sort_source_key(d::LogicalOperator &node, d::ColumnBinding binding) {
    const auto bindings = node.GetColumnBindings();
    const auto found = std::find(bindings.begin(), bindings.end(), binding);
    if (found == bindings.end()) return {};
    const auto position = static_cast<size_t>(found - bindings.begin());
    if (node.type == d::LogicalOperatorType::LOGICAL_GET) return source_key(node, binding);
    if (node.type == d::LogicalOperatorType::LOGICAL_PROJECTION) {
        const auto &expression = *node.expressions.at(position);
        if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return {};
        const auto &reference = expression.Cast<d::BoundColumnRefExpression>();
        if (reference.Depth()) return {};
        require(reference.GetReturnType().EqualsIncludingCollation(node.types.at(position)),
            "local Sort lineage projection changed its declared slot type");
        binding = reference.Binding();
    } else require(node.type == d::LogicalOperatorType::LOGICAL_FILTER ||
        node.type == d::LogicalOperatorType::LOGICAL_ORDER_BY,
        "local Sort lineage crossed an unsupported operator");
    auto &child = *node.children.at(0);
    const auto child_bindings = child.GetColumnBindings();
    const auto input = std::find(child_bindings.begin(), child_bindings.end(), binding);
    require(input != child_bindings.end() &&
        node.types.at(position).EqualsIncludingCollation(child.types.at(input - child_bindings.begin())),
        "local Sort lineage slot changed its actual child binding or type");
    return local_sort_source_key(child, binding);
}
// A distinct capability from ordinary row-local and legacy local-pipeline
// graphs. Only actual bound slot references provide lineage; equal schemas do
// not establish that a Project preserved a distribution key.
std::vector<NativeOutputLineage> local_sort_lineage(d::LogicalOperator &root) {
    auto *node = &root;
    size_t orders = 0, depth = 0;
    while (node->type != d::LogicalOperatorType::LOGICAL_GET) {
        require(++depth <= 256 && node->children.size() == 1 &&
            !node->HasSideEffects() && !node->HasVolatileExpressions(),
            "local Sort lineage requires a pure unary graph");
        if (node->type == d::LogicalOperatorType::LOGICAL_ORDER_BY) {
            ++orders;
            const auto &sort = node->Cast<d::LogicalOrder>();
            auto &child = *node->children.front();
            const auto bindings = child.GetColumnBindings();
            require(!sort.orders.empty(), "local Sort lineage requires actual ordering keys");
            for (const auto &order : sort.orders) {
                require(order.expression->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF,
                    "local Sort lineage ordering key is not a bound input slot");
                const auto &reference = order.expression->Cast<d::BoundColumnRefExpression>();
                const auto found = std::find(bindings.begin(), bindings.end(), reference.Binding());
                require(!reference.Depth() && found != bindings.end() &&
                    reference.GetReturnType().EqualsIncludingCollation(child.types.at(found - bindings.begin())) &&
                    !reference.GetReturnType().IsAggregateState(),
                    "local Sort lineage ordering key changed its native input identity");
            }
        } else require(node->type == d::LogicalOperatorType::LOGICAL_PROJECTION ||
            node->type == d::LogicalOperatorType::LOGICAL_FILTER,
            "local Sort lineage contains an unsupported operator");
        node = node->children.front().get();
    }
    const auto &get = node->Cast<d::LogicalGet>();
    require(orders && node->children.empty() && get.function.bind == bind_source && get.bind_data,
        "local Sort lineage requires actual Sort and one native input source");
    const auto &source = get.bind_data->Cast<SourceData>().source;
    const auto bindings = root.GetColumnBindings();
    require(bindings.size() == root.types.size(), "local Sort lineage output binding width differs");
    std::vector<NativeOutputLineage> result;
    for (size_t i = 0; i < bindings.size(); ++i) {
        const auto key = local_sort_source_key(root, bindings[i]);
        if (!key) {
            require(!root.types[i].IsAggregateState(), "local Sort lineage cannot compute an aggregate state payload");
            continue;
        }
        require(key->port == source.port && key->field < source.types.size() &&
            root.types[i].EqualsIncludingCollation(source.types[key->field]),
            "local Sort lineage direct slot changed its source type or port");
        // State is carried at its exact native type but is never evidence for
        // a hash/order key, even if its storage carrier is an ordinary BLOB.
        if (!root.types[i].IsAggregateState()) result.push_back({static_cast<uint32_t>(i), *key});
    }
    require(!result.empty(), "local Sort lineage has no direct visible source slot");
    return result;
}
bool composition_graph(d::LogicalOperator &root) {
    using O=d::LogicalOperatorType;
    if(root.type==O::LOGICAL_UNION || root.type==O::LOGICAL_INTERSECT || root.type==O::LOGICAL_EXCEPT || root.type==O::LOGICAL_DISTINCT ||
        root.type==O::LOGICAL_MATERIALIZED_CTE || root.type==O::LOGICAL_CTE_REF)return true;
    for(auto &child:root.children)if(composition_graph(*child))return true;
    return false;
}
bool set_operations_graph(d::LogicalOperator &root) {
    if(root.type==d::LogicalOperatorType::LOGICAL_INTERSECT || root.type==d::LogicalOperatorType::LOGICAL_EXCEPT)return true;
    for(auto &child:root.children)if(set_operations_graph(*child))return true;
    return false;
}
bool window_graph(d::LogicalOperator &root) {
    if(root.type==d::LogicalOperatorType::LOGICAL_WINDOW)return true;
    for(auto &child:root.children)if(window_graph(*child))return true;
    return false;
}
bool any_join_graph(d::LogicalOperator &root) {
    if(root.type==d::LogicalOperatorType::LOGICAL_ANY_JOIN)return true;
    for(auto &child:root.children)if(any_join_graph(*child))return true;
    return false;
}
bool subqueries_graph(d::LogicalOperator &root) {
    using O=d::LogicalOperatorType;
    if(root.type==O::LOGICAL_DELIM_JOIN || root.type==O::LOGICAL_DELIM_GET)return true;
    if(root.type==O::LOGICAL_COMPARISON_JOIN) {
        const auto type=root.Cast<d::LogicalComparisonJoin>().join_type;
        if(type==d::JoinType::MARK || type==d::JoinType::SINGLE)return true;
    }
    bool found=false;
    d::LogicalOperatorVisitor::EnumerateExpressions(root,[&](d::unique_ptr<d::Expression> *expression) {
        d::ExpressionIterator::EnumerateExpression(*expression,[&](d::Expression &value) {
            require(value.GetExpressionClass()!=d::ExpressionClass::BOUND_SUBQUERY,"unlowered subquery cannot enter native Task");
            if(value.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF)
                require(value.Cast<d::BoundColumnRefExpression>().Depth()==0,"unlowered correlated column cannot enter native Task");
            if(value.GetExpressionClass()==d::ExpressionClass::BOUND_AGGREGATE) {
                const auto &call=value.Cast<d::BoundAggregateExpression>();
                if(call.Function().GetName().GetIdentifierName()=="first") {
                    require(call.GetChildren().size()==1 && call.GetReturnType()==call.GetChildren()[0]->GetReturnType() &&
                        !call.IsDistinct() && !call.GetFilter() && !call.GetOrderBys(),"native scalar FIRST signature");found=true;
                }
            }
            if(value.GetExpressionClass()==d::ExpressionClass::BOUND_FUNCTION) {
                const auto &call=value.Cast<d::BoundFunctionExpression>();
                if(call.Function().GetName().GetIdentifierName()=="error" && call.GetChildren().size()==1 &&
                    call.GetChildren()[0]->GetExpressionClass()==d::ExpressionClass::BOUND_CONSTANT) {
                    const auto &message=call.GetChildren()[0]->Cast<d::BoundConstantExpression>().GetValue();
                    // Existing kernels (e.g. RANGE) own their own bound guards.
                    // Classify only the pinned scalar-cardinality guard here.
                    if(message.type()!=d::LogicalType::VARCHAR || message.IsNull() ||
                        message.GetValue<d::string>().rfind("More than one row returned by a subquery",0)!=0)return;
                    require(message.GetValue<d::string>()==
                        "More than one row returned by a subquery used as an expression - scalar subqueries can only return a single row.\n\nUse \"SET scalar_subquery_error_on_multiple_rows=false\" to revert to previous behavior of returning a random row.","native scalar error identity");found=true;
                }
            }
        });
    });
    for(auto &child:root.children)found=subqueries_graph(*child)||found;
    return found;
}
bool values_graph(d::LogicalOperator &root, const d::LogicalOperator *collection_input = nullptr) {
    // Only the exact, separately proved partition-input leaf has its own
    // capability. Other constant collections retain the complete VALUES domain.
    if (&root == collection_input) return false;
    if(root.type==d::LogicalOperatorType::LOGICAL_EXPRESSION_GET || root.type==d::LogicalOperatorType::LOGICAL_CHUNK_GET)return true;
    for(auto &child:root.children)if(values_graph(*child,collection_input))return true;
    return false;
}
bool window_ranges_graph(d::LogicalOperator &root) {
    if(root.type==d::LogicalOperatorType::LOGICAL_WINDOW)for(const auto &expression:root.expressions) {
        const auto &window=expression->Cast<d::BoundWindowExpression>();
        const auto bounded=[](d::WindowBoundary boundary) {
            return boundary==d::WindowBoundary::EXPR_PRECEDING_RANGE || boundary==d::WindowBoundary::EXPR_FOLLOWING_RANGE;
        };
        if(bounded(window.WindowStart()) || bounded(window.WindowEnd()))return true;
    }
    for(auto &child:root.children)if(window_ranges_graph(*child))return true;
    return false;
}
bool window_values_graph(d::LogicalOperator &root) {
    if(root.type==d::LogicalOperatorType::LOGICAL_WINDOW)for(const auto &expression:root.expressions) {
        const auto &window=expression->Cast<d::BoundWindowExpression>();
        const auto name=window.AggregateFunction()?window.AggregateFunction()->GetName().GetIdentifierName():
            window.WindowFunction()->GetName().GetIdentifierName();
        const auto public_name=name=="sum_no_overflow"?"sum":name=="rank_dense"?"dense_rank":
                name=="count" && window.GetChildren().empty()?"count_star":name;
        if(native_extended_window(public_name,bool(window.Filter())))return true;
    }
    for(auto &child:root.children)if(window_values_graph(*child))return true;
    return false;
}
bool window_frames_graph(d::LogicalOperator &root) {
    if(root.type==d::LogicalOperatorType::LOGICAL_WINDOW) {
        using B=d::WindowBoundary;
        for(const auto &expression:root.expressions) {
            const auto &window=expression->Cast<d::BoundWindowExpression>();
            const auto name=window.WindowFunction()?window.WindowFunction()->GetName().GetIdentifierName():std::string();
            if(window.WindowStart()==B::EXPR_PRECEDING_RANGE || window.WindowStart()==B::EXPR_FOLLOWING_RANGE ||
                window.WindowEnd()==B::EXPR_PRECEDING_RANGE || window.WindowEnd()==B::EXPR_FOLLOWING_RANGE)return true;
            if(name=="percent_rank" || name=="cume_dist" || window.WindowExclude()!=d::WindowExcludeMode::NO_OTHER)return true;
            // Original Task14 ranking already admitted arbitrary frame units:
            // without argument ordering the kernels consume partition/peer bounds,
            // not the user frame. DuckDB SQL binding may retain default RANGE.
            if(name=="row_number" || name=="rank" || name=="dense_rank" || name=="rank_dense")continue;
            const bool old_complete=window.OrderBy().empty() && !window.StartExpr() && !window.EndExpr() &&
                window.WindowStart()==B::UNBOUNDED_PRECEDING && window.WindowEnd()==B::CURRENT_ROW_RANGE;
            const auto extended=[](B boundary) {
                return boundary==B::CURRENT_ROW_RANGE || boundary==B::EXPR_PRECEDING_RANGE || boundary==B::EXPR_FOLLOWING_RANGE ||
                    boundary==B::CURRENT_ROW_GROUPS || boundary==B::EXPR_PRECEDING_GROUPS || boundary==B::EXPR_FOLLOWING_GROUPS;
            };
            if(!old_complete && (extended(window.WindowStart()) || extended(window.WindowEnd())))return true;
        }
    }
    for(auto &child:root.children)if(window_frames_graph(*child))return true;
    return false;
}
bool union_local(d::LogicalOperator &op, std::set<uint32_t> &ports, bool &has_union) {
    using K = d::LogicalOperatorType;
    if (op.HasSideEffects() || op.HasVolatileExpressions()) return false;
    if (op.type == K::LOGICAL_GET) {
        auto &get = op.Cast<d::LogicalGet>();
        return get.children.empty() && get.bind_data && get.function.bind == bind_source &&
            ports.insert(get.bind_data->Cast<SourceData>().source.port).second;
    }
    if (op.type == K::LOGICAL_UNION) {
        if (!op.Cast<d::LogicalSetOperation>().setop_all || op.children.size() < 2) return false;
        has_union = true;
        for (auto &child : op.children) if (!union_local(*child, ports, has_union)) return false;
        return true;
    }
    return (op.type == K::LOGICAL_PROJECTION || op.type == K::LOGICAL_FILTER) &&
        op.children.size() == 1 && union_local(*op.children[0], ports, has_union);
}
#include "fragment_expand.inc"

struct GroupedUnionStep {
    d::LogicalOperatorType kind;
    std::vector<size_t> slots;
    std::vector<d::LogicalType> types;
    d::vector<d::unique_ptr<d::Expression>> expressions;
    bool same(const GroupedUnionStep &other) const {
        if (kind != other.kind || slots != other.slots || !same_types(types, other.types) || expressions.size() != other.expressions.size()) return false;
        for (size_t i=0;i<expressions.size();++i) if (!expressions[i]->Equals(*other.expressions[i])) return false;
        return true;
    }
};
using GroupedUnionRecipe = std::vector<std::shared_ptr<GroupedUnionStep>>;
struct GroupedUnionProof {
    struct Leaf {uint32_t port;GroupedUnionRecipe recipe;};
    size_t nodes=0, expressions=0;
    std::optional<NativeFragmentSource> source;
    bool normalize(d::Expression &expression, const d::vector<d::ColumnBinding> &bindings, unsigned depth=0) {
        if (depth>=64 || ++expressions>10000 || expression.IsVolatile() || !expression.IsConsistent() || expression.CanThrow() ||
            expression.HasSubquery() || expression.HasParameter() || expression.IsAggregate() || expression.IsWindow() ||
            expression.GetExpressionClass()==d::ExpressionClass::BOUND_REF) return false;
        if (expression.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF) {
            auto &column=expression.Cast<d::BoundColumnRefExpression>();
            const auto found=std::find(bindings.begin(),bindings.end(),column.Binding());
            if(column.Depth() || found==bindings.end())return false;
            column.BindingMutable()=d::ColumnBinding(d::TableIndex(0),d::ProjectionIndex(found-bindings.begin()));
        }
        bool valid=true;
        d::ExpressionIterator::EnumerateChildren(expression,[&](d::Expression &child){valid=normalize(child,bindings,depth+1)&&valid;});
        return valid;
    }
    bool visit(d::LogicalOperator &op, std::vector<Leaf> &leaves, unsigned depth=0) {
        using K=d::LogicalOperatorType;
        if(depth>=256 || ++nodes>10000 || op.HasSideEffects() || op.HasVolatileExpressions())return false;
        auto step=std::make_shared<GroupedUnionStep>();step->kind=op.type;
        step->types.assign(op.types.begin(),op.types.end());
        if(op.type==K::LOGICAL_GET) {
            auto &get=op.Cast<d::LogicalGet>();
            if(!get.children.empty() || !get.bind_data || get.function.bind!=bind_source)return false;
            const auto &actual=get.bind_data->Cast<SourceData>().source;
            if(source && (source->names!=actual.names || !same_types(source->types,actual.types)))return false;
            source=actual;
            for(const auto &binding:get.GetColumnBindings()) {
                const auto index=binding.column_index.GetIndex();
                if(index>=get.GetColumnIds().size())return false;
                const auto &column=get.GetColumnIds()[index];
                if(!column.HasPrimaryIndex() || column.IsVirtualColumn() || column.HasChildren())return false;
                step->slots.push_back(column.GetPrimaryIndex());
            }
            leaves.push_back({actual.port,{step}});return leaves.size()<=128;
        }
        if(op.type==K::LOGICAL_UNION) {
            if(!op.Cast<d::LogicalSetOperation>().setop_all || op.children.size()<2)return false;
            for(auto &child:op.children)if(!visit(*child,leaves,depth+1))return false;
            return true;
        }
        if((op.type!=K::LOGICAL_PROJECTION && op.type!=K::LOGICAL_FILTER) || op.children.size()!=1)return false;
        const auto bindings=op.children[0]->GetColumnBindings();
        for(const auto &expression:op.expressions) {
            auto copy=expression->Copy();if(!normalize(*copy,bindings))return false;step->expressions.push_back(std::move(copy));
        }
        if(op.type==K::LOGICAL_FILTER)for(const auto &binding:op.GetColumnBindings()) {
            const auto found=std::find(bindings.begin(),bindings.end(),binding);
            if(found==bindings.end())return false;step->slots.push_back(found-bindings.begin());
        }
        const auto first=leaves.size();if(!visit(*op.children[0],leaves,depth+1))return false;
        for(size_t i=first;i<leaves.size();++i)leaves[i].recipe.push_back(step);
        return true;
    }
    bool prove(d::LogicalOperator &root) {
        std::vector<Leaf> leaves;if(!visit(root,leaves))return false;
        std::map<uint32_t,std::vector<GroupedUnionRecipe>> recipes;
        for(auto &leaf:leaves)recipes[leaf.port].push_back(std::move(leaf.recipe));
        if(recipes.size()<2 || recipes.begin()->second.size()<2)return false;
        const auto same=[](const auto &a,const auto &b) {
            if(a.size()!=b.size())return false;
            for(size_t i=0;i<a.size();++i)if(!a[i]->same(*b[i]))return false;
            return true;
        };
        const auto &expected=recipes.begin()->second;
        for(const auto &entry:recipes) {
            if(entry.second.size()!=expected.size())return false;
            std::vector<bool> used(expected.size());
            for(const auto &recipe:entry.second) {
                size_t index=0;while(index<expected.size() && (used[index] || !same(recipe,expected[index])))++index;
                if(index==expected.size())return false;used[index]=true;
            }
        }
        return true;
    }
};
bool hash_window_order_wrapper(d::LogicalOperator &);
#include "fragment_window_limit.inc"
NativePartitionContract ordinary_aggregate_partition(d::LogicalOperator &root) {
    auto *op=&root;
    while((op->type==d::LogicalOperatorType::LOGICAL_PROJECTION || op->type==d::LogicalOperatorType::LOGICAL_FILTER) && op->children.size()==1)op=op->children.front().get();
    if(op->type!=d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY || op->children.size()!=1)return {};
    std::vector<uint32_t> ports;
    if(!row_local(*op->children[0],ports) || ports.size()!=1)return {};
    const auto &aggregate = op->Cast<d::LogicalAggregate>();
    if (aggregate.groups.empty() || !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size() > 1) return {};
    if (!aggregate.grouping_sets.empty()) {
        const auto &set = aggregate.grouping_sets.front();
        if (set.size() != aggregate.groups.size()) return {};
        for (size_t i = 0; i < aggregate.groups.size(); ++i) if (!set.count(d::ProjectionIndex(i))) return {};
    }
    NativePartitionContract contract{NativePartitionScope::HashAggregate, {}};
    for (const auto &group : aggregate.groups) {
        if (group->GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
            group->Cast<d::BoundColumnRefExpression>().Depth()) return {};
        const auto &type = group->GetReturnType();
        if (!native_join_hash_type(type, true) && !(native_value_codec_type(type) && !type.IsAggregateState())) return {};
        const auto key = source_key(*op->children[0], group->Cast<d::BoundColumnRefExpression>().Binding());
        if (!key) return {};
        contract.keys.push_back(*key);
    }
    return contract;

}
bool hash_window_order_wrapper(d::LogicalOperator &op) {
    if(op.type!=d::LogicalOperatorType::LOGICAL_ORDER_BY || op.children.size()!=1)return false;
    auto &child=*op.children[0];const auto bindings=child.GetColumnBindings();
    if(op.GetColumnBindings()!=bindings || op.types.size()!=child.types.size())return false;
    for(size_t i=0;i<op.types.size();++i)
        if(!op.types[i].EqualsIncludingCollation(child.types[i]))return false;
    const auto &orders=op.Cast<d::LogicalOrder>().orders;
    if(orders.empty())return false;
    for(const auto &order:orders) {
        if(!order.expression || order.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF)return false;
        const auto &key=order.expression->Cast<d::BoundColumnRefExpression>();
        const auto found=std::find(bindings.begin(),bindings.end(),key.Binding());
        if(key.Depth() || found==bindings.end())return false;
        const auto ordinal=size_t(found-bindings.begin());
        if(ordinal>=child.types.size() || !key.GetReturnType().EqualsIncludingCollation(child.types[ordinal]))return false;
    }
    return true;
}
// A Window's native body may restore the complete physical child order above
// the actual Window. Sorting that body does not create another input domain.
// Keep this qualification local to Window: an arbitrary Order is neither a
// row-local source nor a hash proof for any other operator family.
NativePartitionContract hash_window_partition(d::LogicalOperator &root,bool composite_window_keys) {
    const auto unwrap=[](d::LogicalOperator &root)->d::LogicalOperator * {
        auto *node=&root;
        while(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION ||
                node->type==d::LogicalOperatorType::LOGICAL_FILTER ||
                node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY) {
            if(node->children.size()!=1 || (node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY &&
                    !hash_window_order_wrapper(*node)))return nullptr;
            node=node->children[0].get();
        }
        return node;
    };
    auto *window=unwrap(root);
    if(!window || window->type!=d::LogicalOperatorType::LOGICAL_WINDOW || window->children.size()!=1)return {};
    auto *source=unwrap(*window->children[0]);
    if(!source || source->type!=d::LogicalOperatorType::LOGICAL_GET || !source->children.empty())return {};
    std::vector<uint32_t> ports;
    // This one Window computation owns its actual input Sort as well as its
    // output-order restoration. Only here may the proven source path include
    // unary Order/P/F; default row-local qualification stays unchanged.
    if(!row_local(*window->children[0],ports,true) || ports.size()!=1)return {};
    // The existing native owner proves compatible complete Window partitions,
    // legal key types and real immediate-child ordinals. Do not infer from sort
    // keys, final projected columns, or a previously declared wire contract.
    const auto demand=native_distribution_requirements(*window,1,false,false,composite_window_keys).front().children[0];
    if(demand.kind!=NativeDistributionKind::Hash || !demand.key_field)return {};
    const auto fields=composite_window_keys?demand.key_fields:std::vector<uint32_t>{*demand.key_field};
    if(fields.empty())return {};
    const auto bindings=window->children[0]->GetColumnBindings();
    NativePartitionContract result{NativePartitionScope::HashWindow,{}};
    for(auto field:fields) {
        if(field>=bindings.size())return {};
        const auto key=source_key(*window->children[0],bindings[field],true);
        if(!key || key->port!=ports.front())return {};
        result.keys.push_back(*key);
    }
    return result;
}
NativePartitionContract partition_contract(d::LogicalOperator &root,bool broad_join_keys=false,bool ordered_distinct=false,bool composite_join_keys=false,bool composite_window_keys=false,bool composite_distinct_keys=false,bool composite_set_keys=false,bool composite_aggregate=false,bool ordered_join=false) {
    std::vector<uint32_t> ports;
    if (row_local(root, ports) && ports.size() == 1) return {NativePartitionScope::RowLocal, {}};
    std::set<uint32_t> union_ports; bool has_union = false;
    if (union_local(root, union_ports, has_union) && has_union && union_ports.size() >= 2)
        return {NativePartitionScope::UnionLocal, {}};
    if (composition_graph(root) && GroupedUnionProof{}.prove(root))
        return {NativePartitionScope::GroupedUnionLocal, {}};
    const auto window=hash_window_partition(root,composite_window_keys);
    if(window.scope==NativePartitionScope::HashWindow)return window;
    auto *op = &root;bool filtered=false;
    while ((op->type == d::LogicalOperatorType::LOGICAL_PROJECTION || op->type == d::LogicalOperatorType::LOGICAL_FILTER || (ordered_join && op->type==d::LogicalOperatorType::LOGICAL_ORDER_BY)) &&
        op->children.size() == 1) {filtered=filtered || op->type==d::LogicalOperatorType::LOGICAL_FILTER;op = op->children[0].get();}
    // An actual EmptyResult produces no rows independently in any partition.
    // Do not apply this to DummyScan or aggregates over an empty child.
    if (op->type == d::LogicalOperatorType::LOGICAL_EMPTY_RESULT && op->children.empty())
        return {NativePartitionScope::RowLocal, {}};
    if ((op->type==d::LogicalOperatorType::LOGICAL_INTERSECT || op->type==d::LogicalOperatorType::LOGICAL_EXCEPT) && op->children.size()==2) {
        const auto requirements=native_distribution_requirements(*op,1,false,false,false,false,composite_set_keys).front().children;
        std::vector<NativeHashKey> keys;
        for(size_t side=0;side<2;++side) {
            ports.clear();
            if(requirements[side].kind!=NativeDistributionKind::Hash || !requirements[side].key_field ||
                !row_local(*op->children[side],ports) || ports.size()!=1)return {};
            const auto fields=composite_set_keys?requirements[side].key_fields:std::vector<uint32_t>{*requirements[side].key_field};
            if(fields.empty())return {};
            for(auto field:fields) {
                const auto key=source_key(*op->children[side],op->children[side]->GetColumnBindings().at(field));
                if(!key)return {};keys.push_back(*key);
            }
        }
        if(keys.front().port==keys[keys.size()/2].port)return {};
        return {NativePartitionScope::HashSet,std::move(keys)};
    }
    const bool partial=native_partial_aggregate(*op) && !filtered;
    if(partial && composite_aggregate) {
        auto result=ordinary_aggregate_partition(*op);
        if(result.scope!=NativePartitionScope::HashAggregate || result.keys.size()<2)return {};
        result.scope=NativePartitionScope::PartialAggregate;return result;
    }
    if(partial) {
        op=op->children[0].get();ports.clear();
        if(row_local(*op,ports) && ports.size()==1)return {NativePartitionScope::PartialAggregate,{}};
        while((op->type==d::LogicalOperatorType::LOGICAL_PROJECTION || op->type==d::LogicalOperatorType::LOGICAL_FILTER) && op->children.size()==1)op=op->children[0].get();
    }
    if(!partial && op->type==d::LogicalOperatorType::LOGICAL_DISTINCT && op->children.size()==1) {
        if((op->Cast<d::LogicalDistinct>().distinct_type==d::DistinctType::DISTINCT_ON)!=ordered_distinct)return {};
        ports.clear();
        if(!row_local(*op->children[0],ports,ordered_distinct) || ports.size()!=1)return {};
        const auto demand=native_distribution_requirements(*op,1,false,false,false,composite_distinct_keys).front().children[0];
        if(demand.kind!=NativeDistributionKind::Hash || !demand.key_field)return {};
        NativePartitionContract result{NativePartitionScope::HashDistinct,{}};
        const auto fields=composite_distinct_keys?demand.key_fields:std::vector<uint32_t>{*demand.key_field};
        for(auto field:fields) {
            const auto key=source_key(*op->children[0],op->children[0]->GetColumnBindings().at(field),ordered_distinct);
            if(!key)return {};result.keys.push_back(*key);
        }
        return result;
    }
    bool join_aggregate=false;
    if(op->type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY && op->children.size()==1 &&
        native_partitioned_group_key(*op,1)) {
        join_aggregate=true;
        op=op->children[0].get();
        while((op->type==d::LogicalOperatorType::LOGICAL_PROJECTION || op->type==d::LogicalOperatorType::LOGICAL_FILTER) && op->children.size()==1)op=op->children[0].get();
    }
    if(op->type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY && op->children.size()==1)
        return ordinary_aggregate_partition(*op);
    if (op->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN || op->children.size() != 2) return {};
    ports.clear();
    if (!row_local(*op->children[0], ports,ordered_join) || !row_local(*op->children[1], ports,ordered_join) || ports.size() != 2 || ports[0] == ports[1]) return {};
    const auto requirements = native_distribution_requirements(*op, 1,broad_join_keys,composite_join_keys).front();
    NativePartitionContract result{partial?NativePartitionScope::PartialAggregate:join_aggregate?NativePartitionScope::HashJoinAggregate:NativePartitionScope::HashJoin, {}};
    for (size_t side = 0; side < 2; ++side) {
        const auto &requirement = requirements.children.at(side);
        if (requirement.kind != NativeDistributionKind::Hash || !requirement.key_field) return {};
        auto &child = *op->children[side];
        const auto fields=composite_join_keys?requirement.key_fields:std::vector<uint32_t>{*requirement.key_field};
        if(fields.empty()) return {};
        for(auto field:fields) {
            auto key=source_key(child,child.GetColumnBindings().at(field),ordered_join);
            if(!key) return {};
            result.keys.push_back(*key);
        }
    }
    return result;
}
// Explicit SMJ qualification. This proves a partition-local graph, not a
// DuckDB algorithm choice. Default Hash Join qualification stays conservative.
std::optional<NativeHashKey> ordered_join_source_key(d::LogicalOperator &op,d::ColumnBinding binding) {
    if(op.type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
        std::optional<NativeHashKey> result;
        for(auto &child:op.children) {
            const auto bindings=child->GetColumnBindings();
            if(std::find(bindings.begin(),bindings.end(),binding)==bindings.end())continue;
            require(!result,"ordered Join output binding is ambiguous");
            result=source_key(*child,binding,true);
        }
        return result;
    }
    if(op.type==d::LogicalOperatorType::LOGICAL_PROJECTION) {
        const auto bindings=op.GetColumnBindings();
        const auto found=std::find(bindings.begin(),bindings.end(),binding);
        if(found==bindings.end())return {};
        const auto &expression=*op.expressions.at(found-bindings.begin());
        if(expression.GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF)return {};
        const auto &ref=expression.Cast<d::BoundColumnRefExpression>();
        if(ref.Depth())return {};
        binding=ref.Binding();
    } else if(op.type!=d::LogicalOperatorType::LOGICAL_ORDER_BY && op.type!=d::LogicalOperatorType::LOGICAL_FILTER)
        return {};
    if(op.children.size()!=1)return {};
    return ordered_join_source_key(*op.children[0],binding);
}
NativePartitionContract ordered_join_contract(d::LogicalOperator &root,bool left_outer=false,uint32_t existence=0) {
    require(existence<=2 && !(left_outer && existence),"ordered Join mixed type qualification");
    auto contract=partition_contract(root,true,false,true,false,false,false,false,true);
    require(contract.scope==NativePartitionScope::HashJoin && contract.keys.size()>=2 && contract.keys.size()%2==0,
        "ordered Join requires complete paired Hash keys");
    auto *join=&root;
    while((join->type==d::LogicalOperatorType::LOGICAL_PROJECTION || join->type==d::LogicalOperatorType::LOGICAL_FILTER ||
        join->type==d::LogicalOperatorType::LOGICAL_ORDER_BY) && join->children.size()==1)join=join->children[0].get();
    require(join->type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
        join->Cast<d::LogicalComparisonJoin>().join_type==(existence==1?d::JoinType::SEMI:existence==2?d::JoinType::ANTI:left_outer?d::JoinType::LEFT:d::JoinType::INNER),"ordered Join type differs from its explicit Join qualification");
    for(const auto &condition:join->Cast<d::LogicalComparisonJoin>().conditions)
        require(!condition.IsComparison() || condition.GetComparisonType()!=d::ExpressionType::COMPARE_NOT_DISTINCT_FROM,
            "ordered Join currently requires ordinary equality");
    const auto width=contract.keys.size()/2;
    const auto check_order=[&](d::LogicalOperator &op,size_t side,bool output) {
        const auto &orders=op.Cast<d::LogicalOrder>().orders;
        require(orders.size()>=width,"ordered Join sort omits Hash keys");
        for(size_t i=0;i<width;++i) {
            const auto &order=orders[i];
            require(order.type==d::OrderType::ASCENDING && order.null_order==d::OrderByNullType::NULLS_FIRST &&
                order.expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,
                "ordered Join requires ascending NULLS FIRST bound keys");
            const auto &ref=order.expression->Cast<d::BoundColumnRefExpression>();
            const auto key=output?ordered_join_source_key(*op.children[0],ref.Binding()):source_key(*op.children[0],ref.Binding(),true);
            require(!ref.Depth() && key && *key==contract.keys[side*width+i],"ordered Join sort key occurrence/order differs");
        }
    };
    for(size_t side=0;side<2;++side) {
        size_t orders=0;auto *node=join->children[side].get();
        while(node->children.size()==1) {
            if(node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY){check_order(*node,side,false);++orders;}
            node=node->children[0].get();
        }
        require(orders,"ordered Join input has no actual local Sort");
    }
    size_t orders=0;auto *node=&root;
    while(node!=join) {
        if(node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY){check_order(*node,0,true);++orders;}
        node=node->children.at(0).get();
    }
    require(orders,"ordered Join output has no actual local Sort");
    return contract;
}
// A logical aggregate owns complete groups even if its result is a state.
// Only an explicitly selected distributed Partial phase may relax that domain.
std::optional<NativePartitionContract> complete_export_contract(d::LogicalOperator &root) {
    auto *op=&root;
    while((op->type==d::LogicalOperatorType::LOGICAL_PROJECTION || op->type==d::LogicalOperatorType::LOGICAL_FILTER) &&
        op->children.size()==1)op=op->children[0].get();
    if(!native_partial_aggregate(*op))return {};
    auto &aggregate=op->Cast<d::LogicalAggregate>();
    if(aggregate.groups.empty())return NativePartitionContract{};
    std::vector<uint32_t> ports;
    if (!row_local(*op->children[0], ports) || ports.size() != 1) return {};
    NativePartitionContract contract{NativePartitionScope::HashAggregate, {}};
    for (const auto &entry : aggregate.groups) {
        const auto &group = *entry;
        if (group.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
            group.Cast<d::BoundColumnRefExpression>().Depth()) return {};
        const auto &type = group.GetReturnType();
        if (!native_join_hash_type(type, true) && !(native_value_codec_type(type) && !type.IsAggregateState())) return {};
        const auto key = source_key(*op->children[0], group.Cast<d::BoundColumnRefExpression>().Binding());
        if (!key) return {};
        contract.keys.push_back(*key);
    }
    return contract;
}
NativePartitionContract broadcast_contract(d::LogicalOperator &root,NativeBroadcastJoin roles,bool composite_join_keys=false) {
    auto *op=&root;while((op->type==d::LogicalOperatorType::LOGICAL_PROJECTION || op->type==d::LogicalOperatorType::LOGICAL_FILTER) && op->children.size()==1)op=op->children[0].get();
    require(op->type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN && op->children.size()==2,"native Broadcast requires ordinary equi Join");
    auto &join=op->Cast<d::LogicalComparisonJoin>();using J=d::JoinType;
    std::vector<uint32_t> left,right;
    require(row_local(*op->children[0],left) && row_local(*op->children[1],right) && left.size()==1 && right.size()==1 && left[0]!=right[0],
        "native Broadcast requires distinct row-local inputs");
    const bool build_left=roles.build_port==left[0] && roles.probe_port==right[0];
    const bool build_right=roles.build_port==right[0] && roles.probe_port==left[0];
    require(build_left || build_right,"native Broadcast build/probe source mismatch");
    require(build_left ? (join.join_type==J::INNER || join.join_type==J::RIGHT) :
        (join.join_type==J::INNER || join.join_type==J::LEFT || join.join_type==J::SEMI || join.join_type==J::ANTI),
        "native Broadcast build side is illegal for this Join");
    auto contract=partition_contract(root,true,false,composite_join_keys);require(contract.scope==NativePartitionScope::HashJoin && (composite_join_keys?contract.keys.size()>2:contract.keys.size()==2),"native Broadcast requires proven direct equi keys");
    contract.scope=NativePartitionScope::BroadcastJoin;contract.broadcast=roles;return contract;
}
// Spark narrow iterator composition: one partition-local spine, each Join's
// other side a complete broadcast input. Verify the actual native tree, not a label.
NativePartitionContract map_contract(d::LogicalOperator &root, uint32_t probe,
                                     const std::vector<uint32_t> &builds) {
    std::set<uint32_t> expected(builds.begin(), builds.end()), used;
    require(probe && !builds.empty() && expected.size() == builds.size() && !expected.count(probe),
        "Map pipeline roles are not distinct");
    auto walk = [&](const auto &self, d::LogicalOperator &node) -> bool {
        auto *op = &node;
        while ((op->type == d::LogicalOperatorType::LOGICAL_PROJECTION ||
                op->type == d::LogicalOperatorType::LOGICAL_FILTER) && op->children.size() == 1)
            op = op->children.front().get();
        if (op->type == d::LogicalOperatorType::LOGICAL_GET) {
            std::vector<uint32_t> ports;
            return row_local(*op, ports) && ports.size() == 1 && ports.front() == probe;
        }
        require(op->type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN && op->children.size() == 2,
            "Map pipeline contains a non-narrow operator");
        auto &join = op->Cast<d::LogicalComparisonJoin>();
        const auto left = native_fragment_sources(*op->children[0]);
        const auto right = native_fragment_sources(*op->children[1]);
        const auto contains_probe = [&](const auto &sources) {
            return std::any_of(sources.begin(), sources.end(), [&](const auto &source) { return source.port == probe; });
        };
        const bool lp = contains_probe(left), rp = contains_probe(right);
        require(lp != rp, "Map pipeline must have one probe occurrence");
        const size_t stream = lp ? 0 : 1, build = 1 - stream;
        std::vector<uint32_t> ports;
        require(row_local(*op->children[build], ports) && ports.size() == 1 &&
            expected.count(ports.front()) && used.insert(ports.front()).second,
            "Map pipeline requires distinct complete build leaves");
        using J = d::JoinType;
        require(build == 0 ? (join.join_type == J::INNER || join.join_type == J::RIGHT) :
            (join.join_type == J::INNER || join.join_type == J::LEFT || join.join_type == J::SEMI || join.join_type == J::ANTI),
            "Map pipeline Join build side is illegal");
        require(std::any_of(join.conditions.begin(), join.conditions.end(), [](const auto &condition) {
            return condition.IsComparison() && (condition.GetComparisonType() == d::ExpressionType::COMPARE_EQUAL ||
                condition.GetComparisonType() == d::ExpressionType::COMPARE_NOT_DISTINCT_FROM) &&
                condition.GetLHS().GetReturnType() == condition.GetRHS().GetReturnType() &&
                native_join_hash_type(condition.GetLHS().GetReturnType(), true);
        }), "Map pipeline lacks an eligible equi key");
        return self(self, *op->children[stream]);
    };
    auto *stream = &root;
    // A map-side partial aggregate is a local sink, not a distribution boundary.
    // Complete/global aggregates still require their existing grouping proof.
    while (stream->type == d::LogicalOperatorType::LOGICAL_PROJECTION && stream->children.size() == 1)
        stream = stream->children.front().get();
    if (native_partial_aggregate(*stream)) stream = stream->children.front().get();
    require(walk(walk, *stream) && used == expected, "Map pipeline input domain mismatch");
    NativePartitionContract result;
    result.scope = NativePartitionScope::MapPipeline; result.probe_port = probe;
    result.build_ports.assign(expected.begin(), expected.end());
    return result;
}
// A closed scalar failure guard is intentionally volatile in DuckDB to stop
// folding. It has no observable effect on successful rows. Verify the actual
// pinned builtin overload definition and exact native message; arbitrary error/volatile
// functions cannot borrow this exception.
bool scalar_cardinality_guard(d::ClientContext &context, const d::BoundFunctionExpression &call,
                              d::shared_ptr<const d::ScalarFunction> &builtin) {
    if(call.Function().GetName().GetIdentifierName()!="error" || call.GetChildren().size()!=1 ||
        call.GetChildren()[0]->GetExpressionClass()!=d::ExpressionClass::BOUND_CONSTANT)return false;
    const auto &message=call.GetChildren()[0]->Cast<d::BoundConstantExpression>().GetValue();
    if(message.type()!=d::LogicalType::VARCHAR || message.IsNull() || message.GetValue<d::string>()!=
        "More than one row returned by a subquery used as an expression - scalar subqueries can only return a single row.\n\nUse \"SET scalar_subquery_error_on_multiple_rows=false\" to revert to previous behavior of returning a random row.")return false;
    if (!builtin) {
        auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(context, "system", "main", "error");
        builtin = entry.functions.GetFunctionByArguments(context, {d::LogicalType::VARCHAR});
    }
    return call.Function().GetDefinition() == builtin;
}
bool repeatable_subquery(d::ClientContext &context, d::LogicalOperator &root) {
    d::shared_ptr<const d::ScalarFunction> error_builtin;
    bool safe=true;
    const auto expression=[&](const auto &self,const d::Expression &value)->void {
        if(value.GetExpressionClass()==d::ExpressionClass::BOUND_FUNCTION) {
            const auto &call=value.Cast<d::BoundFunctionExpression>();
            if(call.Function().GetStability()!=d::FunctionStability::CONSISTENT && !scalar_cardinality_guard(context, call, error_builtin))safe=false;
        }
        if(value.GetExpressionClass()==d::ExpressionClass::BOUND_SUBQUERY ||
            (value.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF && value.Cast<d::BoundColumnRefExpression>().Depth()))safe=false;
        d::ExpressionIterator::EnumerateChildren(value,[&](const d::Expression &child){self(self,child);});
    };
    const auto visit=[&](const auto &self,d::LogicalOperator &op)->void {
        if(op.type==d::LogicalOperatorType::LOGICAL_GET && op.HasSideEffects())safe=false;
        d::LogicalOperatorVisitor::EnumerateExpressions(op,[&](d::unique_ptr<d::Expression> *value){expression(expression,**value);});
        for(auto &child:op.children)self(self,*child);
    };
    visit(visit,root);return safe;
}
std::optional<std::vector<uint32_t>> subquery_probe_path(d::ClientContext &context, d::LogicalOperator &root) {
    if(!repeatable_subquery(context, root))return {};
    auto *op=&root;std::vector<uint32_t> path;
    while((op->type==d::LogicalOperatorType::LOGICAL_PROJECTION || op->type==d::LogicalOperatorType::LOGICAL_FILTER) && op->children.size()==1) {
        path.push_back(0);op=op->children[0].get();
    }
    if(op->children.size()!=2)return {};
    if(op->type==d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {path.push_back(0);return path;}
    if(op->type!=d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN && op->type!=d::LogicalOperatorType::LOGICAL_DELIM_JOIN &&
        op->type!=d::LogicalOperatorType::LOGICAL_ANY_JOIN)return {};
    const auto &join=static_cast<const d::LogicalJoin &>(*op);
    const bool flipped=op->type==d::LogicalOperatorType::LOGICAL_DELIM_JOIN && op->Cast<d::LogicalComparisonJoin>().delim_flipped;
    const auto type=join.join_type;
    const bool preserves=flipped ? (type==d::JoinType::INNER || type==d::JoinType::RIGHT || type==d::JoinType::RIGHT_SEMI || type==d::JoinType::RIGHT_ANTI) :
        (type==d::JoinType::INNER || type==d::JoinType::LEFT || type==d::JoinType::SEMI || type==d::JoinType::ANTI || type==d::JoinType::MARK || type==d::JoinType::SINGLE);
    if(!preserves)return {};
    path.push_back(flipped?1:0);return path;
}
NativePartitionContract partitioned_subquery_contract(d::ClientContext &context, d::LogicalOperator &root,uint32_t probe,const std::vector<uint32_t> &builds) {
    const auto path=subquery_probe_path(context, root);require(bool(path),"closed subquery has no partition-preserved outer domain");
    auto *outer=&root;for(auto side:*path)outer=outer->children.at(side).get();
    std::vector<uint32_t> ports;
    require(row_local(*outer,ports) && ports==std::vector<uint32_t>{probe},"closed subquery probe is not one isolated row-local source");
    const auto sources=native_fragment_sources(root);
    std::set<uint32_t> expected;
    for(const auto &source:sources)if(source.port!=probe)expected.insert(source.port);
    require(probe && !expected.empty() && expected.size()==builds.size() && expected==std::set<uint32_t>(builds.begin(),builds.end()) &&
        !expected.count(probe),"closed subquery complete-build roles differ from actual sources");
    size_t occurrences=0;
    const auto inspect=[&](const auto &self,d::LogicalOperator &op)->void {
        if(op.type==d::LogicalOperatorType::LOGICAL_GET) {
            auto &get=op.Cast<d::LogicalGet>();
            if(get.function.bind==bind_source && get.bind_data && get.bind_data->Cast<SourceData>().source.port==probe)++occurrences;
        }
        for(auto &child:op.children)self(self,*child);
    };
    inspect(inspect,root);require(occurrences==1,"closed subquery reuses the partitioned source outside its outer domain");
    NativePartitionContract result{NativePartitionScope::MapPipeline,{}};result.probe_port=probe;result.build_ports=builds;return result;
}
NativePartitionContract nested_loop_contract(d::LogicalOperator &root, NativeBroadcastJoin roles, bool extended=false,
                                            bool left_build=false) {
    auto *op=&root;
    while(op->type==d::LogicalOperatorType::LOGICAL_PROJECTION && op->children.size()==1)op=op->children[0].get();
    require(op->children.size()==2 && !op->HasSideEffects() && !op->HasVolatileExpressions(),"nested-loop Join requires pure binary graph");
    const bool comparison=op->type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN;
    const bool any=op->type==d::LogicalOperatorType::LOGICAL_ANY_JOIN;
    const bool cross=op->type==d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT;
    require(comparison || (extended && (any || cross)),"non-equi Join requires pure ordinary Inner graph");
    const auto type=comparison?op->Cast<d::LogicalComparisonJoin>().join_type:
        any?op->Cast<d::LogicalAnyJoin>().join_type:d::JoinType::INNER;
    require(type==d::JoinType::INNER || (extended && (type==d::JoinType::LEFT || type==d::JoinType::RIGHT ||
        type==d::JoinType::SEMI || type==d::JoinType::ANTI)),"nested-loop Join cannot independently preserve the build side");
    if(comparison){
        const auto &join=op->Cast<d::LogicalComparisonJoin>();require(!join.conditions.empty(),"non-equi Join predicate is empty");
        for(const auto &condition:join.conditions)require(condition.IsComparison() &&
            (extended || (condition.GetComparisonType()!=d::ExpressionType::COMPARE_EQUAL && condition.GetComparisonType()!=d::ExpressionType::COMPARE_NOT_DISTINCT_FROM)),
            "non-equi Join has equality or arbitrary condition");
    }
    require(!left_build || type==d::JoinType::INNER,"left-build nested-loop requires Inner/Cross");
    const bool right=type==d::JoinType::RIGHT || left_build;
    std::vector<uint32_t> stream,replica;
    require(row_local(*op->children[right?1:0],stream) && row_local(*op->children[right?0:1],replica) &&
        stream.size()==1 && replica.size()==1 && stream[0]!=replica[0] && roles.probe_port==stream[0] &&
        roles.build_port==replica[0],"nested-loop Join source/preserved-side roles mismatch");
    return {NativePartitionScope::PartitionedNestedLoopJoin,{},roles};
}
NativePartitionContract seeded_generator_contract(d::LogicalOperator &root) {
    auto *op=&root;
    while (op->type==d::LogicalOperatorType::LOGICAL_PROJECTION && op->children.size()==1)
        op=op->children.front().get();
    require(op->type==d::LogicalOperatorType::LOGICAL_GET,"partitioned Generator root");
    const auto &get = op->Cast<d::LogicalGet>();
    require(validate_if_integer_series(get), "native generator requires fixed builtin integer generate_series");
    require(!get.ordinality_idx.IsValid() || !get.projected_input.empty(), "partitioned Generator cannot reset global ordinality");
    std::vector<uint32_t> ports;
    require(row_local(*get.children.front(),ports) && ports.size()==1,
        "partitioned Generator requires one materialized seed input");
    return {NativePartitionScope::RowLocal,{}};
}
bool local_pipeline_zero_limit(d::LogicalOperator &root) {
    auto *node = &root;
    for (;;) {
        if (node->type == d::LogicalOperatorType::LOGICAL_LIMIT) {
            const auto &limit = node->Cast<d::LogicalLimit>();
            return limit.limit_val.Type() == d::LimitNodeType::CONSTANT_VALUE &&
                limit.limit_val.GetConstantValue() == 0;
        }
        if (node->children.size() != 1) return false;
        node = node->children.front().get();
    }
}
NativePartitionContract local_pipeline_contract(d::LogicalOperator &root, bool zero_limit = false) {
    auto *node = &root;
    size_t limits = 0, orders = 0;
    while (node->type != d::LogicalOperatorType::LOGICAL_GET) {
        require(node->children.size() == 1, "local pipeline requires one input");
        switch (node->type) {
        case d::LogicalOperatorType::LOGICAL_PROJECTION:
        case d::LogicalOperatorType::LOGICAL_FILTER: break;
        case d::LogicalOperatorType::LOGICAL_ORDER_BY: ++orders; break;
        case d::LogicalOperatorType::LOGICAL_LIMIT: {
            const auto &limit = node->Cast<d::LogicalLimit>();
            require(++limits == 1 && !limit.unpruned_offset.IsValid() &&
                limit.limit_val.Type() == d::LimitNodeType::CONSTANT_VALUE &&
                (zero_limit || limit.limit_val.GetConstantValue() > 0) &&
                limit.limit_val.GetConstantValue() <= uint64_t(INT64_MAX) &&
                (limit.offset_val.Type() == d::LimitNodeType::UNSET ||
                 (limit.offset_val.Type() == d::LimitNodeType::CONSTANT_VALUE && limit.offset_val.GetConstantValue() == 0)),
                "local pipeline Limit bounds/role");
            break;
        }
        default: require(false, "local pipeline contains a global operator");
        }
        node = node->children.front().get();
    }
    std::vector<uint32_t> ports;
    require((limits || orders) && row_local(*node,ports) && ports.size() == 1,
        "local pipeline has no selected local operation or unique source");
    require(local_pipeline_zero_limit(root) == zero_limit, "local pipeline zero-bound capability mismatch");
    return {NativePartitionScope::RowLocal,{}};
}
NativeTopNContract topn_contract(d::LogicalOperator &root,NativeTopNRole role,bool codec_candidate=false) {
    require(role==NativeTopNRole::Local || role==NativeTopNRole::Global,"unknown native Top-N graph role");
    auto *op=&root;
    if(codec_candidate) {
        require(role==NativeTopNRole::Local && native_state_fragment(root),"codec TopN requires local typed values");
        while(op->type==d::LogicalOperatorType::LOGICAL_PROJECTION && op->children.size()==1) {
            const auto bindings=op->children.front()->GetColumnBindings();
            require(op->expressions.size()==bindings.size(),"codec TopN changed payload width");
            for(size_t i=0;i<bindings.size();++i) {
                auto *value=op->expressions[i].get();
                require(value->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF &&
                    !value->Cast<d::BoundColumnRefExpression>().Depth() && value->Cast<d::BoundColumnRefExpression>().Binding()==bindings[i],
                    "codec TopN changed payload identity");
            }
            op=op->children.front().get();
        }
    }
    if(role==NativeTopNRole::Global)while(op->type==d::LogicalOperatorType::LOGICAL_PROJECTION && op->children.size()==1)op=op->children[0].get();
    require(op->type==d::LogicalOperatorType::LOGICAL_TOP_N && op->children.size()==1,"native Top-N graph shape");
    const auto &top=op->Cast<d::LogicalTopN>();auto &child=*op->children[0];
    require(!top.unpruned_offset.IsValid() && top.limit>0 && top.limit<=uint64_t(INT64_MAX) && top.offset<=uint64_t(INT64_MAX)-top.limit &&
        (role!=NativeTopNRole::Local || top.offset==0),"native Top-N graph bounds");
    NativeTopNContract result{role,top.limit,top.offset,{}};
    std::vector<uint32_t> ports;
    if(role==NativeTopNRole::Global)require(row_local(child,ports) && ports.size()==1,"global Top-N input proxy");
    const auto bindings=child.GetColumnBindings();
    for(const auto &order:top.orders) {
        require(order.expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,"native Top-N direct ordering key");
        const auto &ref=order.expression->Cast<d::BoundColumnRefExpression>();
        require(ref.Depth()==0 && (order.type==d::OrderType::ASCENDING || order.type==d::OrderType::DESCENDING) &&
            (order.null_order==d::OrderByNullType::NULLS_FIRST || order.null_order==d::OrderByNullType::NULLS_LAST),"native Top-N ordering direction");
        const auto found=std::find(bindings.begin(),bindings.end(),ref.Binding());
        require(found!=bindings.end(),"native Top-N ordering binding");
        const auto index=static_cast<uint32_t>(found-bindings.begin());
        require(index<child.types.size() && child.types[index]==ref.GetReturnType(),"native Top-N ordering type");
        uint32_t column=index;
        if(role==NativeTopNRole::Global) {
            const auto key=source_key(child,ref.Binding());require(key && key->port==ports[0],"global Top-N source ordering key");column=key->field;
        }
        result.keys.push_back({column,order.type==d::OrderType::DESCENDING,order.null_order==d::OrderByNullType::NULLS_FIRST});
    }
    require(!result.keys.empty(),"native Top-N requires ordering keys");return result;
}
NativePartitionContract topn_partition(d::LogicalOperator &root,NativeTopNRole role,bool codec_candidate=false) {
    if(role==NativeTopNRole::Global)return partition_contract(root);
    auto *node=&root;
    if(codec_candidate)while(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION && node->children.size()==1)node=node->children.front().get();
    require(node->type==d::LogicalOperatorType::LOGICAL_TOP_N && node->children.size()==1,"local Top-N root");
    auto result=partition_contract(*node->children[0]);
    if(codec_candidate)require(result.scope==NativePartitionScope::RowLocal,"codec TopN requires one local input");
    require(result.scope==NativePartitionScope::RowLocal || result.scope==NativePartitionScope::HashJoin ||
        result.scope==NativePartitionScope::HashAggregate || result.scope==NativePartitionScope::HashJoinAggregate,"local Top-N base partition scope");
    return result;
}
bool range_ref(const d::Expression &expression,const d::ColumnBinding &binding,const d::LogicalType &type) {
    if(expression.GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF)return false;
    const auto &ref=expression.Cast<d::BoundColumnRefExpression>();return !ref.Depth() && ref.Binding()==binding && ref.GetReturnType()==type;
}
bool range_wire_ref(const d::Expression &expression,const d::ColumnBinding &binding,const d::LogicalType &type) {
    return range_ref(expression,binding,type);
}
const SourceData &range_source(d::LogicalOperator &node,uint32_t port) {
    if(node.type==d::LogicalOperatorType::LOGICAL_PROJECTION && node.children.size()==1){auto &child=*node.children[0];const auto bindings=child.GetColumnBindings();require(node.expressions.size()==bindings.size(),"native range proxy projection width");for(size_t i=0;i<bindings.size();++i)require(range_wire_ref(*node.expressions[i],bindings[i],child.types[i]),"native range proxy projection order");return range_source(child,port);}
    require(node.type==d::LogicalOperatorType::LOGICAL_GET && node.children.empty(),"native range requires direct source proxy");
    const auto &get=node.Cast<d::LogicalGet>();
    require(get.function.bind==bind_source && get.bind_data && !get.dynamic_filters && get.projected_input.empty() && !get.table_filters.HasFilters(),"native range source identity/pushdown");
    const auto &data=get.bind_data->Cast<SourceData>();require(data.source.port==port && node.types.size()==data.source.types.size(),"native range source port/width");
    const auto bindings=node.GetColumnBindings();for(size_t i=0;i<bindings.size();++i){const auto key=source_key(node,bindings[i]);require(key && key->port==port && key->field==i && node.types[i]==data.source.types[i],"native range source column identity/order");}return data;
}
size_t range_functions(d::LogicalOperator &root) {
    size_t count=0;
    d::LogicalOperatorVisitor::EnumerateExpressions(root,[&](d::unique_ptr<d::Expression> *expression){
        d::ExpressionIterator::VisitExpression<d::BoundFunctionExpression>(**expression,[&](const auto &call){
            if(call.Function().GetName().GetIdentifierName().find("__cspark_native_range_bucket_")==0){++count;}
        });
    });
    for(auto &child:root.children)count+=range_functions(*child);return count;
}
std::optional<NativeHashKey> retained_source_key(d::LogicalOperator &node, d::ColumnBinding binding, bool preserved_join, bool aggregate_lineage = false, bool window_lineage = false, bool composite_aggregate = false, bool dedup_lineage = false) {
    using O=d::LogicalOperatorType;
    if(node.type==O::LOGICAL_COMPARISON_JOIN) {
        const auto type=node.Cast<d::LogicalComparisonJoin>().join_type;
        using J=d::JoinType;
        for(size_t side=0;side<node.children.size();++side) {
            const bool retained=type==J::INNER || (preserved_join &&
                (side==0 ? (type==J::LEFT || type==J::SEMI || type==J::ANTI) :
                    (type==J::RIGHT || type==J::RIGHT_SEMI || type==J::RIGHT_ANTI)));
            if(!retained) continue;
            auto &child=node.children[side];
            const auto bindings=child->GetColumnBindings();
            if(std::find(bindings.begin(),bindings.end(),binding)!=bindings.end())
                return retained_source_key(*child,binding,preserved_join,aggregate_lineage,window_lineage,composite_aggregate,dedup_lineage);
        }
        return {};
    }
    if(node.type==O::LOGICAL_PROJECTION) {
        const auto bindings=node.GetColumnBindings();const auto found=std::find(bindings.begin(),bindings.end(),binding);
        if(found==bindings.end())return {};
        const auto &expression=*node.expressions.at(found-bindings.begin());
        if(expression.GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF)return {};
        const auto &ref=expression.Cast<d::BoundColumnRefExpression>();
        if(ref.Depth())return {};
        return retained_source_key(*node.children.at(0),ref.Binding(),preserved_join,aggregate_lineage,window_lineage,composite_aggregate,dedup_lineage);
    }
    if(node.type==O::LOGICAL_FILTER && node.children.size()==1)
        return retained_source_key(*node.children[0],binding,preserved_join,aggregate_lineage,window_lineage,composite_aggregate,dedup_lineage);
    if(dedup_lineage && node.type==O::LOGICAL_DISTINCT && node.children.size()==1) {
        if(node.Cast<d::LogicalDistinct>().distinct_type==d::DistinctType::DISTINCT_ON)return {};
        return retained_source_key(*node.children.front(),binding,false,false,false,false,true);
    }
    if(dedup_lineage && (node.type==O::LOGICAL_INTERSECT || node.type==O::LOGICAL_EXCEPT) && node.children.size()==2) {
        const auto &set=node.Cast<d::LogicalSetOperation>();
        if(binding.table_index!=set.table_index || binding.column_index.GetIndexUnsafe()>=set.column_count)return {};
        const auto left=node.children.front()->GetColumnBindings();
        return retained_source_key(*node.children.front(),left.at(binding.column_index.GetIndexUnsafe()),false,false,false,false,true);
    }
    if(window_lineage && node.type==O::LOGICAL_WINDOW && node.children.size()==1) {
        const auto bindings=node.children.front()->GetColumnBindings();
        if(std::find(bindings.begin(),bindings.end(),binding)==bindings.end())return {};
        return retained_source_key(*node.children.front(),binding,false,false,true);
    }
    if(aggregate_lineage && node.type==O::LOGICAL_AGGREGATE_AND_GROUP_BY && node.children.size()==1) {
        const auto &aggregate=node.Cast<d::LogicalAggregate>();
        if(aggregate.groups.empty() || (!composite_aggregate && aggregate.groups.size()!=1) ||
            !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size()>1)return {};
        if(!aggregate.grouping_sets.empty()) {
            const auto &set=aggregate.grouping_sets.front();if(set.size()!=aggregate.groups.size())return {};
            for(size_t i=0;i<aggregate.groups.size();++i)if(!set.count(d::ProjectionIndex(i)))return {};
        }
        if(binding.table_index!=aggregate.group_index || binding.column_index.GetIndexUnsafe()>=aggregate.groups.size())return {};
        const auto &group=*aggregate.groups[binding.column_index.GetIndexUnsafe()];
        if(group.GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF) return {};
        const auto &ref=group.Cast<d::BoundColumnRefExpression>();
        if(ref.Depth() || (!native_join_hash_type(ref.GetReturnType(),true) &&
            !(composite_aggregate && native_value_codec_type(ref.GetReturnType()) && !ref.GetReturnType().IsAggregateState()))) return {};
        return retained_source_key(*node.children.front(),ref.Binding(),false,true,false,composite_aggregate);
    }
    return source_key(node,binding);
}
std::vector<NativeOutputLineage> retained_lineage(d::LogicalOperator &root, std::optional<uint32_t> source_port = {}, bool preserved_join = false, bool aggregate_lineage = false, bool window_lineage = false, bool composite_aggregate = false, bool dedup_lineage = false) {
    std::vector<NativeOutputLineage> result;
    const auto bindings=root.GetColumnBindings();
    for(size_t i=0;i<bindings.size();++i)
        if(const auto key=retained_source_key(root,bindings[i],preserved_join,aggregate_lineage,window_lineage,composite_aggregate,dedup_lineage))
            if (!source_port || key->port == *source_port) result.push_back({static_cast<uint32_t>(i),*key});
    return result;
}
std::optional<NativeHashKey> range_output_key(d::LogicalOperator &node,d::ColumnBinding binding) {
    if(node.type==d::LogicalOperatorType::LOGICAL_ORDER_BY && node.children.size()==1)return range_output_key(*node.children[0],binding);
    if(node.type==d::LogicalOperatorType::LOGICAL_PROJECTION && node.children.size()==1){const auto bindings=node.GetColumnBindings();const auto found=std::find(bindings.begin(),bindings.end(),binding);if(found==bindings.end())return {};const auto *expression=node.expressions[found-bindings.begin()].get();if(expression->GetExpressionClass()==d::ExpressionClass::BOUND_FUNCTION){const auto &call=expression->Cast<d::BoundFunctionExpression>();const auto &args=call.GetChildren();if(args.empty() || args[0]->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF)return {};const auto &ref=args[0]->Cast<d::BoundColumnRefExpression>();if(!range_wire_ref(call,ref.Binding(),ref.GetReturnType()))return {};expression=args[0].get();}if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF)return {};return range_output_key(*node.children[0],expression->Cast<d::BoundColumnRefExpression>().Binding());}
    return source_key(node,binding);
}
std::string range_type_identity(const d::LogicalType &type) {
    return "duckdb-v2.0.0:" + (native_value_codec_type(type)?native_value_type_identity(type):type.ToString());
}
void check_range_type(const NativeRangeContract &contract,const d::LogicalType &type) {
    // Empty is retained only for the old clean scalar format19 contract.
    require(contract.key_type_identity.empty() || contract.key_type_identity==range_type_identity(type),
        "native Range computational type identity differs");
}
void sampled_range_same_tree(d::LogicalOperator &,d::LogicalOperator &);
NativePartitionContract range_partition(d::LogicalOperator &root,const NativeRangeContract &contract,d::LogicalOperator *canonical=nullptr) {
    if(contract.sampled) {
        require(canonical && contract.buckets>1 && contract.buckets<=4096 && !contract.keys.empty(),"sampled Range canonical proof missing");
        const auto sources=native_fragment_sources(root);
        const auto source=std::find_if(sources.begin(),sources.end(),[&](const auto &s){return s.port==contract.data_port;});
        require(source!=sources.end() && contract.keys.front().column_index<source->types.size(),"sampled Range key source");
        check_range_type(contract,source->types[contract.keys.front().column_index]);
        if(contract.role==NativeRangeRole::FinalBounds)require(!contract.bounds_port && !contract.bucket_column &&
            contract.keys==std::vector<NativeTopNKey>{{0,false,false}} && source->types==std::vector<d::LogicalType>{d::LogicalType::BLOB,d::LogicalType::DOUBLE} &&
            root.types.size()==2 && root.types[0]==native_range_bounds_type(contract.buckets),"sampled Range final schema");
        else if(contract.role==NativeRangeRole::PartialBounds)require(!contract.bounds_port && !contract.bucket_column &&
            root.types.size()==2 && root.types[0]==d::LogicalType::BLOB && root.types[1]==d::LogicalType::DOUBLE,"sampled Range summary schema");
        else {
            const auto metadata=std::find_if(sources.begin(),sources.end(),[&](const auto &s){return s.port==contract.bounds_port;});
            require(contract.role==NativeRangeRole::Route && metadata!=sources.end() &&
                metadata->types==std::vector<d::LogicalType>{native_range_bounds_type(contract.buckets),d::LogicalType::BIGINT},"sampled Range route bounds schema");
        }
        sampled_range_same_tree(root,*canonical);
        return {contract.role==NativeRangeRole::Route?NativePartitionScope::RangeRoute:
            contract.role==NativeRangeRole::PartialBounds?NativePartitionScope::RangePartialBounds:NativePartitionScope::Single,{}};
    }
    using O=d::LogicalOperatorType;
    require(contract.buckets>1 && contract.buckets<=4096 && !contract.keys.empty(),"native range buckets/keys");
    if(contract.role==NativeRangeRole::Bounds || contract.role==NativeRangeRole::PartialBounds || contract.role==NativeRangeRole::FinalBounds){
        require(!contract.bounds_port && !contract.bucket_column && contract.keys.size()==1 && !range_functions(root),"native range bounds role/schema");
        auto *aggregate=&root;
        while(aggregate->type==O::LOGICAL_PROJECTION && aggregate->children.size()==1){const auto bindings=aggregate->children[0]->GetColumnBindings();require(aggregate->expressions.size()==2 && bindings.size()==2,"native range bounds projection width");for(size_t i=0;i<2;++i)require(range_wire_ref(*aggregate->expressions[i],bindings[i],aggregate->children[0]->types[i]),"native range bounds output order");aggregate=aggregate->children[0].get();}
        require(aggregate->type==O::LOGICAL_AGGREGATE_AND_GROUP_BY && aggregate->children.size()==1 && aggregate->expressions.size()==2,"native range bounds actual aggregate");
        const auto &group=aggregate->Cast<d::LogicalAggregate>();require(group.groups.empty() && group.grouping_functions.empty() && group.grouping_sets.size()<=1,"native range bounds must be one global domain");for(const auto &set:group.grouping_sets)require(set.empty(),"native range bounds grouping set");
        auto &data=*aggregate->children[0];range_source(data,contract.data_port);const auto bindings=data.GetColumnBindings();const auto key=contract.keys[0].column_index;require(key<data.types.size() && native_range_type(data.types[key]),"native range bounds key position/type");
        if(contract.role==NativeRangeRole::FinalBounds)require(data.types.size()==2 && key==0 && data.types[1]==data.types[0],"native final bounds input schema");
        for(size_t i=0;i<2;++i){const auto &expression=*aggregate->expressions[i];require(expression.GetExpressionClass()==d::ExpressionClass::BOUND_AGGREGATE,"native range bounds aggregate expression");const auto &call=expression.Cast<d::BoundAggregateExpression>();require(call.Function().GetName()==d::Identifier(i?"max":"min") && !call.IsDistinct() && !call.GetFilter() && call.GetChildren().size()==1 && range_ref(*call.GetChildren()[0],bindings[contract.role==NativeRangeRole::FinalBounds?i:key],data.types[key]) && call.GetReturnType()==data.types[key],"native range bounds MIN/MAX direct shared key");}
        check_range_type(contract,data.types[key]);
        require(root.types.size()==2 && root.types[0]==data.types[key] && root.types[1]==data.types[key],"native range bounds output types");
        return contract.role==NativeRangeRole::PartialBounds?NativePartitionContract{NativePartitionScope::RangePartialBounds,{}}:NativePartitionContract{};
    }
    if(contract.role==NativeRangeRole::Route){
        require(contract.keys.size()==1 && contract.bounds_port && contract.bounds_port!=contract.data_port && root.type==O::LOGICAL_PROJECTION && root.children.size()==1,"native range route shape");
        auto &cross=*root.children[0];require(cross.type==O::LOGICAL_CROSS_PRODUCT && cross.children.size()==2,"native range route cross product");
        auto &data=*cross.children[0],&bounds=*cross.children[1];range_source(data,contract.data_port);range_source(bounds,contract.bounds_port);
        const auto data_bindings=data.GetColumnBindings(),bound_bindings=bounds.GetColumnBindings();const auto width=data.types.size();
        require(contract.bucket_column==width && root.expressions.size()==width+2 && bounds.types.size()==2,"native range route schema");
        for(size_t i=0;i<width;++i)require(range_ref(*root.expressions[i],data_bindings[i],data.types[i]),"native range route changed original data field");
        const auto &key=contract.keys[0];require(key.column_index<width && native_range_type(data.types[key.column_index]),"native range key type/position");
        const auto &type=data.types[key.column_index];check_range_type(contract,type);require(bounds.types[0]==type && bounds.types[1]==type,"native range bounds key type");
        for(size_t i=0;i<2;++i)
            require(range_ref(*root.expressions[width+i],bound_bindings[i],type),"native range direct bounds output");
        require(!range_functions(root),"native Range routing functions are forbidden");return {NativePartitionScope::RangeRoute,{}};
    }
    require(contract.role==NativeRangeRole::Sort && !contract.bounds_port && !range_functions(root),"native range sort role/function");
    auto *node=&root;
    while(node->type==O::LOGICAL_PROJECTION && node->children.size()==1){
        for(const auto &field:node->expressions){
            const d::Expression *value=field.get();
            require(value->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF && !value->Cast<d::BoundColumnRefExpression>().Depth(),"native range final projection must preserve direct fields");
        }
        node=node->children[0].get();
    }
    require(node->type==O::LOGICAL_ORDER_BY && node->children.size()==1,"native range sort actual ORDER");
    const auto &order=node->Cast<d::LogicalOrder>();auto &data=*node->children[0];range_source(data,contract.data_port);const auto bindings=data.GetColumnBindings();
    require(contract.keys.front().column_index<data.types.size(),"native Range sort prefix position");check_range_type(contract,data.types[contract.keys.front().column_index]);
    require(contract.bucket_column+1==data.types.size() && data.types.back()==d::LogicalType::BIGINT && order.orders.size()==contract.keys.size() && order.projection_map.empty(),"native range sort schema/order count");
    for(size_t i=0;i<order.orders.size();++i){const auto &actual=order.orders[i];const auto &key=contract.keys[i];require(key.column_index<contract.bucket_column && range_ref(*actual.expression,bindings[key.column_index],data.types[key.column_index]) && actual.type==(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING) && actual.null_order==(key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST),"native range actual sort key/flags");}
    for(const auto &binding:root.GetColumnBindings()){const auto output=range_output_key(root,binding);require(output && output->port==contract.data_port && output->field<contract.bucket_column,"native range bucket leaked to public output");}
    if(!contract.output_keys.empty()) {
        require(contract.output_keys.size()==contract.keys.size(),"native Range retained output key count");
        const auto outputs=root.GetColumnBindings();
        for(size_t i=0;i<contract.keys.size();++i) {
            const auto &key=contract.output_keys[i];
            require(key.column_index<outputs.size() && key.descending==contract.keys[i].descending && key.nulls_first==contract.keys[i].nulls_first,
                "native Range retained output order flags");
            const auto origin=range_output_key(root,outputs[key.column_index]);
            if(!origin || origin->port!=contract.data_port || origin->field!=contract.keys[i].column_index)
                throw std::invalid_argument("native Range retained output field identity differs: key="+std::to_string(i)+
                    " expected="+std::to_string(contract.keys[i].column_index)+" actual="+(origin?std::to_string(origin->field):"missing"));
        }
    }
    return {NativePartitionScope::RangeSort,{}};
}
#include "fragment_offset.inc"
#include "fragment_rank.inc"
void sampled_range_same_tree(d::LogicalOperator &actual,d::LogicalOperator &expected) {
    auto &a=offset_carriers(actual),&b=offset_carriers(expected);
    if(&a!=&actual || &b!=&expected){sampled_range_same_tree(a,b);return;}
    using O=d::LogicalOperatorType;
    require(actual.type==expected.type && same_types(actual.types,expected.types) &&
        actual.children.size()==expected.children.size() && actual.expressions.size()==expected.expressions.size(),
        "sampled Range canonical shape differs");
    if(actual.type==O::LOGICAL_GET) {
        const auto x=native_fragment_sources(actual),y=native_fragment_sources(expected);
        require(x.size()==1 && y.size()==1,"sampled Range foreign source");check_source(x[0],y[0]);
        range_source(actual,x[0].port);return;
    }
    require(actual.type==O::LOGICAL_PROJECTION || actual.type==O::LOGICAL_AGGREGATE_AND_GROUP_BY ||
        actual.type==O::LOGICAL_WINDOW || actual.type==O::LOGICAL_UNNEST || actual.type==O::LOGICAL_FILTER ||
        actual.type==O::LOGICAL_CROSS_PRODUCT,"sampled Range unexpected operator");
    if(actual.type==O::LOGICAL_AGGREGATE_AND_GROUP_BY) {
        const auto &x=actual.Cast<d::LogicalAggregate>(),&y=expected.Cast<d::LogicalAggregate>();
        require(x.groups.size()==y.groups.size() && x.grouping_sets==y.grouping_sets &&
            x.grouping_functions==y.grouping_functions,"sampled Range aggregate domain differs");
        for(size_t i=0;i<x.groups.size();++i)require(offset_same_expression(*x.groups[i],*actual.children[0],
            *y.groups[i],*expected.children[0]),"sampled Range grouping key differs");
    }
    if(actual.type==O::LOGICAL_FILTER)require(actual.Cast<d::LogicalFilter>().projection_map==
        expected.Cast<d::LogicalFilter>().projection_map,"sampled Range filter mapping differs");
    for(size_t i=0;i<actual.expressions.size();++i) {
        require(actual.children.size()==1 && offset_same_expression(*actual.expressions[i],*actual.children[0],
            *expected.expressions[i],*expected.children[0]),"sampled Range formula differs");
    }
    for(size_t i=0;i<actual.children.size();++i)sampled_range_same_tree(*actual.children[i],*expected.children[i]);
}

} // namespace
NativeRowDomainBinding::NativeRowDomainBinding(d::LogicalOperator &root,bool zero)
    : root_(&root),bindings_(root.GetColumnBindings()),types_(root.types),zero_(zero) {}
void NativeRowDomainBinding::validate(d::LogicalOperator &root) const {
    require(&root==root_ && root.GetColumnBindings()==bindings_ && root.types.size()==types_.size(),
        "native row-domain proof belongs to another root/layout");
    for(size_t i=0;i<types_.size();++i)
        require(root.types[i].EqualsIncludingCollation(types_[i]),"native row-domain proof type changed");
    require(!types_.empty(),"native row-domain proof has no private output");
    if(zero_)require(types_.size()==1 && types_[0]==d::LogicalType::BIGINT,
        "native zero-tuple carrier is not its canonical BIGINT slot");
}
NativeRowDomainBinding retain_native_row_domains(d::unique_ptr<d::LogicalOperator> &root,d::Binder &binder) {
    require(bool(root),"native row-domain proof requires its actual root");
    root->ResolveOperatorTypes();const bool zero=root->GetColumnBindings().empty();
    detail::RowWitnesses witnesses;detail::retain_row_domains(root,binder,witnesses);
    if(zero)require(root->GetColumnBindings().size()==1 && witnesses.count(root->GetColumnBindings()[0]),
        "native zero-tuple root has no actual retained row witness");
    NativeRowDomainBinding binding(*root,zero);binding.validate(*root);return binding;
}
bool native_subquery_graph(d::LogicalOperator &root) {return subqueries_graph(root);}
bool native_subquery_repeatable(d::ClientContext &context, d::LogicalOperator &root) {
    bool result = false;
    context.RunFunctionInTransaction([&] { result = repeatable_subquery(context, root); });
    return result;
}
std::optional<std::vector<uint32_t>> native_subquery_probe_path(d::ClientContext &context, d::LogicalOperator &root) {
    std::optional<std::vector<uint32_t>> result;
    context.RunFunctionInTransaction([&] { result = subquery_probe_path(context, root); });
    return result;
}
bool native_generator_graph(d::LogicalOperator &root) {return generators_graph(root);}
bool native_grouped_union_graph(d::LogicalOperator &root) {return GroupedUnionProof{}.prove(root);}
bool native_generator_output_nonnull(d::LogicalOperator &root, size_t ordinal) {
    if (root.type != d::LogicalOperatorType::LOGICAL_GET) return false;
    const auto &get = root.Cast<d::LogicalGet>();
    if (!validate_if_integer_series(get)) return false;
    const auto bindings = root.GetColumnBindings();
    // Generated columns use this Get's binding; projected seed columns retain
    // their child binding and cannot borrow the sequence's non-NULL guarantee.
    return ordinal < bindings.size() && bindings[ordinal].table_index == get.table_index &&
        root.types.at(ordinal) == d::LogicalType::BIGINT;
}
static NativeFragment serialize_fragment(d::Connection &connection, NativeLogicalPlan &plan,const std::optional<NativeRangeContract> &range,bool extended_nested_loop=false,
        const d::LogicalOperator *collection_input=nullptr, bool expand=false) {
    check_version(); require(bool(plan.root), "missing native logical plan");
    NativeLogicalPlan sampled_canonical;
    if(range && range->sampled)sampled_canonical=native_sampled_range_plan(connection,*range,native_fragment_sources(*plan.root));
    NativeFragment result;
    result.metrics = native_metrics_markers(*plan.root);
    result.engine_version = d::DuckDB::LibraryVersion();
    for (const auto &name : plan.names) result.names.push_back(name.GetIdentifierName());
    result.types.assign(plan.types.begin(), plan.types.end());
    connection.context->RunFunctionInTransaction([&] {
        result.state_window=state_window_graph(*plan.root);
        if (expand) (void)expand_contract(*connection.context, *plan.root);
        validate_fragment(*plan.root,0,{},extended_nested_loop,result.state_window,range && range->sampled,expand);
        if(result.state_window)prove_state_windows(*connection.context,*plan.root);
        result.partitioning = partition_contract(*plan.root,true);
        result.state_codec = native_state_fragment(*plan.root);
        result.composition = composition_graph(*plan.root);
        result.window = window_graph(*plan.root);
        result.window_frames = window_frames_graph(*plan.root);
        result.window_values = window_values_graph(*plan.root);
        result.window_ranges = window_ranges_graph(*plan.root);
        result.values = values_graph(*plan.root,collection_input);
        result.subqueries = subqueries_graph(*plan.root);
        result.generators = generators_graph(*plan.root);
        result.any_join = any_join_graph(*plan.root);
        result.set_operations = set_operations_graph(*plan.root);
        if(result.generators || result.values || result.subqueries || result.any_join || (result.set_operations && result.partitioning->scope!=NativePartitionScope::HashSet))result.partitioning=NativePartitionContract{};
        if(result.composition && result.partitioning->scope!=NativePartitionScope::HashDistinct && result.partitioning->scope!=NativePartitionScope::HashSet && result.partitioning->scope!=NativePartitionScope::UnionLocal && result.partitioning->scope!=NativePartitionScope::GroupedUnionLocal)result.partitioning=NativePartitionContract{};
        const auto old_contract=partition_contract(*plan.root);
        if(result.partitioning->scope!=NativePartitionScope::HashJoin && !(old_contract==*result.partitioning))result.partitioning=old_contract;
        result.join_keys=result.partitioning->scope==NativePartitionScope::HashJoin && !(old_contract==*result.partitioning);
        require(bool(range) || !range_functions(*plan.root),"native range factory requires explicit range capability");
        if(range && range->sampled) {
            result.composition=false;result.window=false;result.window_frames=false;result.window_values=false;
            result.window_ranges=false;result.values=false;result.subqueries=false;result.generators=false;
            result.any_join=false;result.set_operations=false;
        }
        if(range){require(!result.composition && !result.window && !result.any_join && !result.set_operations && !result.values && !result.subqueries && !result.generators,"native range requires clean graph");result.range=range;result.partitioning=range_partition(*plan.root,*range,sampled_canonical.root.get());result.join_keys=false;}

        d::MemoryStream stream;
        d::BinarySerializer::Serialize(*plan.root, stream);
        require(stream.GetPosition() <= max_payload, "native fragment payload limit");
        Payload payload;
        for(auto &source:native_fragment_sources(*plan.root))payload.sources.push_back({std::move(source)});
        payload.outputs.assign(plan.root->types.begin(),plan.root->types.end());
        payload.plan.assign(reinterpret_cast<const char *>(stream.GetData()),stream.GetPosition());
        d::MemoryStream envelope;d::BinarySerializer::Serialize(payload,envelope);
        require(envelope.GetPosition()<=max_payload,"native I/O payload limit");
        result.payload.assign(reinterpret_cast<const char *>(envelope.GetData()),envelope.GetPosition());
    });
    return result;
}

NativeFragment serialize_native_rank_fragment(d::Connection &connection,NativeLogicalPlan &plan,const NativeRankContract &rank) {
    auto canonical=native_rank_plan(connection,rank,native_fragment_sources(*plan.root));
    auto result=serialize_fragment(connection,plan,{});result.rank=rank;
    connection.context->RunFunctionInTransaction([&]{result.partitioning=rank_partition(*plan.root,rank,*canonical.root);});
    result.join_keys=false;
    return result;
}
NativeFragment serialize_native_offset_fragment(d::Connection &connection,NativeLogicalPlan &plan,const NativeOffsetContract &offset) {
    auto sources=native_fragment_sources(*plan.root);
    auto canonical=native_offset_plan(connection,offset,sources);
    auto result=serialize_fragment(connection,plan,{});
    result.offset=offset;
    connection.context->RunFunctionInTransaction([&] { result.partitioning=offset_partition(*plan.root,offset,canonical.root.get()); });
    result.join_keys=false;return result;
}
NativeFragment serialize_native_fragment(d::Connection &connection,NativeLogicalPlan &plan) {return serialize_fragment(connection,plan,{});}
std::array<int64_t, 3> native_range_input_bounds(const NativeRangeInputContract &range, uint32_t partition) {
    require(range.partitions>0 && range.partitions<=10000 && partition<range.partitions && range.step!=0 &&
        range.start!=range.end && ((range.start<range.end)==(range.step>0)), "invalid Range input partition domain");
    const __int128 difference=__int128(range.end)-range.start, step=range.step;
    const __int128 rows=difference/step+(difference%step!=0);
    const auto margin=[](__int128 value) {
        return value>INT64_MAX?int64_t(INT64_MAX):value<INT64_MIN?int64_t(INT64_MIN):int64_t(value);
    };
    const auto begin=margin((__int128(partition)*rows/range.partitions)*step+range.start);
    const auto end=margin(((__int128(partition)+1)*rows/range.partitions)*step+range.start);
    const __int128 distance=__int128(end)-begin;
    require(distance/step+(distance%step!=0)<=INT64_MAX,
        "Native Range partition exceeds DuckDB signed ordinal capacity");
    return {begin,end,range.step};
}
namespace {
d::LogicalGet &range_input_scan(d::LogicalOperator &root, const NativeRangeInputContract &range, bool input_pipeline = false, bool input_limits = false, bool input_topk = false, bool input_sort = false) {
    if(input_pipeline || input_limits || input_topk || input_sort) {
        auto *node=&root;
        if(input_topk) {
            require(node->type==d::LogicalOperatorType::LOGICAL_TOP_N && node->children.size()==1,
                "partition TopK requires its actual root TopN");
            const auto &top=node->Cast<d::LogicalTopN>();auto &child=*node->children[0];
            require(top.limit>0 && top.limit<=uint64_t(INT64_MAX) && top.offset==0 &&
                !top.unpruned_offset.IsValid() && !top.dynamic_filter && !top.orders.empty(),
                "partition TopK requires a positive local bound without offset");
            const auto bindings=child.GetColumnBindings();
            for(const auto &order:top.orders) {
                require(order.expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,
                    "partition TopK requires a direct input ordering slot");
                const auto &ref=order.expression->Cast<d::BoundColumnRefExpression>();
                const auto found=std::find(bindings.begin(),bindings.end(),ref.Binding());
                require(!ref.Depth() && found!=bindings.end() &&
                    ref.GetReturnType().EqualsIncludingCollation(child.types.at(found-bindings.begin())) &&
                    (order.type==d::OrderType::ASCENDING || order.type==d::OrderType::DESCENDING) &&
                    (order.null_order==d::OrderByNullType::NULLS_FIRST || order.null_order==d::OrderByNullType::NULLS_LAST),
                    "partition TopK ordering differs from its actual input");
            }
            node=node->children[0].get();
        }
        size_t local_orders=0;
        while(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION || node->type==d::LogicalOperatorType::LOGICAL_FILTER ||
                ((input_limits || input_topk || input_sort) && node->type==d::LogicalOperatorType::LOGICAL_LIMIT) ||
                (input_sort && node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY)) {
            require(node->children.size()==1,"input evaluator requires a unary operator");
            if(node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY) {
                if(node->children[0]->type==d::LogicalOperatorType::LOGICAL_GET)break;
                const auto &order=node->Cast<d::LogicalOrder>();auto &child=*node->children[0];
                require(!order.orders.empty() && !order.HasProjectionMap(),"partition Sort requires its complete actual output");
                const auto bindings=child.GetColumnBindings();
                for(const auto &key:order.orders) {
                    require(key.expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,
                        "partition Sort requires a direct input ordering slot");
                    const auto &ref=key.expression->Cast<d::BoundColumnRefExpression>();
                    const auto found=std::find(bindings.begin(),bindings.end(),ref.Binding());
                    require(!ref.Depth() && found!=bindings.end() &&
                        ref.GetReturnType().EqualsIncludingCollation(child.types.at(found-bindings.begin())) &&
                        (key.type==d::OrderType::ASCENDING || key.type==d::OrderType::DESCENDING) &&
                        (key.null_order==d::OrderByNullType::NULLS_FIRST || key.null_order==d::OrderByNullType::NULLS_LAST),
                        "partition Sort ordering differs from its actual input");
                }
                ++local_orders;
            }
            if(node->type==d::LogicalOperatorType::LOGICAL_LIMIT) {
                const auto &limit=node->Cast<d::LogicalLimit>();
                require(limit.limit_val.Type()==d::LimitNodeType::CONSTANT_VALUE &&
                    limit.limit_val.GetConstantValue()<=uint64_t(INT64_MAX) &&
                    (limit.offset_val.Type()==d::LimitNodeType::UNSET ||
                     (limit.offset_val.Type()==d::LimitNodeType::CONSTANT_VALUE && limit.offset_val.GetConstantValue()==0)),
                    "partition input Limit requires a constant bound without offset");
            }
            node=node->children[0].get();
        }
        require(!input_sort || local_orders>0,"partition Sort is missing its explicit local Order");
        return range_input_scan(*node,range,false);
    }
    auto *node=&root;
    if(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION) {
        require(node->children.size()==1 && node->expressions.size()==1 &&
            node->expressions[0]->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,
            "Range input requires its ordinal output projection");
        const auto &column=node->expressions[0]->Cast<d::BoundColumnRefExpression>();
        const auto bindings=node->children[0]->GetColumnBindings();
        require(bindings.size()==1 && !column.Depth() && column.Binding()==bindings[0] &&
            column.GetReturnType()==d::LogicalType::BIGINT,"Range input output projection differs");
        node=node->children[0].get();
    }
    require(node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY && node->children.size()==1,
        "Range input requires its actual native ordering");
    const auto &order=node->Cast<d::LogicalOrder>();
    require(order.orders.size()==1 && order.orders[0].type==(range.step>0?d::OrderType::ASCENDING:d::OrderType::DESCENDING) &&
        order.orders[0].null_order==(range.step>0?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST) &&
        order.orders[0].expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,
        "Range input ordering differs from its step");
    node=node->children[0].get();
    require(node->type==d::LogicalOperatorType::LOGICAL_GET,"Range input requires its actual generator");
    auto &get=node->Cast<d::LogicalGet>();
    require(validate_if_integer_series(get) && get.function.GetName()=="range" && !get.bind_data &&
        get.children.size()==1 && get.returned_types==d::vector<d::LogicalType>{d::LogicalType::BIGINT} &&
        get.GetColumnIds().size()==1 && get.projected_input.empty() && !get.table_filters.HasFilters(),
        "Range input requires the fixed exclusive BIGINT generator");
    const auto bindings=get.GetColumnBindings();
    const auto &key=order.orders[0].expression->Cast<d::BoundColumnRefExpression>();
    require(bindings.size()==1 && !key.Depth() && key.Binding()==bindings[0] && key.GetReturnType()==d::LogicalType::BIGINT,
        "Range input ordering has a foreign column");
    auto &seed=*get.children[0];
    require(seed.type==d::LogicalOperatorType::LOGICAL_PROJECTION && seed.children.size()==1 &&
        seed.children[0]->type==d::LogicalOperatorType::LOGICAL_DUMMY_SCAN && seed.children[0]->children.empty() &&
        seed.expressions.size()==3 && get.input_table_types==d::vector<d::LogicalType>(3,d::LogicalType::BIGINT),
        "Range input requires its actual constant parameter tuple");
    const auto bounds=native_range_input_bounds(range,0);
    for(size_t i=0;i<3;++i) {
        const auto &expression=*seed.expressions[i];
        require(expression.GetExpressionClass()==d::ExpressionClass::BOUND_CONSTANT && expression.GetReturnType()==d::LogicalType::BIGINT,
            "Range input parameter is not its actual BIGINT constant");
        const auto &value=expression.Cast<d::BoundConstantExpression>().GetValue();
        require(!value.IsNull() && d::BigIntValue::Get(value)==bounds[i],"Range input shared definition differs from native parameters");
    }
    // Admission covers every real partition, even when partition zero is empty.
    for(uint32_t i=0;i<range.partitions;++i)(void)native_range_input_bounds(range,i);
    return get;
}
}
NativeFragment serialize_native_range_input_fragment(d::Connection &connection, NativeLogicalPlan &plan,
        const NativeRangeInputContract &range, bool input_pipeline, bool input_limits, bool input_topk, bool input_sort) {
    require(plan.root && range.partitions>1,"partitioned Range requires its actual native plan");
    (void)range_input_scan(*plan.root,range,input_pipeline,input_limits,input_topk,input_sort);
    // Expressions and their native roles are checked by the common serializer.
    auto result=serialize_fragment(connection,plan,{});
    result.range_input=range;result.input_pipeline=input_pipeline;result.input_limits=input_limits;result.input_topk=input_topk;result.input_sort=input_sort;
    result.partitioning=NativePartitionContract{NativePartitionScope::RowLocal,{}};
    return result;
}
void bind_native_range_partition(d::LogicalOperator &root, const NativeRangeInputContract &range, uint32_t partition, bool input_pipeline, bool input_limits, bool input_topk, bool input_sort) {
    auto &get=range_input_scan(root,range,input_pipeline,input_limits,input_topk,input_sort);
    const auto bounds=native_range_input_bounds(range,partition);
    for(size_t i=0;i<3;++i)
        get.children[0]->expressions[i]=d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(bounds[i]));
    const __int128 distance=__int128(bounds[1])-bounds[0];
    const auto rows=distance/bounds[2]+(distance%bounds[2]!=0);
    get.estimated_cardinality=d::idx_t(rows);get.has_estimated_cardinality=true;
    root.estimated_cardinality=d::idx_t(rows);root.has_estimated_cardinality=true;
}
d::LogicalOperator &native_collection_partition_scan(d::LogicalOperator &root, uint32_t partitions, bool input_pipeline, bool input_limits, bool input_topk, bool input_sort) {
    if(input_pipeline || input_limits || input_topk || input_sort) {
        auto *node=&root;
        if(input_topk) {
            require(node->type==d::LogicalOperatorType::LOGICAL_TOP_N && node->children.size()==1,
                "partition TopK requires its actual root TopN");
            const auto &top=node->Cast<d::LogicalTopN>();auto &child=*node->children[0];
            require(top.limit>0 && top.limit<=uint64_t(INT64_MAX) && top.offset==0 &&
                !top.unpruned_offset.IsValid() && !top.dynamic_filter && !top.orders.empty(),
                "partition TopK requires a positive local bound without offset");
            const auto bindings=child.GetColumnBindings();
            for(const auto &order:top.orders) {
                require(order.expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,
                    "partition TopK requires a direct input ordering slot");
                const auto &ref=order.expression->Cast<d::BoundColumnRefExpression>();
                const auto found=std::find(bindings.begin(),bindings.end(),ref.Binding());
                require(!ref.Depth() && found!=bindings.end() &&
                    ref.GetReturnType().EqualsIncludingCollation(child.types.at(found-bindings.begin())) &&
                    (order.type==d::OrderType::ASCENDING || order.type==d::OrderType::DESCENDING) &&
                    (order.null_order==d::OrderByNullType::NULLS_FIRST || order.null_order==d::OrderByNullType::NULLS_LAST),
                    "partition TopK ordering differs from its actual input");
            }
            node=node->children[0].get();
        }
        size_t local_orders=0;
        while(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION || node->type==d::LogicalOperatorType::LOGICAL_FILTER ||
                ((input_limits || input_topk || input_sort) && node->type==d::LogicalOperatorType::LOGICAL_LIMIT) ||
                (input_sort && node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY)) {
            require(node->children.size()==1,"input evaluator requires a unary operator");
            if(node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY) {
                const auto &order=node->Cast<d::LogicalOrder>();auto &child=*node->children[0];
                require(!order.orders.empty() && !order.HasProjectionMap(),"partition Sort requires its complete actual output");
                const auto bindings=child.GetColumnBindings();
                for(const auto &key:order.orders) {
                    require(key.expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,
                        "partition Sort requires a direct input ordering slot");
                    const auto &ref=key.expression->Cast<d::BoundColumnRefExpression>();
                    const auto found=std::find(bindings.begin(),bindings.end(),ref.Binding());
                    require(!ref.Depth() && found!=bindings.end() &&
                        ref.GetReturnType().EqualsIncludingCollation(child.types.at(found-bindings.begin())) &&
                        (key.type==d::OrderType::ASCENDING || key.type==d::OrderType::DESCENDING) &&
                        (key.null_order==d::OrderByNullType::NULLS_FIRST || key.null_order==d::OrderByNullType::NULLS_LAST),
                        "partition Sort ordering differs from its actual input");
                }
                ++local_orders;
            }
            if(node->type==d::LogicalOperatorType::LOGICAL_LIMIT) {
                const auto &limit=node->Cast<d::LogicalLimit>();
                require(limit.limit_val.Type()==d::LimitNodeType::CONSTANT_VALUE &&
                    limit.limit_val.GetConstantValue()<=uint64_t(INT64_MAX) &&
                    (limit.offset_val.Type()==d::LimitNodeType::UNSET ||
                     (limit.offset_val.Type()==d::LimitNodeType::CONSTANT_VALUE && limit.offset_val.GetConstantValue()==0)),
                    "partition input Limit requires a constant bound without offset");
            }
            node=node->children[0].get();
        }
        require(!input_sort || local_orders>0,"partition Sort is missing its explicit local Order");
        return native_collection_partition_scan(*node,partitions,false);
    }
    require(partitions > 1 && partitions <= 10000, "parallel collection has an invalid partition domain");
    auto *node = &root;
    if (node->type == d::LogicalOperatorType::LOGICAL_PROJECTION) {
        require(node->children.size() == 1, "parallel collection output projection shape");
        const auto bindings = node->children.front()->GetColumnBindings();
        require(node->expressions.size() == bindings.size(), "parallel collection output projection width");
        for (size_t i = 0; i < bindings.size(); ++i) {
            const auto &expression = *node->expressions[i];
            require(expression.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF,
                "parallel collection output projection must retain actual columns");
            const auto &column = expression.Cast<d::BoundColumnRefExpression>();
            require(!column.Depth() && column.Binding() == bindings[i], "parallel collection output projection changes column order");
        }
        node = node->children.front().get();
    }
    require(node->type == d::LogicalOperatorType::LOGICAL_CHUNK_GET && node->children.empty(),
        "parallel collection requires its actual standalone native scan");
    const auto &scan = node->Cast<d::LogicalColumnDataGet>();
    require(scan.collection && !scan.chunk_types.empty() && scan.chunk_types.size() <= 10000 &&
        scan.collection->Types() == scan.chunk_types && scan.collection->Count() <= 10000 / scan.chunk_types.size() &&
        scan.collection->Count() >= partitions, "parallel collection has an invalid partition domain");
    const auto &columns = scan.GetColumnIds();
    require(columns.size() == scan.chunk_types.size(), "parallel collection must scan every input column");
    for (size_t i = 0; i < columns.size(); ++i)
        require(columns[i] == i, "parallel collection input column order differs");
    if (&root != node) for (size_t i = 0; i < scan.chunk_types.size(); ++i)
        require(root.expressions[i]->GetReturnType().EqualsIncludingCollation(scan.chunk_types[i]),
            "parallel collection output projection changes column type");
    return *node;
}
NativeFragment serialize_native_collection_fragment(d::Connection &connection, NativeLogicalPlan &plan, uint32_t partitions, bool input_pipeline, bool input_limits, bool input_topk, bool input_sort) {
    require(bool(plan.root), "parallel collection requires its actual native root");
    const auto &input = native_collection_partition_scan(*plan.root, partitions,input_pipeline,input_limits,input_topk,input_sort);
    auto result = serialize_fragment(connection, plan, {}, false, &input);
    result.collection_partitions = partitions;result.input_pipeline=input_pipeline;result.input_limits=input_limits;result.input_topk=input_topk;result.input_sort=input_sort;
    result.partitioning = NativePartitionContract{NativePartitionScope::RowLocal, {}};
    return result;
}
namespace {
bool partial_groups_graph(d::LogicalOperator &root) {
    auto *node=&root;
    while(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION && node->children.size()==1) {
        const auto bindings=node->children.front()->GetColumnBindings();
        if(node->expressions.size()!=bindings.size())return false;
        for(size_t i=0;i<bindings.size();++i) {
            const auto &expression=*node->expressions[i];
            if(expression.GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF)return false;
            const auto &ref=expression.Cast<d::BoundColumnRefExpression>();
            if(ref.Depth() || ref.Binding()!=bindings[i])return false;
        }
        node=node->children.front().get();
    }
    if(node->type!=d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY || node->children.size()!=1 ||
        !node->expressions.empty())return false;
    const auto &aggregate=node->Cast<d::LogicalAggregate>();
    if(aggregate.groups.empty() || !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size()>1)return false;
    if(!aggregate.grouping_sets.empty()) {
        const auto &set=aggregate.grouping_sets.front();
        if(set.size()!=aggregate.groups.size())return false;
        for(size_t i=0;i<aggregate.groups.size();++i)if(!set.count(d::ProjectionIndex(i)))return false;
    }
    std::vector<uint32_t> ports;
    return row_local(*node->children.front(),ports) && ports.size()==1 &&
        !native_state_fragment(root) && !composition_graph(root) && !window_graph(root);
}
}
NativeFragment serialize_native_partial_groups_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    require(partial_groups_graph(*plan.root),"invalid local grouping graph");
    auto result=serialize_native_fragment(connection,plan);
    result.partitioning=NativePartitionContract{NativePartitionScope::PartialGroups,{}};
    return result;
}
NativeFragment serialize_native_window_group_limit_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    require(window_candidate_graph(*plan.root),"invalid local window candidate graph");
    auto result=serialize_native_fragment(connection,plan);
    require(result.window && !result.state_codec && !result.composition && !result.topn && !result.range &&
        !result.values && !result.subqueries && !result.generators && !result.window_values && !result.window_ranges,
        "local window candidate mixed capability");
    result.partitioning=NativePartitionContract{NativePartitionScope::PartialWindow,{}};
    return result;
}
NativeFragment serialize_native_ordered_window_group_limit_fragment(d::Connection &connection, NativeLogicalPlan &plan) {
    require(window_candidate_graph(*plan.root,true),"invalid ordered window candidate graph");
    auto result=serialize_native_fragment(connection,plan);
    require(result.window && !result.state_codec && !result.composition && !result.topn && !result.range &&
        !result.values && !result.subqueries && !result.generators && !result.window_values && !result.window_ranges &&
        !result.any_join && !result.set_operations && result.output_lineage.empty(),
        "ordered window candidate mixed capability");
    result.partitioning=ordered_window_candidate_contract(*plan.root);
    result.ordered_window_candidates=true;
    return result;
}
NativeFragment serialize_native_complete_aggregate_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    auto result=serialize_native_fragment(connection,plan);
    if(result.partitioning && result.partitioning->scope==NativePartitionScope::PartialAggregate) {
        const auto complete=complete_export_contract(*plan.root);
        require(bool(complete),"complete state export has no proven grouping domain");
        result.partitioning=*complete;
    }
    return result;
}

NativeFragment serialize_native_ordered_join_fragment(d::Connection &connection,NativeLogicalPlan &plan,bool left_outer,uint32_t existence) {
    auto result=serialize_native_fragment(connection,plan);
    require(!result.composition && !result.window && !result.state_codec && !result.any_join && !result.set_operations &&
        !result.values && !result.subqueries && !result.generators && !result.topn && !result.range &&
        !result.window_frames && !result.window_values && !result.window_ranges,"ordered Join requires ordinary graph");
    result.partitioning=ordered_join_contract(*plan.root,left_outer,existence);
    result.ordered_existence_join=existence;
    result.ordered_left_join=left_outer;
    result.join_keys=true;result.ordered_join=true;
    return result;
}

NativeFragment serialize_native_composite_join_fragment(d::Connection &connection,NativeLogicalPlan &plan,
    std::optional<NativeBroadcastJoin> broadcast,bool inherited_domain) {
    auto result=serialize_native_fragment(connection,plan);
    require(!result.composition && !result.window && !result.any_join && !result.set_operations &&
        !result.values && !result.subqueries && !result.generators && !result.topn && !result.range &&
        !result.window_frames && !result.window_values && !result.window_ranges,"composite Join requires ordinary graph");
    result.partitioning=broadcast?broadcast_contract(*plan.root,*broadcast,true):partition_contract(*plan.root,true,false,true);
    require(result.partitioning->scope==(broadcast?NativePartitionScope::BroadcastJoin:NativePartitionScope::HashJoin) &&
        result.partitioning->keys.size()>2,"composite Join key tuple proof missing");
    result.composite_join_keys=true;result.join_keys=true;
    if(inherited_domain) {
        require(!broadcast,"composite Hash reuse requires an ordinary Hash Join");
        result.output_lineage=retained_lineage(*plan.root,{},true);
        result.preserved_join_lineage=true;result.composite_join_reuse=true;
    }
    return result;
}

NativeFragment serialize_native_composite_set_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    auto result=serialize_native_fragment(connection,plan);
    result.partitioning=partition_contract(*plan.root,false,false,false,false,false,true);
    require(result.set_operations && result.composition && result.partitioning->scope==NativePartitionScope::HashSet &&
        result.partitioning->keys.size()>2 && result.partitioning->keys.size()%2==0,"composite Set requires complete corresponding tuples");
    result.composite_set_keys=true;
    return result;
}

NativeFragment serialize_native_composite_distinct_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    auto result=serialize_native_fragment(connection,plan);
    result.partitioning=partition_contract(*plan.root,false,false,false,false,true);
    require(result.composition && result.partitioning->scope==NativePartitionScope::HashDistinct && result.partitioning->keys.size()>1,
        "composite Distinct requires a complete supported tuple");
    result.composite_distinct_keys=true;
    return result;
}

NativeFragment serialize_native_composite_window_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    auto result=serialize_native_fragment(connection,plan);
    result.partitioning=partition_contract(*plan.root,false,false,false,true);
    require(result.window && !result.state_window && result.partitioning->scope==NativePartitionScope::HashWindow && result.partitioning->keys.size()>1,
        "composite Window requires a complete supported partition tuple");
    result.composite_window_keys=true;
    return result;
}

void attach_native_dedup_lineage(NativeFragment &fragment,NativeLogicalPlan &plan) {
    require(fragment.partitioning && fragment.composition && !fragment.ordered_distinct &&
        (fragment.partitioning->scope==NativePartitionScope::HashDistinct || fragment.partitioning->scope==NativePartitionScope::HashSet) &&
        !fragment.window && !fragment.join_keys && !fragment.any_join && !fragment.subqueries && !fragment.values && !fragment.generators &&
        !fragment.topn && !fragment.range,"dedup lineage requires ordinary DISTINCT or Set");
    fragment.output_lineage=retained_lineage(*plan.root,{},false,false,false,false,true);
    require(!fragment.output_lineage.empty(),"dedup lineage has no visible original column");fragment.dedup_lineage=true;
}

void attach_native_window_lineage(NativeFragment &fragment,NativeLogicalPlan &plan) {
    require(fragment.window && !fragment.state_window && fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::HashWindow &&
        !fragment.composition && !fragment.join_keys && !fragment.any_join && !fragment.set_operations &&
        !fragment.subqueries && !fragment.values && !fragment.generators && !fragment.topn && !fragment.range,
        "Window lineage requires an isolated partitioned Window");
    fragment.output_lineage=retained_lineage(*plan.root,{},false,false,true);
    require(!fragment.output_lineage.empty(),"Window lineage has no retained input column");
    fragment.window_lineage=true;
}

void attach_native_aggregate_lineage(NativeFragment &fragment,NativeLogicalPlan &plan,bool composite) {
    require(fragment.partitioning && (fragment.partitioning->scope==NativePartitionScope::HashAggregate ||
        fragment.partitioning->scope==NativePartitionScope::PartialAggregate || fragment.partitioning->scope==NativePartitionScope::PartialGroups),
        "aggregate lineage requires ordinary grouped aggregate");
    if(composite) {
        const auto actual=ordinary_aggregate_partition(*plan.root);
        require(actual.scope==NativePartitionScope::HashAggregate && actual.keys.size()>1,"aggregate tuple proof missing");
        fragment.partitioning->keys=actual.keys;fragment.composite_aggregate_lineage=true;
    }
    fragment.output_lineage=retained_lineage(*plan.root,{},false,true,false,composite);
    require(!fragment.output_lineage.empty(),"aggregate lineage has no direct visible grouping key");
    fragment.aggregate_lineage=true;
}

NativeFragment serialize_native_hash_lineage_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    auto result=serialize_native_fragment(connection,plan);
    require(result.partitioning && (result.partitioning->scope==NativePartitionScope::RowLocal ||
        result.partitioning->scope==NativePartitionScope::HashJoin),"Hash lineage requires local or Hash Join graph");
    require(!result.composition && !result.window && !result.any_join && !result.set_operations &&
        !result.values && !result.subqueries && !result.generators && !result.topn && !result.range &&
        !result.window_frames && !result.window_values && !result.window_ranges, "Hash lineage requires an ordinary graph");
    // Codec projections may carry private payload columns. Only unchanged direct
    // columns receive lineage; pack/unpack expressions are never identity proof.
    result.output_lineage=retained_lineage(*plan.root,{},true);
    result.preserved_join_lineage=result.output_lineage!=retained_lineage(*plan.root);
    require(!result.output_lineage.empty(),"Hash lineage has no direct retained output");
    return result;
}
NativeFragment serialize_native_range_fragment(d::Connection &connection,NativeLogicalPlan &plan,const NativeRangeContract &range) {return serialize_fragment(connection,plan,range);}

NativeFragment serialize_native_map_fragment(d::Connection &connection, NativeLogicalPlan &plan,
    uint32_t probe, const std::vector<uint32_t> &builds) {
    auto result = serialize_native_fragment(connection, plan);
    require(!result.generators && !result.subqueries && !result.values && !result.any_join &&
        !result.set_operations && !result.window && !result.composition,
        "Map pipeline requires a clean ordinary graph");
    result.partitioning = map_contract(*plan.root, probe, builds);
    result.join_keys = true;
    return result;
}
NativeFragment serialize_native_broadcast_fragment(d::Connection &connection,NativeLogicalPlan &plan,NativeBroadcastJoin roles, bool retain_hash_lineage) {
    auto result=serialize_native_fragment(connection,plan);
    require(!result.generators && !result.subqueries && !result.values && !result.any_join && !result.set_operations && !result.window && !result.composition && (!result.state_codec || retain_hash_lineage),"native Broadcast requires clean ordinary Join graph");
    result.partitioning=broadcast_contract(*plan.root,roles);result.join_keys=true;
    if (retain_hash_lineage) {
        result.output_lineage=retained_lineage(*plan.root,roles.probe_port,true);
        result.preserved_join_lineage=result.output_lineage!=retained_lineage(*plan.root,roles.probe_port);
        require(!result.output_lineage.empty(),"Broadcast Hash lineage requires direct preserved output");
    }
    return result;
}
NativeFragment serialize_native_partitioned_subquery_fragment(d::Connection &connection,NativeLogicalPlan &plan,uint32_t probe,const std::vector<uint32_t> &builds) {
    auto result=serialize_fragment(connection,plan,{},true);
    require(!result.topn && !result.range && !result.join_keys,"closed subquery mixed execution capabilities");
    connection.context->RunFunctionInTransaction([&] {
        result.partitioning = partitioned_subquery_contract(*connection.context, *plan.root, probe, builds);
    });
    result.partitioned_subquery=true;return result;
}
NativeFragment serialize_native_ordered_distinct_fragment(d::Connection &connection,NativeLogicalPlan &plan,bool composite_keys) {
    auto result=serialize_native_fragment(connection,plan);
    require(result.composition && !result.generators && !result.subqueries && !result.values && !result.any_join &&
        !result.set_operations && !result.window && !result.topn && !result.range && !result.join_keys,
        "DISTINCT ON requires an isolated native selection region");
    result.partitioning=partition_contract(*plan.root,false,true,false,false,composite_keys);
    require(result.partitioning->scope==NativePartitionScope::HashDistinct,"DISTINCT ON target group proof missing");
    require(!composite_keys || result.partitioning->keys.size()>1,"composite DISTINCT ON requires multiple target keys");
    result.ordered_distinct=true;result.composite_distinct_keys=composite_keys;
    return result;
}
NativeFragment serialize_native_partitioned_nested_loop_fragment(d::Connection &connection,NativeLogicalPlan &plan,NativeBroadcastJoin roles) {
    auto result = serialize_fragment(connection,plan,{},true);
    require(!result.generators && !result.subqueries && !result.values && !result.set_operations &&
        !result.window && !result.composition && !result.join_keys && !result.topn && !result.range,
        "non-equi Join requires clean graph");
    auto *join=plan.root.get();while(join->type==d::LogicalOperatorType::LOGICAL_PROJECTION && join->children.size()==1)join=join->children[0].get();
    result.extended_nested_loop=join->type!=d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
        join->Cast<d::LogicalComparisonJoin>().join_type!=d::JoinType::INNER;
    if(join->type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN)
        for(const auto &condition:join->Cast<d::LogicalComparisonJoin>().conditions)
            result.extended_nested_loop=result.extended_nested_loop || !condition.IsComparison() ||
                condition.GetComparisonType()==d::ExpressionType::COMPARE_EQUAL || condition.GetComparisonType()==d::ExpressionType::COMPARE_NOT_DISTINCT_FROM;
    result.extended_nested_loop=result.extended_nested_loop || result.state_codec;
    std::vector<uint32_t> left;
    require(row_local(*join->children[0],left) && left.size()==1,"nested-loop left source is not isolated");
    result.left_build_nested_loop=roles.build_port==left[0] &&
        (join->type==d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT ||
         join->Cast<d::LogicalJoin>().join_type==d::JoinType::INNER);
    result.partitioning = nested_loop_contract(*plan.root,roles,result.extended_nested_loop,result.left_build_nested_loop);
    return result;
}
NativeFragment serialize_native_expand_fragment(d::Connection &connection, NativeLogicalPlan &plan) {
    auto result = serialize_fragment(connection, plan, {}, false, nullptr, true);
    require(!result.state_codec && !result.composition && !result.window && !result.values &&
        !result.generators && !result.subqueries && !result.any_join && !result.set_operations &&
        !result.join_keys && !result.range && !result.topn, "Expand mixed capabilities");
    result.expand = true;
    result.partitioning = NativePartitionContract{NativePartitionScope::RowLocal, {}};
    return result;
}
NativeFragment serialize_native_seeded_generator_fragment(d::Connection &connection,NativeLogicalPlan &plan) {
    auto result=serialize_native_fragment(connection,plan);
    require(result.generators && !result.subqueries && !result.values && !result.composition && !result.window &&
        !result.any_join && !result.set_operations && !result.join_keys && !result.topn && !result.range && result.output_lineage.empty(),
        "partitioned Generator mixed capabilities");
    result.partitioning=seeded_generator_contract(*plan.root); result.seeded_generator=true;
    return result;
}
NativeFragment serialize_native_local_pipeline_fragment(d::Connection &connection, NativeLogicalPlan &plan) {
    auto result = serialize_native_fragment(connection,plan);
    require(!result.composition && !result.window && !result.any_join && !result.set_operations &&
        !result.subqueries && !result.generators && !result.values && !result.join_keys && !result.topn && !result.range,
        "local pipeline mixed capabilities");
    result.zero_limit = local_pipeline_zero_limit(*plan.root);
    result.partitioning = local_pipeline_contract(*plan.root, result.zero_limit);
    result.local_pipeline = true;
    return result;
}
NativeFragment serialize_native_local_sort_lineage_fragment(d::Connection &connection, NativeLogicalPlan &plan) {
    auto result = serialize_native_fragment(connection, plan);
    require(!result.composition && !result.window && !result.state_window && !result.any_join &&
        !result.set_operations && !result.subqueries && !result.generators && !result.values &&
        !result.join_keys && !result.topn && !result.range && !result.offset && !result.rank &&
        !result.aggregate_lineage && !result.window_lineage && !result.dedup_lineage &&
        !result.preserved_join_lineage && !result.partition_pairs,
        "local Sort lineage mixed capabilities");
    result.output_lineage = local_sort_lineage(*plan.root);
    result.partitioning = NativePartitionContract{NativePartitionScope::RowLocal, {}};
    result.local_pipeline = true;
    result.local_sort_lineage = true;
    return result;
}
NativeFragment serialize_native_topn_fragment(d::Connection &connection,NativeLogicalPlan &plan,NativeTopNRole role) {
    auto result=serialize_native_fragment(connection,plan);
    connection.context->RunFunctionInTransaction([&] {
        require(!result.composition && !result.window && !result.any_join && !result.set_operations,"composition, window or arbitrary Join graph cannot carry local Top-N metadata");
        const bool codec_candidate=role==NativeTopNRole::Local && result.state_codec;
        result.topn_codec_candidate=codec_candidate;
        result.topn=topn_contract(*plan.root,role,codec_candidate);result.partitioning=topn_partition(*plan.root,role,codec_candidate);
        require(role!=NativeTopNRole::Global || result.partitioning->scope==NativePartitionScope::Single,"global Top-N complete domain");
    });
    return result;
}

void validate_native_fragment_inputs(d::Connection &connection, NativeLogicalPlan &owned,
    const std::vector<NativeFragmentSource> &inputs, bool sampled_range) {
    check_version();
    require(bool(owned.root), "missing owned native fragment plan");
    require(owned.names.size() == owned.types.size() &&
        same_types(std::vector<d::LogicalType>(owned.root->types.begin(), owned.root->types.end()), owned.types),
        "native fragment result signature mismatch");
    std::map<uint32_t, const NativeFragmentSource *> by_port;
    for (const auto &input : inputs) {
        validate_source(input);
        require(by_port.emplace(input.port, &input).second, "duplicate native fragment input");
    }
    connection.context->RunFunctionInTransaction([&] {
        validate_fragment(*owned.root,0,{},true,state_window_graph(*owned.root),sampled_range);
        std::set<uint32_t> used;
        const auto visit = [&](const auto &self, d::LogicalOperator &op) -> void {
            if (op.type == d::LogicalOperatorType::LOGICAL_GET) {
                auto &get=op.Cast<d::LogicalGet>();
                if (!integer_series_get(get)) {
                    require(get.function.bind==bind_source && get.bind_data,"native replacement requires source proxy");
                    const auto &source=get.bind_data->Cast<SourceData>().source;
                    const auto found=by_port.find(source.port);
                    require(found!=by_port.end(),"missing native fragment input");
                    check_source(*found->second,source);
                    check_source(source,registered_source(*connection.context,source.port));
                    const auto bindings=get.GetColumnBindings();
                    require(bindings.size()==get.types.size(),"native fragment projected schema mismatch");
                    for (size_t i=0;i<bindings.size();++i) {
                        const auto &column=get.GetColumnIds().at(bindings[i].column_index.GetIndexUnsafe());
                        require(column.HasPrimaryIndex() && !column.IsVirtualColumn() && !column.HasChildren(),
                            "unsupported native source column");
                        require(column.GetPrimaryIndex()<source.types.size(),"native fragment input column mismatch");
                        require(get.types[i].EqualsIncludingCollation(source.types[column.GetPrimaryIndex()]),
                            "native fragment projected schema mismatch");
                    }
                    used.insert(source.port);
                }
            }
            for(auto &child:op.children)self(self,*child);
        };
        visit(visit,*owned.root);
        require(used.size()==by_port.size(),"unused native fragment input");
        owned.root->ResolveOperatorTypes();
        d::Planner::VerifyPlan(*connection.context,owned.root);
        require(same_types(std::vector<d::LogicalType>(owned.root->types.begin(),owned.root->types.end()),owned.types),
            "native fragment rebuilt result type mismatch");
    });
}

void rebind_native_fragment_inputs(d::Connection &connection, NativeLogicalPlan &owned,
    const std::vector<NativeFragmentInput> &inputs, bool sampled_range) {
    check_version();
    require(bool(owned.root), "missing owned native fragment plan");
    require(owned.names.size() == owned.types.size() &&
        same_types(std::vector<d::LogicalType>(owned.root->types.begin(), owned.root->types.end()), owned.types),
        "native fragment result signature mismatch");
    std::map<uint32_t, const NativeFragmentInput *> by_port;
    for (const auto &input : inputs) {
        validate_source(input.source);
        require(by_port.emplace(input.source.port, &input).second, "duplicate native fragment input");
    }
    connection.context->RunFunctionInTransaction([&] {
        validate_fragment(*owned.root,0,{},true,state_window_graph(*owned.root),sampled_range);
        rebind_owned_sources(connection, owned.root, by_port, owned.types);
    });
}

d::unique_ptr<d::LogicalOperator> restore_native_fragment(d::Connection &connection,
    const NativeFragment &fragment, const std::vector<NativeFragmentInput> &inputs,
    std::map<d::TableIndex,uint32_t> *shared_references) {
    check_version();
    if(fragment.offset || fragment.rank)register_native_offset_functions(connection);
    require(!fragment.ordered_window_candidates || (fragment.window && fragment.partitioning &&
        fragment.partitioning->scope==NativePartitionScope::PartialWindow && fragment.partitioning->keys.size()==1),
        "ordered window candidate missing its dedicated domain");
    require(fragment.format_version == 1 && fragment.engine_version == d::DuckDB::LibraryVersion(),
        "native fragment version mismatch");
    require(!fragment.topn_codec_candidate || (fragment.topn && fragment.topn->role==NativeTopNRole::Local &&
        fragment.state_codec),"invalid codec TopN capability");
    require(!fragment.payload.empty() && fragment.payload.size() <= max_payload, "invalid native fragment payload size");
    require(fragment.names.size() == fragment.types.size(), "native fragment result signature mismatch");
    std::map<uint32_t, const NativeFragmentInput *> by_port;
    for (const auto &input : inputs) {
        validate_source(input.source);
        require(by_port.emplace(input.source.port, &input).second, "duplicate native fragment input");
    }
    NativeLogicalPlan offset_canonical;
    if(fragment.offset) {
        std::vector<NativeFragmentSource> sources;for(const auto &input:inputs)sources.push_back(input.source);
        offset_canonical=native_offset_plan(connection,*fragment.offset,sources);
    }
    NativeLogicalPlan rank_canonical;
    if(fragment.rank){std::vector<NativeFragmentSource> sources;for(const auto &input:inputs)sources.push_back(input.source);rank_canonical=native_rank_plan(connection,*fragment.rank,sources);}
    NativeLogicalPlan sampled_canonical;
    if(fragment.range && fragment.range->sampled){
        std::vector<NativeFragmentSource> sources;for(const auto &input:inputs)sources.push_back(input.source);
        sampled_canonical=native_sampled_range_plan(connection,*fragment.range,sources);
    }
    d::unique_ptr<d::LogicalOperator> root;
    connection.context->RunFunctionInTransaction([&] {
        // Payload is internal compiler output, not an arbitrary remote/untrusted plan.
        auto layout=native_fragment_layout(connection,fragment.payload);
        require(same_types(layout.outputs,fragment.types),"native fragment I/O result type mismatch");
        d::MemoryStream stream(reinterpret_cast<d::data_ptr_t>(layout.plan.data()),layout.plan.size());
        d::bound_parameter_map_t parameters;
        root = d::BinaryDeserializer::Deserialize<d::LogicalOperator>(stream, *connection.context, parameters);
        require(stream.GetPosition() == layout.plan.size(), "trailing native fragment payload");
        root->ResolveOperatorTypes(); validate_fragment(*root,0,{},true,fragment.state_window,fragment.range && fragment.range->sampled,fragment.expand);
        validate_native_metrics_markers(*root, fragment.metrics);
        require(state_window_graph(*root)==fragment.state_window,"state Window capability mismatch");
        if(fragment.state_window) {
            require(fragment.state_codec && fragment.window && fragment.partitioning &&
                (fragment.partitioning->scope==NativePartitionScope::Single || fragment.partitioning->scope==NativePartitionScope::HashWindow),
                "state Window complete partition scope");
            prove_state_windows(*connection.context,*root);
        }
        const auto actual_sources=native_fragment_sources(*root);
        require(actual_sources.size()==layout.sources.size(),"native I/O source count mismatch");
        for(size_t i=0;i<actual_sources.size();++i)check_source(actual_sources[i],layout.sources[i]);
        std::optional<NativePartitionContract> subquery_map;
        if(fragment.partitioned_subquery) {
            require(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::MapPipeline &&
                !fragment.join_keys && !fragment.topn && !fragment.range && fragment.output_lineage.empty(),"partitioned subquery capability/roles missing");
            subquery_map=partitioned_subquery_contract(*connection.context, *root,fragment.partitioning->probe_port,fragment.partitioning->build_ports);
            require(*subquery_map==*fragment.partitioning,"partitioned subquery proof differs from declared roles");
        }
        if(!(fragment.range && fragment.range->sampled)) {
        require(fragment.composition==composition_graph(*root),"native composition graph capability mismatch");
        require(fragment.window==window_graph(*root),"native window graph capability mismatch");
        require(fragment.window_frames==window_frames_graph(*root),"native window frames graph capability mismatch");
        require(fragment.window_values==window_values_graph(*root),"native window values graph capability mismatch");
        require(fragment.generators==generators_graph(*root),"native generator graph capability mismatch");
        require(bool(fragment.range_input) || bool(subquery_map) || fragment.seeded_generator || !fragment.generators || (fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::Single && fragment.partitioning->keys.empty() && !fragment.topn),"native generators require complete Single domain");
        require(fragment.subqueries==subqueries_graph(*root),"native subquery graph capability mismatch");
        require(bool(subquery_map) || !fragment.subqueries || (fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::Single && fragment.partitioning->keys.empty() && !fragment.topn),"native subqueries require complete Single domain");
        const auto *collection_input = fragment.collection_partitions ?
            &native_collection_partition_scan(*root,fragment.collection_partitions,fragment.input_pipeline,fragment.input_limits,fragment.input_topk,fragment.input_sort) : nullptr;
        require(fragment.values==values_graph(*root,collection_input),"native VALUES graph capability mismatch");
        require(bool(subquery_map) || !fragment.values || (fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::Single && fragment.partitioning->keys.empty() && !fragment.topn),"native VALUES require complete Single domain");
        require(fragment.window_ranges==window_ranges_graph(*root),"native window ranges graph capability mismatch");
        require(fragment.any_join==any_join_graph(*root),"native arbitrary Join graph capability mismatch");
        require(fragment.set_operations==set_operations_graph(*root),"native set operation graph capability mismatch");
        require(bool(subquery_map) || !fragment.set_operations || (fragment.partitioning && !fragment.topn &&
            ((fragment.partitioning->scope==NativePartitionScope::Single && fragment.partitioning->keys.empty()) ||
             (fragment.partitioning->scope==NativePartitionScope::HashSet && (fragment.composite_set_keys?fragment.partitioning->keys.size()>2 && fragment.partitioning->keys.size()%2==0:fragment.partitioning->keys.size()==2)))),
            "native set operations require complete Single or proven HashSet domain");
        require(bool(subquery_map) || !fragment.any_join || (fragment.partitioning && (fragment.partitioning->scope==NativePartitionScope::Single ||
            (fragment.extended_nested_loop && fragment.partitioning->scope==NativePartitionScope::PartitionedNestedLoopJoin)) && fragment.partitioning->keys.empty() && !fragment.topn),"native arbitrary Join requires complete Single domain");
        const auto rank_proof=fragment.rank?std::optional<NativePartitionContract>(rank_partition(*root,*fragment.rank,*rank_canonical.root)):std::nullopt;
        require((rank_proof && fragment.partitioning && *rank_proof==*fragment.partitioning) || bool(subquery_map) || !fragment.window || (fragment.partitioning && !fragment.topn &&
            ((fragment.partitioning->scope==NativePartitionScope::Single && fragment.partitioning->keys.empty()) ||
             (fragment.partitioning->scope==NativePartitionScope::PartialWindow && window_candidate_graph(*root,fragment.ordered_window_candidates)) ||
             (fragment.partitioning->scope==NativePartitionScope::HashWindow && (fragment.composite_window_keys?fragment.partitioning->keys.size()>1:fragment.partitioning->keys.size()==1) && !fragment.composition))),"native window domain contract");
        require(bool(subquery_map) || !fragment.composition || (fragment.partitioning && ((fragment.partitioning->scope==NativePartitionScope::Single && fragment.partitioning->keys.empty()) ||
            (fragment.partitioning->scope==NativePartitionScope::HashDistinct && (fragment.composite_distinct_keys?fragment.partitioning->keys.size()>1:fragment.partitioning->keys.size()==1)) ||
            (fragment.partitioning->scope==NativePartitionScope::HashSet && (fragment.composite_set_keys?fragment.partitioning->keys.size()>2 && fragment.partitioning->keys.size()%2==0:fragment.partitioning->keys.size()==2)) ||
            ((fragment.partitioning->scope==NativePartitionScope::UnionLocal || fragment.partitioning->scope==NativePartitionScope::GroupedUnionLocal) && fragment.partitioning->keys.empty())) && !fragment.topn),"native composition requires complete or proven partition-local domain");
        }
        require(fragment.state_codec==native_state_fragment(*root),"native aggregate state format mismatch");
        if(fragment.local_pipeline) require(!fragment.topn && !fragment.range && !fragment.join_keys &&
            !fragment.composition && !fragment.window && !fragment.any_join && !fragment.set_operations &&
            !fragment.subqueries && !fragment.values && !fragment.generators, "local pipeline mixed capabilities");
        if(fragment.local_sort_lineage) require(fragment.local_pipeline && !fragment.state_window &&
            !fragment.offset && !fragment.rank && !fragment.aggregate_lineage && !fragment.window_lineage &&
            !fragment.dedup_lineage && !fragment.preserved_join_lineage && !fragment.partition_pairs &&
            !fragment.partitioned_subquery && !fragment.ordered_distinct && !fragment.extended_nested_loop &&
            !fragment.topn_codec_candidate && !fragment.seeded_generator && !fragment.composite_join_keys &&
            !fragment.composite_join_reuse && !fragment.composite_window_keys && !fragment.composite_distinct_keys &&
            !fragment.composite_set_keys && !fragment.composite_aggregate_lineage && !fragment.window_frames &&
            !fragment.window_values && !fragment.window_ranges &&
            !fragment.output_lineage.empty(), "local Sort lineage mixed capabilities or missing proof");
        else if(fragment.local_pipeline) require(fragment.output_lineage.empty(),
            "legacy local pipeline cannot declare output lineage");
        if(fragment.topn)require(*fragment.topn==topn_contract(*root,fragment.topn->role,fragment.topn_codec_candidate),"native Top-N graph contract mismatch");
        auto actual_partition=fragment.topn?topn_partition(*root,fragment.topn->role,fragment.topn_codec_candidate):partition_contract(*root,fragment.join_keys,false,fragment.composite_join_keys,fragment.composite_window_keys,fragment.composite_distinct_keys,fragment.composite_set_keys,fragment.composite_aggregate_lineage);
        require(!fragment.ordered_left_join || fragment.ordered_join,"ordered LEFT requires explicit ordered Join capability");
        require(!fragment.ordered_existence_join || fragment.ordered_join,"ordered existence requires ordered Join capability");
        if(fragment.ordered_join) actual_partition=ordered_join_contract(*root,fragment.ordered_left_join,fragment.ordered_existence_join);
        if(fragment.partitioning && actual_partition.scope==NativePartitionScope::PartialAggregate &&
            (fragment.partitioning->scope==NativePartitionScope::HashAggregate || fragment.partitioning->scope==NativePartitionScope::Single)) {
            const auto complete=complete_export_contract(*root);
            require(bool(complete),"complete state export has no proven grouping domain");
            actual_partition=*complete;
        }
        require(!fragment.zero_limit || (fragment.local_pipeline && !fragment.local_sort_lineage),
            "zero-bound capability requires an ordinary local pipeline");
        if(fragment.local_pipeline) actual_partition = local_pipeline_contract(*root, fragment.zero_limit);
        if (fragment.collection_partitions) {
            actual_partition = NativePartitionContract{NativePartitionScope::RowLocal, {}};
        }
        if(fragment.generators || fragment.values || fragment.subqueries || fragment.any_join || (fragment.set_operations && actual_partition.scope!=NativePartitionScope::HashSet) || (fragment.composition && actual_partition.scope!=NativePartitionScope::HashDistinct && actual_partition.scope!=NativePartitionScope::HashSet && actual_partition.scope!=NativePartitionScope::UnionLocal && actual_partition.scope!=NativePartitionScope::GroupedUnionLocal))actual_partition=NativePartitionContract{};
        if (fragment.seeded_generator) {
            require(fragment.generators && !fragment.subqueries && !fragment.values && !fragment.composition && !fragment.window &&
                !fragment.any_join && !fragment.set_operations && !fragment.join_keys && !fragment.topn && !fragment.range &&
                fragment.output_lineage.empty(), "partitioned Generator mixed capabilities");
            actual_partition=seeded_generator_contract(*root);
        }
        if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::MapPipeline) {
            if(fragment.rank)actual_partition=rank_partition(*root,*fragment.rank,*rank_canonical.root);
            else if(fragment.offset)actual_partition=offset_partition(*root,*fragment.offset,offset_canonical.root.get());
            else if(subquery_map)actual_partition=*subquery_map;
            else {
                require(fragment.join_keys && !fragment.composition && !fragment.window && !fragment.topn && !fragment.range, "Map pipeline mixed capability");
                actual_partition = map_contract(*root, fragment.partitioning->probe_port, fragment.partitioning->build_ports);
            }
        } else if(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::BroadcastJoin){
            require(fragment.join_keys && fragment.partitioning->broadcast.has_value(),"native Broadcast capability/roles missing");
            actual_partition=broadcast_contract(*root,*fragment.partitioning->broadcast,fragment.composite_join_keys);
        } else if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::PartitionedNestedLoopJoin) {
            require(fragment.partitioning->broadcast && !fragment.join_keys && !fragment.topn && !fragment.range &&
                (!fragment.state_codec || fragment.extended_nested_loop) && !fragment.composition && !fragment.window && (!fragment.any_join || fragment.extended_nested_loop) &&
                !fragment.set_operations && !fragment.values && !fragment.subqueries && !fragment.generators,
                "non-equi Join mixed capabilities or missing roles");
            require(!fragment.left_build_nested_loop || !fragment.partition_pairs,"left-build Join cannot use partition pairs");
            actual_partition = nested_loop_contract(*root,*fragment.partitioning->broadcast,fragment.extended_nested_loop,
                fragment.left_build_nested_loop);
        }else require(!fragment.partitioning || !fragment.partitioning->broadcast,"native Broadcast roles on other scope");
        if(fragment.partition_pairs) {
            auto *join=root.get();
            while((join->type==d::LogicalOperatorType::LOGICAL_PROJECTION || join->type==d::LogicalOperatorType::LOGICAL_FILTER) && join->children.size()==1)join=join->children.front().get();
            if(actual_partition.scope==NativePartitionScope::PartitionedNestedLoopJoin) {
                const bool cross=join->type==d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT;
                const bool inner=(join->type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN || join->type==d::LogicalOperatorType::LOGICAL_ANY_JOIN) &&
                    join->Cast<d::LogicalJoin>().join_type==d::JoinType::INNER;
                require((cross || inner) && !fragment.join_keys,"Cartesian requires pure Inner/Cross domain");
            } else require(join->type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN && join->Cast<d::LogicalComparisonJoin>().join_type==d::JoinType::INNER &&
                actual_partition.scope==NativePartitionScope::HashJoin && !fragment.join_keys,"partition pairs require ordinary Inner Hash domain");
        }
        if(fragment.join_keys && !fragment.ordered_join && !fragment.composite_join_keys && actual_partition.scope!=NativePartitionScope::BroadcastJoin && actual_partition.scope!=NativePartitionScope::MapPipeline){
            require(actual_partition.scope==NativePartitionScope::HashJoin && !(partition_contract(*root)==actual_partition),"native broad Join capability mismatch");
        }
        if(fragment.range_input) {
            (void)range_input_scan(*root,*fragment.range_input,fragment.input_pipeline,fragment.input_limits,fragment.input_topk,fragment.input_sort);
            actual_partition=NativePartitionContract{NativePartitionScope::RowLocal,{}};
        }
        if (fragment.expand) {
            require(!fragment.state_codec && !fragment.state_window && !fragment.composition && !fragment.window &&
                !fragment.values && !fragment.generators && !fragment.subqueries && !fragment.any_join &&
                !fragment.set_operations && !fragment.join_keys && !fragment.topn && !fragment.range &&
                !fragment.offset && !fragment.rank && !fragment.local_pipeline && !fragment.seeded_generator &&
                !fragment.range_input && !fragment.collection_partitions && fragment.output_lineage.empty(),
                "Expand mixed capabilities");
            actual_partition = expand_contract(*connection.context, *root);
        }
        require(bool(fragment.range) || !range_functions(*root),"native range graph missing capability");
        if(fragment.range){require(!fragment.join_keys && !fragment.topn && !fragment.window && !fragment.composition && !fragment.generators && !fragment.subqueries && !fragment.values && !fragment.any_join && !fragment.set_operations,"native range mixed feature flags");actual_partition=range_partition(*root,*fragment.range,sampled_canonical.root.get());}
        require(bool(fragment.offset) || bool(fragment.rank) || !offset_partition_functions(*root),"Offset task context requires explicit capability");
        if(fragment.rank) actual_partition=rank_partition(*root,*fragment.rank,*rank_canonical.root);
        else if(fragment.offset) actual_partition=offset_partition(*root,*fragment.offset,offset_canonical.root.get());
        // Existing complete-Gather grouped fragments declared Single before keyed aggregation existed.
        // Single remains the stronger complete-domain requirement; other mismatches still fail.
        if(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::PartialWindow) {
            require(window_candidate_graph(*root,fragment.ordered_window_candidates),"local window candidate proof mismatch");
            actual_partition=fragment.ordered_window_candidates ? ordered_window_candidate_contract(*root) :
                NativePartitionContract{NativePartitionScope::PartialWindow,{}};
        }
        if(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::PartialGroups) {
            require(partial_groups_graph(*root),"invalid local grouping graph");
            actual_partition=NativePartitionContract{NativePartitionScope::PartialGroups,fragment.composite_aggregate_lineage?ordinary_aggregate_partition(*root).keys:std::vector<NativeHashKey>{}};
        }
        if(fragment.ordered_distinct) {
            require(fragment.composition && fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::HashDistinct &&
                !fragment.generators && !fragment.subqueries && !fragment.values && !fragment.any_join && !fragment.set_operations &&
                !fragment.window && !fragment.topn && !fragment.range && !fragment.join_keys,"DISTINCT ON mixed capabilities");
            actual_partition=partition_contract(*root,false,true,false,false,fragment.composite_distinct_keys);
        }
        const bool conservative_group=fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::Single &&
            fragment.partitioning->keys.empty() && (actual_partition.scope==NativePartitionScope::HashAggregate || actual_partition.scope==NativePartitionScope::HashDistinct || actual_partition.scope==NativePartitionScope::HashWindow || actual_partition.scope==NativePartitionScope::HashSet);
        if (!(!fragment.partitioning || *fragment.partitioning == actual_partition || conservative_group ||
            (fragment.partitioning->scope == NativePartitionScope::HashAggregate && actual_partition.scope == NativePartitionScope::HashAggregate &&
             fragment.partitioning->keys.size() == 1 && std::find(actual_partition.keys.begin(), actual_partition.keys.end(), fragment.partitioning->keys.front()) != actual_partition.keys.end()))) {
            std::string detail="native fragment partition contract mismatch (expected="+
                std::to_string(fragment.partitioning?static_cast<unsigned>(fragment.partitioning->scope):0)+
                ", actual="+std::to_string(static_cast<unsigned>(actual_partition.scope))+", root="+root->GetName()+")";
            throw std::invalid_argument(detail);
        }
        require(same_types(std::vector<d::LogicalType>(root->types.begin(), root->types.end()), fragment.types),
            "native fragment result type mismatch");
        if(fragment.local_sort_lineage) {
            require(fragment.output_lineage == local_sort_lineage(*root),
                "native local Sort lineage differs from actual bound slots");
        } else if(!fragment.output_lineage.empty()) {
            std::optional<uint32_t> retained_port;
            if (fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::BroadcastJoin)
                retained_port=fragment.partitioning->broadcast->probe_port;
            require(fragment.output_lineage==retained_lineage(*root,retained_port,fragment.preserved_join_lineage,fragment.aggregate_lineage,fragment.window_lineage,fragment.composite_aggregate_lineage,fragment.dedup_lineage),
                "native output lineage differs from actual computation");
        }
        rebind_owned_sources(connection, root, by_port, fragment.types, shared_references);
    });
    return root;
}
namespace {
NativeLogicalPlan native_range_keys(duckdb::Connection &connection,std::shared_ptr<NativeLogicalPlan> input,
        const std::vector<NativeTopNKey> &keys,bool retain_data) {
    require(input && input->root && !keys.empty(),"invalid native Range key input");
    const auto quote=[](const std::string &name) {
        std::string result="\"";for(char c:name){result+=c;if(c=='\"')result+='\"';}return result+'\"';
    };
    NativeFragmentSource source;source.port=1;source.identity="__spark_range_key_input";
    source.types.assign(input->types.begin(),input->types.end());
    for(const auto &name:input->names)source.names.push_back(name.GetIdentifierName());
    require(source.names.size()==source.types.size(),"Range key input width differs");
    std::string key="create_sort_key(";
    for(size_t i=0;i<keys.size();++i) {
        const auto &order=keys[i];require(order.column_index<source.types.size() &&
            native_range_type(source.types[order.column_index]),"Range key comparison is unsupported");
        if(i)key+=',';
        key+=quote(source.names[order.column_index])+",'"+(order.descending?std::string("DESC"):std::string("ASC"))+
            " NULLS "+(order.nulls_first?"FIRST":"LAST")+"'";
    }
    key+=",''::VARCHAR,'ASC NULLS LAST')";
    const std::string sql="SELECT "+std::string(retain_data?"*,":"")+key+" AS __spark_key FROM "+native_source_function(1)+"()";
    NativeLogicalPlan result;
    register_native_fragment_source(connection,source);
    connection.context->RunFunctionInTransaction([&] {
        d::Parser parser(*connection.context);parser.ParseQuery(sql);
        require(parser.statements.size()==1,"Range key projection requires one native statement");
        auto binder=d::Binder::CreateBinder(*connection.context);
        auto bound=binder->Bind(*parser.statements.front());
        result.root=std::move(bound.plan);result.types=std::move(bound.types);result.names=std::move(bound.names);
        NativeFragmentInput binding;binding.source=source;binding.logical=std::move(input);
        std::map<uint32_t,const NativeFragmentInput *> by_port{{1,&binding}};
        rebind_owned_sources(connection,result.root,by_port,std::vector<d::LogicalType>(result.types.begin(),result.types.end()));
    });
    return result;
}
}
NativeLogicalPlan native_range_sample_plan(d::Connection &connection,std::shared_ptr<NativeLogicalPlan> input,
        const NativeRangeSampleSpec &sample,uint32_t partition) {
    require(partition<sample.partitions,"foreign Range sampling Partition");
    auto result=native_range_keys(connection,std::move(input),sample.keys,false);
    // Sketch keys stream to DuckDB's bounded ReservoirSample adapter. A
    // COUNT window would materialize the entire input and violate its bound.
    if(sample.resample) {
        auto options=d::make_uniq<d::SampleOptions>();options->method=d::SampleMethod::BERNOULLI_SAMPLE;
        options->is_percentage=true;options->sample_size=d::Value::DOUBLE(sample.fraction*100.0);
        options->sample_rate=sample.fraction;options->repeatable=true;options->SetSeed(native_range_sample_seed(sample,partition));
        result.root=d::make_uniq<d::LogicalSample>(std::move(options),std::move(result.root));
        result.root->ResolveOperatorTypes();result.types=result.root->types;
    }
    return result;
}
NativeLogicalPlan native_range_map_plan(d::Connection &connection,std::shared_ptr<NativeLogicalPlan> input,
        const NativeRangeMapSpec &map) {
    return native_range_keys(connection,std::move(input),map.keys,true);
}
} // namespace lemo
