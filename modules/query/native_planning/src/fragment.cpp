#include "fragment_internal.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/main/database.hpp>
#include "lemo/native_planning/row_domain_binding.hpp"
#include "row_domains.hpp"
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
#include "window_limit.hpp"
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

void PayloadSource::Serialize(d::Serializer &s) const {
        s.WriteProperty(100,"port",value.port);s.WriteProperty(101,"identity",value.identity);
        s.WriteProperty(102,"names",d::vector<d::string>(value.names.begin(),value.names.end()));
        s.WriteProperty(103,"types",d::vector<d::LogicalType>(value.types.begin(),value.types.end()));
    }

PayloadSource PayloadSource::Deserialize(d::Deserializer &s) {
        PayloadSource result;auto &v=result.value;v.port=s.ReadProperty<uint32_t>(100,"port");
        v.identity=s.ReadProperty<d::string>(101,"identity");
        auto names=s.ReadProperty<d::vector<d::string>>(102,"names");v.names.assign(names.begin(),names.end());
        auto types=s.ReadProperty<d::vector<d::LogicalType>>(103,"types");v.types.assign(types.begin(),types.end());
        validate_source(v);return result;
    }

void Payload::Serialize(d::Serializer &s) const {
        s.WriteProperty(100,"version",uint32_t(1));s.WriteProperty(101,"sources",sources);
        s.WriteProperty(102,"outputs",outputs);s.WriteProperty(103,"plan",plan);
    }

Payload Payload::Deserialize(d::Deserializer &s) {
        require(s.ReadProperty<uint32_t>(100,"version")==1,"native I/O layout version mismatch");
        Payload result;result.sources=s.ReadProperty<d::vector<PayloadSource>>(101,"sources");
        result.outputs=s.ReadProperty<d::vector<d::LogicalType>>(102,"outputs");
        result.plan=s.ReadProperty<d::string>(103,"plan");return result;
    }
}
namespace native_fragment_detail {
void require(bool condition, const char *message) {
    if (!condition) throw std::invalid_argument(message);
}
}

namespace native_fragment_detail {
void check_version() {
    require(std::string(d::DuckDB::LibraryVersion()) == "v2.0.0", "native planning requires DuckDB v2.0.0");
}
}

namespace native_fragment_detail {
void validate_source(const NativeFragmentSource &source) {
    require(source.port && !source.identity.empty(), "native source requires port and fixed identity");
    require(!source.types.empty() && source.types.size() == source.names.size() && source.types.size() <= 10000,
        "native source schema width mismatch");
    std::set<std::string> names;
    for (const auto &name : source.names)
        require(!name.empty() && names.insert(name).second, "native source names must be unique and nonempty");
}
}

namespace native_fragment_detail {
bool same_types(const std::vector<d::LogicalType> &left, const std::vector<d::LogicalType> &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i)
        if (!left[i].EqualsIncludingCollation(right[i])) return false;
    return true;
}
}

namespace native_fragment_detail {
void check_source(const NativeFragmentSource &actual, const NativeFragmentSource &expected) {
    require(actual.port == expected.port && actual.identity == expected.identity,
        ("native fragment source identity mismatch: "+std::to_string(actual.port)+":"+actual.identity+" versus "+std::to_string(expected.port)+":"+expected.identity).c_str());
    require(actual.names == expected.names && same_types(actual.types, expected.types),
        "native fragment source schema mismatch");
}
}

namespace native_fragment_detail {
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

namespace native_fragment_detail {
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
}

namespace native_fragment_detail {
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
}

namespace native_fragment_detail {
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
}

namespace native_fragment_detail {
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
}

namespace native_fragment_detail {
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
}

namespace native_fragment_detail {
bool generators_graph(d::LogicalOperator &root) {
    bool found = root.type == d::LogicalOperatorType::LOGICAL_GET &&
        validate_if_integer_series(root.Cast<d::LogicalGet>());
    for(auto &child:root.children)found=generators_graph(*child)||found;return found;
}
}

namespace native_fragment_detail {
bool state_window_graph(const d::LogicalOperator &op) {
    for(const auto &e:op.expressions)if(e->GetExpressionClass()==d::ExpressionClass::BOUND_WINDOW) {
        const auto &w=e->Cast<d::BoundWindowExpression>();
        if(w.AggregateFunction() && w.AggregateFunction()->GetName().GetIdentifierName()=="combine_aggr")return true;
    }
    for(const auto &child:op.children)if(state_window_graph(*child))return true;
    return false;
}
}

namespace native_fragment_detail {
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
}

namespace native_fragment_detail {
void validate_fragment(d::LogicalOperator &op, size_t depth, std::vector<d::vector<d::LogicalType>> domains, bool extended_nested_loop, bool state_window, bool sampled_range, bool expand) {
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
}

namespace native_fragment_detail {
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
}

namespace native_fragment_detail {
void rebind_owned_sources(d::Connection &connection, d::unique_ptr<d::LogicalOperator> &root,
    const std::map<uint32_t, const NativeFragmentInput *> &by_port, const std::vector<d::LogicalType> &types,
    std::map<d::TableIndex,uint32_t> *shared_references) {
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

namespace native_fragment_detail {
void require_engine_version() { check_version(); }
}

namespace native_fragment_detail {
void validate_planned_fragment(duckdb::LogicalOperator &root) { validate_fragment(root); }
}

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


} // namespace lemo
