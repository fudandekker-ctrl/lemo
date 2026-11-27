#include "fragment_internal.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/main/database.hpp>
#include "lemo/native_planning/row_domain_binding.hpp"
#include "lemo/native_planning/value_window.hpp"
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
            // IGNORE NULLS requires one of the authenticated fixed value kernels.
            // Authenticate that kernel on both serialization and Worker restore;
            // a same-name function or an aggregate cannot gain the modifier.
            if(window.IgnoreNulls()) {
                if(window.WindowFunction() && window.WindowFunction()->window_enum==d::ExpressionType::WINDOW_NTH_VALUE)
                    validate_native_nth_value_window(window);
                else if(window.WindowFunction() && window.WindowFunction()->window_enum==d::ExpressionType::WINDOW_LAST_VALUE)
                    validate_native_last_value_window(window);
                else validate_native_lead_lag_window(window);
            }
            require(!window.Distinct() && window.ArgOrders().empty(),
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
void validate_planned_fragment(duckdb::LogicalOperator &root) { validate_fragment(root); }
}

} // namespace lemo
