#include "fragment_internal.hpp"
#include "lemo/native_planning/full_outer_join.hpp"
#include "lemo/native_planning/detail/window_limit.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/window_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/function/window/rows_functions.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <tuple>
namespace lemo {
duckdb::unique_ptr<duckdb::BoundWindowExpression> native_full_join_row_number(duckdb::Connection &connection) {
    namespace d=duckdb;
    d::unique_ptr<d::BoundWindowExpression> result;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=d::Catalog::GetEntry<d::WindowFunctionCatalogEntry>(*connection.context,d::QualifiedName("system","main","row_number"));
        d::FunctionBinder binder(*connection.context);d::ErrorData error;d::vector<d::LogicalType> orders,args;
        result=binder.BindWindowFunction(entry,{},error,orders,args);if(!result){error.Throw();throw std::invalid_argument("row_number binder returned no function");}
        const auto fixed=d::RowNumberFun::GetFunction();const auto &bound=result->WindowFunction();
        const auto callbacks=[](const d::WindowFunctionCallbacks &f){return std::tie(f.bind,f.bounds,f.sharing,f.global,f.local,f.sink,f.finalize,f.evaluate,f.can_stream,f.streaming_state,f.stream,f.serialize,f.deserialize);};
        const auto properties=[](const d::WindowFunctionProperties &p){return std::tie(p.stability,p.null_handling,p.errors,p.collation_handling,p.can_distinct,p.can_filter,p.can_order_by,p.can_exclude,p.can_ignore_nulls);};
        native_fragment_detail::require(bound && !result->AggregateFunction() && !result->BindInfo() &&
            result->GetChildren().empty() && bound->window_enum==fixed.window_enum &&
            callbacks(bound->GetCallbacks())==callbacks(fixed.GetCallbacks()) && properties(bound->GetProperties())==properties(fixed.GetProperties()) &&
            result->GetReturnType()==d::LogicalType::BIGINT,"Full BNLJ requires the original row_number builtin");
        result->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;
        result->WindowEndMutable()=d::WindowBoundary::CURRENT_ROW_ROWS;
    });return result;
}
namespace native_fragment_detail {
NativePartitionContract full_outer_stage_contract(d::Connection &connection,d::LogicalOperator &root,uint32_t phase) {
    using O=d::LogicalOperatorType;
    require(phase==1 || phase==2,"unknown Full BNLJ phase");
    auto *node=&root;auto wanted=root.GetColumnBindings();
    require(native_window_limit::projections(node,wanted) && wanted==node->GetColumnBindings(),"Full BNLJ stage lost its complete ordinal output");
    d::LogicalOperator *seed=nullptr;
    if(phase==1) {
        require(node->type==O::LOGICAL_WINDOW && node->children.size()==1 && node->expressions.size()==1 &&
            node->expressions[0]->GetExpressionClass()==d::ExpressionClass::BOUND_WINDOW,"Full BNLJ numbering requires one actual native window");
        const auto expected=native_full_join_row_number(connection);
        require(node->expressions[0]->Equals(*expected),"Full BNLJ numbering changed builtin, frame, arguments or partition/order");
        seed=node->children[0].get();
        require(node->types.size()==seed->types.size()+1 && node->types.back()==d::LogicalType::BIGINT,
            "Full BNLJ numbering changed its input/identity width");
    } else {
        require(node->type==O::LOGICAL_AGGREGATE_AND_GROUP_BY && node->children.size()==1 && node->types==d::vector<d::LogicalType>{d::LogicalType::BIGINT},
            "Full BNLJ match set requires its single native BIGINT group");
        const auto &group=node->Cast<d::LogicalAggregate>();
        require(group.expressions.empty() && group.groups.size()==1 && group.grouping_sets==d::vector<d::GroupingSet>{{d::ProjectionIndex(0)}} &&
            group.groups[0]->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,"Full BNLJ match set changed its grouping domain");
        auto &filter=*node->children[0];
        require(filter.type==O::LOGICAL_FILTER && filter.children.size()==1 && filter.expressions.size()==1,
            "Full BNLJ match set requires NULL-marker removal");
        const auto &predicate=*filter.expressions[0];
        require(predicate.GetExpressionClass()==d::ExpressionClass::BOUND_OPERATOR &&
            predicate.GetExpressionType()==d::ExpressionType::OPERATOR_IS_NOT_NULL &&
            predicate.Cast<d::BoundOperatorExpression>().GetChildren().size()==1,
            "Full BNLJ match set changed its marker predicate");
        const auto &value=*predicate.Cast<d::BoundOperatorExpression>().GetChildren()[0];
        require(value.Equals(*group.groups[0]) && value.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF &&
            !value.Cast<d::BoundColumnRefExpression>().Depth() && filter.children[0]->types==d::vector<d::LogicalType>{d::LogicalType::BIGINT} &&
            value.Cast<d::BoundColumnRefExpression>().Binding()==filter.children[0]->GetColumnBindings().at(0),
            "Full BNLJ match set must consume its actual BIGINT marker occurrence");
        seed=filter.children[0].get();
    }
    auto input_slots=seed->GetColumnBindings();
    require(native_window_limit::projections(seed,input_slots) && seed->type==O::LOGICAL_GET && seed->children.empty() &&
        seed->Cast<d::LogicalGet>().function.bind==bind_source && seed->Cast<d::LogicalGet>().bind_data &&
        input_slots==seed->GetColumnBindings(),
        "Full BNLJ phase requires one exact complete typed input");
    return {NativePartitionScope::Single,{}};
}
}
}
