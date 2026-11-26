#include "physical_session_internal.hpp"
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>
namespace lemo {
using namespace native_physical;
using namespace native_session_detail;
std::optional<NativePlanningSession::Impl::WindowCoordinateOffset> NativePlanningSession::Impl::window_coordinate_offset(d::WindowBoundary boundary,
        const d::Expression *expression) {
    using B = d::WindowBoundary;
    if (boundary == B::CURRENT_ROW_ROWS) return WindowCoordinateOffset{false,0};
    if (boundary == B::CURRENT_ROW_GROUPS || boundary == B::CURRENT_ROW_RANGE)
        return WindowCoordinateOffset{true,0};
    const bool groups = boundary == B::EXPR_PRECEDING_GROUPS || boundary == B::EXPR_FOLLOWING_GROUPS;
    const bool before = boundary == B::EXPR_PRECEDING_ROWS || boundary == B::EXPR_PRECEDING_GROUPS;
    const bool range=boundary==B::EXPR_PRECEDING_RANGE || boundary==B::EXPR_FOLLOWING_RANGE;
    if(range) {
        if(!expression || expression->IsVolatile() || !expression->IsConsistent())return {};
        return WindowCoordinateOffset{true,0,expression,false,true};
    }
    if ((!groups && boundary != B::EXPR_PRECEDING_ROWS && boundary != B::EXPR_FOLLOWING_ROWS) ||
        !expression || expression->GetReturnType()!=d::LogicalType::BIGINT ||
        expression->CanThrow() || expression->IsVolatile() || !expression->IsConsistent())return {};
    if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_CONSTANT)
        return WindowCoordinateOffset{groups,0,expression,before,false};
    const auto &value = expression->Cast<d::BoundConstantExpression>().GetValue();
    if (value.IsNull() || value.GetValue<int64_t>() < 0)
        return WindowCoordinateOffset{groups,0,expression,before,false};
    const auto offset = value.GetValue<int64_t>();
    return WindowCoordinateOffset{groups,before ? -offset : offset};
}

std::string NativePlanningSession::Impl::window_shifted_coordinate(const std::string &coordinate, int64_t delta) {
    return "(CAST(" + coordinate + " AS HUGEINT) + (" + std::to_string(delta) + "::HUGEINT))";
}

p::OutputRef NativePlanningSession::Impl::append_window_frame_guard(p::OutputRef data,const d::vector<d::ColumnBinding> &original,
        const d::BoundWindowExpression &w,size_t row,p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    auto input=range_input(0,data,draft);
    auto count=bind_rewrite_query("SELECT count(*) OVER () FROM "+rewrite_scan(input,"d"));
    auto *node=count.root.get();
    while(node->type!=d::LogicalOperatorType::LOGICAL_WINDOW) {
        require(node->children.size()==1,"frame guard lost native COUNT binding");node=node->children[0].get();
    }
    const auto &bound_count=node->expressions[0]->Cast<d::BoundWindowExpression>();
    auto body=bind_rewrite_query("SELECT * FROM "+rewrite_scan(input,"d"));
    connection->context->RunFunctionInTransaction([&] {
        const auto bindings=body.root->GetColumnBindings();
        auto window=d::make_uniq<d::LogicalWindow>(rewrite_table_index(*body.root));
        auto copy=w.Copy();auto &guard=copy->Cast<d::BoundWindowExpression>();
        guard.SetReturnType(d::LogicalType::BIGINT);
        guard.SetExpressionTypeUnsafe(d::ExpressionType::WINDOW_AGGREGATE);
        guard.AggregateFunctionMutable()=d::make_uniq<d::BoundAggregateFunction>(*bound_count.AggregateFunction());
        guard.WindowFunctionMutable().reset();guard.BindInfoMutable()=bound_count.BindInfo()?bound_count.BindInfo()->Copy():nullptr;
        guard.GetChildrenMutable().clear();guard.FilterMutable().reset();guard.ArgOrdersMutable().clear();
        guard.IgnoreNullsMutable()=false;guard.DistinctMutable()=false;
        guard.WindowExcludeMutable()=d::WindowExcludeMode::NO_OTHER;
        d::column_binding_map_t<d::ColumnBinding> replacements;
        for(size_t i=0;i<original.size();++i)replacements.emplace(original[i],bindings[i]);
        window->expressions.push_back(std::move(copy));
        remap_expression_bindings_once(*window,replacements);
        window->expressions[0]->Cast<d::BoundWindowExpression>().PartitionsMutable().push_back(
            d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[row]));
        window->children.push_back(std::move(body.root));window->ResolveOperatorTypes();body.root=std::move(window);
    });
    return build_rewrite(std::move(body),{input},draft,path);
}

p::OutputRef NativePlanningSession::Impl::window_coordinate_requests(p::OutputRef data,const d::vector<d::ColumnBinding> &original,
        const d::BoundWindowExpression &w,const WindowCoordinateOffset &bound,bool begin,size_t row,size_t coordinate,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    const auto width=draft.plan().output(data).columns.size();
    const auto guarded=append_window_frame_guard(data,original,w,row,draft,path);
    d::vector<d::unique_ptr<d::Expression>> expression;expression.push_back(bound.expression->Copy());
    const auto materialized=append_rewrite_values(guarded,original,std::move(expression),draft,path);
    auto input=range_input(0,materialized,draft);
    const auto valid=rewrite_field(input,width,"d")+" BETWEEN 0 AND 1";
    if(!bound.range) {
        const auto offset="CAST("+rewrite_field(input,width+1,"d")+" AS HUGEINT)";
        const auto target="CAST("+rewrite_field(input,coordinate,"d")+" AS HUGEINT)"+(bound.preceding?"-":"+")+
            (bound.peers?"coalesce("+offset+",0::HUGEINT)":offset);
        std::string sql="SELECT ";for(size_t i=0;i<width;++i){if(i)sql+=',';sql+=rewrite_field(input,i,"d");}
        return build_rewrite_query(sql+",CASE WHEN "+valid+" THEN "+target+" ELSE NULL::HUGEINT END AS target FROM "+
            rewrite_scan(input,"d"),{input},draft,path);
    }
    require(w.OrderBy().size()==1,"RANGE coordinate lost its order key");
    const auto &key=w.OrderBy()[0];
    const auto bindings=original;
    require(key.expression->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF,"RANGE coordinate key is not materialized");
    const auto binding=key.expression->Cast<d::BoundColumnRefExpression>().Binding();
    const auto found=std::find(bindings.begin(),bindings.end(),binding);
    require(found!=bindings.end(),"RANGE coordinate key lost its input identity");
    const auto ordinal=static_cast<size_t>(found-bindings.begin());
    const auto events=build_rewrite_query("SELECT "+rewrite_field(input,ordinal,"d")+" AS key,"+
        rewrite_field(input,coordinate,"d")+" AS coordinate,NULL::BIGINT AS request,0::BIGINT AS kind FROM "+rewrite_scan(input,"d")+
        " UNION ALL SELECT CASE WHEN "+valid+" THEN coalesce("+rewrite_field(input,width+1,"d")+","+
        rewrite_field(input,ordinal,"d")+") ELSE NULL END AS key,NULL::BIGINT AS coordinate,"+
        rewrite_field(input,row,"d")+" AS request,1::BIGINT AS kind FROM "+rewrite_scan(input,"d"),{input},draft,path);
    auto stream=range_input(0,events,draft);
    const auto ordering=rewrite_field(stream,0,"e")+(key.type==d::OrderType::DESCENDING?" DESC":" ASC")+
        (key.null_order==d::OrderByNullType::NULLS_FIRST?" NULLS FIRST":" NULLS LAST")+","+
        rewrite_field(stream,3,"e")+(begin?" DESC":" ASC");
    const auto scan=build_rewrite_query("SELECT "+rewrite_field(stream,2,"e")+" AS request,"+
        (begin?"min(":"max(")+rewrite_field(stream,1,"e")+") OVER (ORDER BY "+ordering+
        (begin?" ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING":" ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW")+
        ") AS target FROM "+rewrite_scan(stream,"e"),{stream},draft,path);
    auto scanned=range_input(0,scan,draft);
    const auto targets=build_rewrite_query("SELECT * FROM "+rewrite_scan(scanned,"s")+" WHERE "+
        rewrite_field(scanned,0,"s")+" IS NOT NULL",{scanned},draft,path);
    auto left=range_input(0,data,draft),right=range_input(1,targets,draft);
    return build_rewrite_query("SELECT l.*,"+rewrite_field(right,1,"r")+" AS target FROM "+rewrite_scan(left,"l")+
        " LEFT JOIN "+rewrite_scan(right,"r")+" ON "+rewrite_field(left,row,"l")+"="+rewrite_field(right,0,"r"),{left,right},draft,path);
}
} // namespace lemo
