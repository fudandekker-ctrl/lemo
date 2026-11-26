#include "physical_session_internal.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/native_planning/range.hpp"
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>
namespace lemo {
using namespace native_physical;
using namespace native_session_detail;
std::optional<NativePlanningSession::Impl::StateFrameWindowSelection> NativePlanningSession::Impl::select_global_state_frame_window(d::LogicalOperator &op) {
    if(!state_aggregates || !range_sort || buckets<=1 || op.children.size()!=1 || op.expressions.empty() ||
        op.children[0]->types.empty() || op.types.size()>9900 || !complete_window_output(op))return {};
    using B=d::WindowBoundary;using X=d::WindowExcludeMode;
    const d::BoundWindowExpression *first=nullptr;
    std::optional<WindowCoordinateOffset> start,end;
    bool peers=false,ordered=false;
    const auto safe=[&](const d::Expression &e){return proven_window_parameter(e);};
    d::vector<d::unique_ptr<d::Expression>> calls;
    for(const auto &expression:op.expressions) {
        if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=expression->Cast<d::BoundWindowExpression>();
        if(!w.AggregateFunction() || w.WindowFunction() || !w.Partitions().empty() || w.Distinct() ||
            w.IgnoreNulls() || !w.ArgOrders().empty())return {};
        if(first && !same_window_spec(*first,w))return {};first=&w;
        if(w.WindowExclude()!=X::NO_OTHER && w.WindowExclude()!=X::CURRENT_ROW &&
            w.WindowExclude()!=X::GROUP && w.WindowExclude()!=X::TIES)return {};
        start=window_coordinate_offset(w.WindowStart(),w.StartExpr().get());
        end=window_coordinate_offset(w.WindowEnd(),w.EndExpr().get());
        if((!start && w.WindowStart()!=B::UNBOUNDED_PRECEDING) ||
            (!end && w.WindowEnd()!=B::UNBOUNDED_FOLLOWING))return {};
        ordered |= !w.OrderBy().empty() &&
            w.AggregateFunction()->GetOrderDependent()==d::AggregateOrderDependent::ORDER_DEPENDENT;
        for(const auto &arg:w.GetChildren())if(!safe(*arg))return {};
        if(w.Filter() && !safe(*w.Filter()))return {};
        peers=(start && start->peers) || (end && end->peers) || w.WindowExclude()==X::GROUP || w.WindowExclude()==X::TIES;
        d::vector<d::unique_ptr<d::Expression>> args;
        for(const auto &arg:w.GetChildren())args.push_back(arg->Copy());
        calls.push_back(d::make_uniq<d::BoundAggregateExpression>(*w.AggregateFunction(),std::move(args),
            w.Filter()?w.Filter()->Copy():nullptr,w.BindInfo()?w.BindInfo()->Copy():nullptr,d::AggregateType::NON_DISTINCT));
    }
    const bool unbounded_start=!start,unbounded_end=!end;
    if(!unbounded_start && !unbounded_end)return {};
    const auto exclude=first->WindowExclude();
    if(exclude==X::NO_OTHER && !(unbounded_start && unbounded_end && ordered))return {};
    if(((start && start->range) || (end && end->range)) && first->OrderBy().size()!=1)return {};
    auto aggregate = d::make_uniq<d::LogicalAggregate>(d::TableIndex(0),d::TableIndex(1),std::move(calls));
    if(!state_aggregate_eligible(*aggregate))return {};
    for(const auto &key:first->OrderBy())if(!native_range_type(key.expression->GetReturnType()) ||
        key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    // The frame direction can prove a residual piece empty before building it.
    const auto prefix_before_peer=[](B bound) {
        return bound==B::CURRENT_ROW_ROWS || bound==B::CURRENT_ROW_GROUPS || bound==B::CURRENT_ROW_RANGE ||
            bound==B::EXPR_PRECEDING_ROWS || bound==B::EXPR_PRECEDING_GROUPS || bound==B::EXPR_PRECEDING_RANGE;
    };
    const auto suffix_after_peer=[](B bound) {
        return bound==B::CURRENT_ROW_ROWS || bound==B::CURRENT_ROW_GROUPS || bound==B::CURRENT_ROW_RANGE ||
            bound==B::EXPR_FOLLOWING_ROWS || bound==B::EXPR_FOLLOWING_GROUPS || bound==B::EXPR_FOLLOWING_RANGE;
    };
    const bool peer_exclusion=exclude==X::GROUP || exclude==X::TIES;
    const bool empty_left=!unbounded_start && (peer_exclusion?suffix_after_peer(first->WindowStart()):
        first->WindowStart()==B::CURRENT_ROW_ROWS || first->WindowStart()==B::EXPR_FOLLOWING_ROWS);
    const bool empty_right=!unbounded_end && (peer_exclusion?prefix_before_peer(first->WindowEnd()):
        first->WindowEnd()==B::CURRENT_ROW_ROWS || first->WindowEnd()==B::EXPR_PRECEDING_ROWS);
    return StateFrameWindowSelection{first, start, end, peers, empty_left, empty_right, std::move(aggregate)};
}

p::OutputRef NativePlanningSession::Impl::build_global_state_frame_window(d::LogicalOperator &op, const StateFrameWindowSelection &selection,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    using X=d::WindowExcludeMode;
    const auto &window = *selection.window;
    const auto exclude = window.WindowExclude();
    const bool unbounded_start = !selection.start, unbounded_end = !selection.end;
    auto child_path=path;child_path.push_back(0);const auto data=build(*op.children[0],draft,std::move(child_path));
    p::SortKeys order;
    for(const auto &key:window.OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
        key.type==d::OrderType::DESCENDING,key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    const auto m=op.children[0]->types.size(),n=op.expressions.size();
    const auto framed=window_frame_rows(op,data,order,window,selection.start,selection.end,selection.peers,draft,path);
    auto frame=range_input(0,framed,draft);
    const auto extent=build_rewrite_query("SELECT max("+rewrite_field(frame,m,"f")+") AS n FROM "+
        rewrite_scan(frame,"f"),{frame},draft,path);
    auto total=range_input(1,extent,draft);
    const auto owned=build_rewrite_query("SELECT f.*,CAST(((CAST("+rewrite_field(frame,m,"f")+
        " AS HUGEINT)-1)*"+std::to_string(buckets)+")//"+rewrite_field(total,0,"t")+"+1 AS BIGINT) AS owner FROM "+
        rewrite_scan(frame,"f")+" CROSS JOIN "+rewrite_scan(total,"t"),{frame,total},draft,path);
    auto source=range_input(0,owned,draft);
    auto body=bind_rewrite_query("SELECT * FROM "+rewrite_scan(source,"d"));
    connection->context->RunFunctionInTransaction([&] {
        const auto bindings=body.root->GetColumnBindings(),before=op.children[0]->GetColumnBindings();
        const auto index=rewrite_table_index(*body.root);
        auto aggregate=d::make_uniq<d::LogicalAggregate>(index,d::TableIndex(index.index+1),d::vector<d::unique_ptr<d::Expression>>{});
        for(const auto &call:selection.aggregate->expressions)aggregate->expressions.push_back(call->Copy());
        d::ColumnBindingReplacer replace;
        for(size_t i=0;i<m;++i)replace.replacement_bindings.emplace_back(before[i],bindings[i]);
        replace.VisitOperatorBindings(*aggregate);
        aggregate->groups.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m]));
        aggregate->groups.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m+5]));
        aggregate->children.push_back(std::move(body.root));aggregate->ResolveOperatorTypes();body.root=std::move(aggregate);
    });
    const auto partial=build_state_aggregate(*body.root,draft,path,owned,true);
    require(bool(partial),"state frame lost its proven native state layout");
    const auto leaves=*partial;
    const auto rid=rewrite_field(source,m,"d"),lo=rewrite_field(source,m+1,"d"),hi=rewrite_field(source,m+2,"d");
    const auto before=exclude==X::CURRENT_ROW?rid:rewrite_field(source,m+3,"d");
    const auto after=exclude==X::CURRENT_ROW?rid:rewrite_field(source,m+4,"d");
    const auto left_end=exclude==X::NO_OTHER?hi:"least("+hi+",CAST("+before+" AS HUGEINT)-1)";
    const auto right_begin="greatest("+lo+",CAST("+after+" AS HUGEINT)+1)";
    // The finite residual keeps one row per global row ID. Its offsets are
    // materialized BIGINT columns before the native bounded Window is selected.
    const auto bounded_piece=[&](bool right) {
        auto states=range_input(1,leaves,draft);
        const auto row="CAST("+rid+" AS HUGEINT)";
        const auto begin=right?"greatest(("+right_begin+")-"+row+",1::HUGEINT)":
            "greatest("+row+"-"+lo+",0::HUGEINT)";
        const auto finish=right?"greatest("+hi+"-"+row+",0::HUGEINT)":
            "greatest("+row+"-("+left_end+"),1::HUGEINT)";
        std::string sql="SELECT "+rid+" AS rid,CAST("+begin+" AS BIGINT) AS a,CAST("+finish+" AS BIGINT) AS z";
        for(size_t i=0;i<n;++i)sql+=","+rewrite_field(states,2+i,"s")+" AS state_"+std::to_string(i);
        const auto input=build_rewrite_query(sql+" FROM "+rewrite_scan(source,"d")+" JOIN "+rewrite_scan(states,"s")+
            " ON "+rid+"="+rewrite_field(states,0,"s"),{source,states},draft,path);
        auto values=range_input(0,input,draft);sql="SELECT "+rewrite_field(values,0,"v")+" AS rid";
        for(size_t i=0;i<n;++i)sql+=",combine_aggr("+rewrite_field(values,3+i,"v")+") OVER (ORDER BY "+
            rewrite_field(values,0,"v")+" ROWS BETWEEN "+rewrite_field(values,1,"v")+(right?" FOLLOWING":" PRECEDING")+
            " AND "+rewrite_field(values,2,"v")+(right?" FOLLOWING":" PRECEDING")+") AS state_"+std::to_string(i);
        return build_rewrite_query(sql+" FROM "+rewrite_scan(values,"v"),{values},draft,path);
    };
    std::optional<p::OutputRef> left,right;
    if(unbounded_start)left=window_state_scan(leaves,n,false,false,draft,path);
    else if(!selection.empty_left)left=bounded_piece(false);
    if(exclude!=X::NO_OTHER) {
        if(unbounded_end)right=window_state_scan(leaves,n,true,false,draft,path);
        else if(!selection.empty_right)right=bounded_piece(true);
    }
    const auto requests=build_rewrite_query("SELECT d.*,CASE WHEN ("+left_end+")>="+lo+" THEN CAST(("+
        left_end+") AS BIGINT) ELSE NULL::BIGINT END AS left_key,CASE WHEN ("+right_begin+")<="+hi+
        " THEN CAST(("+right_begin+") AS BIGINT) ELSE NULL::BIGINT END AS right_key FROM "+rewrite_scan(source,"d"),{source},draft,path);
    auto request=range_input(0,requests,draft);
    std::vector<NativeRegionInput> inputs{request};
    std::optional<NativeRegionInput> l,r,middle;
    if(left){l=range_input(static_cast<uint32_t>(inputs.size()),*left,draft);inputs.push_back(*l);}
    if(right){r=range_input(static_cast<uint32_t>(inputs.size()),*right,draft);inputs.push_back(*r);}
    if(exclude==X::TIES){middle=range_input(static_cast<uint32_t>(inputs.size()),leaves,draft);inputs.push_back(*middle);}
    std::string sql="SELECT ";for(size_t i=0;i<m;++i){if(i)sql+=',';sql+=rewrite_field(request,i,"d");}
    for(size_t i=0;i<n;++i) {
        std::string state=l?rewrite_field(*l,1+i,"l"):std::string();
        if(middle) {
            const auto current="CASE WHEN "+rewrite_field(request,m,"d")+" BETWEEN "+
                rewrite_field(request,m+1,"d")+" AND "+rewrite_field(request,m+2,"d")+" THEN "+
                rewrite_field(*middle,2+i,"c")+" ELSE NULL END";
            state=state.empty()?current:window_state_concat(state,current);
        }
        if(r)state=state.empty()?rewrite_field(*r,1+i,"r"):window_state_concat(state,rewrite_field(*r,1+i,"r"));
        require(!state.empty(),"state frame has no ordered subframe producer");
        sql+=","+state+" AS state_"+std::to_string(i);
    }
    sql+=" FROM "+rewrite_scan(request,"d");
    if(l)sql+=" LEFT JOIN "+rewrite_scan(*l,"l")+" ON "+rewrite_field(request,unbounded_start?m+6:m,"d")+"="+rewrite_field(*l,0,"l");
    if(r)sql+=" LEFT JOIN "+rewrite_scan(*r,"r")+" ON "+rewrite_field(request,unbounded_end?m+7:m,"d")+"="+rewrite_field(*r,0,"r");
    if(middle)sql+=" LEFT JOIN "+rewrite_scan(*middle,"c")+" ON "+rewrite_field(request,m,"d")+"="+rewrite_field(*middle,0,"c");
    const auto combined=build_rewrite_query(sql,inputs,draft,path);
    const auto empty=window_empty_aggregate_values(op,*selection.aggregate,data,draft,path);
    auto value=range_input(0,combined,draft),zero=range_input(1,empty,draft);sql="SELECT ";
    for(size_t i=0;i<m;++i){if(i)sql+=',';sql+=rewrite_field(value,i,"v");}
    for(size_t i=0;i<n;++i) {
        const auto state=rewrite_field(value,m+i,"v"),empty_value=rewrite_field(zero,i,"z");
        if(window_nonnull(op.expressions[i]->Cast<d::BoundWindowExpression>()))
            sql+=",coalesce(finalize("+state+"),"+empty_value+")";
        else sql+=",CASE WHEN "+state+" IS NULL THEN "+empty_value+" ELSE finalize("+state+") END";
    }
    const auto result=build_rewrite_query(sql+" FROM "+rewrite_scan(value,"v")+" CROSS JOIN "+rewrite_scan(zero,"z"),{value,zero},draft,path);
    semantic_order[result]={};return result;
}

std::optional<NativePlanningSession::Impl::FramedValueWindowSelection> NativePlanningSession::Impl::select_global_framed_value_window(const d::LogicalOperator &op) const {
    if(!range_sort || buckets<=1 || op.children.size()!=1 || op.expressions.empty() ||
        op.children[0]->types.empty() || op.types.size()>9900)return {};
    using B=d::WindowBoundary;using E=d::ExpressionType;
    const d::BoundWindowExpression *first=nullptr;
    std::optional<WindowCoordinateOffset> start,end;
    bool peers=false;
    for(const auto &expression:op.expressions) {
        if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=expression->Cast<d::BoundWindowExpression>();
        if(!w.WindowFunction() || w.AggregateFunction() || !w.Partitions().empty() || w.Filter() ||
            w.Distinct() || w.IgnoreNulls() || !w.ArgOrders().empty())return {};
        const auto kind=w.WindowFunction()->window_enum;
        if(kind!=E::WINDOW_FIRST_VALUE && kind!=E::WINDOW_LAST_VALUE && kind!=E::WINDOW_NTH_VALUE)return {};
        if(w.GetChildren().size()!=(kind==E::WINDOW_NTH_VALUE?2U:1U) ||
            !w.GetChildren()[0]->GetReturnType().EqualsIncludingCollation(w.GetReturnType()) ||
            (kind==E::WINDOW_NTH_VALUE && w.GetChildren()[1]->GetReturnType()!=d::LogicalType::BIGINT))return {};
        const auto name=kind==E::WINDOW_FIRST_VALUE?"first_value":kind==E::WINDOW_LAST_VALUE?"last_value":"nth_value";
        if(w.WindowFunction()->GetName().GetIdentifierName()!=name)return {};
        for(const auto &arg:w.GetChildren())if(arg->CanThrow() || arg->IsVolatile() || !arg->IsConsistent())return {};
        if(first && !same_window_spec(*first,w))return {};first=&w;
        start=window_coordinate_offset(w.WindowStart(),w.StartExpr().get());
        end=window_coordinate_offset(w.WindowEnd(),w.EndExpr().get());
        if((!start && w.WindowStart()!=B::UNBOUNDED_PRECEDING) ||
            (!end && w.WindowEnd()!=B::UNBOUNDED_FOLLOWING))return {};
        peers=(start && start->peers) || (end && end->peers) ||
            w.WindowExclude()==d::WindowExcludeMode::GROUP || w.WindowExclude()==d::WindowExcludeMode::TIES;
    }
    if((start && start->expression) || (end && end->expression)) {
        const auto demand=evaluation.outputs.find(&op);
        if(demand==evaluation.outputs.end() || demand->second.kind!=native_query_detail::DemandKind::Complete ||
            demand->second.finite_origin || demand->second.may_skip || !state_aggregates)return {};
        if(((start && start->range) || (end && end->range)) && first->OrderBy().size()!=1)return {};
    }
    if(!start && !end && first->WindowExclude()==d::WindowExcludeMode::NO_OTHER)return {};
    for(const auto &key:first->OrderBy())if(!native_range_type(key.expression->GetReturnType()) ||
        key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    return FramedValueWindowSelection{first, start, end, peers};
}

p::OutputRef NativePlanningSession::Impl::build_global_framed_value_window(d::LogicalOperator &op, const FramedValueWindowSelection &selection,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    using E=d::ExpressionType;
    const auto &window = *selection.window;
    auto child_path=path;child_path.push_back(0);const auto data=build(*op.children[0],draft,std::move(child_path));
    p::SortKeys order;
    for(const auto &key:window.OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
        key.type==d::OrderType::DESCENDING,key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    const auto m=op.children[0]->types.size();
    auto framed=window_frame_rows(op,data,order,window,selection.start,selection.end,selection.peers,draft,path);
    std::string sql;
    for(const auto &expression:op.expressions) {
        const auto &w=expression->Cast<d::BoundWindowExpression>();const auto kind=w.WindowFunction()->window_enum;
        const auto width=draft.plan().output(framed).columns.size();
        d::vector<d::unique_ptr<d::Expression>> args;args.push_back(w.GetChildren()[0]->Copy());
        args.push_back(kind==E::WINDOW_NTH_VALUE?w.GetChildren()[1]->Copy():
            d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
        const auto values=append_rewrite_values(framed,op.children[0]->GetColumnBindings(),std::move(args),draft,path);
        auto a=range_input(0,values,draft);
        const auto lo=rewrite_field(a,m+1,"a"),hi=rewrite_field(a,m+2,"a"),rid=rewrite_field(a,m,"a");
        std::vector<std::pair<std::string,std::string>> segments;
        const auto exclude=w.WindowExclude();
        if(exclude==d::WindowExcludeMode::NO_OTHER)segments.push_back({lo,hi});
        else {
            const auto before=exclude==d::WindowExcludeMode::CURRENT_ROW?rid:rewrite_field(a,m+3,"a");
            const auto after=exclude==d::WindowExcludeMode::CURRENT_ROW?rid:rewrite_field(a,m+4,"a");
            segments.push_back({lo,"least("+hi+",CAST("+before+" AS HUGEINT)-1)"});
            if(exclude==d::WindowExcludeMode::TIES)
                segments.push_back({"greatest("+lo+",CAST("+rid+" AS HUGEINT))","least("+hi+",CAST("+rid+" AS HUGEINT))"});
            segments.push_back({"greatest("+lo+",CAST("+after+" AS HUGEINT)+1)",hi});
        }
        std::vector<std::string> lengths;std::string count="0::HUGEINT";
        for(const auto &segment:segments){lengths.push_back("greatest(("+segment.second+")-("+segment.first+")+1,0::HUGEINT)");count+="+"+lengths.back();}
        const auto index=kind==E::WINDOW_LAST_VALUE?"("+count+")":"CAST("+rewrite_field(a,width+1,"a")+" AS HUGEINT)";
        std::string target="CASE WHEN "+index+" IS NULL OR "+index+"<1 THEN NULL::HUGEINT";
        std::string consumed="0::HUGEINT";
        for(size_t i=0;i<segments.size();++i) {
            target+=" WHEN "+index+"<=("+consumed+"+"+lengths[i]+") THEN ("+segments[i].first+")+"+index+"-("+consumed+")-1";
            consumed+="+"+lengths[i];
        }
        target+=" ELSE NULL::HUGEINT END";
        const auto requested=build_rewrite_query("SELECT a.*,CAST(("+target+") AS BIGINT) AS target FROM "+rewrite_scan(a,"a"),{a},draft,path);
        auto r=range_input(0,values,draft);
        const auto lookup=build_rewrite_query("SELECT "+rewrite_field(r,m,"r")+" AS rid,"+rewrite_field(r,width,"r")+
            " AS value FROM "+rewrite_scan(r,"r"),{r},draft,path);
        auto l=range_input(0,requested,draft),v=range_input(1,lookup,draft);sql="SELECT ";
        for(size_t i=0;i<width;++i){if(i)sql+=',';sql+=rewrite_field(l,i,"l");}
        sql+=","+rewrite_field(v,1,"v")+" AS value FROM "+rewrite_scan(l,"l")+" LEFT JOIN "+rewrite_scan(v,"v")+
            " ON "+rewrite_field(l,width+2,"l")+"="+rewrite_field(v,0,"v");
        framed=build_rewrite_query(sql,{l,v},draft,path);
    }
    auto result=range_input(0,framed,draft);sql="SELECT ";
    for(size_t i=0;i<m;++i){if(i)sql+=',';sql+=rewrite_field(result,i,"d");}
    for(size_t i=0;i<op.expressions.size();++i)sql+=","+rewrite_field(result,m+5+i,"d");
    const auto output=build_rewrite_query(sql+" FROM "+rewrite_scan(result,"d"),{result},draft,path);
    semantic_order[output]={};return output;
}

const d::BoundWindowExpression *NativePlanningSession::Impl::select_global_navigation_window(const d::LogicalOperator &op) const {
    if(!range_sort || buckets<=1 || op.children.size()!=1 || op.expressions.empty() || op.types.size()>9900 ||
        op.children[0]->types.empty())return {};
    const d::BoundWindowExpression *first=nullptr;
    for(const auto &expression:op.expressions) {
        if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=expression->Cast<d::BoundWindowExpression>();
        if(!w.WindowFunction() || w.AggregateFunction() || !w.Partitions().empty() || w.Filter() || w.Distinct() ||
            w.IgnoreNulls() || !w.ArgOrders().empty() || w.GetChildren().empty())return {};
        const auto kind = w.WindowFunction()->window_enum;
        const bool navigation = kind == d::ExpressionType::WINDOW_LEAD || kind == d::ExpressionType::WINDOW_LAG;
        const bool nth = kind == d::ExpressionType::WINDOW_NTH_VALUE;
        const bool first_value = kind == d::ExpressionType::WINDOW_FIRST_VALUE;
        const bool last_value = kind == d::ExpressionType::WINDOW_LAST_VALUE;
        if (!navigation && !nth && !first_value && !last_value) return {};
        if (navigation ? w.GetChildren().size() > 3 : w.GetChildren().size() != (nth ? 2U : 1U)) return {};
        // Value functions consume their frame, unlike ordinary LEAD/LAG. Only
        // a complete frame can use an absolute global position here.
        if(navigation && ((w.StartExpr() && (w.StartExpr()->CanThrow() || w.StartExpr()->IsVolatile() || !w.StartExpr()->IsConsistent())) ||
            (w.EndExpr() && (w.EndExpr()->CanThrow() || w.EndExpr()->IsVolatile() || !w.EndExpr()->IsConsistent()))))return {};
        if (!navigation && (w.WindowExclude()!=d::WindowExcludeMode::NO_OTHER || w.StartExpr() || w.EndExpr() ||
            w.WindowStart() != d::WindowBoundary::UNBOUNDED_PRECEDING ||
            w.WindowEnd() != d::WindowBoundary::UNBOUNDED_FOLLOWING)) return {};
        const auto name = kind == d::ExpressionType::WINDOW_LEAD ? "lead" :
            kind == d::ExpressionType::WINDOW_LAG ? "lag" : nth ? "nth_value" : first_value ? "first_value" : "last_value";
        if(w.WindowFunction()->GetName().GetIdentifierName()!=name ||
            !w.GetChildren()[0]->GetReturnType().EqualsIncludingCollation(w.GetReturnType()) ||
            (w.GetChildren().size()>1 && w.GetChildren()[1]->GetReturnType()!=d::LogicalType::BIGINT) ||
            (w.GetChildren().size()>2 && !w.GetChildren()[2]->GetReturnType().EqualsIncludingCollation(w.GetReturnType())))return {};
        if(first && !same_window_spec(*first,w))return {};first=&w;
        for(const auto &arg:w.GetChildren())if(arg->CanThrow() || arg->IsVolatile() || !arg->IsConsistent())return {};
    }
    for(const auto &key:first->OrderBy())if(!native_range_type(key.expression->GetReturnType()) ||
        key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    return first;
}

p::OutputRef NativePlanningSession::Impl::build_global_navigation_window(d::LogicalOperator &op, const d::BoundWindowExpression &selected,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    auto child_path=path;child_path.push_back(0);const auto data=build(*op.children[0],draft,std::move(child_path));
    p::SortKeys order;
    for(const auto &key:selected.OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
        key.type==d::OrderType::DESCENDING,key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    const auto m=op.children[0]->types.size();auto numbered=rewrite_row_numbers(data,order,false,draft,path);
    auto input=range_input(0,numbered,draft);
    const auto total=build_rewrite_query("SELECT max("+rewrite_field(input,m,"d")+") AS n FROM "+rewrite_scan(input,"d"),{input},draft,path);
    for(const auto &expression:op.expressions) {
        const auto &w=expression->Cast<d::BoundWindowExpression>();
        const auto width=draft.plan().output(numbered).columns.size();
        d::vector<d::unique_ptr<d::Expression>> args;
        args.push_back(w.GetChildren()[0]->Copy());
        args.push_back(w.GetChildren().size()>1?w.GetChildren()[1]->Copy():
            d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
        args.push_back(w.GetChildren().size()>2?w.GetChildren()[2]->Copy():
            d::make_uniq<d::BoundConstantExpression>(d::Value(w.GetReturnType())));
        const auto values=append_rewrite_values(numbered,op.children[0]->GetColumnBindings(),std::move(args),draft,path);
        auto a=range_input(0,values,draft),count=range_input(1,total,draft);
        const auto offset=rewrite_field(a,width+1,"a");
        const auto kind = w.WindowFunction()->window_enum;
        const auto target = kind == d::ExpressionType::WINDOW_FIRST_VALUE ? std::string("1::HUGEINT") :
            kind == d::ExpressionType::WINDOW_LAST_VALUE ? "CAST(" + rewrite_field(count,0,"n") + " AS HUGEINT)" :
            kind == d::ExpressionType::WINDOW_NTH_VALUE ? "CAST(" + offset + " AS HUGEINT)" :
            "(CAST("+rewrite_field(a,m,"a")+" AS HUGEINT)"+
                (kind==d::ExpressionType::WINDOW_LEAD?"+":"-")+"CAST("+offset+" AS HUGEINT))";
        const auto shifted=build_rewrite_query("SELECT a.*,CASE WHEN "+target+" BETWEEN 1 AND "+rewrite_field(count,0,"n")+
            " THEN CAST("+target+" AS BIGINT) ELSE NULL::BIGINT END AS target FROM "+rewrite_scan(a,"a")+
            " CROSS JOIN "+rewrite_scan(count,"n"),{a,count},draft,path);
        auto right=range_input(0,values,draft);
        const auto lookup=build_rewrite_query("SELECT "+rewrite_field(right,m,"v")+" AS rid,"+
            rewrite_field(right,width,"v")+" AS value FROM "+rewrite_scan(right,"v"),{right},draft,path);
        auto left=range_input(0,shifted,draft),result=range_input(1,lookup,draft);std::string sql="SELECT ";
        for(size_t i=0;i<width;++i){if(i)sql+=',';sql+=rewrite_field(left,i,"a");}
        sql+=",CASE WHEN "+rewrite_field(left,width+1,"a")+" IS NULL THEN NULL WHEN "+rewrite_field(result,0,"v")+
            " IS NULL THEN "+rewrite_field(left,width+2,"a")+" ELSE "+rewrite_field(result,1,"v")+" END AS value FROM "+
            rewrite_scan(left,"a")+" LEFT JOIN "+rewrite_scan(result,"v")+" ON "+rewrite_field(left,width+3,"a")+
            "="+rewrite_field(result,0,"v");
        numbered=build_rewrite_query(sql,{left,result},draft,path);
    }
    auto result=range_input(0,numbered,draft);std::string sql="SELECT ";
    for(size_t i=0;i<m;++i){if(i)sql+=',';sql+=rewrite_field(result,i,"d");}
    for(size_t i=0;i<op.expressions.size();++i)sql+=","+rewrite_field(result,m+1+i,"d");
    const auto output=build_rewrite_query(sql+" FROM "+rewrite_scan(result,"d"),{result},draft,path);
    semantic_order[output]={};return output;
}
} // namespace lemo
