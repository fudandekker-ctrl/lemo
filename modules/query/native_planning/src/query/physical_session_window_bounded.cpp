#include "physical_session_internal.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/main/client_context.hpp>
#include "cte_scopes.hpp"
#include "lemo/native_planning/range.hpp"
#include "lemo/native_planning/rank.hpp"
#include <duckdb/planner/operator/logical_cross_product.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>
namespace lemo {
using namespace native_physical;
using namespace native_session_detail;

std::optional<NativePlanningSession::Impl::BoundedWindowSelection> NativePlanningSession::Impl::select_global_bounded_window(const d::LogicalOperator &op) const {
    if(buckets<=1 || !range_sort || op.children.size()!=1 || op.expressions.empty() ||
        op.children[0]->types.empty() || op.types.size()>9980)return {};
    uint64_t preceding=0,following=0;
    bool peer_space=false,range_space=false,dynamic=false,navigation_call=false;
    std::vector<const d::Expression *> before_offsets,after_offsets;
    const d::BoundWindowExpression *first=nullptr;
    const auto constant=[](const d::Expression *e)->std::optional<int64_t> {
        if(!e || e->GetExpressionClass()!=d::ExpressionClass::BOUND_CONSTANT ||
            e->GetReturnType()!=d::LogicalType::BIGINT)return {};
        const auto &v=e->Cast<d::BoundConstantExpression>().GetValue();
        if(v.IsNull())return {};return v.GetValue<int64_t>();
    };
    const auto safe=[&](const d::Expression &e){return proven_window_parameter(e);};
    using B=d::WindowBoundary;
    const auto frame=[&](B boundary,const d::Expression *offset) {
        if(boundary==B::CURRENT_ROW_ROWS)return true;
        if(boundary==B::CURRENT_ROW_GROUPS || boundary==B::CURRENT_ROW_RANGE){peer_space=true;return true;}
        if(boundary==B::EXPR_PRECEDING_RANGE || boundary==B::EXPR_FOLLOWING_RANGE) {
            range_space=true;peer_space=true;
            return offset && !offset->IsVolatile() && offset->IsConsistent();
        }
        if(boundary==B::EXPR_PRECEDING_GROUPS || boundary==B::EXPR_FOLLOWING_GROUPS)peer_space=true;
        else if(boundary!=B::EXPR_PRECEDING_ROWS && boundary!=B::EXPR_FOLLOWING_ROWS)return false;
        auto n=constant(offset);
        if(!n) {
            if(!offset || offset->GetReturnType()!=d::LogicalType::BIGINT || !safe(*offset))return false;
            dynamic=true;
            auto &offsets=(boundary==B::EXPR_PRECEDING_ROWS || boundary==B::EXPR_PRECEDING_GROUPS)?before_offsets:after_offsets;
            offsets.push_back(offset);return true;
        }
        if(*n<0)return false;
        auto &extent=(boundary==B::EXPR_PRECEDING_ROWS || boundary==B::EXPR_PRECEDING_GROUPS)?preceding:following;
        extent=std::max(extent,uint64_t(*n));return true;
    };
    for(const auto &expression:op.expressions) {
        if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=expression->Cast<d::BoundWindowExpression>();
        if(!w.Partitions().empty() || w.Distinct() || w.IgnoreNulls() || !w.ArgOrders().empty() ||
            (w.WindowExclude()!=d::WindowExcludeMode::NO_OTHER && w.WindowExclude()!=d::WindowExcludeMode::CURRENT_ROW &&
                w.WindowExclude()!=d::WindowExcludeMode::GROUP && w.WindowExclude()!=d::WindowExcludeMode::TIES))return {};
        if(first && !same_window_spec(*first,w))return {};first=&w;
        for(const auto &arg:w.GetChildren())if(!safe(*arg))return {};
        if(w.Filter() && !safe(*w.Filter()))return {};
        const auto &function=w.WindowFunction();
        const bool navigation=function && (function->window_enum==d::ExpressionType::WINDOW_LEAD ||
            function->window_enum==d::ExpressionType::WINDOW_LAG);
        // Ranking needs the complete partition even with a finite frame.
        const bool frame_value=function && (function->window_enum==d::ExpressionType::WINDOW_FIRST_VALUE ||
            function->window_enum==d::ExpressionType::WINDOW_LAST_VALUE ||
            function->window_enum==d::ExpressionType::WINDOW_NTH_VALUE);
        if(!w.AggregateFunction() && !navigation && !frame_value)return {};
        if(navigation) {
            navigation_call=true;
            auto offset=w.GetChildren().size()>1?constant(w.GetChildren()[1].get()):std::optional<int64_t>(1);
            if(!offset || *offset==INT64_MIN)return {};
            const bool before=(function->window_enum==d::ExpressionType::WINDOW_LAG)==(*offset>=0);
            auto &extent=before?preceding:following;
            extent=std::max(extent,uint64_t(*offset<0?-*offset:*offset));
        } else if(!frame(w.WindowStart(),w.StartExpr().get()) || !frame(w.WindowEnd(),w.EndExpr().get()))return {};
    }
    if(range_space || dynamic) {
        const auto demand=evaluation.outputs.find(&op);
        if(demand==evaluation.outputs.end() || demand->second.kind!=native_query_detail::DemandKind::Complete ||
            demand->second.finite_origin || demand->second.may_skip)return {};
    }
    // Navigation ignores the SQL frame; a value-domain halo cannot prove its
    // row-distance requirements. Mixed groups retain their complete domain.
    if(range_space && (first->OrderBy().size()!=1 || navigation_call))return {};
    // Expressions have already been materialized by Window key preparation.
    for(const auto &key:first->OrderBy())if(!native_range_type(key.expression->GetReturnType()) ||
        key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    if(!peer_space && first->WindowExclude()!=d::WindowExcludeMode::NO_OTHER &&
        first->WindowExclude()!=d::WindowExcludeMode::CURRENT_ROW)return {};
    return BoundedWindowSelection{first, preceding, following, peer_space, range_space, dynamic,
        std::move(before_offsets), std::move(after_offsets)};
}

p::OutputRef NativePlanningSession::Impl::build_global_bounded_window(d::LogicalOperator &op, const BoundedWindowSelection &selection,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    const auto &window = *selection.window;
    auto child_path=path;child_path.push_back(0);
    auto data=build(*op.children[0],draft,std::move(child_path));
    p::SortKeys order;
    for(const auto &key:window.OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
        key.type==d::OrderType::DESCENDING,key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    const auto m=op.children[0]->types.size();
    auto numbered=selection.peer_space?rewrite_peer_numbers(data,order,draft,path):rewrite_row_numbers(data,order,true,draft,path);
    // Boundary expressions are native bound expressions (RANGE already includes
    // the typed ORDER +/- offset). Materialize once for the owner envelope.
    d::vector<d::unique_ptr<d::Expression>> offsets;
    if(selection.range_space) {
        offsets.push_back(window.StartExpr()?window.StartExpr()->Copy():window.OrderBy()[0].expression->Copy());
        offsets.push_back(window.EndExpr()?window.EndExpr()->Copy():window.OrderBy()[0].expression->Copy());
    } else {
        for(const auto *e:selection.before_offsets)offsets.push_back(e->Copy());
        for(const auto *e:selection.after_offsets)offsets.push_back(e->Copy());
    }
    if(!offsets.empty())numbered=append_rewrite_values(numbered,op.children[0]->GetColumnBindings(),std::move(offsets),draft,path);
    auto source=range_input(0,numbered,draft);
    const auto row=rewrite_field(source,m,"d"),owner=rewrite_field(source,m+1,"d");
    std::string envelope;
    if(selection.range_space) {
        const auto key=rewrite_field(source,order[0].value.ordinal,"d");
        const auto begin=rewrite_field(source,m+2,"d"),end=rewrite_field(source,m+3,"d");
        envelope=",min(least("+key+","+begin+","+end+")) AS range_lo,max(greatest("+key+","+begin+","+end+
            ")) AS range_hi,count(*) FILTER (WHERE "+key+" IS NULL)>0 AS null_peer";
    } else if(selection.dynamic) {
        const auto extent=[&](bool before) {
            std::string result=std::to_string(before?selection.preceding:selection.following)+"::HUGEINT";
            const auto &list=before?selection.before_offsets:selection.after_offsets;
            for(size_t i=0;i<list.size();++i)result="greatest("+result+",CAST("+
                rewrite_field(source,m+2+(before?0:selection.before_offsets.size())+i,"d")+" AS HUGEINT))";
            return "max("+result+")";
        };
        envelope=","+extent(true)+" AS preceding,"+extent(false)+" AS following";
    }
    const auto summaries=build_rewrite_query("SELECT "+owner+" AS owner,min("+row+") AS lo,max("+row+
        ") AS hi"+envelope+" FROM "+rewrite_scan(source,"d")+" GROUP BY "+owner,{source},draft,path);
    auto bounds=range_input(1,summaries,draft);
    const auto lo=rewrite_field(bounds,1,"b"),hi=rewrite_field(bounds,2,"b");
    std::string select="SELECT ";
    for(size_t i=0;i<m;++i){if(i)select+=',';select+=rewrite_field(source,i,"d")+" AS c"+std::to_string(i);}
    select+=","+row+" AS rid,"+rewrite_field(bounds,0,"b")+" AS owner,"+lo+" AS lo,"+hi+" AS hi";
    std::string overlap;
    if(selection.range_space) {
        const auto key=rewrite_field(source,order[0].value.ordinal,"d");
        overlap="("+key+" BETWEEN "+rewrite_field(bounds,3,"b")+" AND "+rewrite_field(bounds,4,"b")+
            " OR ("+key+" IS NULL AND "+rewrite_field(bounds,5,"b")+"))";
    } else {
        overlap="CAST("+row+" AS HUGEINT) BETWEEN CAST("+lo+" AS HUGEINT)-"+
            (selection.dynamic?rewrite_field(bounds,3,"b"):std::to_string(selection.preceding)+"::HUGEINT")+
            " AND CAST("+hi+" AS HUGEINT)+"+
            (selection.dynamic?rewrite_field(bounds,4,"b"):std::to_string(selection.following)+"::HUGEINT");
    }
    // Always retain the owner's original rows, including invalid/NULL offsets:
    // their native Window owns validation and empty/peer-frame semantics.
    const auto expanded=build_rewrite_query(select+" FROM "+rewrite_scan(source,"d")+" CROSS JOIN "+rewrite_scan(bounds,"b")+
        " WHERE ("+row+" BETWEEN "+lo+" AND "+hi+") OR ("+overlap+")",{source,bounds},draft,path);
    auto input=range_input(0,expanded,draft);
    auto body=bind_rewrite_query("SELECT * FROM "+rewrite_scan(input,"d"));
    connection->context->RunFunctionInTransaction([&] {
        auto binder=d::Binder::CreateBinder(*connection->context);
        auto window=d::make_uniq<d::LogicalWindow>(rewrite_table_index(*body.root));
        const auto bindings=body.root->GetColumnBindings(),original=op.children[0]->GetColumnBindings();
        d::column_binding_map_t<d::ColumnBinding> replacements;
        for(size_t i=0;i<m;++i)replacements.emplace(original[i],bindings[i]);
        for(const auto &expression:op.expressions)window->expressions.push_back(expression->Copy());
        remap_expression_bindings_once(*window,replacements);
        for(auto &expression:window->expressions) {
            auto &w=expression->Cast<d::BoundWindowExpression>();
            w.PartitionsMutable().push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m+1]));
            if(!selection.peer_space) {
                w.OrderByMutable().clear();
                w.OrderByMutable().emplace_back(d::OrderType::ASCENDING,d::OrderByNullType::NULLS_LAST,
                    d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m]));
            }
        }
        window->children.push_back(std::move(body.root));window->ResolveOperatorTypes();body.root=std::move(window);
    });
    const auto evaluated=build_rewrite(std::move(body),{input},draft,path);
    auto result=range_input(0,evaluated,draft);select="SELECT ";
    for(size_t i=0;i<m;++i){if(i)select+=',';select+=rewrite_field(result,i,"w");}
    for(size_t i=0;i<op.expressions.size();++i)select+=","+rewrite_field(result,m+4+i,"w");
    const auto output=build_rewrite_query(select+" FROM "+rewrite_scan(result,"w")+" WHERE "+rewrite_field(result,m,"w")+
        " BETWEEN "+rewrite_field(result,m+2,"w")+" AND "+rewrite_field(result,m+3,"w"),{result},draft,path);
    semantic_order[output]={};return output;
}

p::OutputRef NativePlanningSession::Impl::window_frame_rows(d::LogicalOperator &op,p::OutputRef data,const p::SortKeys &order,
        const d::BoundWindowExpression &w,const std::optional<WindowCoordinateOffset> &start,
        const std::optional<WindowCoordinateOffset> &end,bool peers,p::DraftPhysicalPlan &draft,
        const std::vector<uint32_t> &path) {
    const auto m=op.children[0]->types.size();
    auto numbered=rewrite_row_numbers(data,order,false,draft,path);
    if(peers) {
        auto source=range_input(0,numbered,draft);std::string ordering;
        for(const auto &key:order){if(!ordering.empty())ordering+=',';
            ordering+=rewrite_field(source,key.value.ordinal,"d")+(key.descending?" DESC":" ASC")+
                (key.nulls_first?" NULLS FIRST":" NULLS LAST");}
        numbered=build_rewrite_query("SELECT d.*,dense_rank() OVER ("+(ordering.empty()?"":"ORDER BY "+ordering)+
            ") AS peer FROM "+rewrite_scan(source,"d"),{source},draft,path);
    }
    std::optional<size_t> start_coordinate,end_coordinate;
    if(start && start->expression) {
        start_coordinate=draft.plan().output(numbered).columns.size();
        numbered=window_coordinate_requests(numbered,op.children[0]->GetColumnBindings(),w,*start,true,m,start->peers?m+1:m,draft,path);
    }
    if(end && end->expression) {
        end_coordinate=draft.plan().output(numbered).columns.size();
        numbered=window_coordinate_requests(numbered,op.children[0]->GetColumnBindings(),w,*end,false,m,end->peers?m+1:m,draft,path);
    }
    auto source=range_input(0,numbered,draft);
    const auto summaries=peers?build_rewrite_query("SELECT "+rewrite_field(source,m+1,"d")+" AS peer,min("+
        rewrite_field(source,m,"d")+") AS lo,max("+rewrite_field(source,m,"d")+") AS hi FROM "+
        rewrite_scan(source,"d")+" GROUP BY "+rewrite_field(source,m+1,"d"),{source},draft,path):numbered;
    auto bounds=range_input(0,summaries,draft);
    const auto totals=build_rewrite_query("SELECT max("+rewrite_field(bounds,peers?2:m,"d")+") AS n"+
        (peers?",max("+rewrite_field(bounds,0,"d")+") AS g":"")+" FROM "+rewrite_scan(bounds,"d"),{bounds},draft,path);
    auto total=range_input(1,totals,draft);
    if(peers)bounds=range_input(2,summaries,draft);
    const auto coordinate=[&](const std::optional<WindowCoordinateOffset> &bound,bool begin,const std::string &base) {
        if(!bound)return std::string("1::HUGEINT");
        const auto field=begin?start_coordinate:end_coordinate;
        auto value=field?"CAST("+rewrite_field(source,*field,"d")+" AS HUGEINT)":window_shifted_coordinate(base,bound->delta);
        if(bound->range)value="coalesce("+value+","+(begin?"CAST("+rewrite_field(total,1,"t")+" AS HUGEINT)+1":"0::HUGEINT")+")";
        return value;
    };
    const auto peer_keys=draft.plan().output(numbered).columns.size();
    // Materialize group lookup keys before the joins so existing HashJoin
    // extraction sees columns, not potentially throwing narrowing casts.
    if(peers) {
        const auto group=rewrite_field(source,m+1,"d"),groups=rewrite_field(total,1,"t");
        const auto key=[&](const std::optional<WindowCoordinateOffset> &bound,bool begin) {
            const auto target=bound && bound->peers?coordinate(bound,begin,group):"1::HUGEINT";
            return "CAST(least(greatest("+target+",1::HUGEINT),CAST("+groups+" AS HUGEINT)) AS BIGINT)";
        };
        numbered=build_rewrite_query("SELECT d.*,"+key(start,true)+" AS start_peer,"+key(end,false)+" AS end_peer FROM "+
            rewrite_scan(source,"d")+" CROSS JOIN "+rewrite_scan(total,"t"),{source,total},draft,path);
        source=range_input(0,numbered,draft);
    }
    const auto n="CAST("+rewrite_field(total,0,"t")+" AS HUGEINT)",row=rewrite_field(source,m,"d");
    const auto frame_bound=[&](const std::optional<WindowCoordinateOffset> &bound,bool begin) {
        if(!bound)return begin?std::string("1::HUGEINT"):n;
        if(!bound->peers)return "least(greatest("+coordinate(bound,begin,row)+","+
            (begin?"1":"0")+"::HUGEINT),"+n+(begin?"+1":"")+")";
        const auto target=coordinate(bound,begin,rewrite_field(source,m+1,"d"));
        const auto groups="CAST("+rewrite_field(total,1,"t")+" AS HUGEINT)";
        return "CASE WHEN "+target+"<1 THEN "+(begin?"1::HUGEINT":"0::HUGEINT")+
            " WHEN "+target+">"+groups+" THEN "+n+(begin?"+1":"")+" ELSE CAST("+
            rewrite_field(bounds,begin?1:2,begin?"b":"e")+" AS HUGEINT) END";
    };
    std::string sql="SELECT ";
    for(size_t i=0;i<=m;++i){if(i)sql+=',';sql+=rewrite_field(source,i,"d");}
    sql+=","+frame_bound(start,true)+" AS lo,"+frame_bound(end,false)+" AS hi,"+
        (peers?rewrite_field(bounds,1,"p"):row)+" AS peer_lo,"+(peers?rewrite_field(bounds,2,"p"):row)+" AS peer_hi FROM "+
        rewrite_scan(source,"d")+" CROSS JOIN "+rewrite_scan(total,"t");
    std::vector<NativeRegionInput> inputs{source,total};
    if(peers) {
        inputs.push_back(bounds);
        // All three aliases borrow the same immutable peer summary producer.
        sql+=" LEFT JOIN "+rewrite_scan(bounds,"p")+" ON "+rewrite_field(source,m+1,"d")+"="+rewrite_field(bounds,0,"p")+
            " LEFT JOIN "+rewrite_scan(bounds,"b")+" ON "+rewrite_field(source,peer_keys,"d")+"="+rewrite_field(bounds,0,"b")+
            " LEFT JOIN "+rewrite_scan(bounds,"e")+" ON "+rewrite_field(source,peer_keys+1,"d")+"="+rewrite_field(bounds,0,"e");
    }
    return build_rewrite_query(sql,inputs,draft,path);
}
} // namespace lemo
