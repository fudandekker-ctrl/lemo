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

p::OutputRef NativePlanningSession::Impl::window_empty_aggregate_values(d::LogicalOperator &op,const d::LogicalAggregate &aggregate,
        p::OutputRef data,p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    const auto m=op.children[0]->types.size();
    auto input=range_input(0,data,draft);
    auto empty=bind_rewrite_query("SELECT * FROM "+rewrite_scan(input,"d")+" WHERE false");
    connection->context->RunFunctionInTransaction([&] {
        const auto bindings=empty.root->GetColumnBindings(),before=op.children[0]->GetColumnBindings();
        auto node=d::make_uniq<d::LogicalAggregate>(rewrite_table_index(*empty.root),
            d::TableIndex(rewrite_table_index(*empty.root).index+1),d::vector<d::unique_ptr<d::Expression>>{});
        for(const auto &call:aggregate.expressions)node->expressions.push_back(call->Copy());
        d::ColumnBindingReplacer replace;
        for(size_t i=0;i<m;++i)replace.replacement_bindings.emplace_back(before[i],bindings[i]);
        replace.VisitOperatorBindings(*node);node->children.push_back(std::move(empty.root));
        node->ResolveOperatorTypes();empty.root=std::move(node);
    });
    return build_rewrite(std::move(empty),{input},draft,path);
}

std::string NativePlanningSession::Impl::window_state_concat(const std::string &left,const std::string &right) {
    return "combine("+right+","+left+")";
}

p::OutputRef NativePlanningSession::Impl::window_state_scan(p::OutputRef leaves,size_t n,bool suffix,bool finalize_values,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    // Merge owner summaries in coordinate order. Native ordered combine owns
    // the local sort and state lifecycle; never merge order-sensitive partial
    // owner states in arbitrary file/hash arrival order.
    auto summary_input=range_input(0,leaves,draft);
    std::string summary_sql="SELECT "+rewrite_field(summary_input,1,"s")+" AS owner";
    for(size_t i=0;i<n;++i)summary_sql+=",combine_aggr("+rewrite_field(summary_input,2+i,"s")+" ORDER BY "+
        rewrite_field(summary_input,0,"s")+" ASC NULLS LAST) AS state_"+std::to_string(i);
    auto summary_body=bind_rewrite_query(summary_sql+" FROM "+rewrite_scan(summary_input,"s")+" GROUP BY "+
        rewrite_field(summary_input,1,"s"));
    const auto &leaf_columns=draft.plan().output(leaves).columns;
    p::Columns summary_columns{leaf_columns[1]};
    p::AggregateSpec summary_spec;summary_spec.buckets=buckets;
    summary_spec.groups={{leaves,1,leaf_columns[1].value}};summary_spec.hash=hash(leaf_columns[1]);
    const auto &leaf_node=dynamic_cast<const p::MergeAggregateNode &>(draft.plan().node(leaves.node));
    summary_spec.states=leaf_node.parameters().states;
    for(size_t i=0;i<n;++i) {
        auto column=leaf_columns[2+i];column.value=allocate_id<p::ValueId>(next_value);
        require(summary_body.root->types[1+i].EqualsIncludingCollation(summary_input.proxy.types[2+i]),
            "ordered state summary changed exact native type");
        summary_columns.push_back(column);summary_spec.states[i].state_columns={column};
    }
    auto summary_description=range_description({leaves},std::move(summary_columns),draft,true);
    summary_description.inputs[0].domain=p::ConsumptionDomain::CoPartitioned;
    summary_spec.computation=summary_description.regions[0];
    const auto summary_bindings=summary_body.root->GetColumnBindings();
    remember_range(summary_description,std::move(summary_body),{summary_input},summary_bindings);
    auto &summary_info=regions.at(summary_description.regions[0].region).info;
    summary_info.aggregate_phase=p::PhysicalNodeKind::MergeAggregate;summary_info.state_signatures=summary_spec.states;
    const p::OutputRef summaries{summary_description.id,0};
    auto summary_node=std::make_unique<p::MergeAggregateNode>(summary_description,std::move(summary_spec));
    freeze_computation(*summary_node);draft.add_node(std::move(summary_node));
    auto leaf=range_input(0,leaves,draft);std::string sql="SELECT d.*";
    const std::string frame=suffix?"ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING":"ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
    for(size_t i=0;i<n;++i)sql+=",combine_aggr("+rewrite_field(leaf,2+i,"d")+") OVER (PARTITION BY "+
        rewrite_field(leaf,1,"d")+" ORDER BY "+rewrite_field(leaf,0,"d")+" "+frame+") AS local_"+std::to_string(i);
    const auto local=build_rewrite_query(sql+" FROM "+rewrite_scan(leaf,"d"),{leaf},draft,path);
    auto summary=range_input(0,summaries,draft);sql="SELECT "+rewrite_field(summary,0,"s")+" AS owner";
    const std::string prefix=suffix?"ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING":"ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING";
    for(size_t i=0;i<n;++i)sql+=",combine_aggr("+rewrite_field(summary,1+i,"s")+") OVER (ORDER BY "+
        rewrite_field(summary,0,"s")+" "+prefix+") AS prefix_"+std::to_string(i);
    const auto prefixes=build_rewrite_query(sql+" FROM "+rewrite_scan(summary,"s"),{summary},draft,path);
    auto a=range_input(0,local,draft),b=range_input(1,prefixes,draft);sql="SELECT "+rewrite_field(a,0,"a")+" AS coordinate";
    for(size_t i=0;i<n;++i) {
        const auto local_state=rewrite_field(a,2+n+i,"a"),remote_state=rewrite_field(b,1+i,"b");
        const auto combined=suffix?window_state_concat(local_state,remote_state):window_state_concat(remote_state,local_state);
        sql+=","+(finalize_values?"finalize("+combined+")":combined)+" AS value_"+std::to_string(i);
    }
    return build_rewrite_query(sql+" FROM "+rewrite_scan(a,"a")+" CROSS JOIN "+rewrite_scan(b,"b")+
        " WHERE "+rewrite_field(a,1,"a")+"="+rewrite_field(b,0,"b"),{a,b},draft,path);
}

std::optional<NativePlanningSession::Impl::CumulativeWindowSelection> NativePlanningSession::Impl::select_global_cumulative_window(const d::LogicalOperator &op) {
    if(!state_aggregates || buckets<=1 || !range_sort || op.children.size()!=1 || op.expressions.empty() ||
        op.children[0]->types.empty() || op.types.size()>9900)return {};
    const d::BoundWindowExpression *first=nullptr;bool suffix=false;
    using B=d::WindowBoundary;
    WindowCoordinateOffset endpoint{false,0};
    const auto safe=[&](const d::Expression &e){return proven_window_parameter(e);};
    d::vector<d::unique_ptr<d::Expression>> calls;
    for(const auto &e:op.expressions) {
        if(e->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=e->Cast<d::BoundWindowExpression>();
        if(!w.AggregateFunction() || w.WindowFunction() || !w.Partitions().empty() || w.Distinct() ||
            w.IgnoreNulls() || !w.ArgOrders().empty() || w.WindowExclude()!=d::WindowExcludeMode::NO_OTHER ||
            (w.WindowStart()==B::UNBOUNDED_PRECEDING && w.StartExpr()) ||
            (w.WindowEnd()==B::UNBOUNDED_FOLLOWING && w.EndExpr()))return {};
        if(first && !same_window_spec(*first,w))return {};first=&w;
        if(w.WindowStart()==B::UNBOUNDED_PRECEDING) {
            const auto boundary=window_coordinate_offset(w.WindowEnd(),w.EndExpr().get());
            if(!boundary)return {};endpoint=*boundary;
        } else if(w.WindowEnd()==B::UNBOUNDED_FOLLOWING) {
            const auto boundary=window_coordinate_offset(w.WindowStart(),w.StartExpr().get());
            if(!boundary)return {};endpoint=*boundary;suffix=true;
        } else return {};
        for(const auto &arg:w.GetChildren())if(!safe(*arg))return {};
        if(w.Filter() && !safe(*w.Filter()))return {};
        d::vector<d::unique_ptr<d::Expression>> arguments;
        for(const auto &arg:w.GetChildren())arguments.push_back(arg->Copy());
        calls.push_back(d::make_uniq<d::BoundAggregateExpression>(*w.AggregateFunction(),std::move(arguments),
            w.Filter()?w.Filter()->Copy():nullptr,w.BindInfo()?w.BindInfo()->Copy():nullptr,d::AggregateType::NON_DISTINCT));
    }
    if(endpoint.expression) {
        const auto demand=evaluation.outputs.find(&op);
        if(demand==evaluation.outputs.end() || demand->second.kind!=native_query_detail::DemandKind::Complete ||
            demand->second.finite_origin || demand->second.may_skip)return {};
        if(endpoint.range && first->OrderBy().size()!=1)return {};
    }
    auto aggregate = d::make_uniq<d::LogicalAggregate>(d::TableIndex(0),d::TableIndex(1),std::move(calls));
    if(!state_aggregate_eligible(*aggregate))return {};
    for(const auto &key:first->OrderBy())if(!native_range_type(key.expression->GetReturnType()) ||
        key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    return CumulativeWindowSelection{first, suffix, endpoint, std::move(aggregate)};
}

p::OutputRef NativePlanningSession::Impl::build_global_cumulative_window(d::LogicalOperator &op, const CumulativeWindowSelection &selection,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    const auto &endpoint = selection.endpoint;
    const auto suffix = selection.suffix;
    const auto peers = endpoint.peers;
    auto child_path=path;child_path.push_back(0);const auto data=build(*op.children[0],draft,std::move(child_path));
    p::SortKeys order;
    for(const auto &key:selection.window->OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
        key.type==d::OrderType::DESCENDING,key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    const auto m=op.children[0]->types.size(),n=op.expressions.size();
    const auto numbered=peers?rewrite_peer_numbers(data,order,draft,path):rewrite_row_numbers(data,order,true,draft,path);
    const auto aggregate=[&](bool coordinates) {
        auto input=range_input(0,numbered,draft);
        auto body=bind_rewrite_query("SELECT * FROM "+rewrite_scan(input,"d"));
        connection->context->RunFunctionInTransaction([&] {
            const auto bindings=body.root->GetColumnBindings(),original=op.children[0]->GetColumnBindings();
            const auto index=rewrite_table_index(*body.root);
            auto node=d::make_uniq<d::LogicalAggregate>(index,d::TableIndex(index.index+1),d::vector<d::unique_ptr<d::Expression>>{});
            for(const auto &call:selection.aggregate->expressions)node->expressions.push_back(call->Copy());
            d::column_binding_map_t<d::ColumnBinding> replacements;
            for(size_t i=0;i<m;++i)replacements.emplace(original[i],bindings[i]);
            remap_expression_bindings_once(*node,replacements);
            if(coordinates)node->groups.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m]));
            node->groups.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m+1]));
            node->children.push_back(std::move(body.root));node->ResolveOperatorTypes();body.root=std::move(node);
        });
        const auto output=build_state_aggregate(*body.root,draft,path,numbered,true);
        require(bool(output),"cumulative Window lost native aggregate state capability");return *output;
    };
    const auto leaves=aggregate(true);
    const auto values=window_state_scan(leaves,n,suffix,true,draft,path);
    std::string sql;
    if (endpoint.delta || endpoint.expression) {
        auto requests=numbered;size_t target_column=0;
        if(endpoint.expression) {
            const auto row=peers?m+2:m;
            if(peers)requests=rewrite_row_numbers(requests,order,false,draft,path);
            target_column=draft.plan().output(requests).columns.size();
            requests=window_coordinate_requests(requests,op.children[0]->GetColumnBindings(),*selection.window,endpoint,suffix,row,m,draft,path);
        }
        auto positions=range_input(0,requests,draft);
        const auto extent=build_rewrite_query("SELECT max("+rewrite_field(positions,m,"d")+
            ") AS last FROM "+rewrite_scan(positions,"d"),{positions},draft,path);
        auto last=range_input(1,extent,draft);
        auto shifted=endpoint.expression?"CAST("+rewrite_field(positions,target_column,"d")+" AS HUGEINT)":
            window_shifted_coordinate(rewrite_field(positions,m,"d"),endpoint.delta);
        if(endpoint.range)shifted="coalesce("+shifted+","+(suffix?"CAST("+rewrite_field(last,0,"s")+" AS HUGEINT)+1":"0::HUGEINT")+")";
        const auto target=std::string(suffix?"greatest(":"least(")+shifted+","+
            (suffix?"1::HUGEINT":"CAST("+rewrite_field(last,0,"s")+" AS HUGEINT)")+")";
        std::string request_sql="SELECT ";
        for(size_t i=0;i<m;++i){if(i)request_sql+=',';request_sql+=rewrite_field(positions,i,"d");}
        const auto requested=build_rewrite_query(request_sql+",CASE WHEN "+target+" BETWEEN 1 AND "+
            rewrite_field(last,0,"s")+" THEN CAST("+target+" AS BIGINT) ELSE NULL::BIGINT END AS target FROM "+
            rewrite_scan(positions,"d")+" CROSS JOIN "+rewrite_scan(last,"s"),{positions,last},draft,path);
        // Empty frames must use the native aggregate's empty-input result:
        // COUNT is zero while SUM/MIN/etc. may be NULL. Never infer it by name.
        const auto empty_values=window_empty_aggregate_values(op,*selection.aggregate,data,draft,path);
        auto original=range_input(0,requested,draft),results=range_input(1,values,draft),zero=range_input(2,empty_values,draft);
        sql="SELECT ";
        for(size_t i=0;i<m;++i){if(i)sql+=',';sql+=rewrite_field(original,i,"d");}
        for(size_t i=0;i<n;++i)sql+=",CASE WHEN "+rewrite_field(results,0,"v")+" IS NULL THEN "+
            rewrite_field(zero,i,"z")+" ELSE "+rewrite_field(results,i+1,"v")+" END";
        const auto output=build_rewrite_query(sql+" FROM "+rewrite_scan(original,"d")+" LEFT JOIN "+
            rewrite_scan(results,"v")+" ON "+rewrite_field(original,m,"d")+"="+rewrite_field(results,0,"v")+
            " CROSS JOIN "+rewrite_scan(zero,"z"),{original,results,zero},draft,path);
        semantic_order[output]={};return output;
    }
    auto original=range_input(0,numbered,draft),results=range_input(1,values,draft);sql="SELECT ";
    for(size_t i=0;i<m;++i){if(i)sql+=',';sql+=rewrite_field(original,i,"d");}
    for(size_t i=0;i<n;++i)sql+=","+rewrite_field(results,i+1,"v");
    const auto output=build_rewrite_query(sql+" FROM "+rewrite_scan(original,"d")+" JOIN "+rewrite_scan(results,"v")+
        " ON "+rewrite_field(original,m,"d")+"="+rewrite_field(results,0,"v"),{original,results},draft,path);
    semantic_order[output]={};return output;
}

} // namespace lemo
