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
d::unique_ptr<d::LogicalAggregate> NativePlanningSession::Impl::select_global_aggregate_window(const d::LogicalOperator &op) {
    if (!state_aggregates || op.type != d::LogicalOperatorType::LOGICAL_WINDOW ||
        op.children.size() != 1 || op.expressions.empty()) return {};
    for (const auto &expression : op.expressions) {
        if (expression->GetExpressionClass() != d::ExpressionClass::BOUND_WINDOW) return {};
        const auto &window = expression->Cast<d::BoundWindowExpression>();
        const bool whole_end=window.WindowEnd()==d::WindowBoundary::UNBOUNDED_FOLLOWING ||
            (window.OrderBy().empty() && (window.WindowEnd()==d::WindowBoundary::CURRENT_ROW_RANGE ||
                window.WindowEnd()==d::WindowBoundary::CURRENT_ROW_GROUPS));
        if (!window.AggregateFunction() || window.WindowFunction() || !window.Partitions().empty() ||
            window.WindowStart() != d::WindowBoundary::UNBOUNDED_PRECEDING || !whole_end ||
            window.WindowExclude() != d::WindowExcludeMode::NO_OTHER || window.Distinct() ||
            !window.ArgOrders().empty() || window.IgnoreNulls() ||
            (!window.OrderBy().empty() && window.AggregateFunction()->GetOrderDependent() == d::AggregateOrderDependent::ORDER_DEPENDENT)) return {};
        for(const auto &key:window.OrderBy())
            if(key.expression->CanThrow() || key.expression->IsVolatile() || !key.expression->IsConsistent())return {};
        for (const auto &argument : window.GetChildren())
            if (argument->CanThrow() || argument->IsVolatile() || !argument->IsConsistent()) return {};
        if (window.Filter() && (window.Filter()->CanThrow() || window.Filter()->IsVolatile() ||
            !window.Filter()->IsConsistent())) return {};
    }
    d::unique_ptr<d::LogicalAggregate> aggregate;
    connection->context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection->context);
        d::vector<d::unique_ptr<d::Expression>> calls;
        for (const auto &expression : op.expressions) {
            const auto &window = expression->Cast<d::BoundWindowExpression>();
            d::vector<d::unique_ptr<d::Expression>> arguments;
            for (const auto &argument : window.GetChildren()) arguments.push_back(argument->Copy());
            calls.push_back(d::make_uniq<d::BoundAggregateExpression>(*window.AggregateFunction(),
                std::move(arguments),window.Filter() ? window.Filter()->Copy() : nullptr,
                window.BindInfo() ? window.BindInfo()->Copy() : nullptr,d::AggregateType::NON_DISTINCT));
        }
        aggregate = d::make_uniq<d::LogicalAggregate>(binder->GenerateTableIndex(),binder->GenerateTableIndex(),std::move(calls));
        aggregate->children.push_back(op.children[0]->Copy(*connection->context));
        aggregate->ResolveOperatorTypes();
    });
    if (!native_physical::state_aggregate_eligible(*aggregate)) return {};
    const auto width = op.children[0]->types.size();
    require(aggregate->types.size() == op.expressions.size(),"global aggregate Window result width differs");
    for (size_t i = 0; i < aggregate->types.size(); ++i)
        require(aggregate->types[i].EqualsIncludingCollation(op.types[width+i]),
            "global aggregate Window changed its native result type");
    return aggregate;
}

p::OutputRef NativePlanningSession::Impl::build_global_aggregate_window(d::LogicalOperator &op, d::LogicalAggregate &aggregate,
        p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
    auto child_path = path; child_path.push_back(0);
    const auto data = build(*op.children[0],draft,std::move(child_path));
    auto context = aggregate_build_context();
    const auto scalar = native_physical::build_aggregate_state_phases(context, aggregate, draft, path, data);
    // Both branches reference this one evaluated producer, including volatile
    // input projections. Pure proxies prevent reinterpreting it as new work.
    const auto left = range_input(0,data,draft), right = range_input(1,scalar,draft);
    auto left_query = connection->TableFunction(native_source_function(left.proxy.port))->GetQueryNode();
    auto right_query = connection->TableFunction(native_source_function(right.proxy.port))->GetQueryNode();
    d::unique_ptr<d::LogicalOperator> cross;
    d::TableIndex projection_index;
    connection->context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection->context);
        auto left_binder = d::Binder::CreateBinder(*connection->context,binder.get());
        auto right_binder = d::Binder::CreateBinder(*connection->context,binder.get());
        auto a = left_binder->Bind(*left_query), b = right_binder->Bind(*right_query);
        cross = d::LogicalCrossProduct::Create(std::move(a.plan),std::move(b.plan));
        cross->ResolveOperatorTypes(); projection_index = binder->GenerateTableIndex();
    });
    const auto joined = extended(*cross,{data,scalar},draft,path);
    d::unique_ptr<d::LogicalOperator> projection;
    connection->context->RunFunctionInTransaction([&] {
        const auto bindings = cross->GetColumnBindings();
        d::vector<d::unique_ptr<d::Expression>> fields;
        for (size_t i = 0; i < op.types.size(); ++i)
            fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(op.types[i],bindings.at(i)));
        projection = d::make_uniq<d::LogicalProjection>(projection_index,std::move(fields));
        projection->children.push_back(cross->Copy(*connection->context)); projection->ResolveOperatorTypes();
    });
    const auto result = local(*projection,joined,draft,path);
    semantic_order[result] = {}; // Window ORDER BY does not promise result ordering.
    return result;
}

std::optional<NativePlanningSession::Impl::GlobalRankSelection> NativePlanningSession::Impl::select_global_rank_window(const d::LogicalOperator &op) const {
    if(op.children.size()!=1 || op.expressions.empty() || op.children[0]->types.empty() ||
        op.children[0]->types.size()>9996 || op.types.size()>10000)return {};
    std::vector<NativeRankFunction> functions;
    const d::BoundWindowExpression *first=nullptr;
    for(const auto &e:op.expressions) {
        if(e->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=e->Cast<d::BoundWindowExpression>();
        if(!w.WindowFunction() || w.AggregateFunction() || !w.Partitions().empty() || w.Filter() ||
            w.Distinct() || w.IgnoreNulls() || !w.ArgOrders().empty() ||
            ((w.StartExpr() && (w.StartExpr()->CanThrow() || w.StartExpr()->IsVolatile() || !w.StartExpr()->IsConsistent())) ||
             (w.EndExpr() && (w.EndExpr()->CanThrow() || w.EndExpr()->IsVolatile() || !w.EndExpr()->IsConsistent()))))return {};
        NativeRankFunction f;std::string name;
        switch(w.WindowFunction()->window_enum) {
        case d::ExpressionType::WINDOW_ROW_NUMBER:f.kind=NativeRankKind::RowNumber;name="row_number";break;
        case d::ExpressionType::WINDOW_RANK:f.kind=NativeRankKind::Rank;name="rank";break;
        case d::ExpressionType::WINDOW_RANK_DENSE:f.kind=NativeRankKind::DenseRank;name="dense_rank";break;
        case d::ExpressionType::WINDOW_PERCENT_RANK:f.kind=NativeRankKind::PercentRank;name="percent_rank";break;
        case d::ExpressionType::WINDOW_CUME_DIST:f.kind=NativeRankKind::CumeDist;name="cume_dist";break;
        case d::ExpressionType::WINDOW_NTILE:f.kind=NativeRankKind::Ntile;name="ntile";break;
        default:return {};
        }
        if(w.WindowFunction()->GetName().GetIdentifierName()!=name)return {};
        if(w.GetReturnType()!=((f.kind==NativeRankKind::PercentRank || f.kind==NativeRankKind::CumeDist)?d::LogicalType::DOUBLE:d::LogicalType::BIGINT))return {};
        if(f.kind==NativeRankKind::Ntile) {
            if(w.GetChildren().size()!=1 || w.GetChildren()[0]->GetExpressionClass()!=d::ExpressionClass::BOUND_CONSTANT)return {};
            const auto &v=w.GetChildren()[0]->Cast<d::BoundConstantExpression>().GetValue();
            if(v.IsNull() || v.type()!=d::LogicalType::BIGINT || v.GetValue<int64_t>()<=0)return {};
            f.tiles=uint64_t(v.GetValue<int64_t>());
        } else if(!w.GetChildren().empty())return {};
        if(first) {
            if(first->OrderBy().size()!=w.OrderBy().size())return {};
            for(size_t i=0;i<w.OrderBy().size();++i)if(!first->OrderBy()[i].Equals(w.OrderBy()[i]))return {};
        } else first=&w;
        functions.push_back(f);
    }
    for(const auto &key:first->OrderBy())if(key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    if(!first->OrderBy().empty() && (!range_sort || !native_range_type(first->OrderBy()[0].expression->GetReturnType())))return {};
    return GlobalRankSelection{first, std::move(functions)};
}

p::OutputRef NativePlanningSession::Impl::build_global_rank_window(d::LogicalOperator &op, const GlobalRankSelection &selection,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    const auto &window = *selection.window;
    auto child_path=path;child_path.push_back(0);auto data=build(*op.children[0],draft,std::move(child_path));
    // The specialized global path must consume the same proven local candidates
    // as an ordinary Window, before exchanging and assigning global ranks.
    const auto candidate=window_limits.find(&op);
    if(candidate!=window_limits.end())data=window_candidates(op,data,draft,path,candidate->second);
    if(!window.OrderBy().empty()) {
        d::unique_ptr<d::LogicalOperator> ordered;
        connection->context->RunFunctionInTransaction([&]{
            d::vector<d::BoundOrderByNode> keys;for(const auto &key:window.OrderBy())keys.push_back(key.Copy());
            ordered=d::make_uniq<d::LogicalOrder>(std::move(keys));ordered->children.push_back(op.children[0]->Copy(*connection->context));ordered->ResolveOperatorTypes();
        });
        const auto ranged=build_range_sort(*ordered,draft,path,data);
        require(bool(ranged),"eligible GlobalRank lost Range sorting");data=*ranged;
    }
    const auto source_columns=draft.plan().output(data).columns;
    const auto m=static_cast<uint32_t>(source_columns.size());
    p::SortKeys order;
    for(const auto &key:window.OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
        key.type==d::OrderType::DESCENDING,key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    const auto hidden=[&](p::Columns cols,size_t count,const char *prefix){
        for(size_t i=0;i<count;++i)cols.push_back({allocate_id<p::ValueId>(next_value),std::string(prefix)+std::to_string(i),d::LogicalType::BIGINT,false,p::ValueRole::Business,comparison(d::LogicalType::BIGINT)});
        return cols;
    };
    const auto phase=[&](p::GlobalRankPhase role,const std::vector<p::OutputRef> &parents,p::Columns cols) {
        auto description=range_description(parents,std::move(cols),draft,true);
        description.logical.reason="proven distributed global ranking phase";
        description.inputs[0].domain=role==p::GlobalRankPhase::Prefix?p::ConsumptionDomain::Complete:p::ConsumptionDomain::PerPartition;
        if(role==p::GlobalRankPhase::Apply){description.inputs[1].kind=p::InputKind::Metadata;description.inputs[1].domain=p::ConsumptionDomain::ReplicatedBuild;}
        p::GlobalRankSpec spec;spec.role=role;spec.computation=description.regions[0];spec.data_columns=m;
        // Metadata phases retain ordering identity without claiming metadata uses those slots.
        if(role!=p::GlobalRankPhase::Prefix)spec.order=remap_order(order,parents[0],draft.plan().output(parents[0]).columns);
        NativeRankContract contract;contract.role=static_cast<NativeRankRole>(role);contract.data_columns=m;
        if(role!=p::GlobalRankPhase::Prefix)for(const auto &key:spec.order){contract.keys.push_back({key.value.ordinal,key.descending,key.nulls_first});contract.key_types.push_back(key.comparison.domain);}
        for(const auto &f:selection.functions){spec.functions.push_back({unsigned(f.kind),f.tiles});contract.functions.push_back(f);}
        std::vector<NativeRegionInput> inputs;std::vector<NativeFragmentSource> sources;
        for(size_t i=0;i<parents.size();++i){inputs.push_back(range_input(uint32_t(i),parents[i],draft));sources.push_back(inputs.back().proxy);}
        contract.data_port=sources[0].port;if(role==p::GlobalRankPhase::Apply)contract.metadata_port=sources[1].port;
        auto body=native_rank_plan(*connection,contract,sources);const auto bindings=body.root->GetColumnBindings();
        remember_range(description,std::move(body),std::move(inputs),role==p::GlobalRankPhase::Apply?op.GetColumnBindings():bindings);
        const p::OutputRef result{description.id,0};auto node=std::make_unique<p::GlobalRankNode>(description,std::move(spec));freeze_computation(*node);draft.add_node(std::move(node));return result;
    };
    const auto local=phase(p::GlobalRankPhase::Local,{data},hidden(source_columns,4,"__rank_local_"));
    const auto count=phase(p::GlobalRankPhase::Count,{local},hidden({},3,"__rank_count_"));
    const auto prefix=phase(p::GlobalRankPhase::Prefix,{count},hidden({},4,"__rank_prefix_"));
    auto output=source_columns;
    for(size_t i=m;i<op.types.size();++i)output.push_back({allocate_id<p::ValueId>(next_value),"__rank_result_"+std::to_string(i),op.types[i],false,p::ValueRole::Business,comparison(op.types[i])});
    const auto result=phase(p::GlobalRankPhase::Apply,{local,prefix},std::move(output));
    semantic_order[result]={};return result;
}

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

const d::BoundWindowExpression *NativePlanningSession::Impl::select_global_dynamic_ntile(const d::LogicalOperator &op) const {
    if(!range_sort || buckets<=1 || op.children.size()!=1 || op.expressions.empty() ||
        op.children[0]->types.empty() || op.types.size()>9900)return {};
    const auto demand=evaluation.outputs.find(&op);
    const bool complete=demand!=evaluation.outputs.end() &&
        demand->second.kind==native_query_detail::DemandKind::Complete &&
        !demand->second.finite_origin && !demand->second.may_skip;
    // NTILE itself can fail on a later row even when its argument is a safe
    // column reference. Do not validate an unconsumed suffix ahead of LIMIT.
    if(!complete)return {};
    const d::BoundWindowExpression *first=nullptr;
    for(const auto &expression:op.expressions) {
        if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)return {};
        const auto &w=expression->Cast<d::BoundWindowExpression>();
        if(!w.WindowFunction() || w.WindowFunction()->window_enum!=d::ExpressionType::WINDOW_NTILE ||
            w.WindowFunction()->GetName().GetIdentifierName()!="ntile" || w.AggregateFunction() ||
            !w.Partitions().empty() || w.Filter() || w.Distinct() || w.IgnoreNulls() || !w.ArgOrders().empty() ||
            w.WindowExclude()!=d::WindowExcludeMode::NO_OTHER || w.StartExpr() || w.EndExpr() ||
            w.GetChildren().size()!=1 || w.GetChildren()[0]->GetReturnType()!=d::LogicalType::BIGINT ||
            w.GetReturnType()!=d::LogicalType::BIGINT)return {};
        const auto &arg=*w.GetChildren()[0];
        // A throwing parameter may move only inside a proven complete output
        // domain. Its native expression is still evaluated once on that input;
        // unknown/finite consumers retain the existing closed evaluation path.
        if(arg.IsVolatile() || !arg.IsConsistent())return {};
        if(first && !same_window_spec(*first,w))return {};first=&w;
    }
    for(const auto &key:first->OrderBy())if(!native_range_type(key.expression->GetReturnType()) ||
        key.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
        key.expression->Cast<d::BoundColumnRefExpression>().Depth() ||
        (key.type!=d::OrderType::ASCENDING && key.type!=d::OrderType::DESCENDING) ||
        (key.null_order!=d::OrderByNullType::NULLS_FIRST && key.null_order!=d::OrderByNullType::NULLS_LAST))return {};
    return first;
}

p::OutputRef NativePlanningSession::Impl::build_global_dynamic_ntile(d::LogicalOperator &op, const d::BoundWindowExpression &selected,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    auto child_path=path;child_path.push_back(0);const auto data=build(*op.children[0],draft,std::move(child_path));
    p::SortKeys order;
    for(const auto &key:selected.OrderBy())order.push_back({value_ref(*key.expression,*op.children[0],data,draft),
        key.type==d::OrderType::DESCENDING,key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
    const auto m=op.children[0]->types.size();auto numbered=rewrite_row_numbers(data,order,false,draft,path);
    auto input=range_input(0,numbered,draft);
    const auto total=build_rewrite_query("SELECT max("+rewrite_field(input,m,"d")+") AS n FROM "+rewrite_scan(input,"d"),{input},draft,path);
    for(const auto &expression:op.expressions) {
        const auto &w=expression->Cast<d::BoundWindowExpression>();const auto width=draft.plan().output(numbered).columns.size();
        d::vector<d::unique_ptr<d::Expression>> args;args.push_back(w.GetChildren()[0]->Copy());
        const auto values=append_rewrite_values(numbered,op.children[0]->GetColumnBindings(),std::move(args),draft,path);
        auto source=range_input(0,values,draft);
        auto body=bind_rewrite_query("SELECT * FROM "+rewrite_scan(source,"d"));
        // Let the original native NTILE validate each row's already evaluated
        // argument in a singleton logical partition. It preserves NULL and the
        // native error for n<=0 without introducing a custom scalar guard.
        connection->context->RunFunctionInTransaction([&] {
            const auto bindings=body.root->GetColumnBindings();
            auto window=d::make_uniq<d::LogicalWindow>(rewrite_table_index(*body.root));
            auto copy=w.Copy();auto &guard=copy->Cast<d::BoundWindowExpression>();
            guard.GetChildrenMutable()[0]=d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[width]);
            guard.PartitionsMutable().push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings[m]));
            guard.OrderByMutable().clear();window->expressions.push_back(std::move(copy));
            window->children.push_back(std::move(body.root));window->ResolveOperatorTypes();body.root=std::move(window);
        });
        const auto guarded=build_rewrite(std::move(body),{source},draft,path);
        auto a=range_input(0,guarded,draft),t=range_input(1,total,draft);
        const auto tiles="CAST("+rewrite_field(a,width,"a")+" AS HUGEINT)",count="CAST("+rewrite_field(t,0,"t")+" AS HUGEINT)";
        const auto row="CAST("+rewrite_field(a,m,"a")+" AS HUGEINT)",quotient="("+count+"//"+tiles+")",remainder="("+count+"%"+tiles+")";
        const auto boundary="(("+quotient+"+1)*"+remainder+")";
        const auto value="CASE WHEN "+rewrite_field(a,width+1,"a")+" IS NULL THEN NULL::BIGINT ELSE CAST(CASE WHEN "+tiles+">="+count+
            " THEN "+row+" WHEN "+row+"<="+boundary+" THEN (("+row+"-1)//("+quotient+"+1))+1 ELSE (("+
            row+"-"+boundary+"-1)//"+quotient+")+"+remainder+"+1 END AS BIGINT) END";
        std::string sql="SELECT ";for(size_t i=0;i<width;++i){if(i)sql+=',';sql+=rewrite_field(a,i,"a");}
        numbered=build_rewrite_query(sql+","+value+" AS value FROM "+rewrite_scan(a,"a")+" CROSS JOIN "+rewrite_scan(t,"t"),{a,t},draft,path);
    }
    auto result=range_input(0,numbered,draft);std::string sql="SELECT ";
    for(size_t i=0;i<m;++i){if(i)sql+=',';sql+=rewrite_field(result,i,"d");}
    for(size_t i=0;i<op.expressions.size();++i)sql+=","+rewrite_field(result,m+1+i,"d");
    const auto output=build_rewrite_query(sql+" FROM "+rewrite_scan(result,"d"),{result},draft,path);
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
