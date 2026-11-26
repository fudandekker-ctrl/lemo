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

} // namespace lemo
