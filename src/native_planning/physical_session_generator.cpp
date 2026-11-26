#include "physical_session_internal.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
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
void NativePlanningSession::Impl::split_constant_generators(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder) {
    for (auto &child : op->children) split_constant_generators(child,binder);
    using K=d::LogicalOperatorType;
    if (buckets<=1 || op->type!=K::LOGICAL_GET || !native_generator_graph(*op)) return;
    auto &get=op->Cast<d::LogicalGet>();
    if (!get.projected_input.empty() || get.children.size()!=1 ||
        get.children.front()->type!=K::LOGICAL_PROJECTION) return;
    const auto &seed=get.children.front()->Cast<d::LogicalProjection>();
    if (seed.children.size()!=1 || seed.expressions.size()!=3) return;
    size_t branch_nodes=4;
    auto *one_row=seed.children.front().get();
    while (one_row->type==K::LOGICAL_PROJECTION && one_row->children.size()==1) {
        for (const auto &expression : one_row->expressions)
            if (expression->GetExpressionClass()!=d::ExpressionClass::BOUND_CONSTANT) return;
        ++branch_nodes; one_row=one_row->children.front().get();
    }
    if (one_row->type!=K::LOGICAL_DUMMY_SCAN) return;
    for (size_t i=0;i<get.projection_ids.size();++i)
        if (get.projection_ids[i].GetIndex()!=i || get.projection_ids.size()!=get.GetColumnIds().size()) return;
    int64_t values[3];
    for (size_t i=0;i<3;++i) {
        const auto &expression=*seed.expressions[i];
        if (expression.GetExpressionClass()!=d::ExpressionClass::BOUND_CONSTANT || expression.GetReturnType()!=d::LogicalType::BIGINT) return;
        const auto &value=expression.Cast<d::BoundConstantExpression>().GetValue();
        if (value.IsNull()) return;
        values[i]=value.GetValue<int64_t>();
    }
    const int64_t start=values[0], end=values[1], step=values[2];
    // Leave NULL/zero/empty behavior to the existing native implementation.
    if (!step || (step>0 && start>end) || (step<0 && start<end)) return;
    const d::hugeint_t first=start, last=end, increment=step;
    const auto cardinality=(last-first)/increment+d::hugeint_t(1);
    int64_t count;
    if (!d::Hugeint::TryCast<int64_t>(cardinality,count) || count<=1) return;
    // Bound static branch expansion by the existing 128-proxy compilation budget.
    const uint32_t parts=static_cast<uint32_t>(std::min<int64_t>(count,
        std::min<size_t>(std::min<uint32_t>(buckets,16),1+(generator_split_budget>=3?(generator_split_budget-3)/branch_nodes:0))));
    if (parts<=1) return;
    const auto original_bindings=get.GetColumnBindings();
    for (size_t i=0;i<original_bindings.size();++i)
        if (original_bindings[i]!=d::ColumnBinding(get.table_index,d::ProjectionIndex(i))) return;
    generator_split_budget-=(parts-1)*branch_nodes+3;
    const auto original_types=op->types;
    d::vector<d::unique_ptr<d::LogicalOperator>> branches;
    int64_t consumed=0;
    for (uint32_t part=0;part<parts;++part) {
        const auto length=count/parts+(part<static_cast<uint64_t>(count%parts));
        auto branch=op->Copy(*connection->context);
        auto &series=branch->Cast<d::LogicalGet>(); series.table_index=binder.GenerateTableIndex();
        auto &input=series.children.front()->Cast<d::LogicalProjection>(); input.table_index=binder.GenerateTableIndex();
        auto *one=input.children.front().get();
        while (one->type==K::LOGICAL_PROJECTION) {
            one->Cast<d::LogicalProjection>().table_index=binder.GenerateTableIndex(); one=one->children.front().get();
        }
        one->Cast<d::LogicalDummyScan>().table_index=binder.GenerateTableIndex();
        const auto low=d::Hugeint::Cast<int64_t>(first+increment*d::hugeint_t(consumed));
        const auto high=d::Hugeint::Cast<int64_t>(first+increment*d::hugeint_t(consumed+length-1));
        input.expressions[0]=d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(low));
        input.expressions[1]=d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(high));
        branch->ResolveOperatorTypes();
        const auto bindings=branch->GetColumnBindings();
        d::vector<d::unique_ptr<d::Expression>> fields;
        for (size_t i=0;i<bindings.size();++i) {
            d::unique_ptr<d::Expression> value=d::make_uniq<d::BoundColumnRefExpression>(branch->types[i],bindings[i]);
            if (get.ordinality_idx.IsValid() && get.GetColumnIds()[i].GetPrimaryIndex()==get.ordinality_idx.GetIndex()) {
                auto &entry=d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection->context,
                    d::QualifiedName("system","main",d::Identifier("+")));
                d::vector<d::unique_ptr<d::Expression>> arguments; arguments.push_back(std::move(value));
                arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(consumed)));
                d::FunctionBinder functions(*connection->context); d::ErrorData error;
                value=functions.BindScalarFunction(entry,std::move(arguments),error,false,&binder);
                if (!value) error.Throw();
            }
            fields.push_back(std::move(value));
        }
        auto project=d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(fields));
        project->children.push_back(std::move(branch)); branches.push_back(std::move(project));
        consumed+=length;
    }
    require(consumed==count,"constant Generator slices do not cover the original domain");
    const auto union_index=binder.GenerateTableIndex();
    auto combined=d::make_uniq<d::LogicalSetOperation>(union_index,original_types.size(),std::move(branches),K::LOGICAL_UNION,true);
    combined->ResolveOperatorTypes();
    d::vector<d::unique_ptr<d::Expression>> fields;
    for (size_t i=0;i<original_types.size();++i)
        fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(original_types[i],d::ColumnBinding(union_index,d::ProjectionIndex(i))));
    auto restore=d::make_uniq<d::LogicalProjection>(get.table_index,std::move(fields));
    restore->children.push_back(std::move(combined)); restore->ResolveOperatorTypes();
    require(restore->types==original_types && restore->GetColumnBindings()==original_bindings,
        "constant Generator slicing changed output identity/types");
    op=std::move(restore);
}

std::optional<NativePlanningSession::Impl::GeneratorSliceSelection> NativePlanningSession::Impl::select_seeded_generator_slices(d::LogicalOperator &op) const {
    if(building_generator_slices || !global_windows || buckets<=1 || op.children.size()!=1)return {};
    auto &get=op.Cast<d::LogicalGet>();
    // A descendant Generator must not qualify a different table function at
    // this root. The existing non-NULL proof verifies the exact builtin Get.
    if(!native_generator_output_nonnull(op,0))return {};
    // Splitting each series across branches changes a sorted seed stream into
    // branch-major order. Keep the native per-seed streaming path whenever a
    // row-preserving seed chain carries an explicit Order/TopN; this also
    // retains finite-demand behavior instead of sorting expanded rows again.
    const auto ordered_seed=[](const auto &self,const d::LogicalOperator &node)->bool {
        if(node.type==d::LogicalOperatorType::LOGICAL_ORDER_BY || node.type==d::LogicalOperatorType::LOGICAL_TOP_N)return true;
        return (node.type==d::LogicalOperatorType::LOGICAL_PROJECTION || node.type==d::LogicalOperatorType::LOGICAL_FILTER ||
            node.type==d::LogicalOperatorType::LOGICAL_LIMIT) && node.children.size()==1 && self(self,*node.children[0]);
    };
    if(ordered_seed(ordered_seed,*get.children[0]))return {};
    // Static constant intervals were already split before physical selection.
    // Do not multiply those branches again (or recompute their ordinality).
    const auto *seed=get.children[0].get();
    while(seed->type==d::LogicalOperatorType::LOGICAL_PROJECTION && seed->children.size()==1) {
        bool constants=true;for(const auto &e:seed->expressions)
            constants &= e->GetExpressionClass()==d::ExpressionClass::BOUND_CONSTANT;
        if(!constants)break;seed=seed->children[0].get();
    }
    if(seed->type==d::LogicalOperatorType::LOGICAL_DUMMY_SCAN)return {};
    if(!get.projection_ids.empty() || get.GetColumnIds().size()!=get.returned_types.size() ||
        get.children[0]->types.size()!=3+get.projected_input.size())return {};
    for(size_t i=0;i<get.GetColumnIds().size();++i)
        if(get.GetColumnIds()[i].GetPrimaryIndex()!=i)return {};
    for(size_t i=0;i<get.projected_input.size();++i)if(get.projected_input[i]!=i+3)return {};
    return GeneratorSliceSelection{std::min<uint32_t>(buckets,8),
        get.ordinality_idx.IsValid() && get.projected_input.empty()};
}

p::OutputRef NativePlanningSession::Impl::build_seeded_generator_slices(d::LogicalOperator &op, GeneratorSliceSelection selection,
        p::DraftPhysicalPlan &draft,const std::vector<uint32_t> &path) {
    const auto [parts, global_ordinal] = selection;
    auto &get=op.Cast<d::LogicalGet>();
    struct Guard {bool &value;explicit Guard(bool &v):value(v){value=true;}~Guard(){value=false;}} guard(building_generator_slices);
    auto child_path=path;child_path.push_back(0);
    const auto data=build(*op.children[0],draft,std::move(child_path));
    const auto width=op.children[0]->types.size();
    auto seeds=data;
    if(global_ordinal)seeds=rewrite_row_numbers(data,semantic_order[data],false,draft,path);
    std::vector<p::OutputRef> branches;
    for(uint32_t part=0;part<parts;++part) {
        auto source=range_input(0,seeds,draft);
        const auto a=rewrite_field(source,0,"s"),z=rewrite_field(source,1,"s"),step=rewrite_field(source,2,"s");
        const std::string ah="CAST("+a+" AS HUGEINT)",zh="CAST("+z+" AS HUGEINT)",dh="CAST("+step+" AS HUGEINT)";
        // Wide position arithmetic handles both directions and extreme BIGINT
        // endpoints. Invalid native parameters are evaluated once, by slice 0.
        const auto valid="("+a+" IS NOT NULL AND "+z+" IS NOT NULL AND "+step+" IS NOT NULL AND "+step+"<>0 AND (("+
            step+">0 AND "+a+"<="+z+") OR ("+step+"<0 AND "+a+">="+z+")))";
        const auto n="(CASE WHEN "+valid+" THEN ("+zh+"-"+ah+")//NULLIF("+dh+",0)+1 ELSE 0 END)";
        const auto base="("+n+"//"+std::to_string(parts)+")",rest="("+n+"%"+std::to_string(parts)+")";
        const auto offset="("+base+"*"+std::to_string(part)+"+least("+rest+","+std::to_string(part)+"))";
        const auto length="("+base+"+CASE WHEN "+std::to_string(part)+"<"+rest+" THEN 1 ELSE 0 END)";
        // Keep the original native overflow behavior for domains whose single
        // ordinality cannot be represented by the existing BIGINT contract.
        const auto split="("+valid+" AND "+n+"<=9223372036854775807)";
        const auto parameter=[&](const std::string &original,const std::string &position) {
            return "CASE WHEN "+split+" THEN CASE WHEN "+length+">0 THEN CAST("+ah+"+"+dh+"*"+position+
                " AS BIGINT) ELSE NULL::BIGINT END ELSE "+(part==0?original:"NULL::BIGINT")+" END";
        };
        std::string sql="SELECT "+parameter(a,offset)+" AS a,"+parameter(z,"("+offset+"+"+length+"-1)")+" AS z,"+step+" AS step";
        for(size_t i=0;i<get.projected_input.size();++i)sql+=","+rewrite_field(source,i+3,"s")+" AS p"+std::to_string(i);
        sql+=","+(global_ordinal?rewrite_field(source,width,"s"):"0::BIGINT")+" AS seed_id,CAST(CASE WHEN "+split+" THEN "+offset+" ELSE 0 END AS BIGINT) AS consumed";
        auto body=bind_rewrite_query(sql+" FROM "+rewrite_scan(source,"s"));
        connection->context->RunFunctionInTransaction([&] {
            auto series=op.Copy(*connection->context);
            auto &s=series->Cast<d::LogicalGet>();s.table_index=rewrite_table_index(*body.root);
            s.projected_input.clear();for(size_t i=3;i<body.root->types.size();++i)s.projected_input.push_back(i);
            s.children.clear();s.children.push_back(std::move(body.root));s.ResolveOperatorTypes();body.root=std::move(series);
        });
        auto branch=build_rewrite(std::move(body),{source},draft,path);
        if(get.ordinality_idx.IsValid()) {
            auto result=range_input(0,branch,draft);sql="SELECT ";
            for(size_t i=0;i<op.types.size();++i){if(i)sql+=',';sql+=rewrite_field(result,i,"g");
                if(i==get.ordinality_idx.GetIndex())sql+="+"+rewrite_field(result,op.types.size()+1,"g");
                sql+=" AS c"+std::to_string(i);}
            if(global_ordinal)sql+=","+rewrite_field(result,op.types.size(),"g")+" AS seed_id";
            branch=build_rewrite_query(sql+" FROM "+rewrite_scan(result,"g"),{result},draft,path);
        } else {
            auto result=range_input(0,branch,draft);sql="SELECT ";
            for(size_t i=0;i<op.types.size();++i){if(i)sql+=',';sql+=rewrite_field(result,i,"g");}
            branch=build_rewrite_query(sql+" FROM "+rewrite_scan(result,"g"),{result},draft,path);
        }
        branches.push_back(branch);
    }
    auto description=range_description(branches,draft.plan().output(branches[0]).columns,draft,false);
    description.regions.clear();const p::OutputRef united{description.id,0};
    draft.add_node(std::make_unique<p::UnionAllNode>(std::move(description),p::UnionAllSpec{}));
    auto result=united;
    if(global_ordinal) {
        const auto &columns=draft.plan().output(united).columns;
        const auto key=[&](size_t i){return p::SortKey{{united,static_cast<uint32_t>(i),columns[i].value},false,false,comparison(columns[i].type)};};
        result=rewrite_row_numbers(united,{key(op.types.size()),key(get.ordinality_idx.GetIndex())},false,draft,path);
        auto input=range_input(0,result,draft);std::string sql="SELECT ";
        for(size_t i=0;i<op.types.size();++i){if(i)sql+=',';
            sql+=rewrite_field(input,i==get.ordinality_idx.GetIndex()?op.types.size()+1:i,"g");}
        result=build_rewrite_query(sql+" FROM "+rewrite_scan(input,"g"),{input},draft,path);
    }
    semantic_order[result]={};return result;
}
} // namespace lemo
