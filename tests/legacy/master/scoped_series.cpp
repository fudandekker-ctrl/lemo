#include "../../legacy_planning_api.hpp"
#include "scoped_series.hpp"
#include "series_semantics.hpp"
#include "cspark/plan/bound_subquery.hpp"
#include <algorithm>
#include <set>
#include <stdexcept>
namespace cspark {
namespace {
Expression column(const ColumnField &field,uint32_t side=0) {
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Column,field.type,field.nullable,side,field.id,{},field.name,0,{}});
}
}
BoundPlan lower_bound_project_sets(const BoundPlan &plan) {
    if(!plan.graph || plan.graph->project_sets.empty())return plan;
    auto result=plan;auto &graph=result.graph->operators;uint64_t next=1;
    for(const auto &node:graph.nodes)next=std::max(next,uint64_t(node.id)+1);
    const auto at=[&](uint32_t id)->LocalPlanNode& {
        auto found=std::find_if(graph.nodes.begin(),graph.nodes.end(),[&](const auto &node){return node.id==id;});
        if(found==graph.nodes.end())throw std::invalid_argument("ProjectSet owner/input missing");return *found;
    };
    for(const auto &set:result.graph->project_sets){
        auto owner=at(set.node);
        if(owner.kind!=LocalNodeKind::Project || owner.children.size()!=1)throw std::invalid_argument("ProjectSet owner shape");
        auto seed=owner.children[0];const auto input=at(seed).schema;
        const auto start=fold_bound_series_expression(set.start),end=fold_bound_series_expression(set.end),step=fold_bound_series_expression(set.step);
        const bool zero_step=start->kind!=ExpressionKind::Null && end->kind!=ExpressionKind::Null && step->kind==ExpressionKind::Integer && step->integer==0;
        const uint64_t added=zero_step?4:2;
        if(next>uint64_t(UINT32_MAX)-(added-1) || graph.nodes.size()>10000-added)throw std::invalid_argument("ProjectSet operator budget");
        if(zero_step){
            // PG initializes an SRF only after fetching its first seed tuple.
            // No later seed tuple can be consumed after this guaranteed error.
            LocalPlanNode first;first.id=uint32_t(next++);first.kind=LocalNodeKind::Limit;first.children={seed};first.schema=input;first.limit=1;seed=first.id;graph.nodes.push_back(std::move(first));
        }
        LocalPlanNode generator;generator.id=uint32_t(next++);generator.kind=zero_step?LocalNodeKind::Values:LocalNodeKind::IntegerSeries;
        auto output=set.output_field;output.nullable=false;generator.schema={output};
        if(zero_step)generator.expressions={std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,output.type,false,0,0,{},{},0,{}})};
        else generator.expressions={start,end,step};
        graph.nodes.push_back(std::move(generator));const auto series=graph.nodes.back().id;
        LocalPlanNode cross;cross.id=uint32_t(next++);cross.kind=LocalNodeKind::NestedLoopJoin;cross.children={seed,series};cross.schema=input;
        for(const auto &field:input)cross.expressions.push_back(column(field));
        // Field identity is private to this ProjectSet and cannot capture one
        // of the seed's fields. The frontend reserves it above the seed IDs.
        for(const auto &field:input)if(field.id==output.id)throw std::invalid_argument("ProjectSet generator field collision");
        cross.schema.push_back(output);cross.expressions.push_back(column(output,1));graph.nodes.push_back(std::move(cross));owner.children={graph.nodes.back().id};
        if(zero_step){
            // The predicate is retained even if an outer aggregate does not
            // read the generated value. An empty seed never evaluates it.
            LocalPlanNode initialize;initialize.id=uint32_t(next++);initialize.kind=LocalNodeKind::Filter;initialize.children=owner.children;initialize.schema=at(owner.children[0]).schema;
            auto yes=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},1,{}});
            initialize.predicate=scalar_expression("__cspark_deferred_error",{yes,integer_expression(int64_t(DeferredErrorCode::SeriesZeroStep))});owner.children={initialize.id};graph.nodes.push_back(std::move(initialize));graph.version=std::max<uint32_t>(graph.version,70);
        }
        visit_bound_expressions(owner,[&](Expression &expression){
            std::function<Expression(const Expression &)> replace=[&](const Expression &e)->Expression {
                if(is_bound_marker(e) && e->name=="__cspark_bound_series_value")return column(output);
                auto value=*e;value.children.clear();for(const auto &child:e->children)value.children.push_back(replace(child));return std::make_shared<const BoundExpression>(std::move(value));
            };expression=replace(expression);
        });
        at(set.node)=std::move(owner);
    }
    graph.version=std::max<uint32_t>(graph.version,63);result.graph->project_sets.clear();return result;
}
}
