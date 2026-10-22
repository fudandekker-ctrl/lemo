#include "bound_aggregation.hpp"
#include "graph_builder.hpp"
#include "cspark/plan/bound_semantics.hpp"

namespace cspark {
using namespace typed_lowering;
namespace {
LocalAggregateKind function(BoundAggregateFunction f) {
    switch(f) {
    case BoundAggregateFunction::Sum:return LocalAggregateKind::Sum;
    case BoundAggregateFunction::Count:return LocalAggregateKind::Count;
    case BoundAggregateFunction::CountStar:return LocalAggregateKind::CountStar;
    case BoundAggregateFunction::Min:return LocalAggregateKind::Min;
    case BoundAggregateFunction::Max:return LocalAggregateKind::Max;
    }
    throw std::invalid_argument("unknown bound aggregate function");
}
bool count(const PlanAggregate &a) {return a.function==BoundAggregateFunction::Count || a.function==BoundAggregateFunction::CountStar;}
Expression bind_native(const PlanExpression &expression,const Schema &schema) {return local(bind_bound_expression(expression,schema));}
}
DatasetGraph build_bound_compute_graph(const BoundPlan &p,const TableDefinition &source,uint32_t partitions) {
    require(partitions>0 && partitions<=10000,"partition count");
    GraphBuilder builder;
    auto input=builder.source(source,p.source_schema);
    if(p.nodes.size()==3)input=builder.filter(input,bind_native(*p.nodes[1].predicate,p.source_schema));
    auto root=p.nodes.back();
    if(root.kind==BoundNodeKind::Project) {
        LocalPlanNode node;node.kind=LocalNodeKind::Project;
        for(const auto &output:root.outputs){node.schema.push_back(output.field);node.expressions.push_back(bind_native(output.expression,p.source_schema));}
        return builder.finish(builder.unary(input,std::move(node)));
    }
    if(root.kind==BoundNodeKind::Aggregate) {
        const auto output=root.outputs.front();root.kind=BoundNodeKind::AggregateSet;
        root.aggregates={{BoundAggregateFunction::Sum,output.field,output.expression}};
        PlanExpression ref;ref.type=output.field.type;ref.field_id=output.field.id;
        root.outputs={{output.field,ref}};
    }
    LocalPlanNode partial;partial.kind=LocalNodeKind::Aggregate;
    if(root.group) {
        const auto expression=bind_native(root.group->expression,p.source_schema);
        partial.expressions={expression};partial.schema={{1,"__group",expression->type,expression->nullable}};
    }
    for(size_t i=0;i<root.aggregates.size();++i) {
        const auto &aggregate=root.aggregates[i];
        LocalAggregate local_aggregate;local_aggregate.kind=function(aggregate.function);
        if(aggregate.argument)local_aggregate.argument=bind_native(*aggregate.argument,p.source_schema);
        partial.aggregates.push_back(local_aggregate);
        partial.schema.push_back({static_cast<uint32_t>(i+2),"__state"+std::to_string(i),aggregate.field.type,!count(aggregate)});
    }
    input=builder.unary(input,partial);
    const auto intermediate=builder.dataset(input).schema;
    const auto exchange=builder.exchange(input,root.group?ExchangeKind::Hash:ExchangeKind::Gather,root.group?partitions:1,root.group?1:0);
    LocalPlanNode merged;merged.kind=LocalNodeKind::Aggregate;
    Schema result;
    size_t offset=root.group?1:0;
    if(root.group){merged.expressions={column(intermediate[0])};merged.schema.push_back(root.group->field);result.push_back(root.group->field);}
    bool has_count=false;
    for(size_t i=0;i<root.aggregates.size();++i) {
        const auto &aggregate=root.aggregates[i];
        const auto field=count(aggregate)?ColumnField{aggregate.field.id,aggregate.field.name,{TypeKind::Decimal,38,0},true}:aggregate.field;
        merged.schema.push_back(field);result.push_back(aggregate.field);
        merged.aggregates.push_back({count(aggregate)?LocalAggregateKind::Sum:function(aggregate.function),column(intermediate[offset+i])});
        has_count|=count(aggregate);
    }
    input=builder.unary(input,merged,DatasetDependency{input,root.group?DependencyKind::HashExchange:DependencyKind::Gather,0,{},exchange},domain(root.group?partitions:1));
    if(has_count) {
        LocalPlanNode normalized;normalized.kind=LocalNodeKind::Project;normalized.schema=result;
        for(size_t i=0;i<result.size();++i) {
            auto expression=column(merged.schema[i]);
            if(i>=offset && count(root.aggregates[i-offset]))
                expression=cast(coalesce(expression,cast(integer_expression(0),expression->type)),result[i].type);
            normalized.expressions.push_back(expression);
        }
        input=builder.unary(input,std::move(normalized));
    }
    if(root.having)input=builder.filter(input,bind_native(*root.having,result));
    LocalPlanNode projected;projected.kind=LocalNodeKind::Project;
    bool identity=!root.having && root.outputs.size()==result.size();
    for(size_t i=0;i<root.outputs.size();++i) {
        const auto &output=root.outputs[i];projected.schema.push_back(output.field);projected.expressions.push_back(bind_native(output.expression,result));
        identity &= i<result.size() && output.field==result[i] && output.expression.kind==BoundExprKind::Column && output.expression.field_id==result[i].id;
    }
    if(!identity)input=builder.unary(input,std::move(projected));
    return builder.finish(input);
}
} // namespace cspark
