#include "../../legacy_planning_api.hpp"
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
    AggregateQuery query;
    if(root.group)query.groups.push_back({root.group->field,bind_native(root.group->expression,p.source_schema)});
    Schema result;if(root.group)result.push_back(root.group->field);
    for(const auto &aggregate:root.aggregates) {
        std::optional<Expression> argument;if(aggregate.argument)argument=bind_native(*aggregate.argument,p.source_schema);
        query.aggregates.push_back({function(aggregate.function),aggregate.field,argument});result.push_back(aggregate.field);
    }
    if(root.having)query.having=bind_native(*root.having,result);
    for(const auto &output:root.outputs) {query.output_schema.push_back(output.field);query.outputs.push_back(bind_native(output.expression,result));}
    return builder.finish(append_aggregation(builder,input,query,partitions));
}
} // namespace cspark

namespace cspark::typed_lowering {
namespace {
bool count(const AggregateSpec &a) {return a.function==LocalAggregateKind::Count || a.function==LocalAggregateKind::CountStar;}
}
uint32_t append_aggregation(GraphBuilder &builder,uint32_t input,const AggregateQuery &requested,uint32_t partitions,bool already_partitioned) {
    (void)partitions;
    auto query=requested;
    if(!already_partitioned)for(const auto &a:query.aggregates)require(supports_partial_merge({a.function,a.argument}),"aggregate has no scalar partial/merge contract");
    // Check potentially overflowing row expressions before an aggregate can
    // cancel their values or HAVING can discard the resulting group.
    LocalPlanNode arguments;arguments.kind=LocalNodeKind::Project;arguments.schema=builder.dataset(input).schema;
    for(const auto &field:arguments.schema)arguments.expressions.push_back(column(field));
    uint32_t next_field=1;bool calculated=false;
    for(auto &aggregate:query.aggregates)if(aggregate.argument && expression_requires_acceptance(*aggregate.argument)) {
        while(std::any_of(arguments.schema.begin(),arguments.schema.end(),[&](const auto &f){return f.id==next_field;}))++next_field;
        const auto &expression=*aggregate.argument;
        auto name="__cspark_argument_"+std::to_string(next_field);
        while(std::any_of(arguments.schema.begin(),arguments.schema.end(),[&](const auto &f){return f.name==name;}))name+='_';
        ColumnField field{next_field++,name,expression->type,expression->nullable};
        arguments.schema.push_back(field);arguments.expressions.push_back(expression);aggregate.argument=column(field);calculated=true;
    }
    if(calculated)input=builder.unary(input,std::move(arguments));
    Schema result;for(const auto &group:query.groups)result.push_back(group.field);
    for(const auto &aggregate:query.aggregates)result.push_back(aggregate.field);
    if(already_partitioned) {
        LocalPlanNode direct;direct.kind=LocalNodeKind::Aggregate;direct.schema=result;
        for(const auto &group:query.groups)direct.expressions.push_back(group.expression);
        for(const auto &aggregate:query.aggregates)direct.aggregates.push_back({aggregate.function,aggregate.argument});
        input=builder.unary(input,std::move(direct));
    } else {
        LocalPlanNode partial;partial.kind=LocalNodeKind::Aggregate;
        for(size_t i=0;i<query.groups.size();++i){
            const auto &expression=query.groups[i].expression;
            partial.expressions.push_back(expression);
            partial.schema.push_back({static_cast<uint32_t>(i+1),query.groups.size()==1?"__group":"__group"+std::to_string(i),expression->type,expression->nullable});
        }
        for(size_t i=0;i<query.aggregates.size();++i) {
            const auto &aggregate=query.aggregates[i];partial.aggregates.push_back({aggregate.function,aggregate.argument});
            partial.schema.push_back({static_cast<uint32_t>(i+std::max<size_t>(1,query.groups.size())+1),"__state"+std::to_string(i),aggregate.field.type,!count(aggregate)});
        }
        input=builder.unary(input,partial);const auto intermediate=builder.dataset(input).schema;
        uint32_t shuffle_key=query.groups.empty()?0u:intermediate[0].id;
        if(query.groups.size()>1 && intermediate.size()<10000){
            LocalPlanNode keyed;keyed.kind=LocalNodeKind::Project;keyed.schema=intermediate;
            std::vector<Expression> keys;uint32_t id=1;
            for(const auto &f:intermediate){keyed.expressions.push_back(column(f));id=std::max(id,f.id+1);}
            for(size_t i=0;i<query.groups.size();++i)keys.push_back(column(intermediate[i]));
            auto hash=scalar_expression("__cspark_partition_hash",std::move(keys));
            keyed.schema.push_back({id,"__cspark_partition_hash",hash->type,false});keyed.expressions.push_back(hash);
            input=builder.unary(input,std::move(keyed));shuffle_key=id;
        }
        LocalPlanNode merged;merged.kind=LocalNodeKind::Aggregate;
        const size_t offset=query.groups.size();
        for(size_t i=0;i<query.groups.size();++i){merged.expressions.push_back(column(intermediate[i]));merged.schema.push_back(query.groups[i].field);}
        bool has_count=false;
        for(size_t i=0;i<query.aggregates.size();++i) {
            const auto &aggregate=query.aggregates[i];
            const auto field=count(aggregate)?ColumnField{aggregate.field.id,aggregate.field.name,{TypeKind::Decimal,38,0},true}:aggregate.field;
            merged.schema.push_back(field);
            merged.aggregates.push_back({count(aggregate)?LocalAggregateKind::Sum:aggregate.function,column(intermediate[offset+i])});
            has_count|=count(aggregate);
        }
        input=builder.unary(input,merged,DatasetInput{input,0,query.groups.empty()?DataDistribution::Gather:DataDistribution::Hash,shuffle_key});
        if(has_count) {
            LocalPlanNode normalized;normalized.kind=LocalNodeKind::Project;normalized.schema=result;
            for(size_t i=0;i<result.size();++i) {
                auto expression=column(merged.schema[i]);
                if(i>=offset && count(query.aggregates[i-offset]))
                    expression=cast(coalesce(expression,cast(integer_expression(0),expression->type)),result[i].type);
                normalized.expressions.push_back(expression);
            }
            input=builder.unary(input,std::move(normalized));
        }
    }
    if(query.having)input=builder.filter(input,query.having);
    bool identity=!query.having && query.output_schema==result;
    for(size_t i=0;i<query.outputs.size();++i) identity &= i<result.size() && query.outputs[i]->kind==ExpressionKind::Column && query.outputs[i]->column_id==result[i].id;
    if(!identity) {
        LocalPlanNode projected;projected.kind=LocalNodeKind::Project;projected.schema=query.output_schema;projected.expressions=query.outputs;
        input=builder.unary(input,std::move(projected));
    }
    return input;
}
} // namespace cspark::typed_lowering
