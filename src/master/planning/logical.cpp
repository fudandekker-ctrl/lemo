#include "cspark/master/planning.hpp"
#include "graph_builder.hpp"
#include <map>
#include <set>

namespace cspark {
using namespace typed_lowering;
namespace {
bool same_column(const Expression &a,const Expression &b) {
    return a && b && a->kind==ExpressionKind::Column && b->kind==ExpressionKind::Column &&
        a->relation_id==b->relation_id && a->column_id==b->column_id;
}
}
DatasetGraph build_logical_graph(const LogicalPlan &logical,uint32_t partitions,JoinStrategy strategy,ScanPlanningOptions scan) {
    validate_logical_plan(logical);
    require(partitions>0 && partitions<=10000,"partition count outside 1..10000");
    require(strategy==JoinStrategy::Shuffle || strategy==JoinStrategy::BroadcastRight || strategy==JoinStrategy::Auto,"invalid Join strategy");
    GraphBuilder builder(scan);
    std::vector<uint32_t> sources;
    for(const auto &relation:logical.relations)sources.push_back(builder.source(relation.definition,relation.definition.schema));
    std::string decision;
    if(strategy==JoinStrategy::Auto) {
        strategy=JoinStrategy::Shuffle;decision="auto: shuffle (no join)";
        if(logical.join_condition) {
            const auto &right=logical.relations[1].definition;
            const auto probes=std::min<uint64_t>(partitions,builder.dataset(sources[0]).logical_partitions.size());
            decision="auto: shuffle (right statistics unavailable)";
            if(right.statistics) {
                const auto &stats=*right.statistics;
                const bool small=stats.data_bytes<=8*1024*1024 && stats.rows<=100000 && probes>0 && stats.data_bytes<=(64*1024*1024)/probes;
                strategy=small?JoinStrategy::BroadcastRight:JoinStrategy::Shuffle;
                decision=std::string("auto: ")+(small?"broadcast-right":"shuffle")+" right_stored_bytes="+std::to_string(stats.data_bytes)+
                    " right_rows="+std::to_string(stats.rows)+" probe_tasks="+std::to_string(probes)+" limits=8388608_bytes,100000_rows,67108864_transfer_bytes";
            }
        }
    }
    require(strategy==JoinStrategy::Shuffle || logical.join_condition,"Broadcast strategy requires Join");
    uint32_t input=sources[0];
    std::map<std::pair<uint32_t,uint32_t>,ColumnField> fields;
    if(logical.join_condition) {
        LocalPlan join;join.inputs={{0,logical.relations[0].definition.schema},{1,logical.relations[1].definition.schema}};
        for(uint32_t side=0;side<2;++side) {LocalPlanNode node;node.id=side;node.input_port=side;node.schema=join.inputs[side].schema;join.nodes.push_back(node);}
        auto direct=[&](const BoundExpression &e) {
            auto relation=std::find_if(logical.relations.begin(),logical.relations.end(),[&](const auto &r){return r.id==e.relation_id;});
            require(relation!=logical.relations.end(),"unknown source relation");
            auto copy=e;copy.relation_id=relation-logical.relations.begin();copy.qualifier.clear();
            return std::make_shared<const BoundExpression>(std::move(copy));
        };
        LocalPlanNode node;node.id=2;node.kind=LocalNodeKind::InnerJoin;node.children={0,1};node.predicate=rewrite(logical.join_condition,direct);
        uint32_t field_id=0;
        for(uint32_t side=0;side<2;++side)for(const auto &field:join.inputs[side].schema) {
            ColumnField output{++field_id,"__r"+std::to_string(logical.relations[side].id)+"_f"+std::to_string(field.id),field.type,field.nullable};
            node.schema.push_back(output);node.expressions.push_back(column(field,side));fields.emplace(std::make_pair(logical.relations[side].id,field.id),output);
        }
        join.nodes.push_back(node);join.outputs={{0,2,true}};
        std::vector<DatasetDependency> dependencies;
        std::vector<uint32_t> children;
        if(strategy==JoinStrategy::BroadcastRight) {
            const auto &parents=builder.dataset(sources[0]).logical_partitions;
            children=domain(std::min<size_t>(partitions,parents.size()));
            DatasetDependency left{sources[0],DependencyKind::Narrow,0,{},0};
            for(auto child:children)left.partition_map.push_back({child,{}});
            for(size_t i=0;i<parents.size();++i)left.partition_map[i%children.size()].parents.push_back(parents[i]);
            dependencies={left,{sources[1],DependencyKind::Broadcast,1,{},builder.exchange(sources[1],ExchangeKind::Broadcast)}};
        } else {
            children=domain(partitions);
            for(uint32_t side=0;side<2;++side) {
                const auto &keys=logical.join_condition->children;
                const auto &key=keys[0]->relation_id==logical.relations[side].id?keys[0]:keys[1];
                dependencies.push_back({sources[side],DependencyKind::HashExchange,side,{},builder.exchange(sources[side],ExchangeKind::Hash,partitions,key->column_id)});
            }
        }
        input=builder.apply(std::move(join),std::move(dependencies),children).front();
    } else for(const auto &field:logical.relations[0].definition.schema)fields.emplace(std::make_pair(logical.relations[0].id,field.id),field);
    auto flattened=[&](const Expression &e) {
        return rewrite(e,[&](const BoundExpression &source){return column(fields.at({source.relation_id,source.column_id}));});
    };
    if(logical.filter)input=builder.filter(input,flattened(logical.filter));
    const bool aggregated=std::any_of(logical.projections.begin(),logical.projections.end(),[](const auto &p){return p.aggregate!=AggregateFunction::None;});
    if(!aggregated) {
        LocalPlanNode project;project.kind=LocalNodeKind::Project;project.schema=logical.output_schema;
        for(const auto &projection:logical.projections)project.expressions.push_back(flattened(projection.expression));
        input=builder.unary(input,std::move(project));
    } else {
        AggregateQuery query;query.output_schema=logical.output_schema;
        std::set<uint32_t> used_ids;std::set<std::string> used_names;
        for(const auto &field:logical.output_schema){used_ids.insert(field.id);used_names.insert(field.name);}
        if(logical.group_key) {
            std::optional<ColumnField> group;
            for(size_t i=0;i<logical.projections.size();++i)if(logical.projections[i].aggregate==AggregateFunction::None) {group=logical.output_schema[i];break;}
            if(!group) {
                uint32_t id=1;while(used_ids.count(id))++id;
                std::string name="__cspark_group";while(used_names.count(name))name+='_';
                group=ColumnField{id,name,logical.group_key->type,logical.group_key->nullable};
            }
            query.group=AggregateGroup{*group,flattened(logical.group_key)};
        }
        for(size_t i=0;i<logical.projections.size();++i) {
            const auto &projection=logical.projections[i];
            if(projection.aggregate==AggregateFunction::None) {query.outputs.push_back(column(query.group->field));continue;}
            LocalAggregateKind function=projection.aggregate==AggregateFunction::Sum?LocalAggregateKind::Sum:
                projection.aggregate==AggregateFunction::Count?(projection.expression?LocalAggregateKind::Count:LocalAggregateKind::CountStar):
                projection.aggregate==AggregateFunction::Min?LocalAggregateKind::Min:LocalAggregateKind::Max;
            std::optional<Expression> argument;if(projection.expression)argument=flattened(projection.expression);
            query.aggregates.push_back({function,logical.output_schema[i],argument});query.outputs.push_back(column(logical.output_schema[i]));
        }
        bool partitioned=false;
        if(logical.join_condition && strategy==JoinStrategy::Shuffle && logical.group_key)
            for(const auto &key:logical.join_condition->children)partitioned|=same_column(logical.group_key,key);
        input=append_aggregation(builder,input,query,partitions,partitioned);
    }
    auto graph=builder.finish(input);if(!decision.empty())graph.strategy_reason=decision+(graph.strategy_reason.empty()?"":"; "+graph.strategy_reason);return graph;
}
ExecutionPlan lower_logical_plan(const LogicalPlan &logical,uint32_t partitions,JoinStrategy strategy,ScanPlanningOptions scan) {
    return compile_dataset_graph(build_logical_graph(logical,partitions,strategy,scan));
}
} // namespace cspark
