#pragma once
#include "../../legacy_planning_api.hpp"
#include "cspark/storage/uri.hpp"
#include <algorithm>
#include <functional>
#include <numeric>
#include <stdexcept>

namespace cspark::typed_lowering {
inline void require(bool ok,const char *message) {
    if(!ok)throw std::invalid_argument(std::string("typed lowering: ")+message);
}
inline Expression column(const ColumnField &field,uint32_t child=0) {
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,field.type,field.nullable,child,field.id,{},field.name,0,{}});
}
inline Expression cast(Expression expression,DataType type) {
    if(expression->type==type)return expression;
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Cast,type,expression->nullable,0,0,{},{},0,{expression}});
}
inline Expression coalesce(Expression expression,Expression fallback) {
    require(expression->type==fallback->type,"coalesce type mismatch");
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Coalesce,expression->type,
        expression->nullable && fallback->nullable,0,0,{},{},0,{expression,fallback}});
}
inline Expression rewrite(const Expression &expression,const std::function<Expression(const BoundExpression &)> &bind) {
    if(!expression)return {};
    if(expression->kind==ExpressionKind::Column)return bind(*expression);
    auto result=*expression;result.qualifier.clear();result.children.clear();
    for(const auto &child:expression->children)result.children.push_back(rewrite(child,bind));
    return std::make_shared<const BoundExpression>(std::move(result));
}
inline Expression local(const Expression &expression) {
    return rewrite(expression,[](const BoundExpression &e) {auto result=e;result.relation_id=0;result.qualifier.clear();return std::make_shared<const BoundExpression>(std::move(result));});
}
inline std::vector<uint32_t> domain(uint32_t count) {std::vector<uint32_t> result(count);std::iota(result.begin(),result.end(),0);return result;}
class GraphBuilder {
public:
    DatasetGraph graph;
    const Dataset &dataset(uint32_t id) const {
        auto found=std::find_if(graph.datasets.begin(),graph.datasets.end(),[&](const auto &d){return d.id==id;});
        require(found!=graph.datasets.end(),"unknown Dataset");return *found;
    }
    uint32_t source(const TableDefinition &source,const Schema &schema) {
        Dataset result;result.id=next_dataset_++;result.schema=schema;result.source=source;
        graph.datasets.push_back(result);return result.id;
    }
    std::vector<uint32_t> apply(LocalPlan plan,std::vector<DatasetInput> inputs) {
        DatasetOperator op;op.id=next_operator_++;op.computation=std::move(plan);op.inputs=std::move(inputs);
        std::vector<uint32_t> outputs;
        for(const auto &port:op.computation.outputs) {
            auto root=std::find_if(op.computation.nodes.begin(),op.computation.nodes.end(),[&](const auto &n){return n.id==port.node;});
            require(root!=op.computation.nodes.end(),"missing data output root");
            Dataset d;d.id=next_dataset_++;d.schema=root->schema;
            outputs.push_back(d.id);op.outputs.push_back({port.id,d.id});graph.datasets.push_back(std::move(d));
        }
        graph.operators.push_back(std::move(op));return outputs;
    }
    uint32_t unary(uint32_t parent,LocalPlanNode node,std::optional<DatasetInput> dependency={}) {
        const auto schema=dataset(parent).schema;
        LocalPlan plan;plan.inputs={{0,schema}};
        if(node.kind==LocalNodeKind::Values)plan.version=57;
        if(node.kind==LocalNodeKind::Sort || node.kind==LocalNodeKind::Limit)plan.version=2;
        for(const auto &a:node.aggregates)if(a.distinct || a.kind==LocalAggregateKind::StddevSamp)plan.version=3;
        if(node.kind==LocalNodeKind::NestedLoopJoin || std::any_of(node.aggregates.begin(),node.aggregates.end(),[](const auto &a){return a.kind==LocalAggregateKind::Average;}))plan.version=4;
        if(node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::FullJoin || node.kind==LocalNodeKind::LeftAntiJoin || node.kind==LocalNodeKind::RightAntiJoin)plan.version=5;
        for(const auto &a:node.aggregates)if(a.distinct && a.kind!=LocalAggregateKind::Count)plan.version=std::max<uint32_t>(plan.version,17);
        // Partial/merge lowering constructs fresh fragments rather than copying
        // the frontend graph version. Retain the minimum version of every nested registered scalar.
        std::function<void(const Expression &)> promote=[&](const Expression &e){
            if(!e)return;
            if(e->kind==ExpressionKind::Cast && e->children.size()==1 && ((e->type.kind==TypeKind::Timestamp && e->children[0]->type.kind==TypeKind::Date) || (e->type.kind==TypeKind::Date && e->children[0]->type.kind==TypeKind::Timestamp)))plan.version=std::max<uint32_t>(plan.version,53);
            if(e->type.kind==TypeKind::SmallInt)plan.version=std::max<uint32_t>(plan.version,21);
            if(e->type.kind==TypeKind::Float)plan.version=std::max<uint32_t>(plan.version,22);
            if(e->type.kind==TypeKind::Uuid)plan.version=std::max<uint32_t>(plan.version,40);
            if(e->type.kind==TypeKind::Blob)plan.version=std::max<uint32_t>(plan.version,41);
            if(e->type.kind==TypeKind::Timestamp)plan.version=std::max<uint32_t>(plan.version,42);
            if(e->type.kind==TypeKind::Time)plan.version=std::max<uint32_t>(plan.version,43);
            if(e->type.kind==TypeKind::TinyInt)plan.version=std::max<uint32_t>(plan.version,44);
            if(e->type.kind==TypeKind::UTinyInt)plan.version=std::max<uint32_t>(plan.version,44);
            if(e->type.kind==TypeKind::USmallInt)plan.version=std::max<uint32_t>(plan.version,44);
            if(e->type.kind==TypeKind::UInteger)plan.version=std::max<uint32_t>(plan.version,44);
            if(e->type.kind==TypeKind::UBigInt)plan.version=std::max<uint32_t>(plan.version,44);
            if(e->type.kind==TypeKind::TimestampTz)plan.version=std::max<uint32_t>(plan.version,43);
            if(e->kind==ExpressionKind::Scalar)plan.version=std::max<uint32_t>(plan.version,scalar_contract(e->name).min_version);
            for(const auto &child:e->children)promote(child);
        };
        if(ranking_type(node.kind).kind==TypeKind::Double)plan.version=std::max<uint32_t>(plan.version,46);
        for(auto kind:node.window_rankings)if(ranking_type(kind).kind==TypeKind::Double)plan.version=std::max<uint32_t>(plan.version,46);
        if(node.range_frame){plan.version=std::max<uint32_t>(plan.version,(node.range_frame->start_calendar || node.range_frame->end_calendar)?59:55);if((node.range_frame->start_calendar || node.range_frame->end_calendar) && node.sort_keys.size()==1 && node.sort_keys[0].expression->type.kind==TypeKind::Time)plan.version=std::max<uint32_t>(plan.version,60);if((node.range_frame->start_calendar || node.range_frame->end_calendar) && node.sort_keys.size()==1 && node.sort_keys[0].expression->type.kind==TypeKind::TimestampTz)plan.version=std::max<uint32_t>(plan.version,62);if((node.range_frame->start_offset || node.range_frame->end_offset) && node.sort_keys.size()==1 && (node.sort_keys[0].expression->type.kind==TypeKind::Float || node.sort_keys[0].expression->type.kind==TypeKind::Double))plan.version=std::max<uint32_t>(plan.version,56);if(node.range_frame->start_offset)promote(*node.range_frame->start_offset);if(node.range_frame->end_offset)promote(*node.range_frame->end_offset);}
        if(node.range_frame)for(const auto &offset:{node.range_frame->start_calendar,node.range_frame->end_calendar})if(offset){
            std::function<void(const LocalCalendarOffset &)> calendar=[&](const LocalCalendarOffset &value){if(value.operation)plan.version=std::max<uint32_t>(plan.version,64);if(value.factor)promote(*value.factor);for(const auto &child:value.arguments)calendar(child);};calendar(*offset);
        }
        if(node.mark_true_only)plan.version=std::max<uint32_t>(plan.version,66);
        if(node.frame_initialization_only)plan.version=std::max<uint32_t>(plan.version,65);
        if(node.rows_frame)for(const auto &value:{node.rows_frame->start_expression,node.rows_frame->end_expression})if(value){plan.version=std::max<uint32_t>(plan.version,65);promote(*value);}
        if((node.rows_frame && node.rows_frame->groups) || node.window_exclusion!=LocalWindowExclusion::NoOthers)plan.version=std::max<uint32_t>(plan.version,48);
        if(!node.window_values.empty())plan.version=std::max<uint32_t>(plan.version,49);
        for(const auto &w:node.window_values){if(w.kind==LocalValueWindowKind::Ntile)plan.version=std::max<uint32_t>(plan.version,54);promote(w.value);if(w.index)promote(*w.index);if(expression_requires_acceptance(w.value) || (w.index && expression_requires_acceptance(*w.index)))plan.version=std::max<uint32_t>(plan.version,51);}
        if(!node.window_offsets.empty())plan.version=std::max<uint32_t>(plan.version,45);
        for(const auto &w:node.window_offsets){promote(w.value);promote(w.offset);promote(w.default_value);for(const auto &arg:{w.value,w.offset,w.default_value})if(expression_requires_acceptance(arg))plan.version=std::max<uint32_t>(plan.version,50);}
        for(const auto &e:node.expressions)promote(e);
        for(const auto &key:node.sort_keys)promote(key.expression);
        if(node.predicate)promote(*node.predicate);
        for(const auto &a:node.aggregates){if(a.argument)promote(*a.argument);for(const auto &arg:a.arguments)promote(arg);
            if(!a.arguments.empty())plan.version=std::max<uint32_t>(plan.version,is_window_node(node.kind)?32:31);
        }
        for(const auto &a:node.aggregates)if(is_pair_statistical_aggregate(a.kind))plan.version=std::max<uint32_t>(plan.version,(a.kind==LocalAggregateKind::RegressionAvgX || a.kind==LocalAggregateKind::RegressionAvgY)?37:a.kind==LocalAggregateKind::Correlation?34:33);
        for(const auto &a:node.aggregates)if(is_statistical_aggregate(a.kind) && (a.kind!=LocalAggregateKind::StddevSamp || a.distinct))plan.version=std::max<uint32_t>(plan.version,23);
        for(const Schema *fields:{&schema,static_cast<const Schema *>(&node.schema)})for(const auto &field:*fields)if(field.type.kind==TypeKind::SmallInt)plan.version=std::max<uint32_t>(plan.version,21);
        for(const Schema *fields:{&schema,static_cast<const Schema *>(&node.schema)})for(const auto &field:*fields)if(field.type.kind==TypeKind::Float)plan.version=std::max<uint32_t>(plan.version,22);
        for(const Schema *fields:{&schema,static_cast<const Schema *>(&node.schema)})for(const auto &field:*fields)if(field.type.kind==TypeKind::Uuid)plan.version=std::max<uint32_t>(plan.version,40);
        for(const Schema *fields:{&schema,static_cast<const Schema *>(&node.schema)})for(const auto &field:*fields)if(field.type.kind==TypeKind::Blob)plan.version=std::max<uint32_t>(plan.version,41);
        for(const Schema *fields:{&schema,static_cast<const Schema *>(&node.schema)})for(const auto &field:*fields)if(field.type.kind==TypeKind::Timestamp)plan.version=std::max<uint32_t>(plan.version,42);
        for(const Schema *fields:{&schema,static_cast<const Schema *>(&node.schema)})for(const auto &field:*fields)if(field.type.kind==TypeKind::Time)plan.version=std::max<uint32_t>(plan.version,43);
        for(const Schema *fields:{&schema,static_cast<const Schema *>(&node.schema)})for(const auto &field:*fields)if(field.type.kind==TypeKind::TinyInt)plan.version=std::max<uint32_t>(plan.version,44);
        for(const Schema *fields:{&schema,static_cast<const Schema *>(&node.schema)})for(const auto &field:*fields)if(field.type.kind==TypeKind::UTinyInt)plan.version=std::max<uint32_t>(plan.version,44);
        for(const Schema *fields:{&schema,static_cast<const Schema *>(&node.schema)})for(const auto &field:*fields)if(field.type.kind==TypeKind::USmallInt)plan.version=std::max<uint32_t>(plan.version,44);
        for(const Schema *fields:{&schema,static_cast<const Schema *>(&node.schema)})for(const auto &field:*fields)if(field.type.kind==TypeKind::UInteger)plan.version=std::max<uint32_t>(plan.version,44);
        for(const Schema *fields:{&schema,static_cast<const Schema *>(&node.schema)})for(const auto &field:*fields)if(field.type.kind==TypeKind::UBigInt)plan.version=std::max<uint32_t>(plan.version,44);
        for(const Schema *fields:{&schema,static_cast<const Schema *>(&node.schema)})for(const auto &field:*fields)if(field.type.kind==TypeKind::TimestampTz)plan.version=std::max<uint32_t>(plan.version,43);
        LocalPlanNode input;input.id=0;input.schema=schema;
        node.id=1;node.children={0};node.input_port=0;
        plan.nodes={input,node};plan.outputs={{0,1,true}};
        auto dep=dependency.value_or(DatasetInput{parent,0,DataDistribution::Preserve,0});
        dep.dataset_id=parent;dep.port=0;
        return apply(std::move(plan),{dep}).front();
    }
    uint32_t filter(uint32_t parent,Expression predicate) {
        LocalPlanNode node;node.kind=LocalNodeKind::Filter;node.schema=dataset(parent).schema;node.predicate=std::move(predicate);
        return unary(parent,std::move(node));
    }
    DatasetGraph finish(uint32_t result) {graph.result_dataset=result;validate_dataset_graph(graph);return std::move(graph);}
private:
    uint32_t next_dataset_=1,next_operator_=1;
};
struct AggregateGroup {ColumnField field;Expression expression;};
struct AggregateSpec {LocalAggregateKind function;ColumnField field;std::optional<Expression> argument;};
struct AggregateQuery {
    std::vector<AggregateGroup> groups;
    std::vector<AggregateSpec> aggregates;
    Expression having;
    Schema output_schema;
    std::vector<Expression> outputs;
};
uint32_t append_aggregation(GraphBuilder &builder,uint32_t input,const AggregateQuery &query,uint32_t partitions,
    bool already_partitioned=false);
} // namespace cspark::typed_lowering
