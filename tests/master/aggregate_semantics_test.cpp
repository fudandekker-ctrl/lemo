#include "../../tests/legacy/master/aggregate_semantics.hpp"
#include "cspark/plan/statement.hpp"
#include <iostream>
#include <stdexcept>
using namespace cspark;
namespace {
void check(bool ok){if(!ok)throw std::runtime_error("aggregate semantics assertion");}
Expression col(const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});}
BoundPlan fixture(DataType input={}){
    BoundPlan p;p.format_version=7;p.graph=BoundOperatorGraph{};auto &g=p.graph->operators;g.version=58;
    LocalPlanNode v;v.id=1;v.kind=LocalNodeKind::Values;v.schema={{1,"x",input,true}};v.expressions={null_expression(input)};
    LocalPlanNode a;a.id=2;a.kind=LocalNodeKind::Aggregate;a.children={1};
    a.schema={{10,"mean",{TypeKind::Double},true},{11,"sum",sum_type(input),true},{12,"count",{},false}};
    a.aggregates={{LocalAggregateKind::Average,col(v.schema[0])},{LocalAggregateKind::Sum,col(v.schema[0])},{LocalAggregateKind::Count,col(v.schema[0])}};
    g.nodes={v,a};g.outputs={{0,2,true}};return p;
}
}
int main(){try{
    auto p=fixture();auto lowered=lower_bound_aggregate_semantics(p);auto &nodes=lowered.graph->operators.nodes;
    check(nodes.size()==3 && nodes[1].kind==LocalNodeKind::Project && nodes[1].schema==p.graph->operators.nodes[1].schema);
    check(nodes[2].aggregates.size()==2 && nodes[2].aggregates[0].kind==LocalAggregateKind::Sum && nodes[2].aggregates[1].kind==LocalAggregateKind::Count);
    check(nodes[1].expressions[0]->kind==ExpressionKind::Case && nodes[1].expressions[0]->children[1]->kind==ExpressionKind::Null);
    check(p.graph->operators.nodes[1].aggregates.size()==3);
    check(encode_bound_plan(lower_bound_aggregate_semantics(lowered))==encode_bound_plan(lowered));
    auto distinct=p;distinct.graph->operators.nodes[1].aggregates[0].distinct=true;
    check(lower_bound_aggregate_semantics(distinct).graph->operators.nodes.back().aggregates.size()==4);
    auto decimal=fixture({TypeKind::Decimal,18,2});check(lower_bound_aggregate_semantics(decimal).graph->operators.nodes.size()==2);
    auto legacy=p;legacy.format_version=4;check(lower_bound_aggregate_semantics(legacy).graph->operators.nodes.size()==2);
    auto repeated=p;auto &a=repeated.graph->operators.nodes[1];a.kind=LocalNodeKind::GroupingSets;a.grouping_sets={{},{}};
    auto grouped=lower_bound_aggregate_semantics(repeated);check(grouped.graph->operators.nodes.back().grouping_sets.size()==2);
    auto dependent=p;auto &dep=dependent.graph->operators.nodes[1];
    ColumnField key{20,"group",{},true},retained{21,"dependent",{},true};
    dep.expressions={col(dependent.graph->operators.nodes[0].schema[0])};dep.schema.insert(dep.schema.begin(),{key,retained});
    dependent.graph->aggregate_passthroughs.push_back({2,col(dependent.graph->operators.nodes[0].schema[0]),retained});
    auto dep_lowered=lower_bound_aggregate_semantics(dependent);check(dep_lowered.graph->aggregate_passthroughs.empty() && dep_lowered.graph->operators.nodes.back().expressions.size()==2);
    auto global=p;auto &global_input=global.graph->operators.nodes[0];global_input.expressions={integer_expression(7)};global_input.schema[0].nullable=false;
    auto &global_agg=global.graph->operators.nodes[1];global_agg.aggregates={{LocalAggregateKind::CountStar,{}}};global_agg.schema={{21,"constant",{},false},{22,"count",{},false}};
    global.graph->aggregate_passthroughs.push_back({2,col(global_input.schema[0]),global_agg.schema[0],true});
    auto global_lowered=lower_bound_aggregate_semantics(global);check(global_lowered.graph->operators.nodes[1].kind==LocalNodeKind::Project && global_lowered.graph->operators.nodes.back().kind==LocalNodeKind::Aggregate && global_lowered.graph->operators.nodes.back().expressions.empty() && global_lowered.graph->operators.nodes[1].expressions[0]->integer==7);
    auto filtered=p;filtered.graph->aggregate_filters.push_back({2,0,comparison_expression("=",integer_expression(0),integer_expression(1))});
    auto filter_lowered=lower_bound_aggregate_semantics(filtered);check(filter_lowered.graph->aggregate_filters.empty() && filter_lowered.graph->operators.nodes.back().aggregates.size()==4);
    bool filter_guard=false;for(const auto &call:filter_lowered.graph->operators.nodes.back().aggregates)if(call.argument && (*call.argument)->kind==ExpressionKind::Case)filter_guard=true;check(filter_guard);
    auto empty=p;auto &empty_node=empty.graph->operators.nodes[1];empty_node.schema={{1,"presence",{},false}};empty_node.aggregates.clear();
    empty.graph->empty_aggregates.push_back({2,empty_node.schema[0]});empty.graph->aggregate_demands.push_back({2,{}});
    auto empty_lowered=lower_bound_aggregate_semantics(empty);check(empty_lowered.graph->empty_aggregates.empty() && empty_lowered.graph->operators.nodes[1].aggregates[0].kind==LocalAggregateKind::CountStar && empty_lowered.graph->aggregate_demands[0].transitions==std::vector<uint32_t>{0});
    BoundPlan old;old.format_version=2;old.source_name="legacy";old.source_schema={{1,"x",{},true}};
    BoundPlanNode scan;scan.id=1;scan.kind=BoundNodeKind::Scan;
    BoundPlanNode agg;agg.id=2;agg.input=1;agg.kind=BoundNodeKind::AggregateSet;
    PlanExpression argument;argument.kind=BoundExprKind::Column;argument.field_id=1;
    agg.aggregates={{BoundAggregateFunction::Count,{1,"first",{},false},argument},{BoundAggregateFunction::Count,{2,"second",{},false},argument}};
    PlanExpression output=argument;output.field_id=2;agg.outputs={{{1,"n",{},false},output}};old.nodes={scan,agg};
    auto old_lowered=lower_bound_aggregate_semantics(old);check(old_lowered.nodes.back().aggregates.size()==1 && old_lowered.nodes.back().outputs[0].expression.field_id==1);
    std::cout<<"PASS aggregate calls, shared AVG states, DISTINCT, NULL guard, decimal, legacy, repeated groups\n";return 0;
}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
