#include "../../tests/legacy/master/subquery_consumer_lowering.hpp"
#include "cspark/plan/statement.hpp"
#include "cspark/master/planning_error.hpp"
#include <iostream>
#include <stdexcept>
using namespace cspark;
int main(){try{
    BoundPlan p;p.format_version=7;p.graph=BoundOperatorGraph{};auto &g=p.graph->operators;g.version=58;
    LocalPlanNode rhs;rhs.id=2;rhs.kind=LocalNodeKind::Values;rhs.schema={{1,"x",{},true}};rhs.expressions={null_expression()};
    auto value=scalar_expression("__cspark_bound_subquery",{null_expression(),integer_expression(1)});
    LocalPlanNode values=rhs;values.id=1;values.expressions={value};g.nodes={values,rhs};g.outputs={{0,1,true},{1,2,false}};p.graph->subqueries={{1,2,{}}};
    auto lowered=lower_bound_subquery_consumers(p);const auto &n=lowered.graph->operators.nodes;
    if(n.size()!=3 || n[0].children!=std::vector<uint32_t>{n[2].id} || n[2].expressions.size()!=1 || n[2].expressions[0]->integer!=1)throw std::runtime_error("VALUES master anchor");
    LocalPlanNode left=rhs;left.id=1;LocalPlanNode right=rhs;right.id=2;rhs.id=3;
    LocalPlanNode join;join.id=4;join.kind=LocalNodeKind::InnerJoin;join.children={1,2};join.schema={{1,"answer",{},true}};join.expressions={value};join.predicate=comparison_expression("=",integer_expression(1),integer_expression(1));
    g.nodes={left,right,rhs,join};g.outputs={{0,4,true},{1,3,false}};p.graph->subqueries[0].root=3;
    lowered=lower_bound_subquery_consumers(p);const auto &j=lowered.graph->operators.nodes;
    if(j.size()!=5 || j[3].kind!=LocalNodeKind::Project || j[3].id!=4 || j[4].kind!=LocalNodeKind::InnerJoin || j[3].children!=std::vector<uint32_t>{j[4].id})throw std::runtime_error("Join target master normalization");
    auto captured=scalar_expression("__cspark_bound_subquery",{null_expression(),integer_expression(1),std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,{},true,1,1,{},"x",0,{}})});
    join.kind=LocalNodeKind::NestedLoopJoin;join.predicate.reset();join.expressions={case_expression({comparison_expression("=",std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,{},true,0,1,{},"x",0,{}}),integer_expression(0)),integer_expression(99),captured})};
    rhs.expressions={scalar_expression("__cspark_bound_parameter",{null_expression(),integer_expression(1)})};g.nodes={left,right,rhs,join};p.graph->subqueries[0].parameters={{}};
    lowered=lower_bound_subquery_consumers(p);const auto &cross=lowered.graph->operators.nodes;
    const LocalPlanNode *owner=nullptr,*cross_join=nullptr;
    for(const auto &node:cross)if(node.id==4)owner=&node;
    if(owner && owner->children.size()==1)for(const auto &node:cross)if(node.id==owner->children[0])cross_join=&node;
    if(!owner || !cross_join || owner->kind!=LocalNodeKind::Project || cross_join->kind!=LocalNodeKind::NestedLoopJoin || cross_join->schema.size()!=2 || owner->expressions[0]->kind!=ExpressionKind::Case || owner->expressions[0]->children.back()->children.back()->relation_id!=0 || owner->expressions[0]->children.back()->children.back()->column_id!=2)throw std::runtime_error("cross-side CASE consumption was not projected as one expression");
    auto col=[](uint32_t side){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,{},true,side,1,{},"x",0,{}});};
    join.kind=LocalNodeKind::InnerJoin;join.expressions={col(0)};
    join.predicate=boolean_expression(ExpressionKind::And,{comparison_expression("=",col(0),col(1)),comparison_expression(">",col(0),captured)});
    g.nodes={left,right,rhs,join};lowered=lower_bound_subquery_consumers(p);
    auto find_node=[](const BoundPlan &plan,uint32_t id)->const LocalPlanNode &{for(const auto &node:plan.graph->operators.nodes)if(node.id==id)return node;throw std::runtime_error("missing consumer node");};
    const auto &projection=find_node(lowered,4);const auto &filter=find_node(lowered,projection.children[0]);const auto &base_join=find_node(lowered,filter.children[0]);
    if(projection.kind!=LocalNodeKind::Project || base_join.kind!=LocalNodeKind::InnerJoin || !base_join.predicate || (*base_join.predicate)->name!="=" || filter.kind!=LocalNodeKind::Filter || (*filter.predicate)->children[1]->children.back()->relation_id!=0 || (*filter.predicate)->children[1]->children.back()->column_id!=2)throw std::runtime_error("cross-side Join predicate lost matched-row consumption");
    join.predicate=comparison_expression(">",col(0),captured);g.nodes={left,right,rhs,join};lowered=lower_bound_subquery_consumers(p);
    const auto &only_filter=find_node(lowered,find_node(lowered,4).children[0]);const auto &cross_base=find_node(lowered,only_filter.children[0]);
    if(cross_base.kind!=LocalNodeKind::NestedLoopJoin || cross_base.predicate)throw std::runtime_error("producer-only Join predicate did not use post-match Filter");
    join.kind=LocalNodeKind::LeftJoin;g.nodes={left,right,rhs,join};bool on_capability=false;try{lower_bound_subquery_consumers(p);}catch(const PlanningCapabilityError &){on_capability=true;}
    if(!on_capability)throw std::runtime_error("correlated outer ON lost existing capability boundary");
    BoundPlan grouped;grouped.format_version=7;grouped.graph=BoundOperatorGraph{};auto &gg=grouped.graph->operators;gg.version=58;
    LocalPlanNode sets;sets.id=4;sets.kind=LocalNodeKind::GroupingSets;sets.children={1};sets.schema=left.schema;sets.expressions={std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,{},true,0,1,{},"x",0,{}})};sets.grouping_sets={{0},{}};
    LocalPlanNode result;result.id=5;result.kind=LocalNodeKind::Project;result.children={4};result.schema={{1,"scalar",{},true}};result.expressions={scalar_expression("__cspark_bound_subquery",{null_expression(),integer_expression(1),sets.expressions[0]})};
    rhs.expressions={scalar_expression("__cspark_bound_parameter",{null_expression(),integer_expression(1)})};gg.nodes={left,rhs,sets,result};gg.outputs={{0,5,true},{1,3,false}};grouped.graph->subqueries={{1,3,{{}}}};
    auto direct=lower_bound_subquery_consumers(grouped);if(direct.graph->subqueries.size()!=1)throw std::runtime_error("direct grouping-set capture was rejected");
    grouped.graph->operators.nodes[1].expressions[0]=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Coalesce,{},false,0,0,{},{},0,{rhs.expressions[0],integer_expression(0)}});
    bool capability=false;try{lower_bound_subquery_consumers(grouped);}catch(const PlanningCapabilityError &){capability=true;}if(!capability)throw std::runtime_error("non-direct grouping-set COALESCE lost its capability gate");
    std::cout<<"PASS VALUES anchors and Join targets are normalized only in master\n";return 0;
}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
