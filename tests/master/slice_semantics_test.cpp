#include "../../src/master/planning/slice_semantics.hpp"
#include "../../src/master/planning/semantic_demand.hpp"
#include "cspark/plan/statement.hpp"
#include "cspark/master/planning_error.hpp"
#include <iostream>
#include <stdexcept>
using namespace cspark;
namespace {
void check(bool value){if(!value)throw std::runtime_error("slice semantics assertion");}
Expression col(const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});}
BoundPlan fixture(bool sorted=false){BoundPlan p;p.format_version=7;p.graph=BoundOperatorGraph{};auto &g=p.graph->operators;g.version=68;
    LocalPlanNode values;values.id=1;values.kind=LocalNodeKind::Values;values.schema={{1,"value",{},false}};values.expressions={integer_expression(1),integer_expression(1),integer_expression(2)};g.nodes.push_back(values);
    uint32_t input=1;
    if(sorted){LocalPlanNode sort;sort.id=2;sort.kind=LocalNodeKind::Sort;sort.children={1};sort.schema=values.schema;sort.sort_keys={{col(values.schema[0]),false,false}};g.nodes.push_back(sort);input=2;}
    LocalPlanNode limit;limit.id=input+1;limit.kind=LocalNodeKind::Limit;limit.children={input};limit.schema=values.schema;g.nodes.push_back(limit);g.outputs={{0,limit.id,true}};
    p.graph->slices.push_back({limit.id,integer_expression(1),integer_expression(1),false});return p;}
}
int main(){try{
    auto p=fixture();auto lowered=lower_bound_slice_semantics(p);check(lowered.graph->slices.empty());const auto &limit=lowered.graph->operators.nodes.back();check(limit.limit==std::optional<uint64_t>{1} && limit.offset==1);
    auto unlimited=p;unlimited.graph->slices[0].limit=null_expression();unlimited.graph->slices[0].offset=null_expression();auto all=lower_bound_slice_semantics(unlimited);check(!all.graph->operators.nodes.back().limit && !all.graph->operators.nodes.back().offset);
    auto rejected=[](const BoundPlan &plan){try{lower_bound_slice_semantics(plan);}catch(const PlanningCapabilityError &e){return std::string(e.what()).find("negative LIMIT/OFFSET")!=std::string::npos;}return false;};
    auto negative=p;negative.graph->slices[0].offset=integer_expression(-1);negative.graph->slices[0].limit=integer_expression(-1);check(rejected(negative));
    negative.graph->slices[0].offset=integer_expression(0);check(rejected(negative));
    auto nested=negative;LocalPlanNode outer=nested.graph->operators.nodes.back();outer.id=3;outer.children={2};outer.limit=0;nested.graph->operators.nodes.push_back(outer);nested.graph->operators.outputs[0].node=3;check(rejected(nested));
    auto scoped=negative;LocalPlanNode consumer;consumer.id=3;consumer.kind=LocalNodeKind::Values;consumer.schema={{1,"scalar",{},true}};consumer.expressions={scalar_expression("__cspark_bound_subquery",{null_expression(),integer_expression(1),integer_expression(0)})};scoped.graph->operators.nodes.push_back(consumer);scoped.graph->operators.outputs={{0,3,true},{1,2,false}};scoped.graph->subqueries={{1,2,{{}}}};check(lower_bound_slice_semantics(scoped).graph->slices.size()==1);
    auto ties=fixture(true);ties.graph->slices[0].with_ties=true;auto peers=lower_bound_slice_semantics(ties);bool row=false,rank=false;
    for(const auto &n:peers.graph->operators.nodes){row|=n.kind==LocalNodeKind::WindowRowNumber;rank|=n.kind==LocalNodeKind::WindowRank;}check(row && rank && peers.graph->slices.empty());
    auto huge=ties;huge.graph->slices[0].limit=integer_expression(INT64_MAX);huge.graph->slices[0].offset=integer_expression(INT64_MAX);check(lower_bound_slice_semantics(huge).graph->slices.empty());
    ties.graph->slices[0].limit=integer_expression(0);auto none=lower_bound_slice_semantics(ties);check(none.graph->operators.nodes.back().limit==std::optional<uint64_t>{0});
    std::cout<<"PASS constant/NULL slices, negative admission, scoped runtime bounds, WITH TIES and zero count\n";return 0;
}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
