#include "../../tests/legacy/master/series_semantics.hpp"
#include "cspark/plan/statement.hpp"
#include "cspark/master/planning_error.hpp"
#include <iostream>
#include <stdexcept>
using namespace cspark;
int main(){try{
    BoundPlan p;p.format_version=7;p.graph=BoundOperatorGraph{};auto &g=p.graph->operators;g.version=68;
    LocalPlanNode n;n.id=1;n.kind=LocalNodeKind::IntegerSeries;n.schema={{1,"value",{},false}};
    auto dead=cast_expression(arithmetic_expression(ExpressionKind::Divide,integer_expression(1),integer_expression(0)),{});
    auto selected=case_expression({comparison_expression("=",integer_expression(0),integer_expression(1)),dead,integer_expression(1)});
    n.expressions={selected,integer_expression(3),integer_expression(1)};g.nodes={n};g.outputs={{0,1,true}};
    auto lowered=lower_bound_series_semantics(p);const auto &node=lowered.graph->operators.nodes[0];
    if(node.expressions[0]->kind!=ExpressionKind::Integer || node.expressions[0]->integer!=1 || integer_series_cardinality(node)!=std::optional<uint64_t>{3})throw std::runtime_error("CASE series folding/demand");
    auto zero=p;zero.graph->operators.nodes[0].expressions[2]=integer_expression(0);auto zero_lowered=lower_bound_series_semantics(zero);
    if(integer_series_cardinality(zero_lowered.graph->operators.nodes[0]))throw std::runtime_error("zero step must remain demanded error");
    auto empty=p;empty.graph->operators.nodes[0].expressions[0]=null_expression();auto empty_lowered=lower_bound_series_semantics(empty);
    if(integer_series_cardinality(empty_lowered.graph->operators.nodes[0])!=std::optional<uint64_t>{0})throw std::runtime_error("NULL series bound");
    auto huge=p;huge.graph->operators.nodes[0].expressions={integer_expression(INT64_MIN),integer_expression(INT64_MAX),integer_expression(1)};bool capability=false;
    try{lower_bound_series_semantics(huge);}catch(const PlanningCapabilityError &){capability=true;}if(!capability)throw std::runtime_error("series signed-row admission must retain capability error");
    std::cout<<"PASS master series constant semantics, CASE demand, zero step, NULL bound\n";return 0;
}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
