#include "../../tests/legacy/master/scoped_series.hpp"
#include "../../tests/legacy/master/series_semantics.hpp"
#include "../../tests/legacy/master/semantic_demand.hpp"
#include "cspark/worker/local_plan.hpp"
#include "cspark/executor/executor.hpp"
#include <iostream>
#include <stdexcept>
using namespace cspark;
namespace {
Expression column(const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});}
BoundPlan fixture(bool empty,bool seed_error,bool unused,bool null_start,bool reverse,bool limit_zero,bool limited=false){
    BoundPlan plan;plan.format_version=7;plan.graph=BoundOperatorGraph{};auto &g=plan.graph->operators;g.version=70;
    LocalPlanNode values;values.id=1;values.kind=LocalNodeKind::Values;values.schema={{1,"seed",{},false}};values.expressions={integer_expression(1),integer_expression(2)};g.nodes.push_back(values);
    uint32_t input=1;
    if(seed_error){LocalPlanNode p;p.id=2;p.kind=LocalNodeKind::Filter;p.children={1};p.schema=values.schema;p.predicate=comparison_expression(">",scalar_expression("mod",{column(values.schema[0]),integer_expression(0)}),integer_expression(0));g.nodes.push_back(p);input=2;}
    else{LocalPlanNode filter;filter.id=2;filter.kind=LocalNodeKind::Filter;filter.children={1};filter.schema=values.schema;filter.predicate=comparison_expression(empty?"<":">",column(values.schema[0]),integer_expression(0));g.nodes.push_back(filter);input=2;}
    ColumnField generated{3,"series",{},false};
    LocalPlanNode project;project.id=3;project.kind=LocalNodeKind::Project;project.children={input};project.schema={generated};project.expressions={scalar_expression("__cspark_bound_series_value",{null_expression(),integer_expression(3)})};g.nodes.push_back(project);
    plan.graph->project_sets={{3,generated,null_start?null_expression():integer_expression(reverse?3:1),integer_expression(reverse?1:3),integer_expression(0)}};
    uint32_t root=3;
    if(unused){LocalPlanNode count;count.id=4;count.kind=LocalNodeKind::Aggregate;count.children={3};count.schema={{4,"rows",{},false}};count.aggregates={{LocalAggregateKind::CountStar,{}}};g.nodes.push_back(count);root=4;}
    if(limit_zero || limited){LocalPlanNode limit;limit.id=5;limit.kind=LocalNodeKind::Limit;limit.children={root};limit.schema=g.nodes.back().schema;limit.limit=limit_zero?0:1;g.nodes.push_back(limit);root=5;}
    g.outputs={{0,root,true}};return lower_semantic_demand(lower_bound_series_semantics(lower_bound_project_sets(plan)));
}
void run(bool empty,bool seed_error,bool unused,bool null_start,bool reverse,bool limit_zero,bool limited=false){
    auto plan=fixture(empty,seed_error,unused,null_start,reverse,limit_zero,limited);DuckDBExecutor executor("/tmp/cspark-project-set-demand");std::string error;uint64_t rows=0;
    try{execute_local_output(plan.graph->operators,{},0,executor,"/tmp/cspark-project-set-demand",[&](duckdb_data_chunk chunk){rows+=duckdb_data_chunk_get_size(chunk);return true;});}catch(const DuckDBQueryError &issue){error=issue.what();}
    const bool wanted=!limit_zero && (seed_error || (!empty && !null_start));
    if(wanted){const auto text=seed_error?"division by zero":"interval cannot be 0";if(error.find(text)==std::string::npos)throw std::runtime_error("ProjectSet initialization/error order mismatch seed="+std::to_string(seed_error)+" empty="+std::to_string(empty)+": "+error);}
    else if(!error.empty() || rows!=(unused && !limit_zero?1:0))throw std::runtime_error("empty/NULL ProjectSet initialized generator: "+error);
}
}
int main(){
    run(true,false,false,false,false,false);run(false,false,false,false,false,false);
    run(true,false,true,false,false,false);run(false,false,true,false,false,false);
    run(false,true,false,false,false,false);run(false,false,false,true,false,false);
    run(true,false,false,false,true,false);run(false,false,false,false,true,false);
    run(false,false,false,false,false,true);
    run(false,false,false,false,false,false,true);run(true,false,false,false,false,false,true);
    std::cout<<"ProjectSet dynamic seed, strict NULL, initializer and unused-output demand valid\n";
}
