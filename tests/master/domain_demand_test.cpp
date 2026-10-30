#include "../../tests/legacy/master/domain_lowering.hpp"
#include "cspark/plan/bound_subquery.hpp"
#include "cspark/worker/local_plan.hpp"
#include "cspark/executor/executor.hpp"
#include <algorithm>
#include <functional>
#include <iostream>
#include <set>
#include <stdexcept>
using namespace cspark;
namespace {
Expression column(const ColumnField &field) {
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Column,field.type,field.nullable,0,field.id,{},field.name,0,{}});
}
LocalPlan fixture(bool aggregate,bool complete,bool hidden) {
    BoundOperatorGraph graph;auto &plan=graph.operators;plan.version=68;
    LocalPlanNode outer;outer.id=1;outer.kind=LocalNodeKind::Values;outer.schema={{1,"outer",{},false}};outer.expressions={integer_expression(3)};
    LocalPlanNode values;values.id=2;values.kind=LocalNodeKind::Values;values.schema={{2,"input",{},false}};values.expressions={integer_expression(1),integer_expression(2)};
    auto parameter=scalar_expression("__cspark_bound_parameter",{null_expression(),integer_expression(1)});
    LocalPlanNode filter;filter.id=3;filter.kind=LocalNodeKind::Filter;filter.children={2};filter.schema=values.schema;filter.predicate=comparison_expression("<",column(values.schema[0]),parameter);
    LocalPlanNode candidate;candidate.id=4;candidate.kind=LocalNodeKind::Project;candidate.children={3};candidate.schema={{4,"candidate",{},true}};
    candidate.expressions={scalar_expression("__cspark_scalar_value",{column(values.schema[0]),case_expression({comparison_expression("=",column(values.schema[0]),integer_expression(2)),integer_expression(2),integer_expression(1)})})};
    LocalPlanNode sort;sort.id=5;sort.kind=LocalNodeKind::Sort;
    LocalPlanNode limit;limit.id=6;limit.kind=LocalNodeKind::Limit;limit.limit=1;
    uint32_t root=6;
    if(aggregate){
        sort.children={3};sort.schema=values.schema;sort.sort_keys={{column(values.schema[0]),false,false}};candidate.children={5};
        LocalPlanNode group;group.id=7;group.kind=LocalNodeKind::Aggregate;group.children={4};group.schema={{7,"group",{},true},{8,"count",{},false}};group.expressions={column(candidate.schema[0])};group.aggregates={{LocalAggregateKind::CountStar,{}}};
        LocalPlanNode projection;projection.id=8;projection.kind=LocalNodeKind::Project;projection.children={7};projection.schema={{9,"count",{},false},{10,"group",{},true}};projection.expressions={column(group.schema[1]),column(group.schema[0])};
        LocalPlanNode order;order.id=9;order.kind=LocalNodeKind::Sort;order.children={8};order.schema=projection.schema;order.sort_keys={{column(projection.schema[1]),false,false}};
        limit.children={9};limit.schema=projection.schema;
        LocalPlanNode visible;visible.id=10;visible.kind=LocalNodeKind::Project;visible.children={6};visible.schema={{11,"value",{},false}};visible.expressions={column(projection.schema[0])};root=10;
        plan.nodes={outer,values,filter,sort,candidate,group,projection,order,limit,visible};graph.blocking_demands={{7,complete},{9,false}};
    }else if(complete){
        sort.children={4};sort.schema=candidate.schema;sort.sort_keys={{column(candidate.schema[0]),false,false}};limit.children={5};limit.schema=candidate.schema;plan.nodes={outer,values,filter,candidate,sort,limit};graph.blocking_demands={{5,true}};
    }else{
        sort.children={3};sort.schema=values.schema;sort.sort_keys={{column(values.schema[0]),false,false}};candidate.children={5};limit.children={4};limit.schema=candidate.schema;plan.nodes={outer,values,filter,sort,candidate,limit};graph.blocking_demands={{5,true}};
    }
    BoundScalarSubquery query{1,root,{{}}};uint32_t input=1;auto marker=scalar_expression("__cspark_bound_subquery",{null_expression(),integer_expression(1),column(outer.schema[0])});
    auto expression=lower_domain_subquery(graph,query,marker,input);
    if(hidden)expression=case_expression({comparison_expression("=",integer_expression(0),integer_expression(1)),expression,integer_expression(9)});
    LocalPlanNode output;output.id=1000;output.kind=LocalNodeKind::Project;output.children={input};output.schema={{1000,"result",{},true}};output.expressions={expression};plan.nodes.push_back(output);plan.outputs={{0,1000,true}};
    std::set<uint32_t> live;std::function<void(uint32_t)> retain=[&](uint32_t id){if(!live.insert(id).second)return;auto found=std::find_if(plan.nodes.begin(),plan.nodes.end(),[&](const auto &node){return node.id==id;});for(auto child:found->children)retain(child);};retain(1000);
    plan.nodes.erase(std::remove_if(plan.nodes.begin(),plan.nodes.end(),[&](const auto &node){return !live.count(node.id);}),plan.nodes.end());validate_local_plan(plan);return plan;
}
void run(bool aggregate,bool complete,bool hidden) {
    auto plan=fixture(aggregate,complete,hidden);DuckDBExecutor executor("/tmp/cspark-domain-demand");bool failed=false;std::vector<int64_t> values;
    try{execute_local_output(plan,{},0,executor,"/tmp/cspark-domain-demand",[&](duckdb_data_chunk chunk){auto data=(int64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0));for(idx_t i=0;i<duckdb_data_chunk_get_size(chunk);++i)values.push_back(data[i]);return true;});}
    catch(const DuckDBQueryError &error){if(std::string(error.what()).find("more than one row")==std::string::npos)throw;failed=true;}
    if(failed!=(complete && !hidden))throw std::runtime_error("PG input demand changed error boundary");
    if(!failed && values!=std::vector<int64_t>{hidden?9:1})throw std::runtime_error("domain candidate mismatch");
}
}
int main(){for(bool aggregate:{false,true})for(bool complete:{false,true})for(bool hidden:{false,true})run(aggregate,complete,hidden);std::cout<<"domain Sort/Agg demand boundaries valid\n";}
