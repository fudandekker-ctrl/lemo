#include "../../src/master/planning/subquery_lowering.hpp"
#include "../../src/master/planning/semantic_demand.hpp"
#include "cspark/worker/local_plan.hpp"
#include "cspark/executor/executor.hpp"
#include <iostream>
#include <stdexcept>
using namespace cspark;
namespace {
Expression column(const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});}
BoundPlan fixture(bool bad_first,uint64_t offset){
    BoundPlan p;p.format_version=7;p.graph=BoundOperatorGraph{};auto &g=p.graph->operators;g.version=68;
    LocalPlanNode outer;outer.id=1;outer.kind=LocalNodeKind::Values;outer.schema={{1,"id",{},true}};outer.expressions={integer_expression(bad_first?2:0),integer_expression(bad_first?0:2),integer_expression(1)};
    LocalPlanNode rhs;rhs.id=2;rhs.kind=LocalNodeKind::Values;rhs.schema={{2,"value",{},true}};rhs.expressions={integer_expression(2),integer_expression(2)};
    LocalPlanNode filter;filter.id=3;filter.kind=LocalNodeKind::Filter;filter.children={2};filter.schema=rhs.schema;filter.predicate=comparison_expression("=",column(rhs.schema[0]),scalar_expression("__cspark_bound_parameter",{null_expression(),integer_expression(1)}));
    LocalPlanNode value;value.id=4;value.kind=LocalNodeKind::Project;value.children={3};value.schema={{4,"value",{},true}};value.expressions={column(rhs.schema[0])};
    auto marker=scalar_expression("__cspark_bound_subquery",{null_expression(),integer_expression(1),column(outer.schema[0])});
    LocalPlanNode project;project.id=5;project.kind=LocalNodeKind::Project;project.children={1};project.schema={{1,"id",{},true},{2,"scalar",{},true}};project.expressions={column(outer.schema[0]),marker};
    LocalPlanNode limit;limit.id=6;limit.kind=LocalNodeKind::Limit;limit.children={5};limit.schema=project.schema;limit.limit=1;limit.offset=offset;
    g.nodes={outer,rhs,filter,value,project,limit};g.outputs={{0,6,true},{1,4,false}};p.graph->subqueries={{1,4,{{}}}};return p;
}
void run(bool bad_first,uint64_t offset){
    auto lowered=lower_bound_subqueries_with_demand(fixture(bad_first,offset));if(lowered.lookup_joins.empty())throw std::runtime_error("domain lookup proof missing");
    auto plan=lower_semantic_demand(lowered.plan,lowered.passthrough_joins);DuckDBExecutor executor("/tmp/cspark-domain-prefix");bool failed=false;std::vector<int64_t> ids;
    try{execute_local_output(plan.graph->operators,{},0,executor,"/tmp/cspark-domain-prefix",[&](duckdb_data_chunk chunk){auto data=(int64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0));for(idx_t i=0;i<duckdb_data_chunk_get_size(chunk);++i)ids.push_back(data[i]);return true;});}
    catch(const DuckDBQueryError &error){if(std::string(error.what()).find("more than one row")==std::string::npos)throw;failed=true;}
    // PG 17.4 also evaluates this target for OFFSET-skipped input rows.
    // Restoring the original prefix must not suppress that explicit guard.
    const bool wanted=bad_first || offset!=0;if(failed!=wanted)throw std::runtime_error("finite outer prefix changed cardinality demand first="+std::to_string(bad_first)+" offset="+std::to_string(offset)+" failed="+std::to_string(failed));
    if(!failed && ids!=std::vector<int64_t>{0})throw std::runtime_error("lookup reordered outer prefix");
}
}
int main(){for(bool bad_first:{false,true})for(uint64_t offset:{0,1})run(bad_first,offset);std::cout<<"domain finite prefix and OFFSET error demand valid\n";}
