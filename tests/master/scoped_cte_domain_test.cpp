#include "../../tests/legacy/master/domain_lowering.hpp"
#include "cspark/plan/bound_subquery.hpp"
#include "cspark/worker/local_plan.hpp"
#include "cspark/executor/executor.hpp"
#include <algorithm>
#include <set>
#include <iostream>
using namespace cspark;
Expression c(const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});}
int main(){BoundOperatorGraph graph;auto &g=graph.operators;g.version=68;
 LocalPlanNode outer;outer.id=1;outer.kind=LocalNodeKind::Values;outer.schema={{1,"outer",{},false}};outer.expressions={integer_expression(1),integer_expression(2)};
 LocalPlanNode seed;seed.id=2;seed.kind=LocalNodeKind::Values;seed.schema={{2,"seed",{},false}};seed.expressions={integer_expression(1)};
 auto parameter=scalar_expression("__cspark_bound_parameter",{null_expression(),integer_expression(1)});
 LocalPlanNode cte_seed=seed;cte_seed.id=3;cte_seed.schema={{3,"cte_seed",{},false}};cte_seed.expressions={integer_expression(1),integer_expression(2)};
 LocalPlanNode cte;cte.id=4;cte.kind=LocalNodeKind::Project;cte.children={3};cte.schema={{4,"cte",{},true}};cte.expressions={scalar_expression("__cspark_scalar_value",{parameter,case_expression({comparison_expression("=",c(cte_seed.schema[0]),integer_expression(2)),integer_expression(2),integer_expression(1)})})};
 LocalPlanNode reader;reader.id=5;reader.kind=LocalNodeKind::Project;reader.children={4};reader.schema={{5,"read",{},true}};reader.expressions={c(cte.schema[0])};
 LocalPlanNode parent;parent.id=6;parent.kind=LocalNodeKind::Project;parent.children={2};parent.schema={{6,"parent",{},true}};parent.expressions={scalar_expression("__cspark_bound_subquery",{null_expression(),integer_expression(2),parameter})};
 LocalPlanNode cap;cap.id=7;cap.kind=LocalNodeKind::Limit;cap.children={5};cap.schema=reader.schema;cap.limit=1;g.nodes={outer,seed,cte_seed,cte,reader,parent,cap};graph.shared_roots={4};graph.shared_scopes={{4,1}};graph.subqueries={{1,6,{{}}},{2,7,{{}}}};
 ScopedDomainContext context;std::function<Expression(const Expression &,uint32_t&)> nested;
 nested=[&](const Expression &e,uint32_t &input)->Expression{if(is_bound_marker(e) && e->name=="__cspark_bound_subquery"){auto id=uint32_t(e->children[1]->integer);auto found=std::find_if(graph.subqueries.begin(),graph.subqueries.end(),[&](const auto &q){return q.id==id;});return lower_domain_subquery(graph,*found,e,input,nested,&context);}auto value=*e;value.children.clear();for(const auto &child:e->children)value.children.push_back(nested(child,input));return std::make_shared<const BoundExpression>(std::move(value));};
 uint32_t root=1;auto expression=lower_domain_subquery(graph,graph.subqueries[0],scalar_expression("__cspark_bound_subquery",{null_expression(),integer_expression(1),c(outer.schema[0])}),root,nested,&context);
 LocalPlanNode result;result.id=1000;result.kind=LocalNodeKind::Project;result.children={root};result.schema={{9,"result",{},true}};result.expressions={case_expression({comparison_expression("=",integer_expression(0),integer_expression(1)),expression,integer_expression(9)})};g.nodes.push_back(result);g.outputs={{0,1000,true}};
 std::set<uint32_t> live;std::function<void(uint32_t)> visit=[&](uint32_t id){if(!live.insert(id).second)return;auto found=std::find_if(g.nodes.begin(),g.nodes.end(),[&](const auto &n){return n.id==id;});for(auto child:found->children)visit(child);};visit(1000);g.nodes.erase(std::remove_if(g.nodes.begin(),g.nodes.end(),[&](const auto &n){return !live.count(n.id);}),g.nodes.end());validate_local_plan(g);
 DuckDBExecutor executor("/tmp/cspark-ancestor-cte");std::vector<int64_t> values;execute_local_output(g,{},0,executor,"/tmp/cspark-ancestor-cte",[&](duckdb_data_chunk chunk){auto data=(int64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0));for(idx_t i=0;i<duckdb_data_chunk_get_size(chunk);++i)values.push_back(data[i]);return true;});std::sort(values.begin(),values.end());if(values!=std::vector<int64_t>{9,9})throw std::runtime_error("ancestor CTE values differ");auto final=std::find_if(g.nodes.begin(),g.nodes.end(),[](const auto &node){return node.id==1000;});final->expressions={expression};
 bool failed=false;try{execute_local_output(g,{},0,executor,"/tmp/cspark-ancestor-cte",[](duckdb_data_chunk){return true;});}catch(const DuckDBQueryError &error){failed=std::string(error.what()).find("more than one row")!=std::string::npos;}
 if(!failed)throw std::runtime_error("descendant slice hid materialized CTE error");
 std::cout<<"ancestor CTE domain and deferred error valid\n";
}
