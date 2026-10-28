#include <set>
#include <algorithm>
#include "../../src/master/planning/domain_lowering.hpp"
#include "../../src/master/planning/scoped_errors.hpp"
#include "cspark/plan/bound_subquery.hpp"
#include <iostream>
using namespace cspark;
Expression column(const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});}
int main(){
 auto hidden=scalar_expression("__cspark_scalar_value",{integer_expression(7),integer_expression(2)});
 auto branch=case_expression({comparison_expression("=",integer_expression(0),integer_expression(1)),hidden,integer_expression(9)});
 auto lifted=lift_scoped_errors(branch);
 if(!lifted.deferred || expression_sql(lifted.value).find("__cspark_scalar_value")!=std::string::npos)throw std::runtime_error("guard not lifted");

 BoundOperatorGraph g;g.operators.version=66;
 LocalPlanNode outer;outer.id=1;outer.kind=LocalNodeKind::Values;outer.schema={{1,"outer",{},true}};outer.expressions={integer_expression(1),integer_expression(1),null_expression()};
 LocalPlanNode rhs;rhs.id=2;rhs.kind=LocalNodeKind::Values;rhs.schema={{2,"inner",{},true}};rhs.expressions={integer_expression(1),integer_expression(2),null_expression()};
 LocalPlanNode filter;filter.id=3;filter.kind=LocalNodeKind::Filter;filter.children={2};filter.schema=rhs.schema;filter.predicate=comparison_expression("<",column(rhs.schema[0]),scalar_expression("__cspark_bound_parameter",{null_expression(),integer_expression(1)}));
 g.operators.nodes={outer,rhs,filter};BoundScalarSubquery q{1,3,{{}}};auto marker=scalar_expression("__cspark_bound_subquery",{null_expression(),integer_expression(1),column(outer.schema[0])});uint32_t root=1;
 auto value=lower_domain_subquery(g,q,marker,root);LocalPlanNode project;project.id=1000;project.kind=LocalNodeKind::Project;project.children={root};project.schema={{3,"result",{},true}};project.expressions={value};g.operators.nodes.push_back(project);g.operators.outputs={{1,1000,true}};
 std::set<uint32_t> live;std::function<void(uint32_t)> visit=[&](uint32_t id){if(!live.insert(id).second)return;for(auto &n:g.operators.nodes)if(n.id==id)for(auto child:n.children)visit(child);};visit(1000);auto &ns=g.operators.nodes;ns.erase(std::remove_if(ns.begin(),ns.end(),[&](const auto &n){return !live.count(n.id);}),ns.end());
 validate_local_plan(g.operators);std::cout<<"domain graph valid\n";
}
