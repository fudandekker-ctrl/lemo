#include "../../src/master/planning/subquery_lowering.hpp"
#include "cspark/plan/bound_subquery.hpp"
#include "cspark/master/relational_planning.hpp"
#include <algorithm>
#include <iostream>
#include <fstream>
#include <stdexcept>
using namespace cspark;
namespace {
void check(bool ok) { if(!ok)throw std::runtime_error("bound scalar assertion failed"); }
void rejects(const std::function<void()> &f) {try{f();}catch(const std::exception &){return;}throw std::runtime_error("invalid semantic plan accepted");}
Expression col(const ColumnField &f) {return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});}
BoundPlan fixture() {
    BoundPlan p;p.format_version=6;p.graph=BoundOperatorGraph{};auto &g=p.graph->operators;g.version=58;
    Schema left{{1,"id",{},true}},right{{1,"key",{},true},{2,"value",{},true}};
    TableDefinition a;a.schema=left;TableDefinition b;b.schema=right;p.graph->sources={{1,"a","a",a},{2,"b","b",b}};
    g.inputs={{1,left},{2,right}};
    LocalPlanNode l;l.id=1;l.schema=left;l.input_port=1;g.nodes.push_back(l);
    LocalPlanNode r;r.id=2;r.schema=right;r.input_port=2;g.nodes.push_back(r);
    LocalPlanNode filter;filter.id=3;filter.kind=LocalNodeKind::Filter;filter.children={2};filter.schema=right;
    filter.predicate=comparison_expression("=",col(right[0]),scalar_expression("__cspark_bound_parameter",{null_expression(),integer_expression(1)}));g.nodes.push_back(filter);
    LocalPlanNode value;value.id=4;value.kind=LocalNodeKind::Project;value.children={3};value.schema={{1,"value",{},true}};value.expressions={col(right[1])};g.nodes.push_back(value);
    auto scalar=scalar_expression("__cspark_bound_subquery",{null_expression(),integer_expression(1),col(left[0])});
    LocalPlanNode result;result.id=5;result.kind=LocalNodeKind::Project;result.children={1};result.schema={{1,"id",{},true},{2,"scalar",{},true}};
    result.expressions={col(left[0]),case_expression({comparison_expression("=",col(left[0]),integer_expression(0)),null_expression(),scalar})};g.nodes.push_back(result);
    g.outputs={{0,5,true},{1,4,false}};p.graph->subqueries={{1,4,{{}}}};return p;
}
}
int main(int argc,char **argv) {try {
    if(argc==3){auto p=read_bound_plan(argv[1]);auto lowered=lower_bound_subqueries(p);std::ofstream(argv[2])<<encode_bound_plan(lowered);return 0;}
    auto p=fixture();auto wire=encode_bound_plan(p);check(encode_bound_plan(decode_bound_plan(wire))==wire);
    TableCatalog tables;
    for(const auto &source:p.graph->sources)tables.emplace(source.table,TableDefinition({"/tmp/bound-scalar-fixture.parquet"},source.definition.schema));
    RelationalOptimizerOptions options;options.enabled=false;
    auto compiled=compile_bound_graph(p,tables,3,JoinStrategy::Shuffle,{},options);check(!compiled.plan.stages.empty());
    const auto lowered=lower_bound_subqueries(p);check(encode_bound_plan(p)==wire);check(lowered.format_version==4 && lowered.graph->subqueries.empty());
    const auto &g=lowered.graph->operators;check(g.outputs.size()==1);
    check(std::count_if(g.nodes.begin(),g.nodes.end(),[](const auto &n){return n.kind==LocalNodeKind::LeftJoin;})==1);
    const auto &result=*std::find_if(g.nodes.begin(),g.nodes.end(),[](const auto &n){return n.id==5;});
    check(result.expressions[1]->kind==ExpressionKind::Case && result.expressions[1]->children.back()->name=="__cspark_scalar_value");
    for(auto n:g.nodes)visit_bound_expressions(n,[](Expression &e){std::function<void(const Expression &)> walk=[&](const Expression &v){check(!is_bound_marker(v));for(const auto &c:v->children)walk(c);};walk(e);});
    auto bad=p;bad.format_version=5;rejects([&]{encode_bound_plan(bad);});
    bad=p;bad.graph->subqueries[0].parameters.push_back({});rejects([&]{encode_bound_plan(bad);});
    bad=p;bad.graph->subqueries[0].parameters[0]={TypeKind::Integer};rejects([&]{encode_bound_plan(bad);});
    bad=p;bad.graph->subqueries[0].root=999;rejects([&]{encode_bound_plan(bad);});
    bad=p;bad.graph->operators.outputs[1].required=true;rejects([&]{encode_bound_plan(bad);});
    bad=p;bad.graph->operators.nodes[2].predicate=comparison_expression("<",col(bad.graph->operators.nodes[1].schema[0]),scalar_expression("__cspark_bound_parameter",{null_expression(),integer_expression(1)}));
    rejects([&]{lower_bound_subqueries(bad);});
    auto legacy=lowered;legacy.graph->operators.outputs[0].id=37;
    check(encode_bound_plan(decode_bound_plan(encode_bound_plan(legacy)))==encode_bound_plan(legacy));
    rejects([&]{decode_bound_plan(wire+"tail");});
    rejects([&]{expression_sql(scalar_expression("__cspark_bound_parameter",{null_expression(),integer_expression(1)}));});
    std::cout<<"PASS semantic scope codec, strict correlation, candidate/count lowering and conditional guard\n";
} catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
