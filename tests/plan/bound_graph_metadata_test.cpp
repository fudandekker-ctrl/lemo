#include "cspark/plan/bound_plan.hpp"
#include <functional>
#include <iostream>

using namespace cspark;
namespace {
void check(bool condition,const char *message) {
    if(!condition)throw std::runtime_error(message);
}
void rejects(const std::function<void()> &operation) {
    try {operation();}catch(const std::exception &){return;}
    throw std::runtime_error("malformed compile graph accepted");
}
Expression column(const ColumnField &field) {
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,field.type,field.nullable,0,field.id,{},field.name,0,{}});
}
BoundPlan base() {
    BoundPlan plan;plan.format_version=7;plan.graph=BoundOperatorGraph{};
    auto &graph=plan.graph->operators;graph.version=69;
    LocalPlanNode values;values.id=1;values.kind=LocalNodeKind::Values;values.schema={{1,"a",{},false}};values.expressions={integer_expression(1)};
    graph.nodes={values};graph.outputs={{0,1,true}};return plan;
}
BoundPlan roundtrip(const BoundPlan &plan) {
    auto wire=encode_bound_plan(plan);auto decoded=decode_bound_plan(wire);
    check(encode_bound_plan(decoded)==wire,"compile graph roundtrip changed representation");return decoded;
}
void aggregate_metadata() {
    auto plan=base();auto &g=*plan.graph;
    g.operators.nodes[0].schema.push_back({2,"b",{},false});g.operators.nodes[0].expressions.push_back(integer_expression(2));
    const auto input=g.operators.nodes[0].schema;
    LocalPlanNode aggregate;aggregate.id=2;aggregate.kind=LocalNodeKind::Aggregate;aggregate.children={1};
    aggregate.expressions={column(input[0])};aggregate.schema={input[0],input[1],{3,"total",sum_type({}),true}};
    aggregate.aggregates={{LocalAggregateKind::Sum,column(input[1])}};
    g.operators.nodes.push_back(aggregate);g.operators.outputs={{0,2,true}};
    g.aggregate_passthroughs={{2,column(input[1]),input[1]}};
    g.aggregate_filters={{2,0,comparison_expression(">",column(input[0]),integer_expression(0))}};
    g.aggregate_demands={{2,{0}}};g.blocking_demands={{2,true}};
    rejects([&]{validate_local_plan(g.operators);});
    auto decoded=roundtrip(plan);
    check(decoded.graph->operators.nodes.back().expressions.size()==1 && decoded.graph->aggregate_passthroughs.size()==1,"passthrough witness mutated owned grouping");
    check(decoded.graph->blocking_demands.size()==1 && decoded.graph->blocking_demands[0].complete,"blocking input demand lost");
    auto malformed=encode_bound_plan(plan);const auto flag=malformed.find("blocking_demand 2 1");check(flag!=std::string::npos,"missing blocking wire record");
    malformed.replace(flag,std::string("blocking_demand 2 1").size(),"blocking_demand 2 2");rejects([&]{decode_bound_plan(malformed);});
    auto global_plan=plan;global_plan.graph->operators.nodes[1].expressions.clear();global_plan.graph->operators.nodes[1].schema.erase(global_plan.graph->operators.nodes[1].schema.begin());
    global_plan.graph->aggregate_passthroughs[0].expression=integer_expression(7);global_plan.graph->aggregate_passthroughs[0].global=true;
    check(roundtrip(global_plan).graph->aggregate_passthroughs[0].global,"global passthrough proof lost");
    auto multiple=plan;multiple.graph->operators.nodes[0].schema.push_back({3,"c",{},false});multiple.graph->operators.nodes[0].expressions.push_back(integer_expression(3));
    const ColumnField extra{4,"c",{},false};multiple.graph->operators.nodes[1].schema.insert(multiple.graph->operators.nodes[1].schema.begin()+2,extra);
    multiple.graph->aggregate_passthroughs.push_back({2,column(multiple.graph->operators.nodes[0].schema.back()),extra,false});roundtrip(multiple);
    multiple.graph->aggregate_passthroughs[1].global=true;rejects([&]{validate_bound_plan(multiple);});
    auto bad=plan;bad.graph->blocking_demands.push_back({2,false});rejects([&]{validate_bound_plan(bad);});
    bad=plan;bad.graph->blocking_demands[0].node=1;rejects([&]{validate_bound_plan(bad);});
    bad=plan;bad.graph->aggregate_passthroughs[0].field.id=9;rejects([&]{validate_bound_plan(bad);});
    bad=plan;bad.graph->aggregate_filters[0].index=1;rejects([&]{validate_bound_plan(bad);});
    bad=plan;bad.graph->aggregate_demands[0].transitions.push_back(1);rejects([&]{validate_bound_plan(bad);});
    bad=plan;bad.graph->aggregate_filters.push_back(bad.graph->aggregate_filters.front());rejects([&]{validate_bound_plan(bad);});
    auto empty=base();LocalPlanNode cardinality;cardinality.id=2;cardinality.kind=LocalNodeKind::Aggregate;cardinality.children={1};cardinality.schema={{1,"present",{},false}};
    empty.graph->operators.nodes.push_back(cardinality);empty.graph->operators.outputs={{0,2,true}};
    empty.graph->empty_aggregates={{2,cardinality.schema[0]}};empty.graph->aggregate_demands={{2,{}}};
    check(roundtrip(empty).graph->operators.nodes.back().aggregates.empty(),"empty aggregate witness selected a state");
    empty.graph->empty_aggregates[0].field.nullable=true;rejects([&]{validate_bound_plan(empty);});
}
void slices_and_series() {
    auto plan=base();auto &g=*plan.graph;LocalPlanNode limit;limit.id=2;limit.kind=LocalNodeKind::Limit;limit.children={1};limit.schema=g.operators.nodes[0].schema;
    g.operators.nodes.push_back(limit);g.operators.outputs={{0,2,true}};g.slices={{2,integer_expression(-1),integer_expression(-2),false}};
    auto decoded=roundtrip(plan);check((*decoded.graph->slices[0].limit)->integer==-1,"negative bound evaluated at validation");
    auto bad=plan;bad.graph->slices[0].limit=column({9,"missing",{},false});rejects([&]{validate_bound_plan(bad);});
    bad=plan;bad.graph->operators.nodes[1].limit=1;rejects([&]{validate_bound_plan(bad);});
    plan=base();auto &series=plan.graph->operators.nodes[0];series.kind=LocalNodeKind::IntegerSeries;
    series.expressions={cast_expression(add_expression(integer_expression(INT64_MAX),integer_expression(1)),{}),integer_expression(0),integer_expression(0)};
    rejects([&]{validate_local_plan(plan.graph->operators);});
    decoded=roundtrip(plan);check(decoded.graph->operators.nodes[0].expressions[0]->kind==ExpressionKind::Cast && decoded.graph->operators.nodes[0].expressions[0]->children[0]->kind==ExpressionKind::Add,"series argument folded by structural witness");
    plan.graph->operators.nodes[0].expressions[0]=column({1,"a",{},false});rejects([&]{validate_bound_plan(plan);});
}
void rankings_and_project_set() {
    auto plan=base();auto &g=*plan.graph;const auto input=g.operators.nodes[0].schema;
    LocalPlanNode rank;rank.id=2;rank.kind=LocalNodeKind::WindowAggregate;rank.children={1};rank.schema=input;
    rank.schema.push_back({2,"row_number",{},false});rank.schema.push_back({3,"percent_rank",{TypeKind::Double},false});
    rank.window_rankings={LocalNodeKind::WindowRowNumber,LocalNodeKind::WindowPercentRank};rank.expressions={column(input[0])};rank.sort_keys={{column(input[0]),false,false}};
    rank.rows_frame=LocalRowsFrame{LocalWindowBoundary::Preceding,LocalWindowBoundary::CurrentRow,1,0,false};
    g.operators.nodes.push_back(rank);g.operators.outputs={{0,2,true}};
    rejects([&]{validate_local_plan(g.operators);});
    const auto decoded=roundtrip(plan);check(decoded.graph->operators.nodes.size()==2 && decoded.graph->operators.nodes[1].aggregates.empty(),"ranking witness escaped into raw graph");
    auto bad=plan;bad.graph->operators.nodes[1].schema.back().nullable=true;rejects([&]{validate_bound_plan(bad);});
    bad=plan;bad.graph->operators.nodes[1].sort_keys[0].expression=column({9,"missing",{},false});rejects([&]{validate_bound_plan(bad);});
    bad=plan;bad.graph->operators.nodes[1].rows_frame->start=LocalWindowBoundary::UnboundedFollowing;rejects([&]{validate_bound_plan(bad);});
    plan=base();auto &project_graph=*plan.graph;LocalPlanNode project;project.id=2;project.kind=LocalNodeKind::Project;project.children={1};project.schema={{2,"series",{},false}};
    project.expressions={scalar_expression("__cspark_bound_series_value",{null_expression(),integer_expression(2)})};
    project_graph.operators.nodes.push_back(project);project_graph.operators.outputs={{0,2,true}};
    project_graph.project_sets={{2,{2,"__series_value",{},false},integer_expression(1),integer_expression(3),integer_expression(1)}};
    project_graph.blocking_demands={{2,true}};
    check(roundtrip(plan).graph->project_sets.size()==1,"ProjectSet metadata missing");
    bad=plan;bad.graph->project_sets[0].output_field.id=1;rejects([&]{validate_bound_plan(bad);});
    bad=plan;bad.graph->project_sets[0].step=null_expression({TypeKind::Integer});rejects([&]{validate_bound_plan(bad);});
}
void scoped_producers() {
    for(auto kind:{BoundSubqueryKind::Scalar,BoundSubqueryKind::Exists,BoundSubqueryKind::Any,BoundSubqueryKind::All,BoundSubqueryKind::TrueOnly}) {
        auto plan=base();auto &g=*plan.graph;auto rhs=g.operators.nodes[0];rhs.id=2;
        g.operators.nodes.push_back(rhs);g.subqueries={{1,2,{},kind}};g.shared_roots={2};g.shared_scopes={{2,1}};
        Expression value;
        if(kind==BoundSubqueryKind::Scalar)value=scalar_expression("__cspark_bound_subquery",{null_expression(),integer_expression(1)});
        else if(kind==BoundSubqueryKind::Exists)value=scalar_expression("__cspark_bound_exists",{null_expression({TypeKind::Boolean}),integer_expression(1)});
        else {
            auto nullable=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},"",0,{}});
            const auto output=scalar_expression("__cspark_bound_mark_output",{null_expression(),integer_expression(1),nullable});
            value=scalar_expression(kind==BoundSubqueryKind::TrueOnly?"__cspark_bound_mark_true":"__cspark_bound_mark",
                {null_expression({TypeKind::Boolean}),integer_expression(1),comparison_expression("=",column(rhs.schema[0]),output)});
        }
        LocalPlanNode project;project.id=3;project.kind=LocalNodeKind::Project;project.children={1};project.schema={{1,"result",value->type,value->nullable}};project.expressions={value};
        g.operators.nodes.push_back(project);g.operators.outputs={{0,3,true},{1,2,false}};
        check(roundtrip(plan).graph->subqueries[0].kind==kind,"subquery kind lost during codec");
        auto bad=plan;bad.graph->shared_scopes.push_back({2,1});rejects([&]{validate_bound_plan(bad);});
        bad=plan;bad.graph->shared_scopes[0].scope=99;rejects([&]{validate_bound_plan(bad);});
    }
}
void nested_capture_scopes() {
    const auto parameter=[](uint32_t id){return scalar_expression("__cspark_bound_parameter",{null_expression(),integer_expression(id)});};
    const auto scalar=[](uint32_t id,std::vector<Expression> captures){
        std::vector<Expression> args{null_expression(),integer_expression(id)};args.insert(args.end(),captures.begin(),captures.end());
        return scalar_expression("__cspark_bound_subquery",std::move(args));
    };
    auto plan=base();auto &g=*plan.graph;
    LocalPlanNode outer;outer.id=2;outer.kind=LocalNodeKind::Project;outer.children={1};outer.schema={{1,"captured",{},true}};outer.expressions={parameter(1)};
    LocalPlanNode caller;caller.id=3;caller.kind=LocalNodeKind::Project;caller.children={1};caller.schema={{1,"result",{},true}};caller.expressions={scalar(1,{integer_expression(10),integer_expression(20)})};
    g.operators.nodes.push_back(outer);g.operators.nodes.push_back(caller);g.operators.outputs={{0,3,true},{1,2,false}};
    g.subqueries={{1,2,{{},{}},BoundSubqueryKind::Scalar}};
    roundtrip(plan); // v7 preserves a complete capture vector, including slot 2.
    auto bad=plan;bad.format_version=6;rejects([&]{validate_bound_plan(bad);});
    LocalPlanNode inner=outer;inner.id=4;inner.schema[0].name="inner_value";
    g.operators.nodes.push_back(inner);g.subqueries.push_back({2,4,{{}},BoundSubqueryKind::Scalar});g.operators.outputs.push_back({2,4,false});
    g.operators.nodes[1].expressions={scalar(2,{parameter(1)})};roundtrip(plan);
    bad=plan;bad.graph->operators.nodes[1].expressions={scalar(2,{parameter(3)})};rejects([&]{validate_bound_plan(bad);});
    bad=plan;bad.graph->operators.nodes[3].expressions={scalar(1,{parameter(1),integer_expression(2)})};rejects([&]{validate_bound_plan(bad);});
    LocalPlanNode limit;limit.id=5;limit.kind=LocalNodeKind::Limit;limit.children={4};limit.schema=inner.schema;
    g.operators.nodes.push_back(limit);g.subqueries[1].root=5;g.operators.outputs[2].node=5;g.slices={{5,parameter(1),{},false}};roundtrip(plan);
    bad=plan;bad.graph->slices[0].limit=parameter(2);rejects([&]{validate_bound_plan(bad);});
    g.slices.clear();g.operators.nodes.pop_back();g.subqueries[1].root=4;g.operators.outputs[2].node=4;
    LocalPlanNode shared=outer;shared.id=6;g.operators.nodes.push_back(shared);g.shared_roots={6};g.shared_scopes={{6,1}};
    g.operators.nodes[3].children={6};g.operators.nodes[3].expressions={column(shared.schema[0])};roundtrip(plan);
    bad=plan;bad.graph->operators.nodes[2].children={6};rejects([&]{validate_bound_plan(bad);});
    // q1->q2 is an ancestor path, but an additional main->q2 call escapes
    // q1's defining CTE scope. Reachability alone must not admit this graph.
    bad=plan;bad.graph->operators.nodes[2].schema.push_back({2,"escaped",{},true});
    bad.graph->operators.nodes[2].expressions.push_back(scalar(2,{integer_expression(30)}));
    rejects([&]{validate_bound_plan(bad);});
}
void expression_transport() {
    const auto expression=add_expression(integer_expression(1),integer_expression(2));
    const auto wire=encode_plan_expression(expression);check(decode_plan_expression(wire)->kind==ExpressionKind::Add,"expression codec kind");
    rejects([&]{decode_plan_expression(wire+" trailing");});
    rejects([&]{decode_plan_expression("expression 999 0 0 0 0 0 0 \"\" 0 0");});
    rejects([&]{decode_plan_expression("expression 1 0 0 0 2 0 0 \"\" 0 0");});
    auto deep=integer_expression(0);for(int i=0;i<65;++i)deep=add_expression(deep,integer_expression(1));rejects([&]{encode_plan_expression(deep);});
    for(uint32_t version:{4u,5u,6u}){auto legacy=base();legacy.format_version=version;check(roundtrip(legacy).format_version==version,"legacy graph version changed");}
    auto plan=base();rejects([&]{decode_bound_plan(encode_bound_plan(plan)+" trailing");});auto wire_plan=encode_bound_plan(plan);wire_plan.replace(0,std::string("CSPARK_BOUND_PLAN 7").size(),"CSPARK_BOUND_PLAN 8");rejects([&]{decode_bound_plan(wire_plan);});
    plan.format_version=5;plan.graph->slices={{1,integer_expression(1),{},false}};rejects([&]{validate_bound_plan(plan);});
}
}
int main() {
    try {aggregate_metadata();slices_and_series();rankings_and_project_set();scoped_producers();nested_capture_scopes();expression_transport();}
    catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
    return 0;
}
