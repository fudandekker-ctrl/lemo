#pragma once
#include "cspark/plan/bound_plan.hpp"

inline cspark::BoundPlan relational_join_fixture() {
    using namespace cspark;
    const auto col = [](uint32_t side, const ColumnField &f) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}});
    };
    Schema source{{17,"k",{},true},{18,"v",{},true},{99,"tag",{},true}};
    BoundPlan plan; plan.format_version=4; plan.graph=BoundOperatorGraph{};
    auto &graph=*plan.graph;
    graph.sources={{1,"left","s",TableDefinition({},source)}, {2,"right","s",TableDefinition({},source)}};
    graph.operators.inputs={{1,source},{2,source}};
    LocalPlanNode left;left.id=1;left.input_port=1;left.schema=source;
    auto right=left;right.id=2;right.input_port=2;
    LocalPlanNode join;join.id=3;join.kind=LocalNodeKind::InnerJoin;join.children={1,2};
    join.schema={{71,"build_value",{},true},{72,"probe_value",{},true},{73,"key",{},true}};
    join.expressions={col(1,source[1]),col(0,source[1]),col(0,source[0])};
    join.predicate=boolean_expression(ExpressionKind::And,{
        comparison_expression("=",col(0,source[0]),col(1,source[0])),
        comparison_expression("=",col(0,source[2]),col(1,source[2])),
        comparison_expression(">",col(0,source[1]),col(1,source[1]))});
    LocalPlanNode project;project.id=4;project.kind=LocalNodeKind::Project;project.children={3};
    project.schema={{81,"probe",{},true},{82,"build",{},true},{83,"k",{},true}};
    project.expressions={col(0,join.schema[1]),col(0,join.schema[0]),col(0,join.schema[2])};
    graph.operators.nodes={left,right,join,project};graph.operators.outputs={{0,4,true}};
    validate_bound_plan(plan);return plan;
}

inline cspark::BoundPlan relational_project_fixture() {
    using namespace cspark;
    auto plan=relational_join_fixture();auto &g=*plan.graph;
    g.sources.resize(1);g.operators.inputs.resize(1);g.operators.nodes.resize(1);
    const auto col=[](const ColumnField &f) {
        return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});
    };
    LocalPlanNode project;project.id=2;project.kind=LocalNodeKind::Project;project.children={1};
    project.schema={{51,"key_alias",{},true},{52,"value_alias",{},true},{53,"unused",{},true}};
    for(const auto &f:g.sources.front().definition.schema)project.expressions.push_back(col(f));
    g.operators.nodes.push_back(project);
    project.id=3;project.children={2};project.schema={{61,"v",{},true},{62,"k",{},true}};
    project.expressions={col(g.operators.nodes[1].schema[1]),col(g.operators.nodes[1].schema[0])};
    g.operators.nodes.push_back(project);g.operators.outputs={{0,3,true}};
    validate_bound_plan(plan);return plan;
}
