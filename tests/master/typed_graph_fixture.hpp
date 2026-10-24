#pragma once
#include "cspark/master/planning.hpp"

// A shared multi-output producer, independent branches and a reconvergent result.
inline cspark::DatasetGraph diamond_fixture(const std::filesystem::path &a,const std::filesystem::path &b,
    cspark::Schema schema={{17,"k",{},true},{18,"v",{},true}}) {
    using namespace cspark;
    const auto column=[](uint32_t input,const ColumnField &field) {
        return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,field.type,field.nullable,input,field.id,{},field.name,0,{}});
    };
    LocalPlan identity;identity.inputs={{0,schema}};
    LocalPlanNode input;input.schema=schema;
    identity.nodes={input};identity.outputs={{0,0,true},{9,0,true}};
    DatasetGraph graph;graph.result_dataset=6;
    graph.datasets={{1,schema,TableDefinition({a,b},schema)},{2,schema,{}},{8,schema,{}},
        {3,schema,{}},{4,schema,{}},{6,schema,{}}};
    graph.operators.push_back({1,identity,{{1,0,DataDistribution::Preserve,0}},{{0,2},{9,8}}});
    for(uint32_t branch=0;branch<2;++branch) {
        auto local=identity;local.outputs.resize(1);
        LocalPlanNode filter;filter.id=1;filter.kind=LocalNodeKind::Filter;
        filter.children={0};filter.schema=schema;
        filter.predicate=comparison_expression(branch?"<=":">=",column(0,schema[0]),integer_expression(branch?2:1));
        local.nodes.push_back(filter);local.outputs[0].node=1;
        graph.operators.push_back({branch+2,local,{{2,0,DataDistribution::Hash,schema[0].id}},{{0,branch+3}}});
    }
    LocalPlan united;united.inputs={{0,schema},{1,schema}};
    auto right=input;right.id=1;right.input_port=1;
    LocalPlanNode root;root.id=2;root.kind=LocalNodeKind::UnionAll;root.children={0,1};root.schema=schema;
    united.nodes={input,right,root};united.outputs={{0,2,true}};
    graph.operators.push_back({4,united,{{3,0,DataDistribution::Hash,schema[0].id},{4,1,DataDistribution::Hash,schema[0].id}},{{0,6}}});
    return graph;
}
