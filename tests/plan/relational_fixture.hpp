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

inline cspark::BoundPlan relational_null_safe_join_fixture() {
    using namespace cspark;
    auto plan=relational_join_fixture();plan.graph->operators.version=26;
    auto &join=plan.graph->operators.nodes[2];auto parts=(*join.predicate)->children;
    for(size_t i=0;i<2;++i)parts[i]=scalar_expression("not",{scalar_expression("distinct_from",parts[i]->children)});
    join.predicate=boolean_expression(ExpressionKind::And,parts);
    validate_bound_plan(plan);return plan;
}

inline cspark::BoundPlan relational_computed_join_fixture(bool null_safe=false,bool fallible=false) {
    using namespace cspark;
    auto plan=relational_join_fixture();auto &g=plan.graph->operators;g.version=null_safe?26:1;
    auto &join=g.nodes[2];auto parts=(*join.predicate)->children;
    std::vector<Expression> keys;for(const auto &e:parts[0]->children)keys.push_back(cast_expression(e,fallible?DataType{TypeKind::Integer}:DataType{TypeKind::Decimal,38,0}));
    parts[0]=null_safe?scalar_expression("not",{scalar_expression("distinct_from",keys)}):comparison_expression("=",keys[0],keys[1]);
    parts[1]=comparison_expression(">=",parts[1]->children[0],parts[1]->children[1]);
    join.predicate=boolean_expression(ExpressionKind::And,parts);validate_bound_plan(plan);return plan;
}

// A real per-partition computation below the probe prevents source-file
// grouping from hiding unequal Narrow partition mappings in Stage fragments.
inline cspark::BoundPlan relational_partition_join_fixture() {
    using namespace cspark;
    auto plan=relational_join_fixture();auto &g=plan.graph->operators;
    LocalPlanNode filter;filter.id=5;filter.kind=LocalNodeKind::Filter;filter.children={1};filter.schema=g.nodes[0].schema;
    const auto &f=filter.schema[0];
    auto key=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});
    filter.predicate=null_test_expression(key,true);
    g.nodes[2].children[0]=5;g.nodes.insert(g.nodes.begin()+2,filter);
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

inline cspark::BoundPlan relational_reassociation_fixture() {
    using namespace cspark;
    const auto col=[](uint32_t side,const ColumnField &f) {
        return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}});
    };
    Schema dimension{{1,"k",{},true},{2,"zip",{TypeKind::Varchar},true}};
    Schema facts{{1,"ak",{},true},{2,"bk",{},true},{3,"value",{TypeKind::Decimal,18,2},true}};
    BoundPlan plan;plan.format_version=4;plan.graph=BoundOperatorGraph{};auto &b=*plan.graph;auto &g=b.operators;
    b.sources={{1,"addresses","a",TableDefinition({},dimension)},{2,"stores","s",TableDefinition({},dimension)},
               {3,"facts","r",TableDefinition({},facts)}};
    g.inputs={{1,dimension},{2,dimension},{3,facts}};
    for(uint32_t i=1;i<=3;++i){LocalPlanNode n;n.id=i;n.input_port=i;n.schema=i==3?facts:dimension;g.nodes.push_back(n);}
    LocalPlanNode theta;theta.id=4;theta.kind=LocalNodeKind::InnerJoin;theta.children={1,2};
    theta.schema={{11,"address_key",{},true},{12,"store_key",{},true}};
    theta.expressions={col(0,dimension[0]),col(1,dimension[0])};
    auto prefix=[&](uint32_t side) {return scalar_expression("substring",{col(side,dimension[1]),integer_expression(1),integer_expression(5)});};
    theta.predicate=comparison_expression("<>",prefix(0),prefix(1));g.nodes.push_back(theta);
    LocalPlanNode bridge;bridge.id=5;bridge.kind=LocalNodeKind::Project;bridge.children={4};
    bridge.schema={{20,"store",{},true},{21,"address",{},true}};
    bridge.expressions={col(0,theta.schema[1]),col(0,theta.schema[0])};g.nodes.push_back(bridge);
    LocalPlanNode outer;outer.id=6;outer.kind=LocalNodeKind::InnerJoin;outer.children={5,3};
    outer.schema={{31,"value",{TypeKind::Decimal,18,2},true},{32,"address",{},true},{33,"store",{},true}};
    outer.expressions={col(1,facts[2]),col(0,bridge.schema[1]),col(0,bridge.schema[0])};
    outer.predicate=boolean_expression(ExpressionKind::And,{
        comparison_expression("=",col(0,bridge.schema[1]),col(1,facts[0])),
        comparison_expression("=",col(0,bridge.schema[0]),col(1,facts[1]))});
    g.nodes.push_back(outer);g.outputs={{0,6,true}};validate_bound_plan(plan);return plan;
}

// Mixed scalar-state and complete-only aggregates must share complete groups.
inline cspark::BoundPlan relational_complete_aggregate_fixture(cspark::Schema source,bool grouped=true) {
    using namespace cspark;
    const auto col=[](const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});};
    BoundPlan plan;plan.format_version=4;plan.graph=BoundOperatorGraph{};auto &g=*plan.graph;
    g.sources={{1,"source","s",TableDefinition({},source)}};g.operators.version=3;g.operators.inputs={{1,source}};
    LocalPlanNode input;input.id=1;input.input_port=1;input.schema=source;
    LocalPlanNode agg;agg.id=2;agg.kind=LocalNodeKind::Aggregate;agg.children={1};
    if(grouped){agg.expressions={col(source[0])};agg.schema={{101,"key",source[0].type,source[0].nullable}};}
    agg.aggregates={{LocalAggregateKind::Count,col(source[1]),true},{LocalAggregateKind::StddevSamp,col(source[1])},
                    {LocalAggregateKind::Count,col(source[1])},{LocalAggregateKind::Sum,col(source[1])}};
    agg.schema.push_back({201,"ndv",{},false});agg.schema.push_back({202,"sd",{TypeKind::Double},true});
    agg.schema.push_back({203,"n",{},false});agg.schema.push_back({204,"total",sum_type(source[1].type),true});
    g.operators.nodes={input,agg};g.operators.outputs={{0,2,true}};validate_bound_plan(plan);return plan;
}

inline cspark::BoundPlan relational_nested_loop_fixture(bool condition=false) {
    using namespace cspark;
    auto plan=relational_join_fixture();auto &graph=plan.graph->operators;
    graph.version=4;auto &join=graph.nodes[2];join.kind=LocalNodeKind::NestedLoopJoin;
    join.predicate.reset();
    if(condition)join.predicate=comparison_expression(">",join.expressions[1],join.expressions[0]);
    validate_bound_plan(plan);return plan;
}

inline cspark::BoundPlan relational_outer_fixture(cspark::LocalNodeKind kind,unsigned condition) {
    using namespace cspark;
    Schema source{{1,"k",{},true},{2,"v",{},false}};
    BoundPlan plan;plan.format_version=4;plan.graph=BoundOperatorGraph{};auto &g=*plan.graph;
    g.sources={{1,"left","a",TableDefinition({},source)},{2,"right","b",TableDefinition({},source)}};
    g.operators.version=kind==LocalNodeKind::LeftSemiJoin?14:5;g.operators.inputs={{1,source},{2,source}};
    LocalPlanNode left;left.id=1;left.input_port=1;left.schema=source;
    auto right=left;right.id=2;right.input_port=2;
    const auto col=[](unsigned side,const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}});};
    LocalPlanNode join;join.id=3;join.kind=kind;join.children={1,2};
    auto equal=comparison_expression("=",col(0,source[0]),col(1,source[0]));
    auto greater=comparison_expression(">",col(0,source[1]),col(1,source[1]));
    if(condition==0)join.predicate=equal;
    if(condition==1)join.predicate=boolean_expression(ExpressionKind::And,{equal,greater});
    if(condition==2)join.predicate=greater;
    if(condition==4)join.predicate=null_expression({TypeKind::Boolean});
    const bool anti=kind==LocalNodeKind::LeftSemiJoin || kind==LocalNodeKind::LeftAntiJoin || kind==LocalNodeKind::RightAntiJoin;
    for(unsigned side=0;side<2;++side)for(auto field:source){
        if(anti && side!=(kind==LocalNodeKind::RightAntiJoin?1u:0u))continue;
        if(!anti && (kind==LocalNodeKind::FullJoin || (kind==LocalNodeKind::LeftJoin?side==1:side==0)))field.nullable=true;
        join.expressions.push_back(col(side,field));field.id=join.schema.size()+1;field.name=std::string(side?"r":"l")+field.name;join.schema.push_back(field);
    }
    g.operators.nodes={left,right,join};g.operators.outputs={{0,3,true}};validate_bound_plan(plan);return plan;
}

inline cspark::BoundPlan relational_set_fixture(cspark::LocalNodeKind kind) {
    using namespace cspark;
    Schema schema{{1,"k",{TypeKind::Varchar},true},{2,"v",{TypeKind::Decimal,20,2},true},{3,"d",{TypeKind::Date},true}};
    BoundPlan plan;plan.format_version=4;plan.graph=BoundOperatorGraph{};auto &g=*plan.graph;
    g.sources={{1,"left","a",TableDefinition({},schema)},{2,"right","b",TableDefinition({},schema)}};
    g.operators.version=6;g.operators.inputs={{1,schema},{2,schema}};
    LocalPlanNode left;left.id=1;left.input_port=1;left.schema=schema;
    auto right=left;right.id=2;right.input_port=2;
    LocalPlanNode set;set.id=3;set.kind=kind;set.children={1,2};set.schema=schema;
    g.operators.nodes={left,right,set};g.operators.outputs={{0,3,true}};validate_bound_plan(plan);return plan;
}

inline cspark::BoundPlan relational_window_fixture(unsigned partition,bool average=false) {
    using namespace cspark;
    auto plan=relational_set_fixture(LocalNodeKind::Intersect);auto &g=*plan.graph;
    g.sources.resize(1);g.operators.version=7;g.operators.inputs.resize(1);g.operators.nodes.erase(g.operators.nodes.begin()+1);
    const auto source=g.operators.nodes[0].schema;auto &n=g.operators.nodes.back();n.kind=LocalNodeKind::WindowAggregate;n.children={1};
    const auto col=[&](size_t i){const auto &f=source[i];return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});};
    if(partition==1)n.expressions={col(0)};
    if(partition==2)n.expressions={col(0),col(2)};
    if(partition==3){g.operators.version=8;n.expressions={scalar_expression("abs",{col(1)}),col(2)};}
    n.schema.insert(n.schema.end(),{{4,"total",{TypeKind::Decimal,38,2},true},{5,"nonnull",{},false},{6,"rows",{},false},{7,"earliest",{TypeKind::Date},true},{8,"last_key",{TypeKind::Varchar},true}});
    n.aggregates={{LocalAggregateKind::Sum,col(1),false},{LocalAggregateKind::Count,col(1),false},{LocalAggregateKind::CountStar,{},false},{LocalAggregateKind::Min,col(2),false},{LocalAggregateKind::Max,col(0),false}};
    if(average){g.operators.version=8;n.schema.push_back({9,"mean",{TypeKind::Double},true});n.aggregates.push_back({LocalAggregateKind::Average,col(1),false});}
    validate_bound_plan(plan);return plan;
}

inline cspark::BoundPlan relational_rank_fixture(unsigned partition,unsigned order,cspark::LocalNodeKind kind=cspark::LocalNodeKind::WindowRank) {
    using namespace cspark;auto plan=relational_window_fixture(partition);auto &g=plan.graph->operators;
    g.version=kind==LocalNodeKind::WindowRank?9:11;auto &n=g.nodes.back();n.kind=kind;n.aggregates.clear();n.schema.resize(3);
    const auto col=[&](size_t i){const auto &f=n.schema[i];return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});};
    if(order==1)n.sort_keys={{col(1),false,false}};
    if(order==2)n.sort_keys={{col(1),true,true},{col(2),false,false}};
    if(kind==LocalNodeKind::WindowRowNumber){n.sort_keys.push_back({col(0),false,true});n.sort_keys.push_back({col(2),false,false});}
    n.schema.push_back({9,"rank",{},false});validate_bound_plan(plan);return plan;
}

inline cspark::BoundPlan relational_cumulative_fixture(unsigned partition,bool rows) {
    using namespace cspark;auto plan=relational_window_fixture(partition,true);auto &g=plan.graph->operators;
    g.version=10;auto &n=g.nodes.back();n.kind=rows?LocalNodeKind::WindowRows:LocalNodeKind::WindowRange;
    const auto col=[&](size_t i){const auto &f=n.schema[i];return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});};
    n.sort_keys={{col(1),true,true}};
    if(rows){n.sort_keys.push_back({col(0),false,true});n.sort_keys.push_back({col(2),false,false});}
    n.schema.push_back({10,"stddev",{TypeKind::Double},true});n.aggregates.push_back({LocalAggregateKind::StddevSamp,col(1),false});
    validate_bound_plan(plan);return plan;
}
