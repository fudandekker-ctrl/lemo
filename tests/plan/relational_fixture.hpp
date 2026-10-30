#pragma once
#include <algorithm>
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

// Four-way bag with two avoidable Cartesian intermediates. Every source uses
// the same field IDs: resolution must include the relation coordinate.
inline cspark::BoundPlan relational_rbo_fixture() {
    using namespace cspark;
    const auto col = [](uint32_t side, const ColumnField &f) {
        return std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}});
    };
    Schema source{{17,"k",{},true},{18,"v",{},true},{99,"unused",{},true}};
    BoundPlan plan; plan.format_version=4; plan.graph=BoundOperatorGraph{};
    auto &b=*plan.graph; auto &g=b.operators;
    for(uint32_t i=1;i<=4;++i) {
        b.sources.push_back({i,"rbo"+std::to_string(i),"s",TableDefinition({},source)});
        g.inputs.push_back({i,source});
        LocalPlanNode n;n.id=i;n.input_port=i;n.schema=source;g.nodes.push_back(n);
    }
    LocalPlanNode ab;ab.id=5;ab.kind=LocalNodeKind::InnerJoin;ab.children={1,2};
    ab.predicate=comparison_expression("=",integer_expression(1),integer_expression(1));
    ab.schema={{101,"ak",{},true},{102,"av",{},true},{103,"bk",{},true},{104,"bv",{},true}};
    ab.expressions={col(0,source[0]),col(0,source[1]),col(1,source[0]),col(1,source[1])};
    auto abc=ab;abc.id=6;abc.children={5,3};abc.expressions.clear();
    for(const auto &f:ab.schema)abc.expressions.push_back(col(0,f));
    abc.schema.push_back({105,"ck",{},true});abc.schema.push_back({106,"cv",{},true});
    abc.expressions.push_back(col(1,source[0]));abc.expressions.push_back(col(1,source[1]));
    LocalPlanNode join;join.id=7;join.kind=LocalNodeKind::InnerJoin;join.children={6,4};
    join.schema={{201,"ak",{},true},{202,"av",{},true},{203,"bv",{},true},{204,"cv",{},true},{205,"dv",{},true}};
    join.expressions={col(0,abc.schema[0]),col(0,abc.schema[1]),col(0,abc.schema[3]),col(0,abc.schema[5]),col(1,source[1])};
    join.predicate=boolean_expression(ExpressionKind::And,{
        comparison_expression("=",col(0,abc.schema[0]),col(0,abc.schema[4])),
        comparison_expression("=",col(0,abc.schema[2]),col(1,source[0])),
        comparison_expression("=",col(0,abc.schema[4]),col(1,source[0]))});
    g.nodes.insert(g.nodes.end(),{ab,abc,join});g.outputs={{0,7,true}};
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

inline cspark::BoundPlan relational_left_reassociation_fixture(bool mirrored=false,bool null_safe=false) {
    using namespace cspark;
    const auto col=[](uint32_t side,const ColumnField &f) {
        return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}});
    };
    const Schema sales{{1,"k",{},true},{2,"amount",{},true}};
    const Schema returns{{1,"k",{},true},{2,"refund",{},false}};
    const Schema books{{1,"k",{},true},{2,"category",{TypeKind::Varchar},true}};
    BoundPlan plan;plan.format_version=4;plan.graph=BoundOperatorGraph{};auto &b=*plan.graph;auto &g=b.operators;g.version=70;
    b.sources={{1,"sales","a",TableDefinition({},sales)},{2,"returns","b",TableDefinition({},returns)},{3,"books","c",TableDefinition({},books)}};
    g.inputs={{1,sales},{2,returns},{3,books}};
    for(uint32_t i=1;i<=3;++i){LocalPlanNode n;n.id=i;n.input_port=i;n.schema=b.sources[i-1].definition.schema;g.nodes.push_back(n);}
    const auto equal=[&](Expression a,Expression c) {
        return null_safe?scalar_expression("not",{scalar_expression("distinct_from",{a,c})}):comparison_expression("=",a,c);
    };
    LocalPlanNode left;left.id=4;left.kind=LocalNodeKind::LeftJoin;left.children={1,2};
    left.schema={{11,"sales_key",{},true},{12,"sales_amount",{},true},{13,"return_key",{},true},{14,"return_refund",{},true}};
    auto nullable_refund=returns[1];nullable_refund.nullable=true;
    left.expressions={col(0,sales[0]),col(0,sales[1]),col(1,returns[0]),col(1,nullable_refund)};
    left.predicate=equal(col(0,sales[0]),col(1,returns[0]));g.nodes.push_back(left);
    LocalPlanNode bridge;bridge.id=5;bridge.kind=LocalNodeKind::Project;bridge.children={4};
    bridge.schema={{21,"refund",{},true},{22,"key",{},true},{23,"amount",{},true},{24,"right_key",{},true}};
    bridge.expressions={col(0,left.schema[3]),col(0,left.schema[0]),col(0,left.schema[1]),col(0,left.schema[2])};g.nodes.push_back(bridge);
    LocalPlanNode filter;filter.id=7;filter.kind=LocalNodeKind::Filter;filter.children={3};filter.schema=books;
    filter.predicate=comparison_expression("=",col(0,books[1]),std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},"Books",0,{}}));g.nodes.push_back(filter);
    LocalPlanNode outer;outer.id=6;outer.kind=LocalNodeKind::InnerJoin;
    const uint32_t ab=mirrored?1:0,c=1-ab;outer.children=mirrored?std::vector<uint32_t>{7,5}:std::vector<uint32_t>{5,7};
    outer.schema={{31,"sales_key",{},true},{32,"refund",{},true},{33,"category",{TypeKind::Varchar},true},{34,"amount",{},true}};
    outer.expressions={col(ab,bridge.schema[1]),col(ab,bridge.schema[0]),col(c,books[1]),col(ab,bridge.schema[2])};
    outer.predicate=equal(col(ab,bridge.schema[1]),col(c,books[0]));g.nodes.push_back(outer);g.outputs={{0,6,true}};
    validate_bound_plan(plan);return plan;
}

inline cspark::BoundPlan relational_anti_reassociation_fixture(bool mirrored=false,bool null_safe=false) {
    using namespace cspark;
    auto plan=relational_left_reassociation_fixture(mirrored,null_safe);auto &g=plan.graph->operators;
    const auto at=[&](uint32_t id)->LocalPlanNode & {return *std::find_if(g.nodes.begin(),g.nodes.end(),[&](const auto &n){return n.id==id;});};
    auto &anti=at(4);anti.kind=LocalNodeKind::LeftAntiJoin;anti.schema.resize(2);anti.expressions.resize(2);
    auto &bridge=at(5);bridge.schema={bridge.schema[1],bridge.schema[2]};
    bridge.expressions={bridge.expressions[1],bridge.expressions[2]};
    auto &outer=at(6);outer.schema={outer.schema[0],outer.schema[2],outer.schema[3]};
    outer.expressions={outer.expressions[0],outer.expressions[2],outer.expressions[3]};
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

inline cspark::BoundPlan relational_scalar_cross_fixture(bool condition=false) {
    using namespace cspark;
    auto plan=relational_nested_loop_fixture(condition);
    auto &g=plan.graph->operators;
    LocalPlanNode aggregate;aggregate.id=5;aggregate.kind=LocalNodeKind::Aggregate;
    aggregate.children={1};aggregate.schema=g.nodes[0].schema;
    for(const auto &field:aggregate.schema) {
        auto value=std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Column,field.type,field.nullable,0,field.id,{},field.name,0,{}});
        aggregate.aggregates.push_back({LocalAggregateKind::Max,value});
    }
    g.nodes[2].children[0]=5;g.nodes.push_back(aggregate);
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

inline cspark::BoundPlan relational_grouping_fixture(bool computed=false, bool distinct=false) {
    using namespace cspark;
    auto bound=relational_window_fixture(2);auto &graph=bound.graph->operators;
    graph.version=distinct?17:12;auto &group=graph.nodes.back();const auto source=graph.inputs.front().schema;
    group.kind=LocalNodeKind::GroupingSets;group.aggregates.resize(3);
    group.aggregates[0].distinct=distinct;group.aggregates[1].distinct=distinct;
    group.schema={source[0],source[2]};group.schema[0].id=1;group.schema[1].id=2;
    group.schema.insert(group.schema.end(),{{3,"total",{TypeKind::Decimal,38,2},true},
        {4,"nonnull",{},false},{5,"rows",{},false},{6,"gid",{},false}});
    group.grouping_sets={{0,1},{0},{},{0,1},{}};group.grouping_functions={{0,1}};
    if(computed) {
        group.children={4};LocalPlanNode input;input.id=4;input.kind=LocalNodeKind::UnionAll;
        input.children={1,1};input.schema=source;graph.nodes.push_back(std::move(input));
    }
    validate_bound_plan(bound);return bound;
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

inline cspark::BoundPlan relational_projection_normalization_fixture(unsigned mode) {
    using namespace cspark;
    BoundPlan plan;plan.format_version=4;plan.graph=BoundOperatorGraph{};
    auto &g=*plan.graph;
    const Schema source{{17,"k",{},true},{18,"v",{},true}};
    g.sources={{1,"projection","p",TableDefinition({},source)}};
    g.operators.inputs={{1,source}};g.operators.version=2;
    auto col=[](const ColumnField &field){return std::make_shared<const BoundExpression>(
        BoundExpression{ExpressionKind::Column,field.type,field.nullable,0,field.id,{},field.name,0,{}});};
    LocalPlanNode input;input.id=1;input.input_port=1;input.schema=source;g.operators.nodes.push_back(input);
    uint32_t parent=1,next=2;Schema current=source;
    for(unsigned i=0;i<(mode==0?24u:1u);++i) {
        LocalPlanNode add;add.id=next++;add.kind=LocalNodeKind::Project;add.children={parent};
        add.schema={{101,"k",{},true},{102,"v",{},true},{103,"unused_null",{TypeKind::Integer},true},{104,"unused_zero",{},false}};
        add.expressions={col(current[0]),col(current[1]),cast_expression(null_expression(),{TypeKind::Integer}),integer_expression(0)};
        if(mode==1){add.schema[2].type={};add.expressions[2]=arithmetic_expression(ExpressionKind::Add,col(current[1]),integer_expression(INT64_MAX));}
        if(mode==2){add.schema={{101,"constant",{},true}};add.expressions={integer_expression(1)};}
        if(mode==3){add.schema={{101,"narrow",{TypeKind::Integer},true}};add.expressions={cast_expression(col(current[1]),{TypeKind::Integer})};}
        if(mode==7){add.schema={{101,"typed_null",{TypeKind::Decimal,18,2},true}};add.expressions={cast_expression(null_expression(),{TypeKind::Decimal,18,2})};}
        g.operators.nodes.push_back(add);
        LocalPlanNode drop;drop.id=next++;drop.kind=LocalNodeKind::Project;drop.children={add.id};
        drop.schema={add.schema.begin(),add.schema.begin()+(mode==2 || mode==3 || mode==7?1:2)};
        for(const auto &field:drop.schema)drop.expressions.push_back(col(field));
        if(mode==6) {
            LocalPlanNode limit;limit.id=next++;limit.kind=LocalNodeKind::Limit;limit.children={add.id};limit.schema=add.schema;limit.limit=0;
            g.operators.nodes.push_back(limit);drop.children={limit.id};
        }
        g.operators.nodes.push_back(drop);parent=drop.id;current=drop.schema;
        if(mode==4) {
            auto other=drop;other.id=next++;g.operators.nodes.push_back(other);
            LocalPlanNode united;united.id=next++;united.kind=LocalNodeKind::UnionAll;united.children={drop.id,other.id};united.schema=current;
            g.operators.nodes.push_back(united);parent=united.id;
        }
        if(mode==5){plan.format_version=5;g.shared_roots={add.id};}
    }
    if(mode==1) {
        LocalPlanNode filter;filter.id=next++;filter.kind=LocalNodeKind::Filter;filter.children={parent};filter.schema=current;
        filter.predicate=comparison_expression("<",integer_expression(0),integer_expression(0));
        g.operators.nodes.push_back(filter);parent=filter.id;
    }
    g.operators.outputs={{0,parent,true}};validate_bound_plan(plan);return plan;
}
