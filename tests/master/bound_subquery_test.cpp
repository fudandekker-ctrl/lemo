#include "../../tests/legacy/master/subquery_lowering.hpp"
#include "../../tests/legacy/master/semantic_demand.hpp"
#include "../../tests/legacy/master/unique_lowering.hpp"
#include "cspark/master/planning_error.hpp"
#include "cspark/plan/statement.hpp"
#include "cspark/plan/bound_subquery.hpp"
#include "cspark/master/relational_planning.hpp"
#include <algorithm>
#include <iostream>
#include <fstream>
#include <stdexcept>
using namespace cspark;
namespace {
void check(bool ok) { if(!ok)throw std::runtime_error("bound scalar assertion failed"); }
void rejects_at(int line,const std::function<void()> &f) {try{f();}catch(const std::exception &){return;}throw std::runtime_error("invalid semantic plan accepted at line "+std::to_string(line));}
#define rejects(...) rejects_at(__LINE__,__VA_ARGS__)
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
BoundPlan joined_fixture() {
    auto p=fixture();auto &g=p.graph->operators;
    const Schema right{{3,"other_key",{},true}};
    TableDefinition definition;definition.schema=right;p.graph->sources.push_back({3,"c","c",definition});g.inputs.push_back({3,right});
    LocalPlanNode input;input.id=6;input.input_port=3;input.schema=right;g.nodes.push_back(input);
    LocalPlanNode join;join.id=7;join.kind=LocalNodeKind::InnerJoin;join.children={1,6};join.schema={{1,"id",{},true},{2,"other_key",{},true}};
    auto other=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,{},true,1,3,{},"other_key",0,{}});
    join.predicate=comparison_expression("=",col(g.nodes[0].schema[0]),other);join.expressions={col(g.nodes[0].schema[0]),other};g.nodes.push_back(join);
    g.nodes[4].children={7};
    const auto second=scalar_expression("__cspark_bound_parameter",{null_expression(),integer_expression(2)});
    g.nodes[2].predicate=boolean_expression(ExpressionKind::And,{*g.nodes[2].predicate,comparison_expression("=",col(g.nodes[1].schema[1]),second)});
    p.graph->subqueries[0].parameters.push_back({});
    auto guarded=*g.nodes[4].expressions[1];
    guarded.children.back()=scalar_expression("__cspark_bound_subquery",{null_expression(),integer_expression(1),col(join.schema[0]),col(join.schema[1])});
    g.nodes[4].expressions[1]=std::make_shared<const BoundExpression>(std::move(guarded));return p;
}

BoundPlan aggregate_fixture(LocalAggregateKind kind) {
    auto p=fixture();auto &g=p.graph->operators;
    LocalPlanNode aggregate;aggregate.id=6;aggregate.kind=LocalNodeKind::Aggregate;aggregate.children={3};
    aggregate.schema={{1,"value",{},kind!=LocalAggregateKind::CountStar && kind!=LocalAggregateKind::Count}};
    aggregate.aggregates={{kind,kind==LocalAggregateKind::CountStar?std::optional<Expression>{}:std::optional<Expression>{col(g.nodes[1].schema[1])}}};
    g.nodes[3].children={6};g.nodes[3].schema=aggregate.schema;g.nodes[3].expressions={col(aggregate.schema[0])};
    g.nodes.push_back(aggregate);return p;
}

BoundPlan demand_fixture(uint64_t limit, uint64_t offset = 0, bool sorted = false) {
    BoundPlan p; p.format_version = 4; p.graph = BoundOperatorGraph{};
    auto &g = p.graph->operators; g.version = 58;
    LocalPlanNode seed; seed.id = 1; seed.kind = LocalNodeKind::Values;
    seed.schema = {{1, "seed", {}, false}}; seed.expressions = {integer_expression(1)};
    LocalPlanNode values; values.id = 2; values.kind = LocalNodeKind::Values;
    values.children = {1}; values.schema = {{1, "value", {}, true}};
    for (int64_t count : {1, 2, 1}) values.expressions.push_back(
        scalar_expression("__cspark_scalar_value", {null_expression(), integer_expression(count)}));
    g.nodes = {seed, values};
    uint32_t root = 2;
    if (sorted) {
        LocalPlanNode sort; sort.id = 3; sort.kind = LocalNodeKind::Sort;
        sort.children = {root}; sort.schema = values.schema;
        sort.sort_keys = {{col(values.schema[0]), false, false}};
        g.nodes.push_back(sort); root = sort.id;
    }
    LocalPlanNode cap; cap.id = 4; cap.kind = LocalNodeKind::Limit;
    cap.children = {root}; cap.schema = values.schema; cap.limit = limit; cap.offset = offset;
    g.nodes.push_back(cap); g.outputs = {{0, cap.id, true}};
    return p;
}
void check_semantic_demand() {
    for (uint64_t offset : {0u, 1u}) {
        const auto p = demand_fixture(1, offset);
        const auto before = encode_bound_plan(p);
        const auto result = lower_semantic_demand(decode_bound_plan(before));
        check(encode_bound_plan(p) == before);
        check(result.graph->operators.nodes[1].expressions.size() == offset + 1);
    }
    const auto complete = lower_semantic_demand(demand_fixture(1, 0, true));
    check(complete.graph->operators.nodes[1].expressions.size() == 3);
    const auto zero = lower_semantic_demand(demand_fixture(0));
    const auto child = zero.graph->operators.nodes[1].children[0];
    const auto &nodes = zero.graph->operators.nodes;
    auto closed = std::find_if(nodes.begin(), nodes.end(), [&](const auto &n) { return n.id == child; });
    check(closed != nodes.end() && closed->kind == LocalNodeKind::Filter && closed->predicate);

    auto projected = demand_fixture(1);
    auto &g = projected.graph->operators;
    g.nodes[1].kind = LocalNodeKind::Project;
    g.nodes[1].expressions.resize(1);
    const auto result = lower_semantic_demand(projected);
    const auto &r = result.graph->operators.nodes;
    const auto prefix_id = r[1].children[0];
    const auto prefix = std::find_if(r.begin(), r.end(), [&](const auto &n) { return n.id == prefix_id; });
    check(prefix != r.end() && prefix->kind == LocalNodeKind::Limit && prefix->limit == 1);
    // An exclusive projection can move; a shared producer cannot be trimmed.
    projected.format_version = 5; projected.graph->shared_roots = {2};
    const auto shared = lower_semantic_demand(projected);
    check(shared.graph->operators.nodes[1].children[0] == 1);

    auto filtered = demand_fixture(1);
    auto &f = filtered.graph->operators;
    LocalPlanNode filter; filter.id = 3; filter.kind = LocalNodeKind::Filter;
    filter.children = {2}; filter.schema = f.nodes[1].schema;
    filter.predicate = comparison_expression("=", col(filter.schema[0]), integer_expression(7));
    f.nodes.back().children = {3}; f.nodes.push_back(filter);
    bool unsupported = false;
    try { lower_semantic_demand(filtered); }
    catch (const PlanningCapabilityError &) { unsupported = true; }
    check(unsupported);

    auto exclusive = projected;
    exclusive.format_version = 4; exclusive.graph->shared_roots.clear();
    RelationalOptimizerOptions disabled; disabled.enabled = false;
    check(!compile_bound_graph(exclusive, {}, 1, JoinStrategy::Auto, {}, disabled).plan.stages.empty());
}

void check_unique_semantics() {
    BoundPlan p; p.format_version = 7; p.graph = BoundOperatorGraph{};
    auto &g = p.graph->operators; g.version = 52;
    LocalPlanNode values; values.id = 1; values.kind = LocalNodeKind::Values;
    values.schema = {{1, "key", {}, true}, {2, "value", {}, false}};
    values.expressions = {null_expression(), integer_expression(7), null_expression(), integer_expression(8),
        integer_expression(1), integer_expression(9), integer_expression(1), integer_expression(9)};
    LocalPlanNode output; output.id = 2; output.kind = LocalNodeKind::Project;
    output.children = {1}; output.schema = values.schema;
    for (const auto &f : values.schema) output.expressions.push_back(col(f));
    g.nodes = {values, output}; g.outputs = {{0, 2, true}};
    p.graph->uniques = {{2, {1}, {{1, false, true}, {2, true, false}}}};
    const auto wire = encode_bound_plan(p);
    check(encode_bound_plan(decode_bound_plan(wire)) == wire);
    const auto lowered = lower_bound_uniques(p);
    check(encode_bound_plan(p) == wire && lowered.graph->uniques.empty() && lowered.format_version == 4);
    check(std::count_if(lowered.graph->operators.nodes.begin(), lowered.graph->operators.nodes.end(),
        [](const auto &n) { return n.kind == LocalNodeKind::WindowRowNumber; }) == 1);
    RelationalOptimizerOptions disabled; disabled.enabled = false;
    check(!compile_bound_graph(p, {}, 2, JoinStrategy::Auto, {}, disabled).plan.stages.empty());
    auto grouped = p; grouped.graph->uniques[0].keys = {1, 2};
    const auto grouping = lower_bound_uniques(grouped);
    check(std::count_if(grouping.graph->operators.nodes.begin(), grouping.graph->operators.nodes.end(),
        [](const auto &n) { return n.kind == LocalNodeKind::Aggregate; }) == 1);
    auto bad = p; bad.graph->uniques[0].keys = {99}; rejects([&] { encode_bound_plan(bad); });
    bad = p; bad.graph->uniques[0].order[0].field = 99; rejects([&] { encode_bound_plan(bad); });
    bad = p; bad.graph->uniques.push_back(bad.graph->uniques[0]); rejects([&] { encode_bound_plan(bad); });
    bad = p; bad.format_version = 6; rejects([&] { encode_bound_plan(bad); });
}

void check_independent_semantics() {
    for (bool exists : {false, true}) {
        BoundPlan p; p.format_version = 7; p.graph = BoundOperatorGraph{};
        auto &g = p.graph->operators; g.version = 58;
        LocalPlanNode left; left.id = 1; left.kind = LocalNodeKind::Values;
        left.schema = {{1, "left", {}, true}}; left.expressions = {integer_expression(0), integer_expression(0), null_expression()};
        LocalPlanNode rhs = left; rhs.id = 2; rhs.schema[0].name = "right";
        rhs.expressions = {integer_expression(7), null_expression()};
        LocalPlanNode result; result.id = 3; result.kind = LocalNodeKind::Project;
        result.children = {1}; result.expressions = {scalar_expression(exists ? "__cspark_bound_exists" : "__cspark_bound_subquery",
            {null_expression(exists ? DataType{TypeKind::Boolean} : DataType{}), integer_expression(1)})};
        result.schema = {{1, "result", result.expressions[0]->type, result.expressions[0]->nullable}};
        g.nodes = {left, rhs, result}; g.outputs = {{0, 3, true}, {1, 2, false}};
        p.graph->subqueries = {{1, 2, {}, exists ? BoundSubqueryKind::Exists : BoundSubqueryKind::Scalar}};
        const auto wire = encode_bound_plan(p);
        const auto lowered = lower_bound_subqueries(decode_bound_plan(wire));
        check(encode_bound_plan(p) == wire && lowered.graph->subqueries.empty());
        check(lowered.graph->operators.nodes.back().schema == result.schema);
        RelationalOptimizerOptions disabled; disabled.enabled = false;
        check(!compile_bound_graph(p, {}, 2, JoinStrategy::Auto, {}, disabled).plan.stages.empty());
        auto legacy = p; legacy.format_version = 6; rejects([&] { encode_bound_plan(legacy); });
        if (!exists) {
            LocalPlanNode nested = result; nested.id = 4; nested.children = {2};
            p.graph->operators.nodes.push_back(nested);
            p.graph->subqueries.push_back({2, 4, {}});
            p.graph->operators.outputs.push_back({2, 4, false});
            p.graph->operators.nodes[2].expressions = {scalar_expression("__cspark_bound_subquery", {null_expression(), integer_expression(2)})};
            check(!lower_bound_subqueries(p).graph->subqueries.size());
            p.graph->operators.nodes.back().expressions = p.graph->operators.nodes[2].expressions;
            rejects([&] { encode_bound_plan(p); });
        }
    }
}

void check_unique_group_admission_origin() {
    auto plan=fixture();plan.format_version=7;auto &g=plan.graph->operators;
    LocalPlanNode computed;computed.id=7;computed.kind=LocalNodeKind::Project;computed.children={2};computed.schema=g.nodes[1].schema;
    computed.expressions={col(computed.schema[0]),cast_expression(arithmetic_expression(ExpressionKind::Divide,col(computed.schema[1]),integer_expression(0)),computed.schema[1].type)};
    g.nodes[2].children={7};g.nodes.push_back(computed);
    plan.graph->uniques={{4,{2},{}}};
    auto distinct=lower_bound_uniques(plan);
    // A mandatory DISTINCT grouping is not an original PG grouped producer:
    // its ordinary expressions retain their existing execution/error contract.
    (void)lower_bound_subqueries(distinct);
    const auto aggregate=std::find_if(distinct.graph->operators.nodes.begin(),distinct.graph->operators.nodes.end(),[](const auto &node){return node.kind==LocalNodeKind::Aggregate;});
    check(aggregate!=distinct.graph->operators.nodes.end());
    // A native PG no-state Agg is also a deduplication relation.
    distinct.graph->aggregate_demands.push_back({aggregate->id,{}});
    (void)lower_bound_subqueries(distinct);
    // The original grouped aggregate contract remains enforced once actual
    // aggregate states are present, even if the result does not project them.
    aggregate->schema.push_back({3,"count",{},false});
    aggregate->aggregates.push_back({LocalAggregateKind::CountStar,{}});
    distinct.graph->aggregate_demands.back().transitions={1};
    rejects([&]{lower_bound_subqueries(distinct);});
}
}
int main(int argc,char **argv) {try {
    if(argc==3){auto p=read_bound_plan(argv[1]);auto lowered=lower_bound_subqueries(p);std::ofstream(argv[2])<<encode_bound_plan(lowered);return 0;}
    check_semantic_demand();
    check_unique_semantics();
    check_unique_group_admission_origin();
    check_independent_semantics();
    auto p=fixture();auto wire=encode_bound_plan(p);check(encode_bound_plan(decode_bound_plan(wire))==wire);
    TableCatalog tables;
    for(const auto &source:p.graph->sources)tables.emplace(source.table,TableDefinition({"/tmp/bound-scalar-fixture.parquet"},source.definition.schema));
    RelationalOptimizerOptions options;options.enabled=false;
    auto compiled=compile_bound_graph(p,tables,3,JoinStrategy::Shuffle,{},options);check(!compiled.plan.stages.empty());
    const auto lowered=lower_bound_subqueries(p);check(encode_bound_plan(p)==wire);check((lowered.format_version==4 || lowered.format_version==5) && lowered.graph->subqueries.empty());
    const auto &g=lowered.graph->operators;check(g.outputs.size()==1);
    check(std::count_if(g.nodes.begin(),g.nodes.end(),[](const auto &n){return n.kind==LocalNodeKind::LeftJoin;})==1);
    const auto &result=*std::find_if(g.nodes.begin(),g.nodes.end(),[](const auto &n){return n.id==5;});
    check(result.expressions[1]->kind==ExpressionKind::Case && result.expressions[1]->children.back()->name=="__cspark_scalar_value");
    for(auto n:g.nodes)visit_bound_expressions(n,[](Expression &e){std::function<void(const Expression &)> walk=[&](const Expression &v){check(!is_bound_marker(v));for(const auto &c:v->children)walk(c);};walk(e);});
    const auto joined=joined_fixture();const auto joined_wire=encode_bound_plan(joined);
    check(encode_bound_plan(decode_bound_plan(joined_wire))==joined_wire);
    TableCatalog joined_tables;for(const auto &source:joined.graph->sources)joined_tables.emplace(source.table,TableDefinition({"/tmp/joined-scalar-fixture.parquet"},source.definition.schema));
    check(!compile_bound_graph(joined,joined_tables,3,JoinStrategy::Shuffle,{},options).plan.stages.empty());
    auto same_key=joined;
    same_key.graph->operators.nodes[2].predicate=boolean_expression(ExpressionKind::And,{
        comparison_expression("=",col(same_key.graph->operators.nodes[1].schema[0]),scalar_expression("__cspark_bound_parameter",{null_expression(),integer_expression(2)})),
        comparison_expression("=",scalar_expression("__cspark_bound_parameter",{null_expression(),integer_expression(1)}),scalar_expression("__cspark_bound_parameter",{null_expression(),integer_expression(2)}))});
    check(!compile_bound_graph(same_key,joined_tables,3,JoinStrategy::Shuffle,{},options).plan.stages.empty());
    const auto joined_lowered=lower_bound_subqueries(joined);check(encode_bound_plan(joined)==joined_wire);
    check(std::count_if(joined_lowered.graph->operators.nodes.begin(),joined_lowered.graph->operators.nodes.end(),[](const auto &n){return n.kind==LocalNodeKind::InnerJoin;})==1);
    check(std::count_if(joined_lowered.graph->operators.nodes.begin(),joined_lowered.graph->operators.nodes.end(),[](const auto &n){return n.kind==LocalNodeKind::LeftJoin;})==1);
    for(auto kind:{LocalAggregateKind::CountStar,LocalAggregateKind::Count,LocalAggregateKind::Min,LocalAggregateKind::Max}) {
        const auto aggregate=aggregate_fixture(kind);const auto original=encode_bound_plan(aggregate);
        check(encode_bound_plan(decode_bound_plan(original))==original);
        const auto lowered_aggregate=lower_bound_subqueries(aggregate);check(encode_bound_plan(aggregate)==original);
        check(!compile_bound_graph(aggregate,tables,3,JoinStrategy::Shuffle,{},options).plan.stages.empty());
        const auto &nodes=lowered_aggregate.graph->operators.nodes;
        const auto consumer=std::find_if(nodes.begin(),nodes.end(),[](const auto &n){return n.id==5;});
        check(consumer->expressions[1]->kind==ExpressionKind::Case);
        // Global empty-input compensation is selected by master domain
        // lowering; assert its public type and absence of compile-only state
        // instead of the previous candidate rewrite's expression shape.
        check(consumer->expressions[1]->children.back()->type==consumer->schema[1].type);
        for(auto node:nodes)visit_bound_expressions(node,[](Expression &e){std::function<void(const Expression &)> walk=[&](const Expression &value){check(!is_bound_marker(value));for(const auto &child:value->children)walk(child);};walk(e);});
        auto invalid=aggregate;invalid.graph->operators.nodes.back().aggregates[0].distinct=true;
        if(kind==LocalAggregateKind::Count) {
            const auto wire=encode_bound_plan(invalid);check(encode_bound_plan(decode_bound_plan(wire))==wire);
            const auto distinct=lower_bound_subqueries(invalid);
            check(std::any_of(distinct.graph->operators.nodes.begin(),distinct.graph->operators.nodes.end(),[](const auto &n){return std::any_of(n.aggregates.begin(),n.aggregates.end(),[](const auto &a){return a.kind==LocalAggregateKind::Count && a.distinct && !supports_partial_merge(a);});}));
            check(!compile_bound_graph(invalid,tables,3,JoinStrategy::Shuffle,{},options).plan.stages.empty());
        } else rejects([&]{encode_bound_plan(invalid);});
    }
    auto summed=aggregate_fixture(LocalAggregateKind::Min);summed.graph->operators.nodes.back().aggregates[0].kind=LocalAggregateKind::Sum;
    rejects([&]{encode_bound_plan(summed);});
    auto computed=aggregate_fixture(LocalAggregateKind::CountStar);
    computed.graph->operators.nodes[3].expressions[0]=arithmetic_expression(ExpressionKind::Add,computed.graph->operators.nodes[3].expressions[0],integer_expression(1));
    rejects([&]{lower_bound_subqueries(computed);});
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
    std::cout<<"PASS semantic scope codec, legacy contracts, domain lowering and conditional guard\n";
} catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
