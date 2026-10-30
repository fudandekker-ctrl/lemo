#include "cspark/master/planning.hpp"
#include "cspark/master/relational_planning.hpp"
#include "relational_fixture.hpp"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/plan/bound_semantics.hpp"
#include "cspark/plan/native_analysis.hpp"
#include "cspark/plan/statement.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/worker/local_plan.hpp"
#include "cspark/table/table.hpp"
#include <algorithm>
#include <unistd.h>
#include <functional>
#include <iostream>
#include <fstream>
#include <cmath>
using namespace cspark;
namespace {
void checked(bool b,int line) { if (!b) throw std::runtime_error("bound plan assertion failed at line "+std::to_string(line)); }
#define check(...) checked((__VA_ARGS__),__LINE__)
void rejects(const std::function<void()> &f) { try { f(); } catch (const std::exception &) { return; } throw std::runtime_error("bad bound plan accepted"); }
void finite_partition_window_distribution() {
    auto plan=relational_window_fixture(1);auto &graph=plan.graph->operators;graph.version=66;
    auto &window=graph.nodes.back();const auto id=window.id;
    window.aggregates[0].argument=scalar_expression("abs",{*window.aggregates[0].argument});
    TableCatalog tables;for(const auto &source:plan.graph->sources)tables.emplace(source.table,TableDefinition({"/tmp/finite-window"},source.definition.schema));
    auto implementation=[&](const BoundPlan &input){const auto physical=plan_bound_graph(input,tables,3,JoinStrategy::Auto);
        const auto found=std::find_if(physical.bindings.begin(),physical.bindings.end(),[&](const auto &binding){return binding.node==id;});
        check(found!=physical.bindings.end());return found->decision.implementation;};
    check(implementation(plan)==RelationalImplementation::HashWindow);
    LocalPlanNode sort;sort.id=id+1;sort.kind=LocalNodeKind::Sort;sort.children={id};sort.schema=window.schema;sort.sort_keys={{window.expressions[0],false,false}};
    LocalPlanNode limit;limit.id=id+2;limit.kind=LocalNodeKind::Limit;limit.children={sort.id};limit.schema=window.schema;limit.limit=1;
    graph.nodes.push_back(sort);graph.nodes.push_back(limit);graph.outputs={{0,limit.id,true}};
    const auto before=encode_bound_plan(plan);check(implementation(plan)==RelationalImplementation::GatherWindowAggregate);check(encode_bound_plan(plan)==before);
    plan.format_version=5;plan.graph->shared_roots={id};check(implementation(plan)==RelationalImplementation::HashWindow);
}
void legacy_source_binding_contract() {
    Schema schema;
    const DataType types[]={{},{TypeKind::SmallInt},{TypeKind::Integer},{TypeKind::Float},
        {TypeKind::Double},{TypeKind::Decimal,18,2},{TypeKind::Varchar},{TypeKind::Boolean}};
    for(uint32_t i=0;i<64;++i)schema.push_back({100+i*3,"field_"+std::to_string(i),types[i%8],bool(i%2)});
    const auto plan=source_binding("wide-source",TableDefinition({},schema));
    const auto wire=encode_bound_plan(plan);
    check(encode_bound_plan(decode_bound_plan(wire))==wire);
    for(size_t i=0;i<schema.size();++i){
        const auto &output=plan.nodes.back().outputs[i];
        const auto bound=bind_bound_expression(output.expression,schema);
        check(bound->column_id==schema[i].id && bound->name==schema[i].name && bound->relation_id==1 &&
            bound->qualifier=="s" && bound->type==schema[i].type && bound->nullable==schema[i].nullable &&
            output.field.id==i+1 && output.field.type==bound->type && output.field.nullable==bound->nullable);
    }
    auto narrow=plan;narrow.nodes.back().outputs.resize(1);
    for(int which=0;which<3;++which){
        auto invalid=narrow;
        if(which==0)invalid.source_schema.back().id=0;
        if(which==1)invalid.source_schema.back().name=invalid.source_schema.front().name;
        if(which==2)invalid.source_schema.back().type={TypeKind::Decimal,39,0};
        rejects([&]{validate_bound_plan(invalid);});
        rejects([&]{bind_bound_expression(invalid.nodes.back().outputs.front().expression,invalid.source_schema);});
    }
    PlanExpression literal;literal.kind=BoundExprKind::Integer;literal.value="3";
    check(bind_bound_expression(literal,{})->integer==3);
    auto unknown=narrow;unknown.nodes.back().outputs[0].expression.field_id=UINT32_MAX;
    rejects([&]{validate_bound_plan(unknown);});
    auto bad_type=narrow;bad_type.nodes.back().outputs[0].expression.type={TypeKind::Boolean};
    rejects([&]{validate_bound_plan(bad_type);});
}
void source_descriptor_contract() {
    const auto fixture=relational_project_fixture();
    const auto probe=[&](const std::function<void(BoundRelation &)> &mutate,bool accepted=false) {
        auto plan=fixture;auto &source=plan.graph->sources.front();
        source.definition.snapshot=SourceSnapshot{"source-table",1,"s3://metadata/v1.json",0};
        mutate(source);
        bool legacy=true,graph=true;
        try { (void)source_binding(source.table,source.definition); } catch(const std::exception &) { legacy=false; }
        try { validate_bound_plan(plan); } catch(const std::exception &) { graph=false; }
        check(legacy==accepted && graph==accepted);
    };
    probe([](auto &) {},true);
    probe([](auto &s) {s.definition.snapshot.reset();},true);
    probe([](auto &s) {s.table.clear();});
    probe([](auto &s) {s.table.push_back('\0');});
    probe([](auto &s) {s.definition.schema.clear();});
    probe([](auto &s) {s.definition.schema[0].id=0;});
    probe([](auto &s) {s.definition.schema[0].name=s.definition.schema[1].name;});
    probe([](auto &s) {s.definition.schema[0].name.push_back('\0');});
    probe([](auto &s) {s.definition.schema[0].type={TypeKind::Decimal,39,0};});
    probe([](auto &s) {s.definition.snapshot->table_id.clear();});
    probe([](auto &s) {s.definition.snapshot->table_id.push_back('\0');});
    probe([](auto &s) {s.definition.snapshot->table_id=std::string(16385,'x');});
    probe([](auto &s) {s.definition.snapshot->metadata_uri.clear();});
    probe([](auto &s) {s.definition.snapshot->metadata_uri.push_back('\0');});
    probe([](auto &s) {s.definition.snapshot->metadata_uri=std::string(16385,'x');});
    probe([](auto &s) {s.definition.snapshot->catalog_revision=0;});
    probe([](auto &s) {s.definition.snapshot->catalog_revision=-1;});
    probe([](auto &s) {s.definition.snapshot->snapshot_id=-1;});
    auto physical=fixture;physical.graph->sources[0].definition.files.push_back("/tmp/forbidden");
    rejects([&] {validate_bound_plan(physical);});
    auto wide_name=fixture;wide_name.graph->sources[0].table=std::string(257,'x');
    rejects([&] {validate_bound_plan(wide_name);});
}
void relational_boundaries() {
    {
        auto shared=relational_project_fixture();shared.format_version=5;shared.graph->shared_roots={2};
        const auto wire=encode_bound_plan(shared);check(wire.find("CSPARK_BOUND_PLAN 5\n")==0);
        check(encode_bound_plan(decode_bound_plan(wire))==wire);
        const auto optimized=optimize_bound_graph(shared);BoundGraphView view(optimized.plan);
        check(view.node(2).schema==shared.graph->operators.nodes[1].schema);
        check(view.node(3).children==std::vector<uint32_t>{2});
        auto invalid=shared;invalid.format_version=4;rejects([&]{encode_bound_plan(invalid);});
        invalid=shared;invalid.graph->shared_roots={2,2};rejects([&]{encode_bound_plan(invalid);});
        invalid=shared;invalid.graph->shared_roots={999};rejects([&]{encode_bound_plan(invalid);});
        for(auto bad:{std::string("shared_roots 10001"),std::string("shared_roots 1 4294967296")}) {
            auto broken=wire;auto start=broken.find("shared_roots");auto end=broken.find('\n',start);
            broken.replace(start,end-start,bad);rejects([&]{decode_bound_plan(broken);});
        }
        auto identity=shared;identity.graph->operators.nodes[1].schema=identity.graph->operators.nodes[0].schema;
        for(size_t i=0;i<identity.graph->operators.nodes[2].expressions.size();++i) {
            auto e=*identity.graph->operators.nodes[2].expressions[i];
            e.column_id=i?17:18;e.name=i?"k":"v";identity.graph->operators.nodes[2].expressions[i]=std::make_shared<const BoundExpression>(e);
        }
        const auto kept=optimize_bound_graph(identity);BoundGraphView kept_view(kept.plan);check(kept_view.node(2).kind==LocalNodeKind::Project);
        auto sorted=shared;auto &g=sorted.graph->operators;g.version=2;sorted.graph->shared_roots={4};
        LocalPlanNode sort;sort.id=4;sort.kind=LocalNodeKind::Sort;sort.children={3};sort.schema=g.nodes.back().schema;
        const auto &field=sort.schema[0];auto key=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,field.type,field.nullable,0,field.id,{},field.name,0,{}});
        sort.sort_keys={{key,false,false}};
        auto limit=sort;limit.id=5;limit.kind=LocalNodeKind::Limit;limit.children={4};limit.sort_keys.clear();limit.limit=1;
        g.nodes.push_back(sort);g.nodes.push_back(limit);g.outputs={{0,5,true}};
        TableCatalog tables{{"left",TableDefinition({"/tmp/shared-sort"},sorted.graph->sources[0].definition.schema)}};
        const auto sorted_plan=plan_bound_graph(sorted,tables,3,JoinStrategy::Auto);
        check(std::any_of(sorted_plan.bindings.begin(),sorted_plan.bindings.end(),[](const auto &b){return b.node==4;}));
        check(std::none_of(sorted_plan.bindings.begin(),sorted_plan.bindings.end(),[](const auto &b){return b.decision.implementation==RelationalImplementation::GlobalTopK;}));
    }
    const auto plan=relational_join_fixture();const auto before=encode_bound_plan(plan);
    BoundGraphView view(plan);check(view.order()==std::vector<uint32_t>({1,2,3,4}));
    check(view.resolve(3,*view.node(3).expressions[0]).id==18);
    check(view.field(4,81).name=="probe" && view.source(2).table=="right");
    rejects([&]{view.field(4,18);});rejects([&]{view.node(900);});
    auto bad=plan;bad.graph->operators.nodes.back().expressions[0]=
        std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,{},true,1,18,{},"v",0,{}});
    rejects([&]{BoundGraphView invalid(bad);});
    TableCatalog sources;for(const auto &r:plan.graph->sources)sources.emplace(r.table,TableDefinition({"/tmp/"+r.table},r.definition.schema));
    const auto hash=plan_bound_graph(plan,sources,3,JoinStrategy::Auto);
    const auto broadcast=plan_bound_graph(plan,sources,3,JoinStrategy::BroadcastRight);
    {
        auto safe=relational_null_safe_join_fixture();const auto original=encode_bound_plan(safe);
        const auto hash_safe=plan_bound_graph(safe,sources,3,JoinStrategy::Auto);
        const auto broadcast_safe=plan_bound_graph(safe,sources,3,JoinStrategy::BroadcastRight);
        check(hash_safe.bindings[2].decision.implementation==RelationalImplementation::HashJoin);
        check(hash_safe.bindings[2].decision.inputs[0].key_field && hash_safe.bindings[2].decision.inputs[1].key_field);
        bool composite=false;for(const auto &op:hash_safe.graph.operators)for(const auto &n:op.computation.nodes)for(const auto &e:n.expressions)composite|=e->kind==ExpressionKind::Scalar && e->name=="__cspark_partition_hash" && e->children.size()==2;check(composite);
        check(broadcast_safe.bindings[2].decision.implementation==RelationalImplementation::BroadcastRightJoin);
        auto expression=(*safe.graph->operators.nodes[2].predicate)->children[0];
        check(equi_join_keys(expression).has_value());
        auto args=expression->children[0]->children;std::swap(args[0],args[1]);
        auto reversed=scalar_expression("not",{scalar_expression("distinct_from",args)});check(equi_join_keys(reversed)->first->relation_id==0);
        check(!equi_join_keys(expression->children[0]));
        check(!equi_join_keys(boolean_expression(ExpressionKind::Or,{expression,reversed})));
        args[0]=cast_expression(args[0],{TypeKind::Integer});
        check(!equi_join_keys(scalar_expression("not",{scalar_expression("distinct_from",args)})));
        check(encode_bound_plan(safe)==original);
    }
    {
        auto multi=plan;auto &operators=multi.graph->operators;operators.version=31;
        const auto &project=operators.nodes.back();
        const auto col=[](const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});};
        LocalPlanNode count;count.id=5;count.kind=LocalNodeKind::Aggregate;count.children={4};count.schema={{91,"n",{},false}};
        count.aggregates={{LocalAggregateKind::Count,{},true,{col(project.schema[0]),col(project.schema[2])}}};operators.nodes.push_back(count);operators.outputs={{0,5,true}};
        const auto original=encode_bound_plan(multi);check(encode_bound_plan(decode_bound_plan(original))==original);
        const auto optimized=optimize_bound_graph(multi);check(encode_bound_plan(multi)==original);
        BoundGraphView optimized_view(optimized.plan);const auto &aggregate=optimized_view.node(5);
        check(aggregate.aggregates[0].arguments.size()==2);
        for(const auto &arg:aggregate.aggregates[0].arguments)check(optimized_view.resolve(5,*arg).id==arg->column_id);
        const auto physical=plan_bound_graph(optimized.plan,sources,3,JoinStrategy::Auto);
        check(physical.bindings.back().decision.implementation==RelationalImplementation::CompleteAggregate);
        check(physical.bindings.back().decision.inputs[0].distribution==DataDistribution::Gather);
        bool retained=false;for(const auto &op:physical.graph.operators)for(const auto &node:op.computation.nodes)for(const auto &a:node.aggregates)if(!a.arguments.empty()){
            check(op.computation.version>=31 && a.arguments.size()==2);retained=true;
        }
        check(retained);
        auto ordinary=optimized.plan;ordinary.graph->operators.nodes.back().aggregates[0].distinct=false;
        {
            auto shared=ordinary;shared.format_version=5;shared.graph->shared_roots={5};
            const auto complete=plan_bound_graph(shared,sources,3,JoinStrategy::Auto);
            const auto root=std::find_if(complete.bindings.begin(),complete.bindings.end(),[](const auto &b){return b.node==5;});
            check(root!=complete.bindings.end() && root->dataset==complete.graph.result_dataset);
            check(std::count_if(complete.graph.datasets.begin(),complete.graph.datasets.end(),[](const auto &d){return d.shared_materialization;})==1);
            check(complete.graph.datasets.back().shared_materialization && complete.graph.datasets.back().schema==aggregate.schema);
            check(root->decision.implementation==RelationalImplementation::PartialMergeAggregate);
        }
        const auto partial=plan_bound_graph(ordinary,sources,3,JoinStrategy::Auto);
        check(partial.bindings.back().decision.implementation==RelationalImplementation::PartialMergeAggregate);
        bool case_argument=false,merge=false;
        for(const auto &op:partial.graph.operators)for(const auto &n:op.computation.nodes)for(const auto &a:n.aggregates){
            check(a.arguments.empty());
            case_argument|=a.kind==LocalAggregateKind::Count && a.argument && (*a.argument)->kind==ExpressionKind::Case;
            merge|=a.kind==LocalAggregateKind::Sum;
        }
        check(case_argument && merge && partial.graph.datasets.back().schema==aggregate.schema);
        auto multikey=ordinary;auto &multi_aggregate=multikey.graph->operators.nodes.back();
        const auto output=multi_aggregate.schema.back();multi_aggregate.expressions=multi_aggregate.aggregates[0].arguments;
        multi_aggregate.schema.clear();BoundGraphView grouped_view(ordinary);
        for(const auto &key:multi_aggregate.expressions)multi_aggregate.schema.push_back(grouped_view.resolve(5,*key));multi_aggregate.schema.push_back(output);
        auto grouped=plan_bound_graph(multikey,sources,3,JoinStrategy::Auto);
        check(grouped.bindings.back().decision.implementation==RelationalImplementation::PartialMergeAggregate);
        size_t grouped_stages=0;for(const auto &op:grouped.graph.operators)for(const auto &n:op.computation.nodes)if(n.kind==LocalNodeKind::Aggregate){check(n.expressions.size()==2);++grouped_stages;}
        check(grouped_stages==2 && grouped.graph.datasets.back().schema==multi_aggregate.schema);
        auto dedup=multikey;auto &dedup_node=dedup.graph->operators.nodes.back();dedup_node.aggregates.clear();dedup_node.schema.resize(dedup_node.expressions.size());
        const auto dedup_wire=encode_bound_plan(dedup);const auto unique=plan_bound_graph(dedup,sources,3,JoinStrategy::Auto);
        check(unique.bindings.back().decision.implementation==RelationalImplementation::PartialMergeAggregate && encode_bound_plan(dedup)==dedup_wire);
        size_t unique_stages=0;for(const auto &op:unique.graph.operators)for(const auto &n:op.computation.nodes)if(n.kind==LocalNodeKind::Aggregate){check(n.aggregates.empty() && n.expressions.size()==2);++unique_stages;}
        check(unique_stages==2 && unique.graph.datasets.back().schema==dedup_node.schema);

        auto wide=ordinary;auto &projection=wide.graph->operators.nodes[3];projection.schema.clear();projection.expressions.clear();
        const auto &source_field=wide.graph->operators.nodes[2].schema[0];
        for(uint32_t i=0;i<10000;++i){projection.schema.push_back({i+10000,"w"+std::to_string(i),source_field.type,source_field.nullable});projection.expressions.push_back(col(source_field));}
        auto &wide_aggregate=wide.graph->operators.nodes.back();wide_aggregate.expressions={col(projection.schema[0]),col(projection.schema[1])};
        wide_aggregate.schema={projection.schema[0],projection.schema[1],output};wide_aggregate.aggregates={{LocalAggregateKind::Count,arithmetic_expression(ExpressionKind::Add,col(projection.schema[2]),col(projection.schema[3]))}};
        BoundGraphView wide_view(wide);check(select_relational_implementation(wide_view,5,{{}},JoinStrategy::Auto).implementation==RelationalImplementation::CompleteAggregate);

    }
    for(bool null_safe:{false,true}) {
        const auto computed=relational_computed_join_fixture(null_safe);const auto original=encode_bound_plan(computed);
        const auto prepared=optimize_bound_graph(computed);
        check(std::any_of(prepared.changes.begin(),prepared.changes.end(),[](const auto &r){return r.rule=="project_join_keys";}));
        BoundGraphView view(prepared.plan);const auto &join=view.node(3);check(equi_join_keys(*join.predicate).has_value());
        const auto keys=equi_join_keys(*join.predicate);
        for(uint32_t side=0;side<2;++side){
            const auto &project=view.node(join.children[side]);check(project.kind==LocalNodeKind::Project);
            const auto &key=side?keys->second:keys->first;
            check(std::any_of(project.schema.begin(),project.schema.end(),[&](const auto &f){return f.id==key->column_id && f.type==DataType{TypeKind::Decimal,38,0};}));
        }
        check(view.node(view.result()).schema==computed.graph->operators.nodes.back().schema);
        check(encode_bound_plan(optimize_bound_graph(prepared.plan).plan)==encode_bound_plan(prepared.plan));
        const auto planned=plan_bound_graph(computed,sources,3,JoinStrategy::Auto);
        check(std::any_of(planned.bindings.begin(),planned.bindings.end(),[](const auto &b){return b.node==3 && b.decision.implementation==RelationalImplementation::HashJoin;}));
        const auto disabled=plan_bound_graph(computed,sources,3,JoinStrategy::Auto,{false,16,256});
        check(disabled.bindings[2].decision.implementation==RelationalImplementation::BroadcastNestedLoopJoin);
        const auto unsafe=relational_computed_join_fixture(null_safe,true);const auto kept=optimize_bound_graph(unsafe);
        check(!std::any_of(kept.changes.begin(),kept.changes.end(),[](const auto &r){return r.rule=="project_join_keys";}));
        auto aliased=computed;auto &ag=aliased.graph->operators;LocalPlanNode identity;
        identity.id=999;identity.kind=LocalNodeKind::Project;identity.children={1};identity.schema=ag.nodes[0].schema;
        for(const auto &f:identity.schema)identity.expressions.push_back(std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}}));
        ag.nodes[2].children[0]=999;ag.nodes.push_back(identity);
        const auto reserved=optimize_bound_graph(aliased);check(reserved.aliases.at(999)==1);
        BoundGraphView reserved_view(reserved.plan);for(auto child:reserved_view.node(3).children)check(child>999);
        check(encode_bound_plan(computed)==original);
    }
    check(encode_bound_plan(plan)==before && hash.bindings.size()==4 && broadcast.bindings.size()==4);
    check(hash.bindings[2].decision.implementation==RelationalImplementation::HashJoin);
    check(hash.bindings[2].decision.inputs[0].key_field && hash.bindings[2].decision.inputs[1].key_field);
    check(broadcast.bindings[2].decision.implementation==RelationalImplementation::BroadcastRightJoin);
    check(broadcast.bindings[2].decision.inputs[0].distribution==DataDistribution::Preserve);
    check(broadcast.bindings[2].decision.inputs[1].distribution==DataDistribution::Broadcast);
    check(hash.bindings[3].fields.at(81)==81);
    check(hash.graph.datasets.back().schema==view.node(view.result()).schema);
    const auto &lowered=hash.graph.operators.back().computation.nodes.back();
    check(lowered.expressions[0]->column_id==72 && lowered.expressions[1]->column_id==71);
    sources["right"].schema[0].name="changed";rejects([&]{plan_bound_graph(plan,sources,3,JoinStrategy::Auto);});
    // Whole-group aggregation, partial/merge and Global requirements are pure decisions.
    auto aggregate=plan;auto &g=aggregate.graph->operators;
    LocalPlanNode n;n.id=5;n.kind=LocalNodeKind::Aggregate;n.children={4};
    n.schema={{95,"n",{},false}};n.aggregates={{LocalAggregateKind::CountStar,{}}};
    g.nodes.push_back(n);g.outputs={{0,5,true}};BoundGraphView aggregated(aggregate);
    const auto d=select_relational_implementation(aggregated,5,{{}},JoinStrategy::Auto);
    check(d.implementation==RelationalImplementation::PartialMergeAggregate && d.output.partitioning==OutputPartitioning::Single);
    n.id=6;n.kind=LocalNodeKind::Sort;n.children={5};n.aggregates.clear();
    n.sort_keys={{std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,{},false,0,95,{},"n",0,{}}),false,false}};
    g.version=2;g.nodes.push_back(n);g.outputs={{0,6,true}};BoundGraphView sorted(aggregate);
    check(select_relational_implementation(sorted,6,{d.output},JoinStrategy::Auto).inputs[0].distribution==DataDistribution::Preserve);
    check(select_relational_implementation(sorted,6,{{}},JoinStrategy::Auto).inputs[0].distribution==DataDistribution::Gather);
}
void grouping_shared_input() {
    using namespace cspark;
    for(bool computed:{false,true})for(bool multiple:{false,true})for(bool distinct:{false,true}) {
        auto bound=relational_grouping_fixture(computed,distinct);
        if(!multiple)bound.graph->operators.nodes[1].grouping_sets={{0,1}};
        const auto original=encode_bound_plan(bound);const auto schema=bound.graph->sources[0].definition.schema;
        const auto planned=plan_bound_graph(bound,{{"left",TableDefinition({"a.parquet","b.parquet"},schema)}},3,JoinStrategy::Auto);
        check(std::count_if(planned.graph.datasets.begin(),planned.graph.datasets.end(),
            [](const auto &d){return d.shared_materialization;})==(computed && multiple?1:0));
        check(encode_bound_plan(bound)==original);
    }
}

void scalar_cross_distribution() {
    using namespace cspark;
    auto scalar=relational_scalar_cross_fixture();BoundGraphView view(scalar);
    RelationalProperties one;one.partitioning=OutputPartitioning::Single;
    const auto automatic=select_relational_implementation(view,3,{one,{}},JoinStrategy::Auto);
    check(automatic.inputs[0].distribution==DataDistribution::Broadcast);
    check(automatic.output.partitioning==OutputPartitioning::Unknown);
    const auto forced=select_relational_implementation(view,3,{one,{}},JoinStrategy::BroadcastRight);
    check(forced.inputs[1].distribution==DataDistribution::Broadcast && forced.output.partitioning==OutputPartitioning::Single);
    auto ordinary=relational_nested_loop_fixture();BoundGraphView plain(ordinary);
    check(select_relational_implementation(plain,3,{one,{}},JoinStrategy::Auto).inputs[1].distribution==DataDistribution::Broadcast);
    RelationalProperties hash;hash.partitioning=OutputPartitioning::Hash;hash.key_field=17;
    auto &join=scalar.graph->operators.nodes[2];
    auto &expr=join.expressions[2];auto column=*expr;column.relation_id=1;expr=std::make_shared<const BoundExpression>(column);
    BoundGraphView hash_view(scalar);
    const auto preserved=select_relational_implementation(hash_view,3,{one,hash},JoinStrategy::Auto);
    check(preserved.output.partitioning==OutputPartitioning::Hash && preserved.output.key_field==73);
}

void relational_provenance() {
    const auto relation = relational_join_fixture();
    const auto unchanged = encode_bound_plan(relation);
    const auto schema = relation.graph->sources.front().definition.schema;
    TableCatalog tables{{"left",TableDefinition({"/tmp/link-l0","/tmp/link-l1","/tmp/link-l2","/tmp/link-l3","/tmp/link-l4"},schema)},
                        {"right",TableDefinition({"/tmp/link-r"},schema)}};
    for (auto strategy : {JoinStrategy::Shuffle,JoinStrategy::BroadcastRight}) {
        const auto compiled = compile_bound_graph(relation,tables,3,strategy);
        check(compiled.bindings.size()==4 && !compiled.links.empty());
        check(compiled.bindings[2].input_fields.at(71)==(RelationalField{2,18}));
        check(compiled.bindings[2].input_fields.at(72)==(RelationalField{1,18}));
        check(compiled.bindings[3].input_fields.at(81)==(RelationalField{3,72}));
        check(compiled.bindings[3].input_fields.at(82)==(RelationalField{3,71}));
        bool fused=false,source_cut=false,project_output=false;
        for(const auto &link:compiled.links) {
            if(!link.logical_node){check(link.fields.empty());continue;}
            if(link.logical_node==3) {
                check(link.output_ports.empty()); // Join is fused below Project.
                fused=true;
            }
            if(link.logical_node==4 && !link.output_ports.empty()) {
                check(link.fields.at(81)==81 && link.fields.at(82)==82);
                project_output=true;
            }
            if(link.input_port)source_cut=true;
        }
        check(fused && source_cut && project_output);
        const auto legacy=compile_rdd_graph(build_bound_rdds(relation,tables,3,strategy));
        check(encode_plan(compiled.plan,"provenance")==encode_plan(legacy,"provenance"));
        check(encode_plan(lower_bound_plan(relation,tables,3,strategy),"provenance")==encode_plan(compiled.plan,"provenance"));
        auto bad=compiled;
        const auto output=std::find_if(bad.links.begin(),bad.links.end(),[](const auto &link){return link.logical_node==4;});
        std::swap(output->fields.at(81),output->fields.at(82)); // Same types, distinct identities.
        rejects([&]{validate_relational_compilation(bad);});
        bad=compiled;bad.links.front().rdd=UINT32_MAX;
        rejects([&]{validate_relational_compilation(bad);});
        bad=compiled;bad.links.clear();
        rejects([&]{validate_relational_compilation(bad);});
        bad=compiled;
        // Change a real fused Join's output to the wrong same-typed input.
        bool changed=false;
        for(auto &stage:bad.plan.stages) {
            auto corrupt=[&](LocalPlan &fragment) {
                for(auto &node:fragment.nodes)if(node.kind==LocalNodeKind::InnerJoin) {
                    auto expression=*node.expressions[0];expression.relation_id=0;
                    node.expressions[0]=std::make_shared<const BoundExpression>(expression);changed=true;
                }
            };
            corrupt(*stage.local_plan);
            for(auto &task:stage.tasks)if(task.local_plan)corrupt(*task.local_plan);
        }
        check(changed);validate_plan(bad.plan); // Generic Schema checks cannot catch provenance.
        rejects([&]{validate_relational_compilation(bad);});
    }
    check(encode_bound_plan(relation)==unchanged);
    const auto uneven=compile_bound_graph(relational_partition_join_fixture(),tables,3,JoinStrategy::BroadcastRight);
    check(std::any_of(uneven.plan.stages.begin(),uneven.plan.stages.end(),[](const auto &stage){
        return std::any_of(stage.tasks.begin(),stage.tasks.end(),[](const auto &task){return bool(task.local_plan);});
    }));
    // Optimized aliases/cropping bind to the optimized graph, not stale IDs.
    auto projected=relation;auto &graph=projected.graph->operators;
    auto outer=graph.nodes.back();outer.id=5;outer.children={4};outer.schema={{91,"only_build",{},true}};
    outer.expressions={std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,{},true,0,82,{},"build",0,{}})};
    graph.nodes.push_back(outer);graph.outputs={{0,5,true}};
    const auto cropped=compile_bound_graph(projected,tables,3,JoinStrategy::Shuffle);
    check(!cropped.rewrites.empty());validate_relational_compilation(cropped);
    check(cropped.bindings.back().input_fields.at(91)==(RelationalField{3,71}));
    auto computed=relation;auto &projection=computed.graph->operators.nodes.back();
    projection.expressions[1]=arithmetic_expression(ExpressionKind::Add,projection.expressions[1],integer_expression(1));
    const auto expression_output=compile_bound_graph(computed,tables,3,JoinStrategy::Shuffle);
    check(expression_output.bindings.back().fields.count(82) && !expression_output.bindings.back().input_fields.count(82));
    // Mapping preserves full DECIMAL types and nullability without re-inference.
    auto decimal=relation;
    const DataType decimal_type{TypeKind::Decimal,18,2};
    for(auto &source:decimal.graph->sources)source.definition.schema[1].type=decimal_type;
    for(auto &input:decimal.graph->operators.inputs)input.schema[1].type=decimal_type;
    std::function<Expression(const Expression &)> decimal_expression=[&](const Expression &e)->Expression {
        auto copy=*e;
        if(copy.kind==ExpressionKind::Column && (copy.column_id==18 || copy.column_id==71 || copy.column_id==72))copy.type=decimal_type;
        copy.children.clear();for(const auto &child:e->children)copy.children.push_back(decimal_expression(child));
        return std::make_shared<const BoundExpression>(copy);
    };
    for(auto &node:decimal.graph->operators.nodes) {
        for(auto &field:node.schema)if(field.id==18 || field.id==71 || field.id==72 || field.id==81 || field.id==82)field.type=decimal_type;
        for(auto &e:node.expressions)e=decimal_expression(e);
        if(node.predicate)node.predicate=decimal_expression(*node.predicate);
    }
    auto decimal_tables=tables;for(auto &table:decimal_tables)table.second.schema[1].type=decimal_type;
    const auto typed=compile_bound_graph(decimal,decimal_tables,3,JoinStrategy::Shuffle);
    check(typed.bindings.back().schema[0].type==decimal_type && typed.bindings.back().schema[0].nullable);

    // Partial aggregate state must not be labelled as the final logical result.
    auto aggregated=relation;auto &a=aggregated.graph->operators;
    LocalPlanNode count;count.id=5;count.kind=LocalNodeKind::Aggregate;count.children={4};
    count.schema={{91,"n",{},false}};count.aggregates={{LocalAggregateKind::CountStar,{}}};
    a.nodes.push_back(count);a.outputs={{0,5,true}};
    const auto partial=compile_bound_graph(aggregated,tables,3,JoinStrategy::Shuffle);
    check(std::any_of(partial.links.begin(),partial.links.end(),[](const auto &link){
        return !link.logical_node && !link.output_ports.empty() && link.fields.empty();
    }));
    // Renumbered graph coordinates have no numerical correspondence to Dataset IDs.
    auto renumbered=relation;
    for(auto &node:renumbered.graph->operators.nodes){node.id+=100;for(auto &child:node.children)child+=100;}
    renumbered.graph->operators.outputs[0].node+=100;
    const auto renumbered_plan=compile_bound_graph(renumbered,tables,3,JoinStrategy::Shuffle);
    check(renumbered_plan.bindings.back().node==104 && renumbered_plan.bindings.back().dataset!=104);
}
void relational_rules() {
    auto plan=relational_project_fixture();auto &g=plan.graph->operators;
    auto col=[](const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});};
    LocalPlanNode filter;filter.id=4;filter.kind=LocalNodeKind::Filter;filter.children={3};filter.schema=g.nodes.back().schema;
    filter.predicate=null_test_expression(col(filter.schema[0]),true);g.nodes.push_back(filter);g.outputs={{0,4,true}};
    const auto original=encode_bound_plan(plan);const auto optimized=optimize_bound_graph(plan);
    check(optimized.changes.size()>=2 && encode_bound_plan(plan)==original);
    check(std::any_of(optimized.changes.begin(),optimized.changes.end(),[](const auto &r){return r.rule=="collapse_project";}));
    check(std::any_of(optimized.changes.begin(),optimized.changes.end(),[](const auto &r){return r.rule=="push_filter_through_project";}));
    check(encode_bound_plan(optimize_bound_graph(optimized.plan).plan)==encode_bound_plan(optimized.plan));
    check(encode_bound_plan(optimize_bound_graph(plan,{false,16,256}).plan)==original);
    check(optimize_bound_graph(plan,{true,1,1}).limit_reached);
    rejects([&]{optimize_bound_graph(plan,{true,0,1});});
    // COUNT(*) still consumes a real relation with at least one output column.
    auto counted=relational_project_fixture();auto &c=counted.graph->operators;c.nodes.pop_back();
    LocalPlanNode count;count.id=3;count.kind=LocalNodeKind::Aggregate;count.children={2};
    count.schema={{90,"n",{},false}};count.aggregates={{LocalAggregateKind::CountStar,{}}};c.nodes.push_back(count);c.outputs={{0,3,true}};
    const auto pruned=optimize_bound_graph(counted);BoundGraphView pv(pruned.plan);
    check(pv.node(2).schema.size()==1 && pruned.plan.graph->sources[0].definition.schema.size()==3);
    check(std::any_of(pruned.changes.begin(),pruned.changes.end(),[](const auto &r){return r.rule=="prune_project" && r.removed_fields==2;}));
    // A fallible, unused projection cannot move behind a rejecting filter.
    auto guarded=relational_project_fixture();auto &f=guarded.graph->operators;f.nodes.pop_back();
    f.nodes[1].expressions[2]=arithmetic_expression(ExpressionKind::Add,col(f.nodes[0].schema[1]),integer_expression(INT64_MAX));
    filter.id=3;filter.children={2};filter.schema=f.nodes[1].schema;
    filter.predicate=comparison_expression("<",col(filter.schema[0]),integer_expression(0));f.nodes.push_back(filter);f.outputs={{0,3,true}};
    check(optimize_bound_graph(guarded).changes.empty());
    // LIMIT is a row-selection boundary, even with a total predicate above it.
    auto limited=relational_project_fixture();auto &l=limited.graph->operators;l.nodes.pop_back();l.version=2;
    LocalPlanNode limit;limit.id=3;limit.kind=LocalNodeKind::Limit;limit.children={2};limit.schema=l.nodes[1].schema;limit.limit=1;
    l.nodes.push_back(limit);filter.id=4;filter.children={3};filter.schema=limit.schema;
    filter.predicate=null_test_expression(col(filter.schema[0]),true);l.nodes.push_back(filter);l.outputs={{0,4,true}};
    check(optimize_bound_graph(limited).changes.empty());
    // A shared producer must not acquire one consumer's predicate.
    auto shared=relational_project_fixture();auto &h=shared.graph->operators;h.nodes.pop_back();
    filter.id=3;filter.children={2};filter.schema=h.nodes[1].schema;filter.predicate=null_test_expression(col(filter.schema[0]),true);
    h.nodes.push_back(filter);filter.id=4;filter.predicate=null_test_expression(col(filter.schema[1]),true);h.nodes.push_back(filter);
    LocalPlanNode united;united.id=5;united.kind=LocalNodeKind::UnionAll;united.children={3,4};united.schema=filter.schema;
    h.nodes.push_back(united);h.outputs={{0,5,true}};check(optimize_bound_graph(shared).changes.empty());
}
void projection_normalization_rules() {
    RelationalOptimizerOptions on;on.projection_normalization=true;
    const auto normalized=[](const RelationalOptimization &value) {
        return std::count_if(value.changes.begin(),value.changes.end(),[](const auto &r){return r.rule=="normalize_projection";});
    };
    for(unsigned mode=0;mode<8;++mode) {
        const auto plan=relational_projection_normalization_fixture(mode);const auto wire=encode_bound_plan(plan);
        const auto off=optimize_bound_graph(plan);RelationalOptimizerOptions explicit_off;
        check(!explicit_off.projection_normalization && encode_bound_plan(optimize_bound_graph(plan,explicit_off).plan)==encode_bound_plan(off.plan));
        const auto enabled=optimize_bound_graph(plan,on);
        check(encode_bound_plan(plan)==wire && !normalized(off));
        BoundGraphView before(plan),after(enabled.plan);
        check(before.node(before.result()).schema==after.node(after.result()).schema);
        if(mode==0) {
            check(normalized(enabled)>16 && enabled.plan.graph->operators.nodes.size()<off.plan.graph->operators.nodes.size());
            check(!normalized(optimize_bound_graph(enabled.plan,on)));
            auto bounded=on;bounded.max_changes=1;
            const auto limited=optimize_bound_graph(plan,bounded);check(limited.limit_reached && limited.changes.size()==1);
        } else if(mode==7)check(normalized(enabled)==1);
        else check(!normalized(enabled));
        if(mode==5)check(enabled.plan.graph->shared_roots==plan.graph->shared_roots && after.node(2).schema==before.node(2).schema);
    }
    const auto disabled=relational_projection_normalization_fixture(0);on.enabled=false;
    check(encode_bound_plan(optimize_bound_graph(disabled,on).plan)==encode_bound_plan(disabled));
}
void anti_join_reassociation() {
    const auto changed=[](const RelationalOptimization &r) {
        return std::any_of(r.changes.begin(),r.changes.end(),[](const auto &c){return c.rule=="reassociate_left_anti_join";});
    };
    for(bool mirrored:{false,true})for(bool null_safe:{false,true}) {
        const auto plan=relational_anti_reassociation_fixture(mirrored,null_safe);const auto wire=encode_bound_plan(plan);
        const auto optimized=optimize_bound_graph(plan);check(changed(optimized));
        check(!changed(optimize_bound_graph(optimized.plan)) && encode_bound_plan(plan)==wire);
        BoundGraphView before(plan),after(optimized.plan);
        check(before.node(before.result()).schema==after.node(after.result()).schema);
        auto disabled=RelationalOptimizerOptions{};disabled.reassociate_join=false;
        check(!changed(optimize_bound_graph(plan,disabled)));
    }
    {
        auto plan=relational_anti_reassociation_fixture();auto &g=plan.graph->operators;
        auto &filter=*std::find_if(g.nodes.begin(),g.nodes.end(),[](const auto &n){return n.id==7;});
        filter.predicate=comparison_expression("=",cast_expression(integer_expression(2000),{TypeKind::Decimal,19,0}),cast_expression(integer_expression(2000),{TypeKind::Decimal,19,0}));
        validate_bound_plan(plan);check(changed(optimize_bound_graph(plan)));
        filter.predicate=comparison_expression("=",cast_expression(integer_expression(40000),{TypeKind::SmallInt}),cast_expression(integer_expression(1),{TypeKind::SmallInt}));
        validate_bound_plan(plan);check(!changed(optimize_bound_graph(plan)));
    }
    for(unsigned fault=0;fault<5;++fault) {
        auto plan=relational_anti_reassociation_fixture();auto &g=plan.graph->operators;
        const auto at=[&](uint32_t id)->LocalPlanNode & {return *std::find_if(g.nodes.begin(),g.nodes.end(),[&](const auto &n){return n.id==id;});};
        if(fault==0) { // No selective filter; keep the whole fixture connected.
            auto &project=at(7);project.kind=LocalNodeKind::Project;project.predicate.reset();
            for(const auto &field:project.schema)project.expressions.push_back(std::make_shared<const BoundExpression>(
                BoundExpression{ExpressionKind::Column,field.type,field.nullable,0,field.id,{},field.name,0,{}}));
        }
        if(fault==1){plan.format_version=5;plan.graph->shared_roots={4};}
        if(fault==2){plan.format_version=5;plan.graph->shared_roots={7};}
        if(fault==3){LocalPlanNode limit;limit.id=8;limit.kind=LocalNodeKind::Limit;limit.children={7};limit.schema=at(7).schema;limit.limit=1;at(6).children[1]=8;g.nodes.push_back(limit);}
        if(fault==4){auto &e=at(6).predicate;e=comparison_expression(">",cast_expression((*e)->children[0],{TypeKind::SmallInt}),cast_expression(integer_expression(0),{TypeKind::SmallInt}));}
        validate_bound_plan(plan);check(!changed(optimize_bound_graph(plan)));
    }
}

void left_join_reassociation() {
    const auto changed=[](const RelationalOptimization &r) {
        return std::any_of(r.changes.begin(),r.changes.end(),[](const auto &c) { return c.rule=="reassociate_left_join"; });
    };
    for (bool mirrored : {false,true}) for (bool null_safe : {false,true}) {
        const auto plan=relational_left_reassociation_fixture(mirrored,null_safe);const auto wire=encode_bound_plan(plan);
        const auto optimized=optimize_bound_graph(plan);check(changed(optimized));
        check(encode_bound_plan(plan)==wire && !changed(optimize_bound_graph(optimized.plan)));
        BoundGraphView before(plan),after(optimized.plan);
        check(before.node(before.result()).schema==after.node(after.result()).schema);
        auto disabled=RelationalOptimizerOptions{};disabled.reassociate_join=false;
        check(!changed(optimize_bound_graph(plan,disabled)));
        disabled.enabled=false;check(encode_bound_plan(optimize_bound_graph(plan,disabled).plan)==wire);
    }
    for (unsigned fault=0;fault<7;++fault) {
        auto plan=relational_left_reassociation_fixture();auto &g=plan.graph->operators;
        const auto at=[&](uint32_t id) -> LocalPlanNode & { return *std::find_if(g.nodes.begin(),g.nodes.end(),[&](const auto &n) { return n.id==id; }); };
        const auto col=[](uint32_t side,const ColumnField &f) {return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}});};
        if(fault==0)at(6).predicate=comparison_expression("=",col(0,at(5).schema[3]),col(1,at(7).schema[0]));
        if(fault==1)at(4).expressions[1]=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Coalesce,{},true,0,0,{},{},0,{at(4).expressions[1],null_expression()}});
        if(fault==2){plan.format_version=5;plan.graph->shared_roots={4};}
        if(fault==3){plan.format_version=5;plan.graph->shared_roots={7};}
        if(fault==4){LocalPlanNode limit;limit.id=8;limit.kind=LocalNodeKind::Limit;limit.children={7};limit.schema=at(7).schema;limit.limit=1;at(6).children[1]=8;g.nodes.push_back(limit);}
        if(fault==5){LocalPlanNode filter;filter.id=8;filter.kind=LocalNodeKind::Filter;filter.children={2};filter.schema=at(2).schema;
            filter.predicate=comparison_expression(">",cast_expression(col(0,filter.schema[1]),{TypeKind::SmallInt}),cast_expression(integer_expression(0),{TypeKind::SmallInt}));
            at(4).children[1]=8;g.nodes.push_back(filter);}
        if(fault==6)at(6).predicate=comparison_expression("=",cast_expression(col(0,at(5).schema[1]),{TypeKind::SmallInt}),cast_expression(col(1,at(7).schema[0]),{TypeKind::SmallInt}));
        validate_bound_plan(plan);const auto optimized=optimize_bound_graph(plan);
        check(!changed(optimized));
    }
}
void join_reassociation() {
    auto plan=relational_reassociation_fixture();const auto original=encode_bound_plan(plan);
    const auto rewritten=[](const RelationalOptimization &r) {
        return std::any_of(r.changes.begin(),r.changes.end(),[](const auto &c){return c.rule=="reassociate_inner_join";});
    };
    const auto optimized=optimize_bound_graph(plan);check(rewritten(optimized));
    check(encode_bound_plan(plan)==original && !rewritten(optimize_bound_graph(optimized.plan)));
    BoundGraphView view(optimized.plan);check(view.node(view.result()).schema==plan.graph->operators.nodes.back().schema);
    for(const auto &n:optimized.plan.graph->operators.nodes)if(n.kind==LocalNodeKind::InnerJoin)check(equi_join_keys(*n.predicate).has_value());
    check(!rewritten(optimize_bound_graph(plan,{false,16,256})));
    auto mirrored=plan;auto &mirror=mirrored.graph->operators.nodes.back();std::swap(mirror.children[0],mirror.children[1]);
    std::function<Expression(const Expression &)> flip=[&](const Expression &e)->Expression {
        auto copy=*e;if(copy.kind==ExpressionKind::Column)copy.relation_id=1-copy.relation_id;
        copy.children.clear();for(const auto &child:e->children)copy.children.push_back(flip(child));
        return std::make_shared<const BoundExpression>(copy);
    };
    mirror.predicate=flip(*mirror.predicate);for(auto &e:mirror.expressions)e=flip(e);
    validate_bound_plan(mirrored);check(rewritten(optimize_bound_graph(mirrored)));
    auto narrowed=plan;auto pred=**narrowed.graph->operators.nodes[3].predicate;auto prefix=*pred.children[0];
    prefix.children[1]=cast_expression(cast_expression(integer_expression(1),{TypeKind::Integer}),{});
    prefix.children[2]=cast_expression(cast_expression(integer_expression(5),{TypeKind::Integer}),{});
    pred.children[0]=std::make_shared<const BoundExpression>(prefix);
    narrowed.graph->operators.nodes[3].predicate=std::make_shared<const BoundExpression>(pred);
    validate_bound_plan(narrowed);check(rewritten(optimize_bound_graph(narrowed)));

    // Dynamic/negative/out-of-range lengths and computed projections retain the
    // original unsupported boundary. Positive prefix proof stays rule-local.
    for(int fault=0;fault<5;++fault) {
        auto bad=plan;auto &g=bad.graph->operators;auto predicate=**g.nodes[3].predicate;
        auto prefix=*predicate.children[0];
        if(fault==0)prefix.children[2]=integer_expression(-1);
        if(fault==1)prefix.children[2]=integer_expression(INT64_MAX);
        if(fault==2)prefix.children[2]=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,{},true,0,1,{},"k",0,{}});
        if(fault==3)prefix.children[1]=integer_expression(0);
        if(fault<4){predicate.children[0]=std::make_shared<const BoundExpression>(prefix);g.nodes[3].predicate=std::make_shared<const BoundExpression>(predicate);}
        else g.nodes[4].expressions[0]=arithmetic_expression(ExpressionKind::Add,g.nodes[4].expressions[0],integer_expression(1));
        validate_bound_plan(bad);check(!rewritten(optimize_bound_graph(bad)));
    }
    check(expression_requires_acceptance(*plan.graph->operators.nodes[3].predicate));
    // Alias projections and the public output stay within the width limit.
    // Carrying all A outputs plus R would exceed it; try the opposite rotation
    // or conservatively retain the original, never throw on an internal Schema.
    auto wide=plan;auto &w=wide.graph->operators;
    const auto column=[](uint32_t side,const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}});};
    LocalPlanNode a_projection;a_projection.id=7;a_projection.kind=LocalNodeKind::Project;a_projection.children={1};a_projection.schema=w.nodes[0].schema;
    LocalPlanNode r_projection;r_projection.id=8;r_projection.kind=LocalNodeKind::Project;r_projection.children={3};r_projection.schema=w.nodes[2].schema;
    for(const auto &f:a_projection.schema)a_projection.expressions.push_back(column(0,f));
    for(const auto &f:r_projection.schema)r_projection.expressions.push_back(column(0,f));
    for(uint32_t i=0;i<5000;++i) {
        ColumnField extra{100+i,"extra_"+std::to_string(i),{},true};
        a_projection.schema.push_back(extra);a_projection.expressions.push_back(column(0,w.nodes[0].schema[0]));
        w.nodes[3].schema.push_back(extra);w.nodes[3].expressions.push_back(column(0,extra));
        w.nodes[4].schema.push_back(extra);w.nodes[4].expressions.push_back(column(0,extra));
        if(i<4999){r_projection.schema.push_back(extra);r_projection.expressions.push_back(column(0,w.nodes[2].schema[0]));}
    }
    w.nodes[3].children[0]=7;w.nodes[5].children[1]=8;
    w.nodes[5].schema.clear();w.nodes[5].expressions.clear();
    for(uint32_t i=0;i<5000;++i)for(uint32_t side:{0u,1u}) {
        const auto &f=side?r_projection.schema[i==4999?2:i+3]:w.nodes[4].schema[i+2];auto out=f;
        out.id=w.nodes[5].schema.size()+1;out.name="out_"+std::to_string(out.id);w.nodes[5].schema.push_back(out);
        w.nodes[5].expressions.push_back(column(side,f));
    }
    w.nodes.push_back(a_projection);w.nodes.push_back(r_projection);
    const auto width_result=optimize_bound_graph(wide);const auto &wide_graph=width_result.plan.graph->operators;
    const auto wide_root=std::find_if(wide_graph.nodes.begin(),wide_graph.nodes.end(),[&](const auto &n){return n.id==wide_graph.outputs[0].node;});
    check(wide_root!=wide_graph.nodes.end() && wide_root->schema==w.nodes[5].schema);
    for(const auto &n:width_result.plan.graph->operators.nodes)check(n.schema.size()<=10000);
    auto missing=plan;missing.graph->operators.nodes.back().predicate=(*missing.graph->operators.nodes.back().predicate)->children[0];
    check(!rewritten(optimize_bound_graph(missing)));
    auto limited=plan;auto &l=limited.graph->operators;l.version=2;
    auto limit=l.nodes[4];limit.id=7;limit.kind=LocalNodeKind::Limit;limit.children={5};limit.expressions.clear();limit.limit=1;
    l.nodes.push_back(limit);l.nodes[5].children[0]=7;check(!rewritten(optimize_bound_graph(limited)));
    auto shared=plan;auto &h=shared.graph->operators;auto second=h.nodes.back();second.id=7;h.nodes.push_back(second);
    LocalPlanNode unite;unite.id=8;unite.kind=LocalNodeKind::UnionAll;unite.children={6,7};unite.schema=second.schema;
    h.nodes.push_back(unite);h.outputs={{0,8,true}};check(!rewritten(optimize_bound_graph(shared)));
}
void rbo_rules() {
    const auto col=[](uint32_t side,const ColumnField &f) {
        return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}});
    };
    const auto changed=[](const RelationalOptimization &r,const std::string &rule) {
        return std::any_of(r.changes.begin(),r.changes.end(),[&](const auto &c){return c.rule==rule;});
    };
    RelationalOptimizerOptions options;
    options.remove_identity_project=false;options.collapse_project=false;options.push_filter=false;
    options.prune_project=false;options.reassociate_join=false;options.project_join_keys=false;
    options.combine_filters=false;options.push_join_predicates=false;options.prune_columns=false;options.reorder_inner_joins=false;
    auto pair=relational_join_fixture();auto &pg=pair.graph->operators;pg.nodes.pop_back();pg.outputs={{0,3,true}};
    LocalPlanNode filter;filter.id=4;filter.kind=LocalNodeKind::Filter;filter.children={3};filter.schema=pg.nodes.back().schema;
    filter.predicate=boolean_expression(ExpressionKind::And,{
        comparison_expression(">",col(0,filter.schema[0]),integer_expression(0)),
        comparison_expression("<",col(0,filter.schema[1]),integer_expression(50)),
        comparison_expression("<>",col(0,filter.schema[0]),col(0,filter.schema[1]))});
    pg.nodes.push_back(filter);pg.outputs={{0,4,true}};
    const auto original=encode_bound_plan(pair);
    auto push=options;push.push_join_predicates=true;
    const auto pushed=optimize_bound_graph(pair,push);check(changed(pushed,"push_join_predicates"));
    BoundGraphView pv(pushed.plan);const auto &join=pv.node(3);
    for(auto child:join.children)check(pv.node(child).kind==LocalNodeKind::Filter);
    check(pv.node(4).schema==filter.schema && encode_bound_plan(pair)==original);
    check(encode_bound_plan(optimize_bound_graph(pushed.plan,push).plan)==encode_bound_plan(pushed.plan));
    check(encode_bound_plan(optimize_bound_graph(pair,options).plan)==original);
    // An OR spanning both sides moves as one Join condition, never splits into
    // two input filters. NULL-sensitive predicates keep their original 3VL.
    auto disjunction=pair;auto &or_filter=disjunction.graph->operators.nodes.back();
    or_filter.predicate=boolean_expression(ExpressionKind::Or,{
        null_test_expression(col(0,filter.schema[0]),false),null_test_expression(col(0,filter.schema[1]),false)});
    const auto or_result=optimize_bound_graph(disjunction,push);BoundGraphView ov(or_result.plan);
    check(ov.node(3).children==std::vector<uint32_t>({1,2}));
    // Fallible Join outputs and child expressions fence predicate movement.
    for(unsigned fault=0;fault<3;++fault) {
        auto guarded=pair;auto &g=guarded.graph->operators;
        if(fault==0)g.nodes[2].expressions[0]=arithmetic_expression(ExpressionKind::Add,g.nodes[2].expressions[0],integer_expression(INT64_MAX));
        if(fault==1) {
            auto project=g.nodes[0];project.id=5;project.kind=LocalNodeKind::Project;project.children={1};project.input_port=0;
            for(const auto &f:project.schema)project.expressions.push_back(col(0,f));
            project.expressions[1]=arithmetic_expression(ExpressionKind::Add,project.expressions[1],integer_expression(INT64_MAX));
            g.nodes.push_back(project);g.nodes[2].children[0]=5;
        }
        if(fault==2){g.version=5;g.nodes[2].kind=LocalNodeKind::LeftJoin;}
        validate_bound_plan(guarded);check(!changed(optimize_bound_graph(guarded,push),"push_join_predicates"));
    }
    auto shared=pair;shared.format_version=5;shared.graph->shared_roots={3};
    check(!changed(optimize_bound_graph(shared,push),"push_join_predicates"));

    auto combined=pair;auto &cg=combined.graph->operators;
    auto upper=filter;upper.id=5;upper.children={4};upper.predicate=null_test_expression(col(0,filter.schema[2]),true);
    cg.nodes.push_back(upper);cg.outputs={{0,5,true}};
    auto combine=options;combine.combine_filters=true;
    const auto merged=optimize_bound_graph(combined,combine);check(changed(merged,"combine_filters"));
    check(merged.plan.graph->operators.nodes.size()+1==cg.nodes.size());
    auto unsafe=combined;unsafe.graph->operators.nodes.back().predicate=comparison_expression(">",arithmetic_expression(ExpressionKind::Add,col(0,filter.schema[0]),integer_expression(INT64_MAX)),integer_expression(0));
    check(!changed(optimize_bound_graph(unsafe,combine),"combine_filters"));
    auto deep=combined;
    Expression nested=*deep.graph->operators.nodes.back().predicate;
    for(unsigned i=0;i<62;++i)nested=scalar_expression("not",{nested});
    deep.graph->operators.nodes.back().predicate=nested;
    validate_bound_plan(deep);
    check(!changed(optimize_bound_graph(deep,combine),"combine_filters"));

    auto narrow=pair;auto &ng=narrow.graph->operators;
    LocalPlanNode project;project.id=5;project.kind=LocalNodeKind::Project;project.children={4};
    project.schema={{91,"key",{},true}};project.expressions={col(0,filter.schema[2])};
    ng.nodes.back().predicate=null_test_expression(col(0,filter.schema[2]),true);
    ng.nodes[2].predicate=comparison_expression("=",col(0,ng.nodes[0].schema[0]),col(1,ng.nodes[1].schema[0]));
    ng.nodes.push_back(project);ng.outputs={{0,5,true}};
    auto prune=options;prune.prune_columns=true;
    const auto pruned=optimize_bound_graph(narrow,prune);BoundGraphView nv(pruned.plan);
    check(nv.node(3).schema.size()==1 && nv.node(4).schema==nv.node(3).schema);
    check(pruned.plan.graph->sources[0].definition.schema.size()==3);
    check(changed(pruned,"prune_join_input"));
    for(auto child:nv.node(3).children)check(nv.node(child).schema.size()==1); // predicate keys remain live
    auto aliases=narrow;auto &ag=aliases.graph->operators;
    LocalPlanNode alias;alias.id=6;alias.kind=LocalNodeKind::Project;alias.children={4};alias.schema=filter.schema;
    for(const auto &f:alias.schema)alias.expressions.push_back(col(0,f));
    ag.nodes.push_back(alias);ag.nodes[4].children={6};
    const auto alias_result=optimize_bound_graph(aliases,prune);BoundGraphView av(alias_result.plan);
    check(av.node(3).schema.size()==1 && av.node(6).schema.size()==1);
    auto checked_output=narrow;auto &checked_join=checked_output.graph->operators.nodes[2];
    checked_join.expressions[0]=arithmetic_expression(ExpressionKind::Add,checked_join.expressions[0],integer_expression(INT64_MAX));
    const auto retained=optimize_bound_graph(checked_output,prune);BoundGraphView rv(retained.plan);
    check(rv.node(3).schema.size()==2);
    auto shared_narrow=narrow;shared_narrow.format_version=5;shared_narrow.graph->shared_roots={3};
    const auto preserved=optimize_bound_graph(shared_narrow,prune);BoundGraphView sv(preserved.plan);
    check(sv.node(3).schema==ng.nodes[2].schema);
    for(bool checked_expression:{false,true}) {
        auto cross=checked_expression?checked_output:narrow;
        cross.graph->operators.version=4;cross.graph->operators.nodes[2].kind=LocalNodeKind::NestedLoopJoin;
        const auto result=optimize_bound_graph(cross,prune);BoundGraphView cv(result.plan);
        check(cv.node(3).schema.size()==(checked_expression?2:1));
        check(changed(result,"prune_join_input"));
        check(result.plan.graph->sources[0].definition.schema.size()==3);
    }
    auto exhausted=narrow;
    exhausted.graph->operators.nodes.back().id=UINT32_MAX;
    exhausted.graph->operators.outputs[0].node=UINT32_MAX;
    validate_bound_plan(exhausted);validate_bound_plan(optimize_bound_graph(exhausted,prune).plan);
    // An edge projection at the existing 256-node depth bound must be skipped.
    auto deep_graph=narrow;auto &dg=deep_graph.graph->operators;
    dg.nodes[4].children={4};
    for(uint32_t i=6;i<=257;++i) {
        auto pass=dg.nodes[4];pass.id=i;pass.children={i==6?5:i-1};
        pass.schema=dg.nodes[4].schema;pass.expressions={col(0,pass.schema[0])};
        dg.nodes.push_back(pass);
    }
    dg.outputs={{0,257,true}};
    validate_bound_plan(deep_graph);validate_bound_plan(optimize_bound_graph(deep_graph,prune).plan);

    const auto four=relational_rbo_fixture();const auto four_wire=encode_bound_plan(four);
    const auto default_result=optimize_bound_graph(four);check(!default_result.limit_reached);
    for(const auto &n:default_result.plan.graph->operators.nodes)if(n.kind==LocalNodeKind::InnerJoin)check(equi_join_keys(*n.predicate).has_value());
    auto reorder=options;reorder.reorder_inner_joins=true;
    const auto reordered=optimize_bound_graph(four,reorder);check(changed(reordered,"reorder_inner_joins"));
    BoundGraphView jv(reordered.plan);check(jv.node(7).schema==four.graph->operators.nodes.back().schema);
    for(const auto &n:reordered.plan.graph->operators.nodes)if(n.kind==LocalNodeKind::InnerJoin)check(equi_join_keys(*n.predicate).has_value());
    check(encode_bound_plan(four)==four_wire && !changed(optimize_bound_graph(reordered.plan,reorder),"reorder_inner_joins"));
    auto limited=four;auto &lg=limited.graph->operators;lg.version=2;
    auto limit=lg.nodes[0];limit.id=8;limit.input_port=0;limit.kind=LocalNodeKind::Limit;limit.children={1};limit.limit=1;
    lg.nodes.push_back(limit);lg.nodes[4].children[0]=8;
    check(!changed(optimize_bound_graph(limited,reorder),"reorder_inner_joins"));
    auto budget=reorder;budget.max_changes=1;
    check(optimize_bound_graph(four,budget).changes.size()==1 && optimize_bound_graph(four,budget).limit_reached);
    for(const auto &name:{"combine-filters","push-join-predicates","prune-columns","reorder-inner-joins"}) {
        auto switches=options;set_optimizer_rule(switches,name,true);
        const auto settings=optimizer_rule_settings(switches);
        check(std::find(settings.begin(),settings.end(),std::make_pair(std::string(name),true))!=settings.end());
        set_optimizer_rule(switches,name,false);
    }
}
void complete_narrow_matching() {
    const Schema schema{{17,"k",{},true},{18,"v",{},true}};
    const auto col=[](uint32_t side,const ColumnField &f) {
        return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}});
    };
    BoundPlan bound;bound.format_version=4;bound.graph=BoundOperatorGraph{};
    auto &g=bound.graph->operators;g.version=45;
    LocalPlanNode empty;empty.id=1;empty.kind=LocalNodeKind::Empty;empty.schema=schema;
    LocalPlanNode window;window.id=2;window.kind=LocalNodeKind::WindowAggregate;window.children={1};window.schema=schema;
    window.schema.push_back({19,"previous",{},true});window.sort_keys={{col(0,schema[0]),false,true}};
    const auto offset=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,{TypeKind::Integer},false,0,0,{},{},1,{}});
    window.window_offsets={{false,col(0,schema[1]),offset,null_expression({})}};
    g.nodes={empty,window};g.outputs={{0,2,true}};
    const auto plan=compile_bound_graph(bound,{},3,JoinStrategy::Auto).plan;
    const auto sink=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id==plan.result_stage;});
    check(sink!=plan.stages.end() && sink->tasks.size()==1 && sink->tasks[0].input_ports.size()==1 &&
        sink->tasks[0].input_ports[0].kind==PartitionReadKind::Narrow);
    // Single-domain matching work must remain single when a wider UNION reads
    // it twice; satisfying Gather with Narrow must not clone its execution.
    auto expanded=bound;
    LocalPlanNode united;united.id=3;united.kind=LocalNodeKind::UnionAll;united.children={2,2};united.schema=window.schema;
    expanded.graph->operators.nodes.push_back(united);expanded.graph->operators.outputs={{0,3,true}};
    const auto union_plan=compile_bound_graph(expanded,{},3,JoinStrategy::Auto).plan;
    unsigned windows=0;
    for(const auto &stage:union_plan.stages)for(const auto &n:stage.local_plan->nodes)if(is_window_node(n.kind)) {
        ++windows;check(stage.tasks.size()==1);
    }
    check(windows==1);
    const auto rejects_matching=[&](const ExecutionPlan &invalid) {
        bool rejected=false;
        try {validate_plan(invalid);}catch(const std::invalid_argument &e) {
            const auto message=std::string(e.what());
            rejected=message.find("matching operator lacks a proven partition key")!=message.npos ||
                message.find("complete matching domain needs one Task")!=message.npos;
        }
        check(rejected);
    };
    // A Narrow tag alone is insufficient: all producer blocks must be read.
    auto incomplete=plan;
    const auto ref=*sink->tasks[0].inputs[0].producer;
    auto producer=std::find_if(incomplete.stages.begin(),incomplete.stages.end(),[&](const auto &s){return s.id==ref.stage_id;});
    auto extra=producer->tasks.front();extra.id=1;producer->tasks.push_back(extra);
    // Use a valid partition-scoped producer so its two tasks are legal; the
    // consumer must reject reading only one of their complete output blocks.
    producer->local_plan->inputs={{0,schema}};
    producer->local_plan->nodes[0].kind=LocalNodeKind::Input;
    producer->local_plan->nodes[0].input_port=0;
    for(auto &task:producer->tasks) {
        task.inputs={{"/tmp/partition-"+std::to_string(task.id)+".parquet",{}}};
        task.input_ports={{0,{0},PartitionReadKind::Source,0}};
    }
    rejects_matching(incomplete);
    auto replicated=plan;
    auto result=std::find_if(replicated.stages.begin(),replicated.stages.end(),[&](const auto &s){return s.id==plan.result_stage;});
    extra=result->tasks.front();extra.id=1;result->tasks.push_back(extra);
    rejects_matching(replicated);
    auto raw_source=plan;
    result=std::find_if(raw_source.stages.begin(),raw_source.stages.end(),[&](const auto &s){return s.id==plan.result_stage;});
    result->tasks[0].input_ports[0].kind=PartitionReadKind::Source;
    result->tasks[0].inputs[0]={"/tmp/complete-fixed-source-domain.parquet",{}};
    // Replacing the producer read removes its dependency; do not retain an
    // unreachable producer in the positive fixed-Source fixture.
    raw_source.stages.erase(std::remove_if(raw_source.stages.begin(),raw_source.stages.end(),
        [&](const auto &s){return s.id!=raw_source.result_stage;}),raw_source.stages.end());
    // A single Task owns this complete fixed Source domain. File count alone
    // does not establish a partitioned layout, and two consumers remain unsafe.
    validate_plan(raw_source);
    auto partitioned_source=raw_source;
    auto raw_result=std::find_if(partitioned_source.stages.begin(),partitioned_source.stages.end(),
        [&](const auto &s){return s.id==plan.result_stage;});
    extra=raw_result->tasks.front();extra.id=1;raw_result->tasks.push_back(extra);
    rejects_matching(partitioned_source);
    auto joined=bound;auto &jg=joined.graph->operators;
    joined.graph->sources={{1,"left","s",TableDefinition({},schema)}};jg.inputs={{1,schema}};
    LocalPlanNode source;source.id=3;source.input_port=1;source.schema=schema;
    LocalPlanNode full;full.id=4;full.kind=LocalNodeKind::FullJoin;full.children={3,1};
    for(uint32_t side=0;side<2;++side)for(auto field:schema) {
        full.expressions.push_back(col(side,field));field.id=21+full.schema.size();
        field.name=(side?"right_":"left_")+field.name;full.schema.push_back(field);
    }
    jg.nodes={empty,source,full};jg.outputs={{0,4,true}};
    const auto mixed=compile_bound_graph(joined,{{"left",TableDefinition({"/tmp/complete-left.parquet"},schema)}},3,JoinStrategy::Auto).plan;
    const auto mixed_sink=std::find_if(mixed.stages.begin(),mixed.stages.end(),[&](const auto &s){return s.id==mixed.result_stage;});
    check(mixed_sink!=mixed.stages.end() && mixed_sink->tasks.size()==1);
    const auto &reads=mixed_sink->tasks[0].input_ports;
    check(std::count_if(reads.begin(),reads.end(),[](const auto &p){return p.kind==PartitionReadKind::Narrow;})==1 &&
        std::count_if(reads.begin(),reads.end(),[](const auto &p){return p.kind==PartitionReadKind::Gather;})==1);
}
void relational_statistics_contract() {
    const auto fixture=relational_project_fixture();
    const auto &source=fixture.graph->sources[0];
    TableDefinition table({"/tmp/statistics-only.parquet"},source.definition.schema);
    table.statistics=TableStatistics{100,512};
    table.statistics->columns={{17,{{},10,20,{}}},{18,{{},20,0,{}}},{99,{{},1,0,{}}}};
    TableCatalog tables{{"left",table}};
    const auto original=encode_bound_plan(fixture);
    const auto base=estimate_bound_graph(fixture,tables);
    check(base.at(1).rows.value==100 && base.at(1).rows.kind==StatisticsKind::Exact && base.at(1).stored_bytes==512);
    check(base.at(3).rows.value==100 && !base.at(3).stored_bytes && base.at(3).columns.at(62).distinct_count.value==10);
    check(*base.at(3).logical_bytes.value<*base.at(1).logical_bytes.value);
    const auto &root=fixture.graph->operators.nodes.back();
    const auto col=[](const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});};
    const auto key=col(root.schema[1]),value=col(root.schema[0]);
    const auto filter=[&](const Expression &predicate) {
        auto plan=fixture;LocalPlanNode f;f.id=4;f.kind=LocalNodeKind::Filter;f.children={3};f.schema=root.schema;f.predicate=predicate;
        plan.graph->operators.nodes.push_back(f);plan.graph->operators.outputs={{0,4,true}};return plan;
    };
    const auto equality=filter(comparison_expression("=",key,integer_expression(1)));
    const auto estimated=estimate_bound_graph(equality,tables).at(4);
    check(estimated.rows.value==8 && estimated.rows.kind==StatisticsKind::Estimated && estimated.rows_upper_bound==100);
    check(estimated.columns.at(62).null_count.value==0 && estimated.columns.at(62).null_count.kind==StatisticsKind::Exact);
    check(estimated.columns.at(62).distinct_count.value==1 && estimated.columns.at(62).distinct_count.kind==StatisticsKind::UpperBound);
    check(estimate_bound_graph(filter(null_test_expression(key,false)),tables).at(4).rows.value==20);
    check(estimate_bound_graph(filter(null_test_expression(key,true)),tables).at(4).rows.value==80);
    const auto zero=estimate_bound_graph(filter(comparison_expression("=",key,null_expression({}))),tables).at(4);
    check(zero.rows.value==0 && zero.rows.kind==StatisticsKind::Exact && zero.logical_bytes.value==0);
    const auto unknown=estimate_bound_graph(filter(comparison_expression(">",key,integer_expression(0))),tables).at(4);
    check(unknown.rows.value==100 && unknown.rows.kind==StatisticsKind::UpperBound);
    const auto and_filter=filter(boolean_expression(ExpressionKind::And,{comparison_expression("=",key,integer_expression(1)),comparison_expression("=",value,integer_expression(2))}));
    const auto or_filter=filter(boolean_expression(ExpressionKind::Or,{comparison_expression("=",key,integer_expression(1)),comparison_expression("=",value,integer_expression(2))}));
    check(estimate_bound_graph(and_filter,tables).at(4).rows.value==1);
    check(estimate_bound_graph(or_filter,tables).at(4).rows.value==13);
    auto chain=equality;auto next=chain.graph->operators.nodes.back();next.id=5;next.children={4};
    chain.graph->operators.nodes.push_back(next);chain.graph->operators.outputs={{0,5,true}};
    check(estimate_bound_graph(chain,tables).at(5).rows.value==8);
    auto missing=tables;missing.at("left").statistics->columns.at(17).distinct_count.reset();
    check(estimate_bound_graph(equality,missing).at(4).rows.kind==StatisticsKind::UpperBound);
    missing.at("left").statistics.reset();
    check(!estimate_bound_graph(equality,missing).at(4).rows.value);
    auto huge=tables;huge.at("left").statistics=TableStatistics{UINT64_MAX,10};
    const auto overflow=estimate_bound_graph(fixture,huge).at(1);
    check(overflow.rows.value==UINT64_MAX && !overflow.logical_bytes.value);
    for(unsigned fault=0;fault<5;++fault) {
        auto invalid=tables;auto &statistics=*invalid.at("left").statistics;
        if(fault==0)statistics.columns.at(17).distinct_count=101;
        if(fault==1)statistics.columns.at(17).null_count=101;
        if(fault==2)statistics.columns.at(17).type={TypeKind::Varchar};
        if(fault==3)statistics.columns.emplace(777,ColumnStatistics{{},1,0,{}});
        if(fault==4)invalid.at("left").snapshot=SourceSnapshot{"stale",1,"/metadata",1};
        rejects([&]{estimate_bound_graph(fixture,invalid);});
    }
    const auto join=relational_join_fixture();TableCatalog joined;
    for(const auto &s:join.graph->sources)joined.emplace(s.table,TableDefinition({"/tmp/unknown-join.parquet"},s.definition.schema));
    check(!estimate_bound_graph(join,joined).at(3).rows.value);
    check(encode_bound_plan(fixture)==original);
    RelationalOptimizerOptions off;off.enabled=false;
    const auto compiled=compile_bound_graph(equality,tables,3,JoinStrategy::Auto,{},off);
    check(compiled.bindings.back().statistics.rows.value==8);
    check(compiled.plan.strategy_reason.find("rows=8:estimated")!=std::string::npos);
    check(compiled.plan.strategy_reason.find("stored_bytes=512")!=std::string::npos);
}
void redundant_sort_rule() {
    auto plan=relational_project_fixture();auto &graph=plan.graph->operators;graph.version=2;
    LocalPlanNode inner;inner.id=4;inner.kind=LocalNodeKind::Sort;inner.children={3};inner.schema=graph.nodes.back().schema;
    const auto &field=inner.schema.front();
    inner.sort_keys={{std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,field.type,field.nullable,0,field.id,{},field.name,0,{}}),false,false}};
    auto outer=inner;outer.id=5;outer.children={4};graph.nodes.push_back(inner);graph.nodes.push_back(outer);graph.outputs={{0,5,true}};
    const auto original=encode_bound_plan(plan);
    RelationalOptimizerOptions options;set_optimizer_rule(options,"redundant-sort",true);
    const auto optimized=optimize_bound_graph(plan,options);
    check(std::any_of(optimized.changes.begin(),optimized.changes.end(),[](const auto &change){return change.rule=="remove_redundant_sort";}));
    check(optimized.aliases.at(5)==4 && BoundGraphView(optimized.plan).result()==4);
    check(encode_bound_plan(optimize_bound_graph(optimized.plan,options).plan)==encode_bound_plan(optimized.plan));
    const auto retained=[&](BoundPlan copy,RelationalOptimizerOptions policy) {
        const auto result=optimize_bound_graph(copy,policy);
        check(std::none_of(result.changes.begin(),result.changes.end(),[](const auto &change){return change.rule=="remove_redundant_sort";}));
    };
    retained(plan,{});
    auto different=plan;different.graph->operators.nodes.back().sort_keys[0].descending=true;retained(different,options);
    different=plan;different.graph->operators.nodes.back().sort_keys[0].nulls_first=true;retained(different,options);
    different=plan;different.graph->operators.nodes.back().sort_keys[0].expression=integer_expression(1);retained(different,options);
    different=plan;different.format_version=5;different.graph->shared_roots={5};retained(different,options);
    options.enabled=false;retained(plan,options);check(encode_bound_plan(plan)==original);
}
void cbo_cardinality_and_choices() {
    auto plan=relational_join_fixture();
    auto &join=plan.graph->operators.nodes[2];
    join.predicate=(*join.predicate)->children[0]; // Pure ordinary key; residuals are deliberately unknown.
    TableCatalog tables;
    for(const auto &source:plan.graph->sources) {
        TableDefinition table({"/tmp/cbo-input"},source.definition.schema);
        const auto rows=source.table=="left"?100:10;
        table.statistics=TableStatistics{uint64_t(rows),1024};
        table.statistics->columns={{17,{{},uint64_t(rows==10?8:10),uint64_t(rows/5),{}}},{18,{{},5,0,{}}},{99,{{},1,0,{}}}};
        tables.emplace(source.table,std::move(table));
    }
    const auto before=encode_bound_plan(plan);
    auto stats=estimate_bound_graph(plan,tables);
    check(stats.at(3).rows.value==64 && stats.at(3).rows.kind==StatisticsKind::Estimated && stats.at(3).rows_upper_bound==1000);
    check(stats.at(3).columns.at(73).null_count.value==0 && stats.at(3).columns.at(73).null_count.kind==StatisticsKind::Exact);
    auto missing=tables;missing.at("left").statistics.reset();
    check(!estimate_bound_graph(plan,missing).at(3).rows.value);
    auto empty=tables;empty.at("right").statistics=TableStatistics{0,0};
    check(estimate_bound_graph(plan,empty).at(3).rows.kind==StatisticsKind::Exact && estimate_bound_graph(plan,empty).at(3).rows.value==0);
    auto residual=plan;residual.graph->operators.nodes[2].predicate=relational_join_fixture().graph->operators.nodes[2].predicate;
    check(estimate_bound_graph(residual,tables).at(3).rows.kind==StatisticsKind::UpperBound);
    auto grouped=plan;auto &g=grouped.graph->operators;
    LocalPlanNode agg;agg.id=5;agg.kind=LocalNodeKind::Aggregate;agg.children={1};
    const auto &field=g.nodes[0].schema[0];
    auto key=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,field.type,field.nullable,0,field.id,{},field.name,0,{}});
    agg.expressions={key};agg.schema={{201,"key",{},true},{202,"n",{},false}};
    agg.aggregates={{LocalAggregateKind::CountStar,{}}};
    // Keep only reachable inputs for the owned graph contract.
    g.nodes={g.nodes[0],agg};g.inputs.resize(1);grouped.graph->sources.resize(1);g.outputs={{0,5,true}};
    auto result=estimate_bound_graph(grouped,tables).at(5);
    check(result.rows.value==11 && result.rows.kind==StatisticsKind::Exact);
    auto multi=grouped;
    const auto &second=multi.graph->operators.nodes[0].schema[1];
    const auto second_key=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,second.type,second.nullable,0,second.id,{},second.name,0,{}});
    multi.graph->operators.nodes.back().expressions.push_back(second_key);
    multi.graph->operators.nodes.back().schema={{201,"key",{},true},{202,"value",{},true},{203,"n",{},false}};
    result=estimate_bound_graph(multi,tables).at(5);
    check(result.rows.value==55 && result.rows.kind==StatisticsKind::UpperBound && result.rows_upper_bound==55);
    auto uncertain=grouped;auto &ug=uncertain.graph->operators;
    LocalPlanNode filter;filter.id=6;filter.kind=LocalNodeKind::Filter;filter.children={1};filter.schema=ug.nodes[0].schema;
    filter.predicate=comparison_expression("=",key,integer_expression(1));
    ug.nodes.back().children={6};ug.nodes.back().expressions={second_key};ug.nodes.push_back(filter);
    result=estimate_bound_graph(uncertain,tables).at(5);
    check(result.rows.kind==StatisticsKind::Estimated && result.rows_upper_bound==100);
    auto no_input=tables;no_input.at("left").statistics=TableStatistics{0,0};
    result=estimate_bound_graph(grouped,no_input).at(5);check(result.rows.value==0 && result.rows.kind==StatisticsKind::Exact);
    grouped.graph->operators.nodes.back().expressions.clear();grouped.graph->operators.nodes.back().schema.erase(grouped.graph->operators.nodes.back().schema.begin());
    result=estimate_bound_graph(grouped,missing).at(5);check(result.rows.value==1 && result.rows.kind==StatisticsKind::Exact);
    result=estimate_bound_graph(grouped,empty).at(5);check(result.rows.value==1);
    RelationalOptimizerOptions options;options.enabled=true;options.reorder_inner_joins=false;
    set_optimizer_rule(options,"cost-based-join",true);
    const auto chosen=plan_bound_graph(plan,tables,3,JoinStrategy::Auto,options);
    const auto selected=std::find_if(chosen.bindings.begin(),chosen.bindings.end(),[](const auto &b){return b.decision.reason.find("CBO transfer")!=std::string::npos;});
    check(selected!=chosen.bindings.end());const auto &decision=selected->decision;
    if(decision.implementation!=RelationalImplementation::BroadcastHashJoin || decision.inputs[1].distribution!=DataDistribution::Broadcast) throw std::runtime_error(decision.reason);
    check(encode_bound_plan(plan)==before);
    const auto explicit_hash=plan_bound_graph(plan,tables,3,JoinStrategy::Shuffle,options);
    check(std::none_of(explicit_hash.bindings.begin(),explicit_hash.bindings.end(),[](const auto &b){return b.decision.reason.find("CBO")!=std::string::npos;}));
    auto swapped=tables;std::swap(swapped.at("left").statistics,swapped.at("right").statistics);
    const auto left_build=plan_bound_graph(plan,swapped,3,JoinStrategy::Auto,options);
    check(std::any_of(left_build.bindings.begin(),left_build.bindings.end(),[](const auto &b){return b.decision.reason.find("build=0")!=std::string::npos;}));
    auto capped=tables;for(auto &entry:capped)entry.second.statistics->rows=100001;
    const auto guarded=plan_bound_graph(plan,capped,3,JoinStrategy::Auto,options);
    check(std::none_of(guarded.bindings.begin(),guarded.bindings.end(),[](const auto &b){return b.decision.implementation==RelationalImplementation::BroadcastHashJoin;}));
    auto equal=tables;equal.at("right").statistics=equal.at("left").statistics;
    const auto no_saving=plan_bound_graph(plan,equal,3,JoinStrategy::Auto,options);
    check(std::none_of(no_saving.bindings.begin(),no_saving.bindings.end(),[](const auto &b){return b.decision.implementation==RelationalImplementation::BroadcastHashJoin;}));
    const auto unknown=plan_bound_graph(plan,missing,3,JoinStrategy::Auto,options);
    check(std::any_of(unknown.bindings.begin(),unknown.bindings.end(),[](const auto &b){return b.decision.reason.find("CBO missing")!=std::string::npos;}));
    options.enabled=false;
    const auto disabled=plan_bound_graph(plan,tables,3,JoinStrategy::Auto,options);
    check(std::none_of(disabled.bindings.begin(),disabled.bindings.end(),[](const auto &b){return b.decision.reason.find("CBO")!=std::string::npos;}));
}
void null_range_outer_estimates() {
    auto plan=relational_join_fixture();plan.graph->operators.version=45;auto &join=plan.graph->operators.nodes[2];join.predicate=(*join.predicate)->children[0];
    TableCatalog tables;
    for(const auto &source:plan.graph->sources) {
        const bool left=source.table=="left";TableDefinition table({"/tmp/outer-statistics"},source.definition.schema);
        table.statistics=TableStatistics{uint64_t(left?100:10),100};
        table.statistics->columns={{17,{{},uint64_t(left?10:8),uint64_t(left?20:2),{},1,left?10:8}},{18,{{},1,0,{}}}};
        tables.emplace(source.table,table);
    }
    const auto ordinary=*join.predicate;
    join.predicate=scalar_expression("not",{scalar_expression("distinct_from",ordinary->children)});
    auto result=estimate_bound_graph(plan,tables).at(3);check(result.rows.value==104 && result.rows.kind==StatisticsKind::Estimated);
    join.predicate=ordinary;
    for(auto kind:{LocalNodeKind::LeftJoin,LocalNodeKind::RightJoin,LocalNodeKind::FullJoin}) {
        join.kind=kind;result=estimate_bound_graph(plan,tables).at(3);
        check(result.rows.value==(kind==LocalNodeKind::RightJoin?64:100) && result.rows.kind==StatisticsKind::Estimated);
        check(!result.columns.at(71).null_count.value || kind==LocalNodeKind::RightJoin);
    }
    auto disjoint=tables;auto &right=disjoint.at("right").statistics->columns.at(17);right.minimum=20;right.maximum=27;
    for(auto kind:{LocalNodeKind::InnerJoin,LocalNodeKind::LeftJoin,LocalNodeKind::RightJoin,LocalNodeKind::FullJoin}) {
        join.kind=kind;result=estimate_bound_graph(plan,disjoint).at(3);
        check(result.rows.kind==StatisticsKind::Exact && result.rows.value==(kind==LocalNodeKind::InnerJoin?0:kind==LocalNodeKind::LeftJoin?100:kind==LocalNodeKind::RightJoin?10:110));
        if(kind==LocalNodeKind::LeftJoin)check(result.columns.at(71).distinct_count.value==0 && result.columns.at(71).null_count.value==100);
    }
    join.kind=LocalNodeKind::InnerJoin;join.predicate=scalar_expression("not",{scalar_expression("distinct_from",ordinary->children)});
    result=estimate_bound_graph(plan,disjoint).at(3);check(result.rows.value==40 && result.rows.kind==StatisticsKind::Exact);check(result.columns.at(73).distinct_count.value==0 && result.columns.at(73).null_count.value==40);
    auto all_null=tables;all_null.at("left").statistics->columns.at(17)=ColumnStatistics{{},0,100,{}};
    result=estimate_bound_graph(plan,all_null).at(3);check(result.rows.value==200 && result.rows.kind==StatisticsKind::Exact && result.columns.at(73).null_count.value==200);
    join.kind=LocalNodeKind::LeftJoin;auto empty=tables;empty.at("right").statistics=TableStatistics{0,0};
    result=estimate_bound_graph(plan,empty).at(3);check(result.rows.value==100 && result.rows.kind==StatisticsKind::Exact && result.columns.at(71).null_count.value==100);
    auto missing=tables;missing.at("left").statistics.reset();check(!estimate_bound_graph(plan,missing).at(3).rows.value);
    auto filter_plan=relational_project_fixture();auto &graph=filter_plan.graph->operators;graph.version=45;
    const auto &schema=graph.nodes.back().schema;const auto &field=schema[1];
    auto key=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,field.type,field.nullable,0,field.id,{},field.name,0,{}});
    LocalPlanNode filter;filter.id=4;filter.kind=LocalNodeKind::Filter;filter.children={3};filter.schema=schema;
    graph.nodes.push_back(filter);graph.outputs={{0,4,true}};
    const auto estimate=[&](Expression predicate, const TableCatalog &catalog) {
        graph.nodes.back().predicate=std::move(predicate);return estimate_bound_graph(filter_plan,catalog).at(4);
    };
    result=estimate(comparison_expression("<",key,integer_expression(6)),tables);check(result.rows.value==40 && result.rows.kind==StatisticsKind::Estimated && result.columns.at(field.id).maximum==5);
    result=estimate(boolean_expression(ExpressionKind::And,{comparison_expression(">=",key,integer_expression(3)),comparison_expression("<=",key,integer_expression(5))}),tables);
    check(result.rows.value==24 && result.columns.at(field.id).minimum==3 && result.columns.at(field.id).maximum==5);
    result=estimate(comparison_expression("=",key,integer_expression(20)),tables);check(result.rows.value==0 && result.rows.kind==StatisticsKind::Exact);
    result=estimate(comparison_expression("<=",integer_expression(20),key),tables);check(result.rows.value==0 && result.rows.kind==StatisticsKind::Exact);
    result=estimate(comparison_expression(">=",key,integer_expression(1)),tables);check(result.rows.value==80 && result.rows.kind==StatisticsKind::Exact);
    result=estimate(comparison_expression("<",key,null_expression({})),tables);check(result.rows.value==0 && result.rows.kind==StatisticsKind::Exact);
    result=estimate(scalar_expression("distinct_from",{key,null_expression({})}),tables);check(result.rows.value==80 && result.rows.kind==StatisticsKind::Exact);
    result=estimate(scalar_expression("distinct_from",{key,integer_expression(20)}),tables);check(result.rows.value==100 && result.rows.kind==StatisticsKind::Exact);
    auto large=tables;auto &stats=*large.at("left").statistics;stats.rows=3;stats.columns.clear();stats.columns={{17,{{},3,0,{},INT64_MAX-2,INT64_MAX}}};
    result=estimate(comparison_expression("<",key,integer_expression(INT64_MAX)),large);check(result.rows.value==2 && result.rows.kind==StatisticsKind::Estimated);
    result=estimate(comparison_expression(">",key,integer_expression(INT64_MAX)),large);check(result.rows.value==0 && result.rows.kind==StatisticsKind::Exact);
    stats.rows=2;stats.columns.at(17)=ColumnStatistics{{},2,0,{},INT64_MIN,INT64_MAX};
    result=estimate(comparison_expression(">",key,integer_expression(INT64_MAX-1)),large);check(result.rows.value==1 && result.rows.kind==StatisticsKind::Estimated);
    auto invalid=tables;invalid.at("left").statistics->columns.at(17).maximum.reset();rejects([&]{estimate_bound_graph(filter_plan,invalid);});
}
void cost_join_order_search() {
    const auto plan=relational_rbo_fixture();const auto original=encode_bound_plan(plan);TableCatalog tables;
    const uint64_t sizes[]={100000,10,1000,20};
    for(size_t i=0;i<plan.graph->sources.size();++i) {
        const auto &source=plan.graph->sources[i];TableDefinition table({"/tmp/cost-order"},source.definition.schema);
        table.statistics=TableStatistics{sizes[i],100};
        table.statistics->columns={{17,{{},10,0,{}}},{18,{{},1,0,{}}},{99,{{},1,0,{}}}};
        tables.emplace(source.table,std::move(table));
    }
    RelationalOptimizerOptions options;set_optimizer_rule(options,"cost-based-reorder",true);
    const auto optimized=optimize_bound_graph(plan,options,&tables);
    const auto rewrite=std::find_if(optimized.changes.begin(),optimized.changes.end(),[](const auto &r){return r.rule=="cost_reorder_inner_joins";});
    check(rewrite!=optimized.changes.end() && rewrite->detail.find("intermediate_bytes=")!=std::string::npos);
    BoundGraphView view(optimized.plan);bool small_pair=false;
    std::function<std::string(uint32_t)> source_name=[&](uint32_t id) {
        const auto &n=view.node(id);
        if(n.kind==LocalNodeKind::Input)return view.source(n.input_port).table;
        if(n.kind==LocalNodeKind::Project)return source_name(n.children[0]);return std::string{};
    };
    for(auto id:view.order()) if(view.node(id).kind==LocalNodeKind::InnerJoin) {
        const auto &n=view.node(id);const auto a=source_name(n.children[0]),b=source_name(n.children[1]);
        small_pair|=(a=="rbo2" && b=="rbo4") || (a=="rbo4" && b=="rbo2");
    }
    check(small_pair && encode_bound_plan(plan)==original && view.node(view.result()).schema==BoundGraphView(plan).node(BoundGraphView(plan).result()).schema);
    check(optimized.diagnostics.phases[2].phase=="cost-reorder" && optimized.diagnostics.phases[2].changes>0 && optimized.diagnostics.phases[2].stop==OptimizerStop::Converged);
    auto quiet_options=options;quiet_options.max_diagnostic_events=0;
    const auto quiet=optimize_bound_graph(plan,quiet_options,&tables);
    check(encode_bound_plan(quiet.plan)==encode_bound_plan(optimized.plan) && quiet.cost_diagnostics.decisions.empty() && quiet.cost_diagnostics.omitted>0);
    quiet_options.max_diagnostic_events=1;const auto capped_trace=optimize_bound_graph(plan,quiet_options,&tables);
    check(encode_bound_plan(capped_trace.plan)==encode_bound_plan(optimized.plan) && capped_trace.cost_diagnostics.decisions.size()==1 && capped_trace.cost_diagnostics.omitted>0);
    check(std::any_of(optimized.cost_diagnostics.decisions.begin(),optimized.cost_diagnostics.decisions.end(),[](const auto &d){return d.scope=="join-order" && d.pass>0 && d.inputs.size()==4 && d.reason==CostReason::Selected && d.candidates.size()==2 && d.candidates[1].selected && d.attempts>0 && d.states>0 && d.selected_order.size()==4 && d.unit==CostUnit::EstimatedIntermediateBytes;}));
    const auto repeated=optimize_bound_graph(optimized.plan,options,&tables);
    check(std::none_of(repeated.changes.begin(),repeated.changes.end(),[](const auto &r){return r.rule=="cost_reorder_inner_joins";}));
    const auto kept=[&](BoundPlan candidate,RelationalOptimizerOptions policy,TableCatalog catalog) {
        const auto result=optimize_bound_graph(candidate,policy,&catalog);
        check(std::none_of(result.changes.begin(),result.changes.end(),[](const auto &r){return r.rule=="cost_reorder_inner_joins";}));
    };
    kept(plan,{},tables);auto missing=tables;missing.at("rbo3").statistics.reset();kept(plan,options,missing);
    auto shared=plan;shared.format_version=5;shared.graph->shared_roots={1};kept(shared,options,tables);
    auto outer=plan;outer.graph->operators.version=45;outer.graph->operators.nodes[4].kind=LocalNodeKind::LeftJoin;kept(outer,options,tables);
    auto checked=plan;checked.graph->operators.version=45;
    checked.graph->operators.nodes.back().expressions[1]=arithmetic_expression(ExpressionKind::Add,checked.graph->operators.nodes.back().expressions[1],integer_expression(INT64_MAX));
    kept(checked,options,tables);
    auto disabled=options;disabled.enabled=false;kept(plan,disabled,tables);
    auto budget=options;budget.max_changes=1;kept(plan,budget,tables);
    // A ninth relation exceeds the fixed search envelope, even with complete stats.
    BoundPlan wide;wide.format_version=4;wide.graph=BoundOperatorGraph{};auto &g=wide.graph->operators;
    TableCatalog catalog;Schema schema{{1,"key",{},true}};
    for(uint32_t i=1;i<=9;++i) {
        const auto name="t"+std::to_string(i);wide.graph->sources.push_back({i,name,"s",TableDefinition({},schema)});g.inputs.push_back({i,schema});
        LocalPlanNode input;input.id=i;input.input_port=i;input.schema=schema;g.nodes.push_back(input);
        TableDefinition table({"/tmp/large-order"},schema);table.statistics=TableStatistics{10,100};table.statistics->columns={{1,{{},10,0,{}}}};catalog.emplace(name,table);
    }
    uint32_t parent=1;ColumnField current=schema[0];
    for(uint32_t i=2;i<=9;++i) {
        const auto col=[](uint32_t side,const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}});};
        LocalPlanNode join;join.id=9+i;join.kind=LocalNodeKind::InnerJoin;join.children={parent,i};
        join.schema={{100+i,"key",{},true}};join.expressions={col(0,current)};join.predicate=comparison_expression("=",col(0,current),col(1,schema[0]));
        parent=join.id;current=join.schema[0];g.nodes.push_back(join);
    }
    g.outputs={{0,parent,true}};kept(wide,options,catalog);
}
void partial_statistics_contract() {
    const auto base=relational_project_fixture();auto plan=base;auto &graph=plan.graph->operators;
    const auto &schema=graph.nodes.back().schema;
    const auto column=[](uint32_t side,const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}});};
    const auto key=column(0,schema[1]),other=column(0,schema[0]);
    LocalPlanNode filter;filter.id=4;filter.kind=LocalNodeKind::Filter;filter.children={3};filter.schema=schema;graph.nodes.push_back(filter);graph.outputs={{0,4,true}};
    TableDefinition source({"/tmp/partial-stats"},base.graph->sources[0].definition.schema);
    source.statistics=TableStatistics{100,500};source.statistics->columns={{17,{{},{},20,{}}}};
    TableCatalog tables{{"left",source}};
    graph.nodes.back().predicate=boolean_expression(ExpressionKind::And,{null_test_expression(key,false),comparison_expression(">",other,integer_expression(1))});
    auto result=estimate_bound_graph(plan,tables).at(4);
    check(result.rows.value==20 && result.rows.kind==StatisticsKind::UpperBound && result.rows_upper_bound==20);
    graph.nodes.back().predicate=boolean_expression(ExpressionKind::Or,{null_test_expression(key,false),comparison_expression(">",other,integer_expression(1))});
    result=estimate_bound_graph(plan,tables).at(4);check(result.rows.value==100 && result.rows.kind==StatisticsKind::UpperBound);
    auto &hint=tables.at("left").statistics->columns.at(17);hint.null_count.reset();hint.minimum=1;hint.maximum=10;hint.range_exact=false;
    graph.nodes.back().predicate=comparison_expression("=",key,integer_expression(20));
    result=estimate_bound_graph(plan,tables).at(4);check(result.rows.value==0 && result.rows.kind==StatisticsKind::Exact);
    tables.at("left").statistics->data_bytes_known=false;
    auto available=estimate_bound_graph(plan,tables).at(1);
    check(available.rows.value==100 && !available.stored_bytes);
    tables.at("left").statistics->rows_known=false;tables.at("left").statistics->data_bytes_known=true;
    tables.at("left").statistics->columns.at(17).null_count=20;
    graph.nodes.back().predicate=null_test_expression(key,false);
    available=estimate_bound_graph(plan,tables).at(1);check(!available.rows.value && available.stored_bytes==500);
    result=estimate_bound_graph(plan,tables).at(4);check(result.rows.value==20 && result.rows.kind==StatisticsKind::Exact);
    const auto join_plan=relational_join_fixture();auto join=join_plan.graph->operators.nodes[2];join.predicate=(*join.predicate)->children[0];
    RelationalStatistics left,right;left.columns[17].minimum=20;left.columns[17].maximum=30;
    right.columns[17].minimum=1;right.columns[17].maximum=10;
    result=estimate_relational_join(join,left,right);check(result.rows.value==0 && result.rows.kind==StatisticsKind::Exact);
    left.rows={100,StatisticsKind::Exact};left.rows_upper_bound=100;join.kind=LocalNodeKind::LeftJoin;
    result=estimate_relational_join(join,left,right);check(result.rows.value==100 && result.rows.kind==StatisticsKind::Exact && result.columns.at(71).null_count.value==100);
    join.kind=LocalNodeKind::FullJoin;
    result=estimate_relational_join(join,left,right);check(!result.rows.value && !result.rows_upper_bound);
    join.kind=LocalNodeKind::InnerJoin;right.columns[17].minimum=25;right.columns[17].maximum=35;
    right.rows={100,StatisticsKind::Exact};right.rows_upper_bound=100;
    for(auto *stats:{&left,&right}) {auto &c=stats->columns.at(17);c.distinct_count={10,StatisticsKind::Exact};c.null_count={20,StatisticsKind::UpperBound};}
    result=estimate_relational_join(join,left,right);check(result.rows.kind==StatisticsKind::UpperBound && result.rows.value==10000);
    // Unknown variable payload width must not become an invented byte estimate.
    const Schema mixed{{1,"k",{},true},{2,"text",{TypeKind::Varchar},true}};
    BoundPlan width;width.format_version=4;width.graph=BoundOperatorGraph{};
    width.graph->sources={{1,"mixed","s",TableDefinition({},mixed)}};auto &wg=width.graph->operators;wg.inputs={{1,mixed}};
    LocalPlanNode input;input.id=1;input.input_port=1;input.schema=mixed;
    LocalPlanNode projection;projection.id=2;projection.kind=LocalNodeKind::Project;projection.children={1};projection.schema={{3,"key",{},true}};projection.expressions={column(0,mixed[0])};
    wg.nodes={input,projection};wg.outputs={{0,2,true}};TableDefinition data({"/tmp/mixed"},mixed);data.statistics=TableStatistics{3,64};
    auto estimates=estimate_bound_graph(width,{{"mixed",data}});
    check(!estimates.at(1).columns.at(2).average_width.value && !estimates.at(1).logical_bytes.value);
    check(estimates.at(1).logical_bytes.evidence.unavailable==StatisticsUnavailable::MissingInput && estimates.at(2).logical_bytes.value==27);
    data.statistics->columns={{2,{{TypeKind::Varchar},{},3,{}}}};
    estimates=estimate_bound_graph(width,{{"mixed",data}});check(estimates.at(1).logical_bytes.value==30 && estimates.at(1).columns.at(2).distinct_count.value==0);
    data.statistics.reset();estimates=estimate_bound_graph(width,{{"mixed",data}});check(!estimates.at(1).rows.value && !estimates.at(2).logical_bytes.value);
}
void cbo_candidate_contract() {
    Schema left_schema{{7,"k",{},true}},right_schema=left_schema;
    RelationalProperties lp,rp;RelationalStatistics left,right;
    left.rows={1000,StatisticsKind::Exact};left.rows_upper_bound=1000;left.logical_bytes={10000,StatisticsKind::Estimated};
    right.rows={10,StatisticsKind::Exact};right.rows_upper_bound=10;right.logical_bytes={100,StatisticsKind::Estimated};
    const auto column=[](uint32_t side){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,{},true,side,7,{},"k",0,{}});};
    auto predicate=comparison_expression("=",column(0),column(1));
    const auto evaluate=[&](LocalNodeKind kind=LocalNodeKind::InnerJoin,uint32_t partitions=3,bool reuse=true){
        return evaluate_join_candidates(91,kind,predicate,{{{left_schema,lp,left},{right_schema,rp,right}}},partitions,reuse);
    };
    auto result=evaluate();check(result.node==91 && result.model=="join-transfer-v1" && result.unit==CostUnit::EstimatedTransferBytes);
    check(result.inputs.size()==2 && result.inputs[0].rows.kind==StatisticsKind::Exact && result.inputs[0].logical_bytes.kind==StatisticsKind::Estimated);
    check(result.candidates.size()==3 && result.candidates[2].selected && result.candidates[2].estimated_cost==200);
    check(*result.candidates[0].estimated_cost>6733 && *result.candidates[0].estimated_cost<6734);
    check(result.candidates[1].eligible && result.candidates[1].reason==CostReason::NoStrictSaving);
    check(evaluate(LocalNodeKind::InnerJoin,1).candidates[0].selected); // Stable ties retain Hash.
    lp.partitioning=rp.partitioning=OutputPartitioning::Hash;lp.key_field=rp.key_field=7;
    check(evaluate().candidates[0].selected && evaluate().candidates[0].estimated_cost==0);
    check(evaluate(LocalNodeKind::InnerJoin,3,false).candidates[2].selected);lp={};rp={};
    std::swap(left,right);check(evaluate().candidates[1].selected);
    result=evaluate(LocalNodeKind::LeftSemiJoin);check(!result.candidates[1].legal && result.candidates[1].reason==CostReason::BuildSide && !result.candidates[1].estimated_cost);
    std::swap(left,right);
    left.rows.value.reset();result=evaluate();check(result.reason==CostReason::MissingRows && result.evidence_side==0 && result.candidates[0].selected && !result.candidates[0].eligible && !result.candidates[0].estimated_cost);
    check(!evaluate(LocalNodeKind::LeftSemiJoin).candidates[1].legal);
    left.rows={1000,StatisticsKind::UpperBound};check(evaluate().reason==CostReason::UpperBoundRows);left.rows.kind=StatisticsKind::Exact;
    left.logical_bytes.value.reset();check(evaluate().reason==CostReason::MissingLogicalBytes);left.logical_bytes.value=10000;
    left.rows_upper_bound.reset();check(evaluate().candidates[1].reason==CostReason::MissingRowBound);
    left.rows_upper_bound=100001;check(evaluate().candidates[1].reason==CostReason::RowLimit);left.rows_upper_bound=1000;
    left.logical_bytes.value=8ULL*1024*1024+1;check(evaluate().candidates[1].reason==CostReason::PayloadLimit);
    left.logical_bytes.value=7ULL*1024*1024;check(evaluate(LocalNodeKind::InnerJoin,10).candidates[1].reason==CostReason::ReplicationLimit);left.logical_bytes.value=10000;
    left_schema.push_back({8,"v",{TypeKind::Varchar},true});check(evaluate().candidates[1].reason==CostReason::VariableWidth);
    left.columns[8].average_width={5,StatisticsKind::Estimated};check(evaluate().candidates[1].reason==CostReason::VariableWidth);
    left.columns[8].average_width.kind=StatisticsKind::Exact;check(evaluate().candidates[1].eligible);
    left.columns[8].average_width={};left.columns[8].null_count={1000,StatisticsKind::Exact};check(evaluate().candidates[1].eligible);
    check(evaluate(LocalNodeKind::LeftJoin).reason==CostReason::UnsupportedOperator);
    predicate=comparison_expression(">",column(0),column(1));check(evaluate().reason==CostReason::UnsupportedKeys);
    rejects([&]{evaluate(LocalNodeKind::InnerJoin,0);});
    // Diagnostic truncation never changes the chosen physical implementation.
    const auto plan=relational_join_fixture();TableCatalog tables;
    for(const auto &source:plan.graph->sources) {
        auto table=source.definition;table.files={"/tmp/candidate-contract"};table.statistics=TableStatistics{source.id==1?1000ULL:10ULL,100};
        tables.emplace(source.table,std::move(table));
    }
    RelationalOptimizerOptions options;options.cost_based_join=true;
    const auto full=compile_bound_graph(plan,tables,3,JoinStrategy::Auto,{},options);
    check(!full.cost_diagnostics.decisions.empty() && full.plan.strategy_reason.find("cbo_decisions=")!=std::string::npos);
    options.max_diagnostic_events=0;const auto silent=compile_bound_graph(plan,tables,3,JoinStrategy::Auto,{},options);
    check(silent.cost_diagnostics.decisions.empty() && silent.cost_diagnostics.omitted>0);
    check(full.bindings.size()==silent.bindings.size());
    for(size_t i=0;i<full.bindings.size();++i)check(full.bindings[i].decision.implementation==silent.bindings[i].decision.implementation);
    options.max_diagnostic_events=256;const auto forced=plan_bound_graph(plan,tables,3,JoinStrategy::Shuffle,options);
    check(std::any_of(forced.cost_diagnostics.decisions.begin(),forced.cost_diagnostics.decisions.end(),[](const auto &d){return d.scope=="join-implementation" && d.reason==CostReason::ExplicitStrategy;}));
    options.cost_based_join=false;const auto disabled=plan_bound_graph(plan,tables,3,JoinStrategy::Auto,options);
    check(std::any_of(disabled.cost_diagnostics.decisions.begin(),disabled.cost_diagnostics.decisions.end(),[](const auto &d){return d.reason==CostReason::Disabled;}));
}
void optimizer_execution_contract() {
    const auto plan=relational_project_fixture();const auto original=encode_bound_plan(plan);
    const auto full=optimize_bound_graph(plan);
    const auto &trace=full.diagnostics;
    check(trace.phases.size()==3 && trace.phases[0].phase=="normalization" && trace.phases[1].phase=="relational" && trace.phases[2].phase=="cost-reorder");
    check(trace.phases[0].stop==OptimizerStop::Disabled && trace.phases[1].stop==OptimizerStop::Converged && trace.phases[2].stop==OptimizerStop::Disabled);
    check(trace.input_root==BoundGraphView(plan).result() && trace.output_root==BoundGraphView(full.plan).result());
    const std::vector<std::string> order={"redundant-sort","remove-identity-project","collapse-project","combine-filters","push-filter","prune-project","push-join-predicates","reassociate-join","reorder-inner-joins","prune-columns","project-join-keys"};
    uint32_t calls=0,changes=0;
    for(size_t i=0;i<order.size();++i) {
        const auto &rule=trace.phases[1].rules.at(i);check(rule.rule==order[i]);
        check(rule.changed_calls<=rule.calls && rule.changes>=rule.changed_calls);calls+=rule.calls;changes+=rule.changes;
    }
    check(calls==trace.events.size() && changes==full.changes.size() && trace.phases[1].changes==changes);
    for(const auto &event:trace.events) {
        check(event.change_begin<=event.change_end && event.change_end<=full.changes.size());
        check(event.changed==(event.change_begin!=event.change_end));
    }
    RelationalOptimizerOptions options;options.max_diagnostic_events=0;
    const auto silent=optimize_bound_graph(plan,options);
    check(encode_bound_plan(silent.plan)==encode_bound_plan(full.plan) && silent.changes.size()==full.changes.size());
    check(silent.diagnostics.events.empty() && silent.diagnostics.omitted_events==calls && !silent.limit_reached);
    options.max_diagnostic_events=1;const auto capped=optimize_bound_graph(plan,options);
    check(capped.diagnostics.events.size()==1 && capped.diagnostics.omitted_events+1==calls);
    check(encode_bound_plan(capped.plan)==encode_bound_plan(full.plan));
    const auto again=optimize_bound_graph(plan);
    check(describe_optimizer_diagnostics(again.diagnostics)==describe_optimizer_diagnostics(trace));
    options.max_diagnostic_events=10001;rejects([&]{optimize_bound_graph(plan,options);});
    options={};options.enabled=false;const auto disabled=optimize_bound_graph(plan,options);
    check(encode_bound_plan(disabled.plan)==original && disabled.diagnostics.events.empty());
    for(const auto &phase:disabled.diagnostics.phases) {
        check(phase.stop==OptimizerStop::Disabled && !phase.passes);
        for(const auto &rule:phase.rules)check(!rule.enabled && !rule.calls);
    }
    auto invalid=plan;invalid.graph->operators.outputs[0].node=999;
    rejects([&]{optimize_bound_graph(invalid,options);}); // Parent off cannot bypass validation.
    options={};options.cost_based_reorder=true;
    const auto unavailable=optimize_bound_graph(plan,options);
    check(unavailable.diagnostics.phases[2].stop==OptimizerStop::MissingSources && !unavailable.diagnostics.phases[2].rules[0].calls);
    options.max_changes=1;const auto limited=optimize_bound_graph(plan,options);
    check(limited.limit_reached && limited.changes.size()==1 && limited.diagnostics.phases[1].stop==OptimizerStop::ChangeBudget);
    validate_relational_rewrite(plan,full.plan);
    options={};options.max_passes=1;
    const auto one_pass=optimize_bound_graph(plan,options);
    check(one_pass.limit_reached && one_pass.diagnostics.phases[1].stop==OptimizerStop::PassBudget);
    options={};options.projection_normalization=true;options.max_changes=1;
    const auto normalized=optimize_bound_graph(plan,options);
    check(normalized.diagnostics.phases[0].changes==1 && normalized.diagnostics.phases[0].stop==OptimizerStop::ChangeBudget);
    check(normalized.diagnostics.phases[1].stop==OptimizerStop::ChangeBudget && !normalized.diagnostics.phases[1].passes);
    auto renamed=full.plan;renamed.graph->operators.nodes.back().schema[0].name+="_changed";
    validate_bound_plan(renamed);
    rejects([&]{validate_relational_rewrite(plan,renamed);});
    auto source_changed=full.plan;source_changed.graph->sources[0].alias+="_changed";
    validate_bound_plan(source_changed);
    rejects([&]{validate_relational_rewrite(plan,source_changed);});
    auto version_changed=full.plan;++version_changed.graph->operators.version;
    validate_bound_plan(version_changed);
    rejects([&]{validate_relational_rewrite(plan,version_changed);});
    auto malformed=full.plan;malformed.graph->operators.nodes.back().children={999};
    rejects([&]{validate_relational_rewrite(plan,malformed);});
    // Typed statistics remain complete even when the human-readable reason is capped.
    auto wide=plan;auto &g=wide.graph->operators;auto parent=g.outputs[0].node;
    for(uint32_t id=100;id<140;++id) {
        LocalPlanNode project;project.id=id;project.kind=LocalNodeKind::Project;project.children={parent};project.schema=g.nodes.back().schema;
        for(const auto &f:project.schema)project.expressions.push_back(std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}}));
        g.nodes.push_back(project);parent=id;
    }
    g.outputs[0].node=parent;options={};for(const auto &[name,enabled]:optimizer_rule_settings(options))set_optimizer_rule(options,name,false);
    TableDefinition source({"/tmp/diagnostics"},wide.graph->sources[0].definition.schema);source.statistics=TableStatistics{100,800};
    for(const auto &f:source.schema)source.statistics->columns.emplace(f.id,ColumnStatistics{f.type,10,0,{}});
    const auto lowered=plan_bound_graph(wide,{{"left",source}},3,JoinStrategy::Auto,options);
    check(lowered.omitted_statistics_nodes>0 && lowered.bindings.size()==g.nodes.size());
    check(lowered.bindings.back().statistics.rows.value==100 && lowered.optimizer_diagnostics.output_root==parent);
    check(lowered.graph.strategy_reason.find("statistics_omitted_nodes="+std::to_string(lowered.omitted_statistics_nodes))!=std::string::npos);
    const auto compiled=compile_bound_graph(plan,{{"left",source}},3,JoinStrategy::Shuffle);
    check(compiled.optimizer_diagnostics.input_root==trace.input_root && compiled.optimizer_diagnostics.output_root==trace.output_root);
}
void common_value_statistics() {
    namespace fs=std::filesystem;
    const auto root=fs::temp_directory_path()/("cspark-common-values-"+std::to_string(getpid()));
    fs::create_directories(root);
    struct Cleanup {fs::path root;~Cleanup(){std::error_code error;fs::remove_all(root,error);}} cleanup{root};
    DuckDBExecutor db((root/"spill").string());const auto file=root/"hot ' keys.parquet";
    db.query("COPY (SELECT 0::BIGINT k FROM range(90) UNION ALL SELECT 2*i FROM range(1,21) t(i) UNION ALL SELECT NULL::BIGINT FROM range(10)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    const auto ordinary=discover_parquet_table({file});auto source=ordinary;
    // Existing source statistics remain usable; discovery never scans to fill gaps.
    auto &provided=source.statistics->columns.at(1);provided.distinct_count=21;provided.null_count=10;
    provided.common_values=std::vector<CommonValueFrequency>{{0,90}};
    for(int64_t key=2;key<=30;key+=2)provided.common_values->push_back({key,1});
    provided.ndv_evidence.origin=provided.frequency_evidence.origin=StatisticsOrigin::Provided;
    const auto &raw=source.statistics->columns.at(1);
    check(raw.common_values && raw.common_values->size()==16 && raw.common_values->front().value==0 && raw.common_values->front().count==90);
    check(raw.common_values->at(1).value==2 && raw.frequency_evidence.origin==StatisticsOrigin::Provided);
    check(!ordinary.statistics->columns.at(1).common_values);
    BoundPlan p;p.format_version=4;p.graph=BoundOperatorGraph{};auto &g=p.graph->operators;g.version=52;
    p.graph->sources={{1,"hot","h",TableDefinition({},source.schema)}};g.inputs={{1,source.schema}};
    LocalPlanNode input;input.id=1;input.input_port=1;input.schema=source.schema;
    const auto col=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,{},true,0,1,{},"k",0,{}});
    LocalPlanNode filter;filter.id=2;filter.kind=LocalNodeKind::Filter;filter.children={1};filter.schema=source.schema;
    filter.predicate=comparison_expression("=",col,integer_expression(0));g.nodes={input,filter};g.outputs={{0,2,true}};
    auto estimate=[&](const TableDefinition &table,int64_t key){g.nodes[1].predicate=comparison_expression("=",col,integer_expression(key));return estimate_bound_graph(p,{{"hot",table}});};
    auto hot=estimate(source,0);check(hot.at(2).rows.value==90 && hot.at(2).rows.kind==StatisticsKind::Estimated && hot.at(2).rows_upper_bound==120);
    check(!hot.at(2).columns.at(1).common_values);
    check(estimate(source,40).at(2).rows.value==1); // Outside retained top-K: residual population / residual NDV.
    check(estimate(source,39).at(2).rows.value==1 && estimate(source,39).at(2).rows.kind==StatisticsKind::Estimated); // Absence is not proven.
    auto no_frequency=source;no_frequency.statistics->columns.at(1).common_values.reset();
    check(estimate(no_frequency,0).at(2).rows.value==6); // Original 110/21 fallback.
    check(db.query("SELECT * FROM read_parquet("+sql_string(file.string())+") WHERE k=0").rows==90);
    for(unsigned fault=0;fault<6;++fault){auto bad=source;auto &c=bad.statistics->columns.at(1);
        if(fault==0)c.common_values->front().count=121;
        if(fault==1)c.common_values->at(1).value=0;
        if(fault==2)c.common_values->at(1).count=91;
        if(fault==3)c.distinct_count=1;
        if(fault==4)bad.statistics->rows_known=false;
        if(fault==5)c.common_values->push_back({42,1});
        rejects([&]{estimate(bad,0);});
    }
    auto complete=source;auto &complete_stats=*complete.statistics;complete_stats.rows=2;
    auto &complete_column=complete_stats.columns.at(1);complete_column.distinct_count=2;complete_column.null_count=0;
    complete_column.minimum=INT64_MIN;complete_column.maximum=INT64_MAX;
    complete_column.common_values=std::vector<CommonValueFrequency>{{INT64_MIN,1},{INT64_MAX,1}};
    check(estimate(complete,INT64_MIN).at(2).rows.value==1 && estimate(complete,INT64_MAX).at(2).rows.value==1);
    const auto absent=estimate(complete,0).at(2);check(absent.rows.value==0 && absent.rows.kind==StatisticsKind::Estimated && absent.rows_upper_bound==2);
    auto refreshed=source;collect_parquet_footer_statistics(refreshed);
    check(refreshed.statistics->columns.at(1).common_values->front().count==90);
    LocalPlanNode join;join.kind=LocalNodeKind::InnerJoin;join.schema=source.schema;join.expressions={col};
    auto right_col=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,{},true,1,1,{},"k",0,{}});
    join.predicate=comparison_expression("=",col,right_col);
    check(!estimate_relational_join(join,hot.at(1),hot.at(1)).columns.at(1).common_values);
    // Project aliases retain the same bag; a subsequent Filter must not reuse source frequencies.
    g.nodes[1].predicate=comparison_expression("=",col,integer_expression(0));
    LocalPlanNode project;project.id=3;project.kind=LocalNodeKind::Project;project.children={1};project.schema=source.schema;project.expressions={col};
    g.nodes.push_back(project);g.nodes[1].children={3};
    const auto aliased=estimate_bound_graph(p,{{"hot",source}});check(aliased.at(3).columns.at(1).common_values && aliased.at(2).rows.value==90);
    LocalPlanNode limit;limit.id=4;limit.kind=LocalNodeKind::Limit;limit.children={3};limit.schema=source.schema;limit.limit=5;g.nodes.erase(g.nodes.begin()+1);g.nodes.push_back(limit);g.outputs={{0,4,true}};
    check(estimate_bound_graph(p,{{"hot",source}}).at(4).columns.empty());
    LocalPlanNode sort;sort.id=5;sort.kind=LocalNodeKind::Sort;sort.children={3};sort.schema=source.schema;sort.sort_keys={{col,false,false}};
    g.nodes.push_back(sort);g.nodes[2].children={5};
    check(estimate_bound_graph(p,{{"hot",source}}).at(5).columns.at(1).common_values.has_value());

}

void footer_source_statistics() {
    namespace fs=std::filesystem;
    const auto root=fs::temp_directory_path()/("cspark-statistics-"+std::to_string(getpid()));
    fs::create_directories(root);
    struct Cleanup {fs::path root;~Cleanup(){std::error_code error;fs::remove_all(root,error);}} cleanup{root};
    DuckDBExecutor db((root/"spill").string());
    const auto a=root/"a' quoted.parquet",b=root/"b.parquet";
    db.query("COPY (SELECT k::BIGINT AS k,t::VARCHAR AS "+sql_identifier("a\"b")+",from_hex('00ff') AS payload FROM (VALUES (1,'汉'),(2,'ab'),(NULL,NULL)) q(k,t)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT k::BIGINT AS k,t::VARCHAR AS "+sql_identifier("a\"b")+",NULL::BLOB AS payload FROM (VALUES (2,'ab'),(3,''),(NULL,NULL)) q(k,t)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    const auto ordinary=discover_parquet_table({a,b,a});
    const auto shared=discover_shared_parquet_table({a,b,a});
    check(shared.files.empty() && shared.object_uris.size()==3 && shared.object_uris[0]==shared.object_uris[2]);
    check(shared.schema==ordinary.schema && shared.statistics->rows==ordinary.statistics->rows);
    for(const auto &file:ordinary.files) {
        const auto uri="file://"+file.string();
        check(shared.file_statistics.at(uri).data_bytes==ordinary.file_statistics.at(file.string()).data_bytes);
        const auto groups=ordinary.file_row_groups.find(file.string());
        if(groups!=ordinary.file_row_groups.end())check(shared.file_row_groups.at(uri).size()==groups->second.size());
    }
    check(ordinary.statistics->columns.at(1).null_count==3 && ordinary.statistics->columns.at(1).minimum==1 && ordinary.statistics->columns.at(1).maximum==3);
    check(!ordinary.statistics->columns.at(1).distinct_count && !ordinary.statistics->columns.at(2).average_width);
    check(ordinary.statistics->columns.at(1).null_evidence.origin==StatisticsOrigin::Derived);
    auto budget=ordinary;budget.statistics->columns.clear();collect_parquet_footer_statistics(budget,1);
    check(!budget.statistics->columns.at(1).null_count && budget.statistics->columns.at(1).null_evidence.unavailable==StatisticsUnavailable::BudgetExceeded);
    check(budget.statistics->rows==9 && budget.statistics->data_bytes==ordinary.statistics->data_bytes);
    auto invalid=ordinary;invalid.schema[0].type={TypeKind::Varchar};
    rejects([&]{collect_parquet_footer_statistics(invalid);});
    check(invalid.statistics->columns.at(1).null_count==ordinary.statistics->columns.at(1).null_count);
    invalid=ordinary;invalid.statistics->rows=8;
    rejects([&]{collect_parquet_footer_statistics(invalid);});
    invalid=ordinary;invalid.file_statistics.at(a.string()).rows+=1;
    rejects([&]{collect_parquet_footer_statistics(invalid);});
    const auto nulls=root/"nulls.parquet";
    db.query("COPY (SELECT NULL::VARCHAR AS text FROM range(4)) TO "+sql_string(nulls.string())+" (FORMAT PARQUET)");
    const auto all_nulls=discover_parquet_table({nulls});
    check(all_nulls.statistics->columns.at(1).distinct_count==0 && all_nulls.statistics->columns.at(1).null_count==4 &&
        !all_nulls.statistics->columns.at(1).average_width);
    TableStatistics merged=*ordinary.statistics;add_statistics(merged,*ordinary.statistics);check(merged.rows==18 && !merged.columns.at(1).distinct_count && merged.columns.at(1).null_count==6 &&
        merged.columns.at(1).minimum==1 && merged.columns.at(1).maximum==3);
    const auto constant=root/"constant.parquet";
    db.query("COPY (SELECT 7::BIGINT k FROM range(4)) TO "+sql_string(constant.string())+" (FORMAT PARQUET)");
    const auto cheap=discover_parquet_table({constant,constant});
    check(cheap.statistics->rows==8 && cheap.statistics->columns.at(1).distinct_count==1 && cheap.statistics->columns.at(1).null_count==0);
    check(cheap.statistics->columns.at(1).minimum==7 && cheap.statistics->columns.at(1).ndv_evidence.origin==StatisticsOrigin::Derived);
    auto preserved=ordinary;auto &provided=*preserved.statistics;
    provided.columns.at(1).distinct_count=3;
    provided.columns.at(1).ndv_evidence.origin=StatisticsOrigin::Provided;
    provided.columns.at(2).average_width=2.0;
    provided.columns.at(2).width_evidence.origin=StatisticsOrigin::Provided;
    collect_parquet_footer_statistics(preserved);
    check(preserved.statistics->columns.at(1).distinct_count==3 && preserved.statistics->columns.at(2).average_width==2.0 &&
        preserved.statistics->columns.at(2).width_evidence.origin==StatisticsOrigin::Provided);
    const auto dates=root/"dates.parquet";
    db.query("COPY (SELECT d FROM (VALUES (DATE '2000-01-01'),(DATE '2000-01-03'),(NULL)) t(d)) TO "+sql_string(dates.string())+" (FORMAT PARQUET)");
    const auto date_stats=discover_parquet_table({dates}).statistics->columns.at(1);
    check(date_stats.minimum==10957 && date_stats.maximum==10959);
    const auto date_source=discover_parquet_table({dates});
    BoundPlan date_plan;date_plan.format_version=4;date_plan.graph=BoundOperatorGraph{};auto &date_graph=*date_plan.graph;
    date_graph.sources={{1,"dates","s",TableDefinition({},date_source.schema)}};date_graph.operators.inputs={{1,date_source.schema}};
    LocalPlanNode date_input;date_input.id=1;date_input.input_port=1;date_input.schema=date_source.schema;
    const auto date_key=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,{TypeKind::Date},true,0,1,{},"d",0,{}});
    auto date_filter=date_input;date_filter.id=2;date_filter.kind=LocalNodeKind::Filter;date_filter.children={1};date_filter.input_port=0;
    date_filter.predicate=comparison_expression(">=",date_key,date_expression("2000-01-01"));
    date_graph.operators.nodes={date_input,date_filter};date_graph.operators.outputs={{0,2,true}};
    const auto date_rows=estimate_bound_graph(date_plan,{{"dates",date_source}}).at(2);
    check(date_rows.rows.value==2 && date_rows.rows.kind==StatisticsKind::Exact);
    date_graph.operators.nodes.back().predicate=comparison_expression(">",date_key,date_expression("2000-01-03"));
    check(estimate_bound_graph(date_plan,{{"dates",date_source}}).at(2).rows.value==0);

    const auto infinite=root/"infinite.parquet";
    db.query("COPY (SELECT d FROM (VALUES (DATE '2000-01-01'),(DATE 'infinity')) t(d)) TO "+sql_string(infinite.string())+" (FORMAT PARQUET)");
    check(!discover_parquet_table({infinite}).statistics->columns.at(1).minimum);
    const auto empty=root/"empty.parquet";
    db.query("COPY (SELECT * FROM read_parquet("+sql_string(a.string())+") WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
    const auto no_rows=discover_parquet_table({empty});
    check(no_rows.statistics->rows==0 && no_rows.statistics->columns.at(1).distinct_count==0 &&
        no_rows.statistics->columns.at(2).null_count==0 && !no_rows.statistics->columns.at(2).average_width);
}
void scan_grouping() {
    namespace fs = std::filesystem;
    const auto root = fs::temp_directory_path() / ("cspark-scan-groups-" + std::to_string(getpid()));
    fs::create_directories(root);
    struct Cleanup { fs::path path; ~Cleanup() { std::error_code error; fs::remove_all(path, error); } } cleanup{root};
    std::vector<PlanInput> inputs;
    for (uint32_t size : {20, 60, 20, 110}) {
        const auto path = root / (std::to_string(inputs.size()) + ".parquet");
        { std::ofstream file(path); file << std::string(size, 'x'); }
        inputs.push_back({path, {}});
    }
    const auto grouped = group_source_inputs(inputs, 100, 10);
    check(grouped.size() == 3 && grouped[0].size() == 1 && grouped[1].size() == 2 && grouped[2].size() == 1);
    check(grouped[0][0].file == inputs[3].file && grouped[1][0].file == inputs[1].file &&
        grouped[1][1].file == inputs[0].file && grouped[2][0].file == inputs[2].file);
    check(group_source_inputs(inputs, 100, 0).size() == 2);
    auto unknown = inputs;
    unknown.push_back({root / "absent.parquet", {}});
    unknown.push_back({{}, {}, "s3://bucket/fixed.parquet"});
    unknown.push_back({{}, {}, {}, true});
    check(group_source_inputs(unknown, 100, 10).size() == 6);
    const std::vector<PlanInput> remote{{{}, {}, "s3://bucket/a.parquet"}, {{}, {}, "s3://bucket/b.parquet"}};
    const std::map<std::string, TableStatistics> metadata{{remote[0].uri, {3, 60}}, {remote[1].uri, {2, 20}}};
    check(group_source_inputs(remote, 100, 10, metadata).size() == 1);
    check(group_source_inputs(remote, 100, 10).size() == 2);
    auto incomplete_sizes=metadata;for(auto &entry:incomplete_sizes)entry.second.data_bytes_known=false;
    check(group_source_inputs(remote,100,10,incomplete_sizes).size()==2);
    check(scan_target_bytes(remote,ScanPlanningOptions{100,10,4},incomplete_sizes)==100);

    ScanPlanningOptions sizing{100,10,2};
    check(scan_target_bytes(remote,sizing,metadata) == 50);
    check(scan_target_bytes(remote,sizing) == 100);
    check(scan_target_bytes(inputs,{100,10,5}) == 50);
    check(scan_target_bytes(inputs,{100,10,10000}) == 10);
    check(scan_target_bytes(inputs,{100,0,0}) == 100);
    auto overflow = metadata; overflow[remote[0].uri].data_bytes = UINT64_MAX;
    check(scan_target_bytes(remote,sizing,overflow) == 100);
    rejects([&] {scan_target_bytes(inputs,{0,0,0});});
    rejects([&] {scan_target_bytes(inputs,{100,0,10001});});
    TableDefinition source; source.object_uris = {remote[0].uri, remote[1].uri}; source.file_statistics = metadata;
    LogicalPlan remote_scan; remote_scan.relations = {{1, "remote", "r", source}};
    remote_scan.output_schema = source.schema;
    for (const auto &field : source.schema)
        remote_scan.projections.push_back({field.name, bind_column(1, "s", source.schema, field.name), AggregateFunction::None});
    const auto remote_plan = lower_logical_plan(remote_scan, 7);
    check(remote_plan.stages.size() == 1 && remote_plan.stages[0].tasks.size() == 1 &&
        remote_plan.stages[0].tasks[0].inputs.size() == 2);
    const auto configured = lower_logical_plan(remote_scan,7,JoinStrategy::Auto,sizing);
    check(configured.stages[0].tasks.size() == 2 && configured.partition_count == 1 &&
        configured.strategy_reason.find("target_bytes=50") != std::string::npos);
    const auto legacy_binding = source_binding("remote",source);
    check(lower_bound_plan(legacy_binding,{{"remote",source}},7,JoinStrategy::Auto,sizing).stages[0].tasks.size() == 2);
    BoundPlan relational_binding; relational_binding.format_version = 3; relational_binding.relational = remote_scan;
    relational_binding.relational->relations[0].definition = TableDefinition{};
    relational_binding.relational->relations[0].definition.schema = source.schema;
    // Relational v3 requires a Join; a single-source query uses the v1 binding.
    rejects([&]{lower_bound_plan(relational_binding,{{"remote",source}},7,JoinStrategy::Auto,sizing);});
    auto split_scan = remote_scan;
    auto &split_source = split_scan.relations[0].definition;
    split_source.object_uris.resize(1);
    split_source.file_statistics = {{remote[0].uri, {30, 240ULL * 1024 * 1024}}};
    split_source.file_row_groups = {{remote[0].uri, {{0, 10, 80ULL * 1024 * 1024},
        {10, 10, 80ULL * 1024 * 1024}, {20, 10, 80ULL * 1024 * 1024}}}};
    const auto split_plan = lower_logical_plan(split_scan, 7);
    check(split_plan.stages.size() == 1 && split_plan.stages[0].tasks.size() == 3);
    uint64_t next = 0;
    for (const auto &task : split_plan.stages[0].tasks) {
        check(task.inputs.size() == 1 && task.inputs[0].range && task.inputs[0].range->begin == next);
        next = task.inputs[0].range->end;
        auto spec = plan_task_spec(split_plan, split_plan.stages[0], task, {"ranges", 0, task.id, 0}, "/output");
        check(decode_task_spec(encode_task_spec(spec)).inputs[0].range == task.inputs[0].range);
        spec.inputs[0].range->end = spec.inputs[0].range->begin;
        rejects([&] { encode_task_spec(spec); });
    }
    check(next == 30);
    const auto wider = lower_logical_plan(split_scan,7,JoinStrategy::Auto,{256ULL*1024*1024,0,0});
    check(wider.stages[0].tasks.size() == 1 && !wider.stages[0].tasks[0].inputs[0].range);
    const auto two_ranges = lower_logical_plan(split_scan,7,JoinStrategy::Auto,{160ULL*1024*1024,0,0});
    check(two_ranges.stages[0].tasks.size() == 2 && two_ranges.stages[0].tasks[0].inputs[0].range->end == 20);
    const auto desired = lower_logical_plan(split_scan,7,JoinStrategy::Auto,{256ULL*1024*1024,0,3});
    check(desired.stages[0].tasks.size() == 3 && desired.strategy_reason.find("target_bytes=83886080") != std::string::npos);
    const auto saved_split = encode_plan(split_plan, "ranges");
    check(saved_split.find("CSPARK_EXECUTION_PLAN 5") == 0);
    check(encode_plan(decode_plan(saved_split, "ranges"), "ranges") == saved_split);
    split_source.file_row_groups[remote[0].uri][1].row_start = 11;
    rejects([&] { lower_logical_plan(split_scan, 7); });
    auto collision_scan = split_scan;
    auto &collision_source = collision_scan.relations[0].definition;
    collision_source.schema[0].name = "FILE_ROW_NUMBER";
    collision_scan.output_schema = collision_source.schema;
    collision_scan.projections.clear();
    for (const auto &field : collision_source.schema)
        collision_scan.projections.push_back({field.name, bind_column(1, "s", collision_source.schema, field.name), AggregateFunction::None});
    const auto collision_plan = lower_logical_plan(collision_scan, 7);
    check(collision_plan.stages[0].tasks.size() == 1 && !collision_plan.stages[0].tasks[0].inputs[0].range);
    rejects([&] { group_source_inputs(inputs, 0, 10); });
    const auto physical = scan_plan({inputs[0].file, inputs[1].file, inputs[2].file}, 7);
    check(physical.stages.size() == 1 && physical.stages[0].tasks.size() == 1 &&
        physical.stages[0].tasks[0].inputs.size() == 3);
    // Exchange bucket count remains independent of the source task grouping.
    const auto aggregate = aggregate_plan({inputs[0].file, inputs[1].file, inputs[2].file}, 7);
    check(std::any_of(aggregate.stages.begin(),aggregate.stages.end(),[](const auto &stage) {
        return stage.tasks.size()==1 && !stage.tasks[0].input_ports.empty() &&
            stage.tasks[0].input_ports[0].kind==PartitionReadKind::Source;
    }));
    check(std::any_of(aggregate.stages.begin(), aggregate.stages.end(), [](const auto &stage) { return stage.tasks.size() == 7; }));
}
}
int main() {
    try {
        {
            const Schema fields{{1,"k",{},true}};LogicalPlan query;
            query.relations={{1,"left","l",TableDefinition({},fields)},{2,"right","r",TableDefinition({},fields)}};
            auto left=bind_column(1,"l",fields,"k"),right=bind_column(2,"r",fields,"k");
            query.join_condition=comparison_expression("=",left,right);query.projections={{"k",left}};query.output_schema=fields;
            BoundPlan value;value.format_version=3;value.relational=query;value.native_query=true;
            const auto wire=encode_bound_plan(value);check(decode_bound_plan(wire).native_query);
            check(encode_bound_plan(decode_bound_plan(wire))==wire);
            bool native_rejected=false;try{lower_bound_plan(value,{},2);}catch(const std::exception &e){native_rejected=std::string(e.what()).find("native Query must use native binding")!=std::string::npos;}
            check(native_rejected);
            auto bad=wire;bad.replace(0,std::string("CSPARK_NATIVE_QUERY 1").size(),"CSPARK_NATIVE_QUERY 2");
            rejects([&]{decode_bound_plan(bad);});
            rejects([&]{decode_bound_plan(wire+" trailing");});
            auto extended=value;extended.native_query_version=2;
            auto expression=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Add,{},true,0,0,{}, {},0,{left,integer_expression(1)}});
            extended.relational->projections[0].expression=expression;
            const auto version2=encode_bound_plan(extended);
            check(version2.rfind("CSPARK_NATIVE_QUERY 2",0)==0 && encode_bound_plan(decode_bound_plan(version2))==version2);
            auto wrong=extended;wrong.native_query_version=1;rejects([&]{encode_bound_plan(wrong);});
            wrong=extended;wrong.relational->projections[0].expression=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Scalar,{},true,0,0,{},"unregistered",0,{left}});
            rejects([&]{encode_bound_plan(wrong);});
            wrong=extended;wrong.relational->projections[0].expression=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Add,{},true,0,0,{}, {},0,{left}});
            rejects([&]{encode_bound_plan(wrong);});
            wrong=extended;wrong.relational->output_schema[0].type={TypeKind::Boolean};rejects([&]{encode_bound_plan(wrong);});
            auto downgraded=version2;downgraded.replace(0,std::string("CSPARK_NATIVE_QUERY 2").size(),"CSPARK_NATIVE_QUERY 1");
            rejects([&]{decode_bound_plan(downgraded);});
            auto aggregate=extended;aggregate.native_query_version=3;aggregate.native_aggregation=true;
            aggregate.native_groups={left};aggregate.native_having=comparison_expression(">",left,integer_expression(0));
            aggregate.relational->projections[0].expression=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Scalar,{},true,0,0,{},"count_star",0,{}});
            const auto v3=encode_bound_plan(aggregate);check(v3.rfind("CSPARK_NATIVE_QUERY 3",0)==0 && encode_bound_plan(decode_bound_plan(v3))==v3);
            auto unsupported=aggregate;unsupported.native_query_version=2;rejects([&]{encode_bound_plan(unsupported);});
            unsupported=aggregate;unsupported.native_aggregation=false;rejects([&]{encode_bound_plan(unsupported);});
            auto downgrade=v3;downgrade.replace(0,std::string("CSPARK_NATIVE_QUERY 3").size(),"CSPARK_NATIVE_QUERY 2");rejects([&]{decode_bound_plan(downgrade);});
            auto single=extended;single.native_query_version=4;
            single.relational->relations.resize(1);single.relational->join_condition.reset();
            const auto v4=encode_bound_plan(single);
            check(v4.rfind("CSPARK_NATIVE_QUERY 4",0)==0 && encode_bound_plan(decode_bound_plan(v4))==v4);
            auto single_old=single;single_old.native_query_version=2;rejects([&]{encode_bound_plan(single_old);});
            single_old=single;single_old.native_query_version=3;rejects([&]{encode_bound_plan(single_old);});
            auto wrong_single=single;wrong_single.relational->join_condition=query.join_condition;rejects([&]{encode_bound_plan(wrong_single);});
            wrong_single=single;wrong_single.relational->relations=query.relations;rejects([&]{encode_bound_plan(wrong_single);});
            wrong_single=single;wrong_single.relational->projections[0].expression=right;rejects([&]{encode_bound_plan(wrong_single);});
            auto v4_downgrade=v4;v4_downgrade.replace(0,std::string("CSPARK_NATIVE_QUERY 4").size(),"CSPARK_NATIVE_QUERY 3");rejects([&]{decode_bound_plan(v4_downgrade);});
            auto single_grouped=aggregate;single_grouped.native_query_version=4;
            single_grouped.relational->relations.resize(1);single_grouped.relational->join_condition.reset();
            const auto v4_grouped=encode_bound_plan(single_grouped);
            const auto decoded_single=decode_bound_plan(v4_grouped);
            check(decoded_single.native_aggregation && decoded_single.native_groups.size()==1 && decoded_single.native_having &&
                encode_bound_plan(decoded_single)==v4_grouped);
            auto terminal=single;terminal.native_query_version=5;
            terminal.native_order={{left,true,true}};terminal.native_has_slice=true;terminal.native_limit=7;terminal.native_offset=2;
            const auto v5=encode_bound_plan(terminal);const auto decoded_terminal=decode_bound_plan(v5);
            check(v5.rfind("CSPARK_NATIVE_QUERY 5",0)==0 && encode_bound_plan(decoded_terminal)==v5 &&
                decoded_terminal.native_order.size()==1 && decoded_terminal.native_order[0].descending && decoded_terminal.native_order[0].nulls_first &&
                decoded_terminal.native_limit==7 && decoded_terminal.native_offset==2);
            auto unbounded=terminal;unbounded.native_limit.reset();unbounded.native_offset=0;
            check(!decode_bound_plan(encode_bound_plan(unbounded)).native_limit);
            auto join_terminal=extended;join_terminal.native_query_version=5;join_terminal.native_order={{right,false,false}};
            check(decode_bound_plan(encode_bound_plan(join_terminal)).relational->relations.size()==2);
            auto invalid_terminal=terminal;invalid_terminal.native_query_version=4;rejects([&]{encode_bound_plan(invalid_terminal);});
            invalid_terminal=terminal;invalid_terminal.native_has_slice=false;rejects([&]{encode_bound_plan(invalid_terminal);});
            invalid_terminal=terminal;invalid_terminal.native_offset=UINT64_MAX;rejects([&]{encode_bound_plan(invalid_terminal);});
            invalid_terminal=terminal;invalid_terminal.native_order={{right,false,false}};rejects([&]{encode_bound_plan(invalid_terminal);});
            invalid_terminal=single;invalid_terminal.native_query_version=5;rejects([&]{encode_bound_plan(invalid_terminal);});
            auto terminal_downgrade=v5;terminal_downgrade.replace(0,std::string("CSPARK_NATIVE_QUERY 5").size(),"CSPARK_NATIVE_QUERY 4");
            rejects([&]{decode_bound_plan(terminal_downgrade);});
            auto left_join=extended;left_join.native_query_version=6;left_join.native_join_kind=NativeJoinKind::Left;
            left_join.relational->projections[0].expression=right;
            const auto v6=encode_bound_plan(left_join);const auto decoded_left=decode_bound_plan(v6);
            check(v6.rfind("CSPARK_NATIVE_QUERY 6",0)==0 && decoded_left.native_join_kind==NativeJoinKind::Left &&
                decoded_left.relational->relations.size()==2 && encode_bound_plan(decoded_left)==v6);
            auto left_terminal=left_join;left_terminal.native_order={{right,true,false}};
            left_terminal.native_has_slice=true;left_terminal.native_limit=3;left_terminal.native_offset=1;
            const auto decoded_left_terminal=decode_bound_plan(encode_bound_plan(left_terminal));
            check(decoded_left_terminal.native_order.size()==1 && decoded_left_terminal.native_limit==3);
            for(const auto kind:{NativeJoinKind::Right,NativeJoinKind::Full}) {
                auto outer=extended;outer.native_query_version=7;outer.native_join_kind=kind;
                outer.relational->projections[0].expression=left;
                const auto v7=encode_bound_plan(outer);const auto decoded_outer=decode_bound_plan(v7);
                check(v7.rfind("CSPARK_NATIVE_QUERY 7",0)==0 && decoded_outer.native_join_kind==kind &&
                    encode_bound_plan(decoded_outer)==v7);
                outer.native_order={{right,true,false}};outer.native_has_slice=true;outer.native_limit=3;outer.native_offset=1;
                check(decode_bound_plan(encode_bound_plan(outer)).native_order.size()==1);
                auto invalid_outer=outer;invalid_outer.native_query_version=6;rejects([&]{encode_bound_plan(invalid_outer);});
                invalid_outer=outer;invalid_outer.native_join_kind=NativeJoinKind::Left;rejects([&]{encode_bound_plan(invalid_outer);});
                invalid_outer=outer;invalid_outer.relational->relations.resize(1);invalid_outer.relational->join_condition.reset();rejects([&]{encode_bound_plan(invalid_outer);});
                invalid_outer=outer;invalid_outer.native_join_kind=static_cast<NativeJoinKind>(4);rejects([&]{encode_bound_plan(invalid_outer);});
                auto nonnull=*left;nonnull.nullable=false;
                invalid_outer=outer;invalid_outer.relational->projections[0].expression=std::make_shared<const BoundExpression>(nonnull);
                rejects([&]{encode_bound_plan(invalid_outer);});
                if(kind==NativeJoinKind::Full) {
                    auto nonnull_right=*right;nonnull_right.nullable=false;
                    invalid_outer=outer;invalid_outer.relational->projections[0].expression=std::make_shared<const BoundExpression>(nonnull_right);
                    rejects([&]{encode_bound_plan(invalid_outer);});
                }
                auto downgrade=v7;downgrade.replace(0,std::string("CSPARK_NATIVE_QUERY 7").size(),"CSPARK_NATIVE_QUERY 6");
                rejects([&]{decode_bound_plan(downgrade);});
            }
            auto multi=extended;multi.native_query_version=8;multi.relational->join_condition.reset();
            multi.relational->relations.push_back({3,"third","t",TableDefinition({},fields)});
            auto third=bind_column(3,"t",fields,"k");
            multi.native_joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},
                {0,1,2,NativeJoinKind::Left,comparison_expression("=",left,right)},
                {3,0,0,NativeJoinKind::Inner,{}},{0,3,4,NativeJoinKind::Full,comparison_expression("=",right,third)}};
            multi.native_join_root=5;const auto multi_wire=encode_bound_plan(multi);
            check(multi_wire.rfind("CSPARK_NATIVE_QUERY 8",0)==0 && encode_bound_plan(decode_bound_plan(multi_wire))==multi_wire);
            {
                BoundPlan composed;composed.format_version=3;composed.native_query=true;composed.native_query_version=9;composed.relational=LogicalPlan{};
                composed.relational->relations={extended.relational->relations[0]};
                NativeQueryBlock leaf;leaf.inputs={{1,0,"s1",fields}};leaf.joins={{1,0,0,NativeJoinKind::Inner,{}}};leaf.join_root=1;
                leaf.output_schema={{1,"__pg_col_1",left->type,true}};leaf.projections={{"__pg_col_1",left}};leaf.materialized=true;
                NativeQueryBlock derived;derived.inputs={{0,1,"s1",leaf.output_schema}};derived.joins=leaf.joins;derived.join_root=1;derived.output_schema=leaf.output_schema;
                derived.projections={{"__pg_col_1",bind_column(1,"s1",leaf.output_schema,"__pg_col_1")}};derived.distinct=true;
                NativeQueryBlock set;set.kind=NativeQueryKind::UnionDistinct;set.left=1;set.right=2;set.output_schema=leaf.output_schema;
                composed.native_blocks={leaf,derived,set};composed.native_root=3;composed.relational->output_schema=set.output_schema;
                const auto wire=encode_bound_plan(composed);check(wire.rfind("CSPARK_NATIVE_QUERY 9",0)==0 && encode_bound_plan(decode_bound_plan(wire))==wire);
                // New frontend literal/parameter mappings use the existing v9
                // CAST(VARCHAR) representation, not a new wire expression kind.
                for(const auto kind:{NativeQueryKind::IntersectDistinct,NativeQueryKind::IntersectAll,NativeQueryKind::ExceptDistinct,NativeQueryKind::ExceptAll}) {
                    auto sets=composed;sets.native_query_version=12;sets.native_blocks.back().kind=kind;
                    const auto set_wire=encode_bound_plan(sets);
                    check(set_wire.rfind("CSPARK_NATIVE_QUERY 12",0)==0 && set_wire.find("CSPARK_NATIVE_COMPOSITION 4")!=std::string::npos &&
                        encode_bound_plan(decode_bound_plan(set_wire))==set_wire);
                    for(const auto version:{9u,10u,11u}) {auto old=sets;old.native_query_version=version;rejects([&]{encode_bound_plan(old);});}
                }
                auto unnecessary_v12=composed;unnecessary_v12.native_query_version=12;rejects([&]{encode_bound_plan(unnecessary_v12);});
                {
                    auto aggregated=composed;aggregated.native_query_version=13;aggregated.native_blocks={leaf};aggregated.native_root=1;
                    auto &block=aggregated.native_blocks[0];block.materialized=false;block.aggregation=true;
                    block.output_schema={{1,"__pg_col_1",{},true}};
                    BoundExpression reference{ExpressionKind::Scalar,{},true};reference.name="__cspark_native_aggregate";reference.integer=1;
                    block.projections={{"__pg_col_1",std::make_shared<const BoundExpression>(reference)}};
                    NativeQueryAggregate call;call.function="count";call.type={};call.arguments={left};call.distinct=true;
                    call.filter=comparison_expression(">",left,integer_expression(0));block.aggregates={call};
                    aggregated.relational->output_schema=block.output_schema;
                    const auto aggregate_wire=encode_bound_plan(aggregated);
                    check(aggregate_wire.rfind("CSPARK_NATIVE_QUERY 13",0)==0 && aggregate_wire.find("CSPARK_NATIVE_COMPOSITION 5")!=std::string::npos &&
                        encode_bound_plan(decode_bound_plan(aggregate_wire))==aggregate_wire);
                    for(const auto version:{9u,10u,11u,12u}){auto old=aggregated;old.native_query_version=version;rejects([&]{encode_bound_plan(old);});}
                    auto misplaced=aggregated;misplaced.native_blocks[0].filter=block.projections[0].expression;rejects([&]{encode_bound_plan(misplaced);});
                    auto nested=aggregated;nested.native_blocks[0].aggregates[0].arguments={block.projections[0].expression};rejects([&]{encode_bound_plan(nested);});
                    auto window_arg=aggregated;auto win=reference;win.name="__cspark_native_window";
                    window_arg.native_blocks[0].aggregates[0].arguments={std::make_shared<const BoundExpression>(win)};rejects([&]{encode_bound_plan(window_arg);});
                    auto bad_filter=aggregated;bad_filter.native_blocks[0].aggregates[0].filter=integer_expression(1);rejects([&]{encode_bound_plan(bad_filter);});
                    auto bad_function=aggregated;bad_function.native_blocks[0].aggregates[0].function="regr_count";rejects([&]{encode_bound_plan(bad_function);});
                    auto multi_count=aggregated;multi_count.native_blocks[0].aggregates[0].arguments.push_back(left);rejects([&]{encode_bound_plan(multi_count);});
                    auto mixed=aggregated;auto other=block;other.aggregates[0].distinct=false;mixed.native_blocks.push_back(other);
                    auto difference=set;difference.kind=NativeQueryKind::ExceptAll;difference.output_schema=block.output_schema;mixed.native_blocks.push_back(difference);mixed.native_root=3;
                    check(encode_bound_plan(decode_bound_plan(encode_bound_plan(mixed)))==encode_bound_plan(mixed));
                    auto grouping=aggregated;grouping.native_query_version=14;auto &gb=grouping.native_blocks[0];gb.groups={left};gb.grouping_sets={{0},{},{0}};
                    const auto grouping_wire=encode_bound_plan(grouping);check(grouping_wire.find("CSPARK_NATIVE_COMPOSITION 6")!=std::string::npos && encode_bound_plan(decode_bound_plan(grouping_wire))==grouping_wire);
                    auto old_grouping=grouping;old_grouping.native_query_version=13;rejects([&]{encode_bound_plan(old_grouping);});
                    auto invalid_group=grouping;invalid_group.native_blocks[0].grouping_sets={{1}};rejects([&]{encode_bound_plan(invalid_group);});
                    invalid_group=grouping;invalid_group.native_blocks[0].grouping_sets={{0,0}};rejects([&]{encode_bound_plan(invalid_group);});
                    BoundExpression grouping_call{ExpressionKind::Scalar,{TypeKind::Integer},false};grouping_call.name="__cspark_native_grouping";grouping_call.children={left};
                    gb.aggregates.clear();gb.grouping_sets.clear();gb.projections={{"__pg_col_1",std::make_shared<const BoundExpression>(grouping_call)}};gb.output_schema[0].type={TypeKind::Integer};grouping.relational->output_schema=gb.output_schema;
                    check(encode_bound_plan(decode_bound_plan(encode_bound_plan(grouping)))==encode_bound_plan(grouping));
                    auto misplaced_group=grouping;misplaced_group.native_blocks[0].filter=gb.projections[0].expression;rejects([&]{encode_bound_plan(misplaced_group);});
                    misplaced_group=grouping;misplaced_group.native_blocks[0].groups={gb.projections[0].expression};rejects([&]{encode_bound_plan(misplaced_group);});
                    for(const auto &name:{"count","regr_count"}){
                        auto compatible=aggregated;compatible.native_query_version=16;auto &call=compatible.native_blocks[0].aggregates[0];call.function=name;call.arguments={left,left};
                        const auto wire=encode_bound_plan(compatible);check(wire.find("CSPARK_NATIVE_COMPOSITION 8")!=std::string::npos && encode_bound_plan(decode_bound_plan(wire))==wire);
                        auto old=compatible;old.native_query_version=15;rejects([&]{encode_bound_plan(old);});
                        if(call.function=="count"){call.arguments.assign(100,left);check(encode_bound_plan(decode_bound_plan(encode_bound_plan(compatible)))==encode_bound_plan(compatible));call.arguments.push_back(left);rejects([&]{encode_bound_plan(compatible);});}
                        else {call.arguments.pop_back();rejects([&]{encode_bound_plan(compatible);});}
                    }
                    auto unnecessary_v13=composed;unnecessary_v13.native_query_version=13;rejects([&]{encode_bound_plan(unnecessary_v13);});
                }
                auto typed=composed;typed.native_blocks={leaf};typed.native_root=1;
                auto &typed_block=typed.native_blocks[0];typed_block.materialized=false;
                typed_block.projections.clear();typed_block.output_schema.clear();
                const std::vector<std::pair<DataType,std::string>> typed_values{
                    {{TypeKind::Date},"2024-02-29"},
                    {{TypeKind::Uuid},"00112233-4455-6677-8899-aabbccddeeff"},
                    {{TypeKind::Blob},"\\x00\\xff"},
                    {{TypeKind::Timestamp},"2024-02-29 23:59:59.123456"},
                    {{TypeKind::Time},"24:00:00.000000"},
                    {{TypeKind::TimestampTz},"2024-02-29 23:59:59.123456+00"},
                    {{TypeKind::Decimal,18,5},"12.34000"},
                    {{TypeKind::Float},"1.234567"},{{TypeKind::Double},"1.23456789012345"}
                };
                for(size_t i=0;i<typed_values.size();++i) {
                    const auto &value=typed_values[i];const auto name="value"+std::to_string(i),null_name="null"+std::to_string(i);
                    const auto literal=std::make_shared<const BoundExpression>(BoundExpression{
                        ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},value.second});
                    typed_block.projections.push_back({name,cast_expression(literal,value.first)});
                    typed_block.output_schema.push_back({static_cast<uint32_t>(2*i+1),name,value.first,false});
                    typed_block.projections.push_back({null_name,cast_expression(null_expression({TypeKind::Varchar}),value.first)});
                    typed_block.output_schema.push_back({static_cast<uint32_t>(2*i+2),null_name,value.first,true});
                }
                typed.relational->output_schema=typed_block.output_schema;
                const auto typed_wire=encode_bound_plan(typed);const auto restored_typed=decode_bound_plan(typed_wire);
                check(typed_wire.rfind("CSPARK_NATIVE_QUERY 9",0)==0 && encode_bound_plan(restored_typed)==typed_wire &&
                    restored_typed.native_blocks[0].output_schema==typed_block.output_schema);
                auto bad=composed;bad.native_blocks[1].inputs[0].query=2;rejects([&]{encode_bound_plan(bad);});
                bad=composed;bad.native_blocks[2].left=3;rejects([&]{encode_bound_plan(bad);});
                bad=composed;bad.native_blocks[1].inputs[0].schema[0].name="wrong";rejects([&]{encode_bound_plan(bad);});
                bad=composed;bad.native_blocks[1].projections[0].expression=bind_column(2,"s2",fields,"k");rejects([&]{encode_bound_plan(bad);});
                bad=composed;bad.native_query_version=8;rejects([&]{encode_bound_plan(bad);});
                bad=composed;bad.native_root=1;rejects([&]{encode_bound_plan(bad);});
                auto windowed=composed;windowed.native_query_version=10;windowed.native_blocks={leaf};windowed.native_root=1;
                auto &block=windowed.native_blocks[0];block.materialized=false;
                NativeQueryWindow rank;rank.function="row_number";rank.type={TypeKind::BigInt};rank.partitions={left};rank.order={{left,false,true}};
                block.windows.push_back(rank);BoundExpression reference{ExpressionKind::Scalar,{TypeKind::BigInt},false};reference.name="__cspark_native_window";reference.integer=1;
                auto ref=std::make_shared<const BoundExpression>(reference);block.projections.push_back({"rn",ref});block.output_schema.push_back({2,"rn",{TypeKind::BigInt},false});windowed.relational->output_schema=block.output_schema;
                const auto window_wire=encode_bound_plan(windowed);check(window_wire.rfind("CSPARK_NATIVE_QUERY 10",0)==0 && encode_bound_plan(decode_bound_plan(window_wire))==window_wire);
                {
                    for(const auto &name:{"lag","lead","first_value","last_value","nth_value","ntile","stddev_samp","var_pop","covar_pop","corr","regr_avgx","regr_avgy","bool_and","bool_or"}){
                        auto newer=windowed;newer.native_query_version=15;auto &w=newer.native_blocks[0].windows[0];w.function=name;w.arguments={left};
                        if(w.function=="nth_value" || w.function=="covar_pop" || w.function=="corr" || w.function=="regr_avgx" || w.function=="regr_avgy")w.arguments.push_back(integer_expression(2));
                        if(w.function=="ntile")w.type={TypeKind::Integer};else if(w.function=="bool_and" || w.function=="bool_or")w.type={TypeKind::Boolean};
                        auto r=reference;r.type=w.type;newer.native_blocks[0].projections.back().expression=std::make_shared<const BoundExpression>(r);newer.native_blocks[0].output_schema.back().type=w.type;newer.relational->output_schema=newer.native_blocks[0].output_schema;
                        const auto wire=encode_bound_plan(newer);check(wire.find("CSPARK_NATIVE_COMPOSITION 7")!=std::string::npos && encode_bound_plan(decode_bound_plan(wire))==wire);
                        auto old=newer;old.native_query_version=14;rejects([&]{encode_bound_plan(old);});
                        w.arguments.clear();rejects([&]{encode_bound_plan(newer);});
                    }
                    auto filtered=windowed;filtered.native_query_version=15;auto &w=filtered.native_blocks[0].windows[0];w.function="count_star";w.filter=comparison_expression(">",left,integer_expression(0));
                    check(encode_bound_plan(decode_bound_plan(encode_bound_plan(filtered)))==encode_bound_plan(filtered));
                    w.filter=ref;rejects([&]{encode_bound_plan(filtered);});w.filter=integer_expression(1);rejects([&]{encode_bound_plan(filtered);});
                    w.filter={};rejects([&]{encode_bound_plan(filtered);});
                    auto bad_rank=windowed;bad_rank.native_query_version=15;bad_rank.native_blocks[0].windows[0].filter=comparison_expression(">",left,integer_expression(0));rejects([&]{encode_bound_plan(bad_rank);});
                }
                for(const auto &name:{"count","regr_count"}){
                    auto compatible=windowed;compatible.native_query_version=16;auto &w=compatible.native_blocks[0].windows[0];w.function=name;w.arguments={left,left};w.filter=comparison_expression(">",left,integer_expression(0));
                    const auto wire=encode_bound_plan(compatible);check(encode_bound_plan(decode_bound_plan(wire))==wire);
                    auto old=compatible;old.native_query_version=15;rejects([&]{encode_bound_plan(old);});
                    w.arguments.assign(101,left);rejects([&]{encode_bound_plan(compatible);});
                }
                {
                    auto ranged=windowed;ranged.native_query_version=17;auto &w=ranged.native_blocks[0].windows[0];w.function="count_star";w.frame_unit=NativeWindowFrameUnit::Range;w.start=NativeWindowBoundary::Preceding;w.start_expression=integer_expression(2);
                    const auto wire=encode_bound_plan(ranged);check(wire.find("CSPARK_NATIVE_COMPOSITION 9")!=std::string::npos && encode_bound_plan(decode_bound_plan(wire))==wire);
                    auto old=ranged;old.native_query_version=16;rejects([&]{encode_bound_plan(old);});
                    auto bad=ranged;bad.native_blocks[0].windows[0].start_offset=1;rejects([&]{encode_bound_plan(bad);});
                    bad=ranged;bad.native_blocks[0].windows[0].start_expression=left;rejects([&]{encode_bound_plan(bad);});
                    bad=ranged;bad.native_blocks[0].windows[0].frame_unit=NativeWindowFrameUnit::Rows;rejects([&]{encode_bound_plan(bad);});
                    LocalCalendarOffset literal{1,2,3,0};w.start_expression={};w.start_calendar=literal;
                    check(encode_bound_plan(decode_bound_plan(encode_bound_plan(ranged)))==encode_bound_plan(ranged));
                    w.start_calendar->operation=5;w.start_calendar->months=0;w.start_calendar->days=0;w.start_calendar->micros=0;w.start_calendar->arguments={literal};w.start_calendar->factor=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DoubleLiteral,{TypeKind::Double},false,0,0,{},"0.5",0,{}});
                    check(encode_bound_plan(decode_bound_plan(encode_bound_plan(ranged)))==encode_bound_plan(ranged));
                    w.start_calendar->infinity=1;rejects([&]{encode_bound_plan(ranged);});w.start_calendar={};
                    BoundExpression lexeme{ExpressionKind::TextLiteral,{TypeKind::Varchar},false};lexeme.name="0.125";
                    BoundExpression numeric{ExpressionKind::Scalar,{TypeKind::Decimal,38,0},true};numeric.name="__cspark_native_range_numeric";numeric.children={std::make_shared<const BoundExpression>(lexeme)};w.start_expression=std::make_shared<const BoundExpression>(numeric);
                    check(encode_bound_plan(decode_bound_plan(encode_bound_plan(ranged)))==encode_bound_plan(ranged));
                    bad=ranged;bad.native_blocks[0].windows[0].start_expression={};rejects([&]{encode_bound_plan(bad);});
                    bad=ranged;bad.native_blocks[0].windows[0].start_expression={};bad.native_blocks[0].windows[0].start=NativeWindowBoundary::UnboundedPreceding;bad.native_blocks[0].filter=comparison_expression("=",w.start_expression,w.start_expression);rejects([&]{encode_bound_plan(bad);});
                    lexeme.name="NaN";numeric.children={std::make_shared<const BoundExpression>(lexeme)};w.start_expression=std::make_shared<const BoundExpression>(numeric);rejects([&]{encode_bound_plan(ranged);});
                }
                {
                    NativeAnalysisRequest request;auto &q=request.query;q.native_query=true;q.native_query_version=18;q.native_analysis_only=true;q.format_version=3;q.relational=LogicalPlan{};q.native_root=1;
                    NativeQueryInput input;input.kind=NativeQueryInputKind::Values;input.alias="v";input.schema={{1,"v",{TypeKind::Decimal,38,0},true}};input.infer_numeric_columns={0};
                    BoundExpression numeric{ExpressionKind::Scalar,{TypeKind::Decimal,38,0},true};numeric.name="__cspark_native_analysis_numeric";numeric.children={std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},"1.250",0,{}})};input.rows={{std::make_shared<const BoundExpression>(numeric)}};
                    NativeQueryBlock b;b.inputs={input};b.joins={{1,0,0,NativeJoinKind::Inner,{}}};b.join_root=1;b.output_schema={{1,"v",{TypeKind::Decimal,38,0},true}};
                    auto c=bind_column(1,"v",input.schema,"v");BoundExpression observer{ExpressionKind::Scalar,c->type,true};observer.name="__cspark_native_analysis_expression";observer.integer=1;observer.children={c};auto observed=std::make_shared<const BoundExpression>(observer);b.projections={{"v",observed}};b.aggregation=true;b.groups={observed};q.native_blocks={b};q.relational->output_schema=b.output_schema;
                    const auto wire=encode_native_analysis(request);check(encode_native_analysis(decode_native_analysis(wire))==wire && wire.find("CSPARK_NATIVE_COMPOSITION 10")!=std::string::npos);
                    rejects([&]{encode_bound_plan(q);});rejects([&]{validate_statement({q,{}});});rejects([&]{decode_bound_plan(wire);});rejects([&]{decode_statement(wire);});rejects([&]{decode_native_analysis(wire+" trailing");});
                    auto bad=request;observer.integer=2;bad.query.native_blocks[0].groups={std::make_shared<const BoundExpression>(observer)};rejects([&]{encode_native_analysis(bad);});
                    bad=request;observer.integer=1;observer.children={decimal_expression("2.00")};observer.type=observer.children[0]->type;bad.query.native_blocks[0].groups={std::make_shared<const BoundExpression>(observer)};rejects([&]{encode_native_analysis(bad);});
                    bad=request;bad.query.native_analysis_only=false;rejects([&]{encode_bound_plan(bad.query);});
                    bad=request;bad.query.native_blocks[0].inputs[0].infer_numeric_columns={1};rejects([&]{encode_native_analysis(bad);});
                    NativeAnalysisResult result{{{"v",{0,"DECIMAL(4,3)",DataType{TypeKind::Decimal,4,3}}}},{{1,"HUGEINT",{}},{2,"BIGINT",DataType{TypeKind::BigInt}}}};
                    const auto result_wire=encode_native_analysis_result(result);check(encode_native_analysis_result(decode_native_analysis_result(result_wire))==result_wire);
                    rejects([&]{decode_native_analysis_result(result_wire+" trailing");});
                    auto invalid_result=result;invalid_result.fields[0].type.public_type=DataType{TypeKind::BigInt};rejects([&]{encode_native_analysis_result(invalid_result);});
                    auto malformed=result_wire;auto version=malformed.find("RESULT 1");malformed.replace(version,8,"RESULT 2");rejects([&]{decode_native_analysis_result(malformed);});
                    auto resolved=request.query;resolved.native_analysis_only=false;resolved.native_blocks[0].inputs[0].infer_numeric_columns.clear();resolved.native_blocks[0].projections[0].expression=c;resolved.native_blocks[0].groups={c};
                    const auto resolved_wire=encode_bound_plan(resolved);check(encode_bound_plan(decode_bound_plan(resolved_wire))==resolved_wire);
                    result.expressions[1].id=1;rejects([&]{encode_native_analysis_result(result);});
                }
                auto invalid_window=windowed;invalid_window.native_query_version=9;rejects([&]{encode_bound_plan(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].windows[0].function="lag";rejects([&]{encode_bound_plan(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].filter=ref;rejects([&]{encode_bound_plan(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].windows[0].partitions={ref};rejects([&]{encode_bound_plan(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].windows[0].start=NativeWindowBoundary::Following;rejects([&]{encode_bound_plan(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].windows[0].start_offset=1;rejects([&]{encode_bound_plan(invalid_window);});
                invalid_window=windowed;invalid_window.native_blocks[0].windows[0].type={TypeKind::Double};rejects([&]{encode_bound_plan(invalid_window);});
                auto downgraded_window=window_wire;downgraded_window.replace(0,std::string("CSPARK_NATIVE_QUERY 10").size(),"CSPARK_NATIVE_QUERY 9");rejects([&]{decode_bound_plan(downgraded_window);});
                auto framed=windowed;auto &aggregate_window=framed.native_blocks[0].windows[0];aggregate_window.function="count";aggregate_window.arguments={left};aggregate_window.start=NativeWindowBoundary::Preceding;aggregate_window.end=NativeWindowBoundary::Following;aggregate_window.start_offset=3;aggregate_window.end_offset=2;
                const auto framed_wire=encode_bound_plan(framed);check(encode_bound_plan(decode_bound_plan(framed_wire))==framed_wire);
                invalid_window=framed;invalid_window.native_blocks[0].windows[0].end_offset=UINT64_MAX;rejects([&]{encode_bound_plan(invalid_window);});
                auto extended=framed;extended.native_query_version=11;
                auto &extended_window=extended.native_blocks[0].windows[0];
                extended_window.frame_unit=NativeWindowFrameUnit::Groups;extended_window.exclusion=NativeWindowExclusion::Ties;
                const auto groups_wire=encode_bound_plan(extended);check(groups_wire.rfind("CSPARK_NATIVE_QUERY 11",0)==0 && encode_bound_plan(decode_bound_plan(groups_wire))==groups_wire);
                invalid_window=extended;invalid_window.native_query_version=10;rejects([&]{encode_bound_plan(invalid_window);});
                invalid_window=extended;invalid_window.native_blocks[0].windows[0].order.clear();rejects([&]{encode_bound_plan(invalid_window);});
                invalid_window=extended;invalid_window.native_blocks[0].windows[0].frame_unit=NativeWindowFrameUnit::Range;rejects([&]{encode_bound_plan(invalid_window);});
                invalid_window=extended;invalid_window.native_blocks[0].windows[0].exclusion=static_cast<NativeWindowExclusion>(4);rejects([&]{encode_bound_plan(invalid_window);});
                extended_window.frame_unit=NativeWindowFrameUnit::Range;extended_window.start=NativeWindowBoundary::UnboundedPreceding;extended_window.end=NativeWindowBoundary::CurrentRow;extended_window.start_offset=extended_window.end_offset=0;
                for(const auto exclusion:{NativeWindowExclusion::NoOthers,NativeWindowExclusion::CurrentRow,NativeWindowExclusion::Group,NativeWindowExclusion::Ties}){
                    extended_window.exclusion=exclusion;const auto encoded=encode_bound_plan(extended);check(encode_bound_plan(decode_bound_plan(encoded))==encoded);
                }
                auto mixed_sets=extended;mixed_sets.native_query_version=12;
                NativeQueryBlock intersect;intersect.kind=NativeQueryKind::IntersectAll;intersect.left=1;intersect.right=1;
                intersect.output_schema=mixed_sets.native_blocks[0].output_schema;mixed_sets.native_blocks.push_back(intersect);
                mixed_sets.native_root=2;mixed_sets.relational->output_schema=intersect.output_schema;
                const auto mixed_set_wire=encode_bound_plan(mixed_sets);
                const auto mixed_set_value=decode_bound_plan(mixed_set_wire);
                check(encode_bound_plan(mixed_set_value)==mixed_set_wire && mixed_set_value.native_blocks[0].windows[0].frame_unit==NativeWindowFrameUnit::Range &&
                    mixed_set_value.native_blocks[0].windows[0].exclusion==NativeWindowExclusion::Ties);
                for(const auto function:{"percent_rank","cume_dist"}){
                    auto fractional=windowed;fractional.native_query_version=11;auto &fractional_block=fractional.native_blocks[0];fractional_block.windows[0].function=function;fractional_block.windows[0].type={TypeKind::Double};
                    auto fraction_reference=reference;fraction_reference.type={TypeKind::Double};fractional_block.projections.back().expression=std::make_shared<const BoundExpression>(fraction_reference);fractional_block.output_schema.back().type={TypeKind::Double};fractional.relational->output_schema=fractional_block.output_schema;
                    const auto encoded=encode_bound_plan(fractional);check(encode_bound_plan(decode_bound_plan(encoded))==encoded);
                    invalid_window=fractional;invalid_window.native_query_version=10;rejects([&]{encode_bound_plan(invalid_window);});
                }


            }
            auto bad_multi=multi;bad_multi.native_joins[4].left=5;rejects([&]{encode_bound_plan(bad_multi);});
            bad_multi=multi;bad_multi.native_joins[3].source=2;rejects([&]{encode_bound_plan(bad_multi);});
            bad_multi=multi;bad_multi.native_joins[2].condition=comparison_expression("=",left,third);rejects([&]{encode_bound_plan(bad_multi);});
            bad_multi=multi;bad_multi.native_joins[4].right=1;rejects([&]{encode_bound_plan(bad_multi);});
            bad_multi=multi;bad_multi.native_query_version=5;rejects([&]{encode_bound_plan(bad_multi);});
            auto multi_downgrade=multi_wire;multi_downgrade.replace(0,std::string("CSPARK_NATIVE_QUERY 8").size(),"CSPARK_NATIVE_QUERY 7");rejects([&]{decode_bound_plan(multi_downgrade);});
            auto invalid_left=left_join;invalid_left.native_query_version=5;rejects([&]{encode_bound_plan(invalid_left);});
            invalid_left=left_join;invalid_left.native_join_kind=NativeJoinKind::Inner;rejects([&]{encode_bound_plan(invalid_left);});
            invalid_left=left_join;invalid_left.relational->relations.resize(1);invalid_left.relational->join_condition.reset();rejects([&]{encode_bound_plan(invalid_left);});
            invalid_left=left_join;invalid_left.native_join_kind=static_cast<NativeJoinKind>(2);rejects([&]{encode_bound_plan(invalid_left);});
            invalid_left=left_join;auto nonnull_right=*right;nonnull_right.nullable=false;
            invalid_left.relational->projections[0].expression=std::make_shared<const BoundExpression>(std::move(nonnull_right));
            rejects([&]{encode_bound_plan(invalid_left);});
            auto left_downgrade=v6;left_downgrade.replace(0,std::string("CSPARK_NATIVE_QUERY 6").size(),"CSPARK_NATIVE_QUERY 5");
            rejects([&]{decode_bound_plan(left_downgrade);});
            value.relational->projections[0].aggregate=AggregateFunction::Sum;
            rejects([&]{encode_bound_plan(value);});
        }
        finite_partition_window_distribution();
        legacy_source_binding_contract();
        source_descriptor_contract();
        relational_boundaries();scalar_cross_distribution();grouping_shared_input();
        relational_provenance();
        relational_rules();
        projection_normalization_rules();
        join_reassociation();
        left_join_reassociation();
        anti_join_reassociation();
        rbo_rules();
        complete_narrow_matching();
        relational_statistics_contract();
        footer_source_statistics();
        common_value_statistics();
        partial_statistics_contract();
        optimizer_execution_contract();
        cbo_candidate_contract();
        null_range_outer_estimates();
        cost_join_order_search();
        cbo_cardinality_and_choices();
        redundant_sort_rule();
        scan_grouping();
        BoundPlan p; p.source_name = "orders";
        p.source_schema = {{11,"id",{},true},{29,"amount",{},true}};
        PlanExpression id{BoundExprKind::Column, {}, 11, {}, {}}, amount{BoundExprKind::Column, {}, 29, {}, {}};
        PlanExpression ten{BoundExprKind::Integer, {}, 0, "10", {}};
        PlanExpression pred{BoundExprKind::Compare,{TypeKind::Boolean},0,">",{id,ten}};
        p.nodes = {{1,BoundNodeKind::Scan,0,{},{}},{2,BoundNodeKind::Filter,1,pred,{}},
            {3,BoundNodeKind::Aggregate,2,{},{{{71,"total",{TypeKind::Decimal,38,0},true},amount}}}};
        const auto encoded = encode_bound_plan(p); check(encode_bound_plan(decode_bound_plan(encoded)) == encoded);
        TableDefinition definition({"/input.parquet"},p.source_schema);
        auto physical = lower_bound_plan(p,{{"orders",definition}},4);
        check(physical.stages.size() == 2 && std::find_if(physical.stages.begin(),physical.stages.end(),[&](const auto &s){return s.id==physical.result_stage;})->tasks.size() == 1 && physical.snapshots.empty());
        auto bad = p; bad.format_version=2; rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.semantic_version=2;rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[2].input=3;rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[2].outputs[0].expression.field_id=999;rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[1].predicate->type={};rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[2].outputs[0].field.type={};rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[2].outputs[0].field.nullable=false;rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.source_schema[1].id=11;rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[1].predicate->children.pop_back();rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[1].predicate->value="> 0 OR true";rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes.back().outputs.push_back(bad.nodes.back().outputs[0]);rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes.back().kind=static_cast<BoundNodeKind>(99);rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes.back().outputs[0].expression.type={TypeKind::Decimal,39,0};rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.nodes[1].predicate->children[1].value="9223372036854775808";rejects([&]{validate_bound_plan(bad);});
        bad=p;bad.source_schema[1].nullable=false;
        rejects([&]{lower_bound_plan(bad,{{"orders",definition}});});
        auto unknown=encoded;unknown.replace(unknown.find("filter"),6,"join");rejects([&]{decode_bound_plan(unknown);});
        rejects([&]{decode_bound_plan(encoded+"ignored");});
        rejects([&]{decode_bound_plan(encoded.substr(0,encoded.size()/2));});
        auto text=encoded; text.replace(text.find("snapshot 0"),10,"snapshot -1"); rejects([&]{decode_bound_plan(text);});
        rejects([&]{lower_bound_plan(p,{});});
        auto other=definition;other.schema[1].name="renamed";rejects([&]{lower_bound_plan(p,{{"orders",other}});});
        // v2 keeps source, aggregate-result and final-output ID spaces distinct.
        BoundPlan grouped; grouped.format_version=2;grouped.source_name="orders";grouped.source_schema=p.source_schema;
        PlanExpression sum_ref{BoundExprKind::Column,{TypeKind::Decimal,38,0},101,{},{}},
            group_ref{BoundExprKind::Column,{},100,{},{}}, count_ref{BoundExprKind::Column,{},102,{}, {}};
        BoundPlanNode root{2,BoundNodeKind::AggregateSet,1,{},{}};
        root.group=PlanOutput{{100,"__group_result",{},true},id};
        root.aggregates={
            {BoundAggregateFunction::Sum,{101,"__sum",{TypeKind::Decimal,38,0},true},amount},
            {BoundAggregateFunction::CountStar,{102,"__count",{},false},{}}};
        root.having=PlanExpression{BoundExprKind::Compare,{TypeKind::Boolean},0,">",{sum_ref,{BoundExprKind::Decimal,{TypeKind::Decimal,38,0},0,"0",{}}}};
        root.outputs={{{201,"id",{},true},group_ref},{{202,"n",{},false},count_ref},{{203,"total",{TypeKind::Decimal,38,0},true},sum_ref}};
        grouped.nodes={{1,BoundNodeKind::Scan,0,{},{}},root};
        const auto v2=encode_bound_plan(grouped);check(encode_bound_plan(decode_bound_plan(v2))==v2);
        const auto g=lower_bound_plan(grouped,{{"orders",definition}},4);
        check(g.stages.size()==2);
        for(const auto &stage:g.stages) check(stage.operation==TaskOperation::LocalPlan && stage.legacy.local_sql.empty());
        check(std::find_if(g.stages.begin(),g.stages.end(),[&](const auto &s){return s.id==g.result_stage;})->tasks.size()==4);
        auto invalid=grouped;invalid.nodes.back().aggregates[1].field.nullable=true;rejects([&]{validate_bound_plan(invalid);});
        invalid=grouped;invalid.nodes.back().aggregates[0].argument.reset();rejects([&]{validate_bound_plan(invalid);});
        invalid=grouped;invalid.nodes.back().outputs[0].expression.field_id=11;rejects([&]{validate_bound_plan(invalid);});
        invalid=grouped;invalid.nodes.back().having->children[0].field_id=29;rejects([&]{validate_bound_plan(invalid);});
        invalid=grouped;invalid.nodes.back().group->expression.field_id=999;rejects([&]{validate_bound_plan(invalid);});
        invalid=grouped;invalid.nodes.back().aggregates[1].field.id=101;rejects([&]{validate_bound_plan(invalid);});
        invalid=grouped;invalid.nodes.back().aggregates[0].function=static_cast<BoundAggregateFunction>(99);rejects([&]{validate_bound_plan(invalid);});
        rejects([&]{decode_bound_plan(v2+"tail");});
        auto global=grouped;global.nodes.back().group.reset();global.nodes.back().outputs.erase(global.nodes.back().outputs.begin());
        const auto global_graph=lower_bound_plan(global,{{"orders",definition}},4);
        check(std::find_if(global_graph.stages.begin(),global_graph.stages.end(),[&](const auto &s){return s.id==global_graph.result_stage;})->tasks.size()==1);
        // Exercise the generated COUNT merge boundary with synthetic state rows,
        // without claiming to have generated 2^63 real source records.
        auto counts=global;counts.nodes.back().aggregates.erase(counts.nodes.back().aggregates.begin());
        counts.nodes.back().outputs.erase(counts.nodes.back().outputs.begin()+1);counts.nodes.back().having.reset();
        auto count_graph=lower_bound_plan(counts,{{"orders",definition}},4);
        const auto count_root=std::filesystem::temp_directory_path()/("cspark-count-range-"+std::to_string(getpid()));
        struct Cleanup {std::filesystem::path path;~Cleanup(){std::error_code error;std::filesystem::remove_all(path,error);}} cleanup{count_root};
        DuckDBExecutor count_db(count_root.string());
        const PlanStage *merge=nullptr,*normalize=nullptr;
        for(const auto &stage:count_graph.stages)for(const auto &node:stage.local_plan->nodes) {
            if(node.kind==LocalNodeKind::Aggregate && node.aggregates[0].kind==LocalAggregateKind::Sum)merge=&stage;
            if(node.kind==LocalNodeKind::Project && node.expressions[0]->kind==ExpressionKind::Cast)normalize=&stage;
        }
        check(merge && normalize);
        check(merge==normalize); // Acceptance is inside the same Stage.
        auto execute_count=[&](int value,const std::string &name,const std::function<bool(duckdb_data_chunk)> &consume) {
            const auto input=count_root/(name+"-state.parquet");
            count_db.query("COPY (SELECT v::BIGINT __state0 FROM (VALUES ('9223372036854775807'),('"+std::to_string(value)+"')) t(v)) TO "+sql_string(input.string())+" (FORMAT PARQUET)");
            execute_local_output(*normalize->local_plan,{{normalize->local_plan->inputs[0].id,{input.string()},false}},
                normalize->local_plan->outputs[0].id,count_db,count_root,consume);
        };
        bool count_seen=false;
        execute_count(0,"maximum",[&](duckdb_data_chunk chunk) {
            const auto count_value=*static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)));
            count_seen=duckdb_data_chunk_get_size(chunk)==1 && count_value==INT64_MAX;return true;
        });
        check(count_seen);
        bool count_overflow=false;std::string count_error;
        try {execute_count(1,"overflow",{});}
        catch(const std::exception &e){count_error=e.what();count_overflow=count_error.find("9223372036854775808")!=std::string::npos && count_error.find("INT64")!=std::string::npos;}
        if(!count_overflow)throw std::runtime_error("native COUNT overflow boundary did not fail: "+count_error);
        p.snapshot=SourceSnapshot{"table",7,"file:///metadata-7.json",42};definition.snapshot=p.snapshot;
        physical=lower_bound_plan(p,{{"orders",definition}});check(physical.snapshots.size()==1 && physical.snapshots[0].snapshot_id==42);
        for(int i=0;i<4;++i) {
            auto stale=definition;
            if(i==0)stale.snapshot->catalog_revision++;
            if(i==1)stale.snapshot->snapshot_id++;
            if(i==2)stale.snapshot->table_id="other";
            if(i==3)stale.snapshot->metadata_uri="file:///new.json";
            rejects([&]{lower_bound_plan(p,{{"orders",stale}});});
        }
        definition.snapshot.reset();rejects([&]{lower_bound_plan(p,{{"orders",definition}});});
        check(encode_bound_plan(decode_bound_plan(encode_bound_plan(p)))==encode_bound_plan(p));
        // v3 preserves both source identities and fixed schemas; physical ranges
        // belong to master resolution and must never enter the public payload.
        BoundPlan joined; joined.format_version=3;
        LogicalPlan query;
        TableDefinition left,right;left.schema=p.source_schema;right.schema=p.source_schema;
        left.snapshot=SourceSnapshot{"left-id",3,"file:///left.json",12};
        right.snapshot=SourceSnapshot{"right-id",4,"file:///right.json",18};
        query.relations={{7,"left","lhs",left},{9,"right","rhs",right}};
        auto left_key=bind_column(7,"l",left.schema,"id"),right_key=bind_column(9,"r",right.schema,"id");
        query.join_condition=comparison_expression("=",left_key,right_key);
        query.projections={{"n",{},AggregateFunction::Count}};query.output_schema={{87,"n",{},false}};
        joined.relational=query;
        const auto v3=encode_bound_plan(joined);check(encode_bound_plan(decode_bound_plan(v3))==v3);
        auto actual_left=left,actual_right=right;
        actual_left.files={"/left.parquet"};actual_right.files={"/right.parquet"};
        const TableCatalog bindings{{"left",actual_left},{"right",actual_right}};
        auto automatic_bindings=bindings;
        automatic_bindings.at("right").statistics=TableStatistics{1,100};
        const auto default_join=lower_bound_plan(joined,automatic_bindings,2);
        check(std::any_of(default_join.stages.begin(),default_join.stages.end(),[](const auto &stage) {
            return std::any_of(stage.exchanges.begin(),stage.exchanges.end(),[](const auto &exchange) { return exchange.kind==ExchangeKind::Broadcast; });
        }));
        for(auto strategy:{JoinStrategy::Shuffle,JoinStrategy::BroadcastRight,JoinStrategy::Auto}) {
            const auto graph=lower_bound_plan(joined,bindings,2,strategy);
            check(graph.snapshots.size()==2);
            for(const auto &stage:graph.stages)check(stage.local_plan && stage.legacy.local_sql.empty());
        }
        rejects([&]{lower_bound_plan(joined,{{"left",actual_left}});});
        auto stale_right=actual_right;stale_right.snapshot->catalog_revision++;
        rejects([&]{lower_bound_plan(joined,{{"left",actual_left},{"right",stale_right}});});
        stale_right=actual_right;stale_right.schema[0].id++;
        rejects([&]{lower_bound_plan(joined,{{"left",actual_left},{"right",stale_right}});});
        auto malformed=joined;malformed.relational->relations[0].definition.files={"/forbidden.parquet"};
        rejects([&]{encode_bound_plan(malformed);});
        malformed=joined;malformed.source_name="legacy";rejects([&]{validate_bound_plan(malformed);});
        malformed=joined;malformed.relational->relations[1].id=7;rejects([&]{validate_bound_plan(malformed);});
        malformed=joined;
        auto invalid_predicate=*query.join_condition;invalid_predicate.nullable=false;
        malformed.relational->join_condition=std::make_shared<const BoundExpression>(invalid_predicate);
        rejects([&]{validate_bound_plan(malformed);});
        invalid_predicate=*query.join_condition;invalid_predicate.children.pop_back();
        malformed.relational->join_condition=std::make_shared<const BoundExpression>(invalid_predicate);
        rejects([&]{validate_bound_plan(malformed);});
        invalid_predicate=*query.join_condition;invalid_predicate.kind=static_cast<ExpressionKind>(99);
        malformed.relational->join_condition=std::make_shared<const BoundExpression>(invalid_predicate);
        rejects([&]{validate_bound_plan(malformed);});
        rejects([&]{decode_bound_plan(v3+"tail");});
        rejects([&]{decode_bound_plan(v3.substr(0,v3.size()/2));});
        std::cout<<"PASS public typed contract, codec rejection, stable field IDs, fixed snapshots and single SUM consumer\n";
    } catch(const std::exception &e) {std::cerr<<e.what()<<'\n';return 1;}
}
