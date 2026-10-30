#include "../registered_cluster_fixture.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/master/stage_statistics.hpp"
#include <fstream>
#include <sstream>
#include "cspark/master/materialization.hpp"
#include "cspark/master/plan_comparison.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/local_plan.hpp"
#include "typed_graph_fixture.hpp"
#include "cspark/executor/executor.hpp"
#include <algorithm>
#include <array>
#include <filesystem>
#include <functional>
#include <iostream>
#include <unistd.h>

namespace {
using namespace cspark;
namespace fs = std::filesystem;
void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
struct LivePlanDiagnostics { ExecutionPlan plan; };
LivePlanDiagnostics live_plan_diagnostics(const fs::path &job, const std::string &query) {
    require(!fs::exists(job/"execution.context") && !fs::exists(job/"tasks"), "query wrote restart recovery state");
    return {load_plan(job/"execution.plan",query)};
}
Expression column(uint32_t input, const ColumnField &field) {
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,field.type,field.nullable,input,field.id,{},field.name,0,{}});
}
PlanStage typed(uint32_t id, LocalPlan local) {
    PlanStage stage; stage.id = id; stage.operation = TaskOperation::LocalPlan; stage.local_plan = std::move(local); return stage;
}
ExecutionPlan fixture(const std::vector<fs::path> &left, const fs::path &right) {
    Schema source{{17,"k",{},true},{18,"v",{},true}};
    LocalPlan scan; scan.inputs = {{4,source}};
    LocalPlanNode input; input.id=1; input.input_port=4; input.schema=source;
    LocalPlanNode count; count.id=2; count.kind=LocalNodeKind::Aggregate; count.children={1};
    count.schema={{99,"rows",{},false}}; count.aggregates={{LocalAggregateKind::CountStar,{}}};
    scan.nodes={input,count}; scan.outputs={{10,1,true},{11,2,true}};
    auto a=typed(0,scan); a.exchanges={{20,10,ExchangeKind::Hash,3,17}};
    for (size_t i=0;i<left.size();++i) {
        PlanTask task; task.id=i; task.inputs={{left[i],{}}};
        task.input_ports={{4,{0},PartitionReadKind::Source,0}};
        task.output_ports={{10,OutputLayout::Hash,3,0,17},{11,OutputLayout::Single,1,0,0}};
        a.tasks.push_back(task);
    }
    scan.nodes={input}; scan.outputs={{10,1,true}};
    auto b=typed(1,scan); b.exchanges={{21,10,ExchangeKind::Hash,3,17}};
    PlanTask bt; bt.inputs={{right,{}}}; bt.input_ports={{4,{0},PartitionReadKind::Source,0}};
    bt.output_ports={{10,OutputLayout::Hash,3,0,17}}; b.tasks={bt};
    LocalPlan join; join.inputs={{2,source},{3,source}};
    auto l=input,r=input; l.input_port=2; r.id=2; r.input_port=3;
    LocalPlanNode j; j.id=3; j.kind=LocalNodeKind::InnerJoin; j.children={1,2};
    j.predicate=comparison_expression("=",column(0,source[0]),column(1,source[0]));
    j.schema={{101,"k",{},true},{102,"v",{},true}};
    j.expressions={column(0,source[0]),column(0,source[1])};
    join.nodes={l,r,j}; join.outputs={{6,3,true}};
    auto c=typed(2,join); c.exchanges={{22,6,ExchangeKind::Hash,5,101}};
    for (uint32_t bucket=0;bucket<3;++bucket) {
        PlanTask task; task.id=bucket; PlanInputPort lp{2,{},PartitionReadKind::Shuffle,20};
        for (const auto &producer:a.tasks) {
            lp.inputs.push_back(task.inputs.size()); task.inputs.push_back({{},ProducerPartition{0,producer.id,bucket,10}});
        }
        task.input_ports.push_back(lp);
        task.input_ports.push_back({3,{static_cast<uint32_t>(task.inputs.size())},PartitionReadKind::Shuffle,21});
        task.inputs.push_back({{},ProducerPartition{1,0,bucket,10}});
        task.output_ports={{6,OutputLayout::Hash,5,0,101}}; c.tasks.push_back(task);
    }
    LocalPlan aggregation; aggregation.inputs={{8,j.schema}};
    auto ai=input; ai.input_port=8; ai.schema=j.schema;
    LocalPlanNode ag; ag.id=2; ag.kind=LocalNodeKind::Aggregate; ag.children={1};
    ag.schema={{101,"k",{},true},{201,"total",{TypeKind::Decimal,38,0},true}};
    ag.expressions={column(0,j.schema[0])}; ag.aggregates={{LocalAggregateKind::Sum,column(0,j.schema[1])}};
    aggregation.nodes={ai,ag}; aggregation.outputs={{7,2,true}};
    auto d=typed(3,aggregation);
    for (uint32_t bucket=0;bucket<5;++bucket) {
        PlanTask task; task.id=bucket; PlanInputPort port{8,{},PartitionReadKind::Shuffle,22};
        for (const auto &producer:c.tasks) {
            port.inputs.push_back(task.inputs.size()); task.inputs.push_back({{},ProducerPartition{2,producer.id,bucket,6}});
        }
        task.input_ports={port}; task.output_ports={{7,OutputLayout::Single,5,bucket,0}}; d.tasks.push_back(task);
    }
    ExecutionPlan plan; plan.partition_count=1; plan.partition_rule=PartitionRule::FileRoundRobin;
    plan.stages={a,b,c,d}; plan.result_stage=3; plan.result_port=7; return plan;
}
RDDGraph graph_fixture(const std::vector<fs::path> &left,const fs::path &right) {
    const auto manual=fixture(left,right);
    const auto schema=manual.stages[0].local_plan->inputs[0].schema;
    auto dataset=[&](uint32_t id,Schema fields,std::vector<uint32_t> partitions) {
        RDD d;d.id=id;d.schema=std::move(fields);d.partitions=std::move(partitions);return d;
    };
    auto a=dataset(10,schema,{0,1}),b=dataset(20,schema,{0});
    for(size_t i=0;i<left.size();++i)a.source_partitions.push_back({static_cast<uint32_t>(i),{{left[i],{}}}});
    b.source_partitions={{0,{{right,{}}}}};
    auto filter=*manual.stages[1].local_plan;
    LocalPlanNode f;f.id=2;f.kind=LocalNodeKind::Filter;f.children={1};f.schema=schema;
    // Keep all fixture rows; this exercises a separate narrow Filter definition.
    f.predicate=boolean_expression(ExpressionKind::Or,{null_test_expression(column(0,schema[0]),false),
        comparison_expression(">=",column(0,schema[0]),integer_expression(0))});
    filter.nodes.push_back(f);filter.outputs[0].node=2;
    RDDOperator fo;fo.id=1;fo.local_plan=filter;fo.inputs={{10,DependencyKind::Narrow,4,{},0}};fo.outputs={{10,11}};
    auto project=*manual.stages[0].local_plan;
    LocalPlanNode p;p.id=3;p.kind=LocalNodeKind::Project;p.children={1};p.schema=schema;
    p.expressions={column(0,schema[0]),column(0,schema[1])};project.nodes.push_back(p);project.outputs[0].node=3;
    RDDOperator po;po.id=2;po.local_plan=project;po.inputs={{11,DependencyKind::Narrow,4,{},0}};po.outputs={{10,12},{11,13}};
    RDDOperator jo;jo.id=3;jo.local_plan=*manual.stages[2].local_plan;
    jo.inputs={{12,DependencyKind::HashExchange,2,{},20},{20,DependencyKind::HashExchange,3,{},21}};jo.outputs={{6,30}};
    RDDOperator ag;ag.id=4;ag.local_plan=*manual.stages[3].local_plan;ag.inputs={{30,DependencyKind::Narrow,8,{},0}};ag.outputs={{7,40}};
    RDDGraph graph;graph.result_rdd=40;
    graph.rdds={a,b,dataset(11,schema,{0,1}),dataset(12,schema,{0,1}),
        dataset(13,project.nodes[1].schema,{0,1}),dataset(30,manual.stages[2].local_plan->nodes.back().schema,{0,1,2}),
        dataset(40,manual.stages[3].local_plan->nodes.back().schema,{0,1,2})};
    graph.operators={fo,po,jo,ag};graph.exchanges={{20,12,ExchangeKind::Hash,3,17},{21,20,ExchangeKind::Hash,3,17}};
    return graph;
}
void equivalent(DuckDBExecutor &db,const fs::path &result,const fs::path &a,const fs::path &b,const fs::path &right,bool duplicate_right=false) {
    const auto right_input=duplicate_right?"["+sql_string(right.string())+","+sql_string(right.string())+"]":sql_string(right.string());
    const auto reference="SELECT l.k, SUM(l.v)::DECIMAL(38,0) total FROM read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"]) l JOIN read_parquet("+right_input+") r ON l.k=r.k GROUP BY l.k";
    const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
    require(db.query("("+reference+" EXCEPT ALL "+actual+") UNION ALL ("+actual+" EXCEPT ALL "+reference+")").rows==0,"distributed typed bag result differs from DuckDB");
}

// Explicit test graph: both branches consume one selected Exchange. This
// fixture does not ask the retired Dataset planner to discover reuse or
// infer that a later distribution requirement is already satisfied.
RDDGraph shared_diamond_rdds(const DatasetGraph &data, const ScanPlanningOptions &scan, bool narrow_result) {
    auto graph = plan_rdds(data,3,scan);
    const auto shared = graph.operators[1].inputs[0].exchange;
    const auto duplicate = graph.operators[2].inputs[0].exchange;
    graph.operators[2].inputs[0].exchange = shared;
    graph.exchanges.erase(std::remove_if(graph.exchanges.begin(),graph.exchanges.end(),
        [&](const auto &exchange) { return exchange.id == duplicate; }),graph.exchanges.end());
    if (narrow_result) {
        for (auto &input : graph.operators.back().inputs) {
            const auto id = input.exchange;
            graph.exchanges.erase(std::remove_if(graph.exchanges.begin(),graph.exchanges.end(),
                [&](const auto &exchange) { return exchange.id == id; }),graph.exchanges.end());
            input.kind = DependencyKind::Narrow; input.exchange = 0;
        }
    }
    validate_rdd_graph(graph);
    return graph;
}

void diamond_execution(DuckDBExecutor &db,const fs::path &root,WorkerServer &server,
    const fs::path &a,const fs::path &b) {
    const auto data=diamond_fixture(a,b);
    const auto local_rows=db.query(bind_local_output(data.operators.back().computation,{{0,{a.string(),b.string()},false},{1,{a.string(),b.string()},false}},0)).rows;
    require(local_rows==14,
        "multi-file local UnionAll lost an input");
    ScanPlanningOptions scan;scan.max_partition_bytes=1;
    const auto rdds=shared_diamond_rdds(data,scan,true);
    require(rdds.exchanges.size()==1 && rdds.operators[1].inputs[0].exchange==rdds.operators[2].inputs[0].exchange &&
        std::all_of(rdds.operators.back().inputs.begin(),rdds.operators.back().inputs.end(),
            [](const auto &input){return input.kind==DependencyKind::Narrow;}),
        "explicit shared Exchange fixture has unexpected dependencies");
    for(bool other_source:{false,true}) {
        auto distinct=data;
        if(other_source)distinct.operators[2].inputs[0].dataset_id=8;
        else distinct.operators[2].inputs[0].key_field=18;
        const auto separate=plan_rdds(distinct,3,scan);
        require(separate.exchanges.size()==4 && separate.operators[1].inputs[0].exchange!=separate.operators[2].inputs[0].exchange,
            "different RDD output or Hash key shared an Exchange");
    }
    for(auto distribution:{DataDistribution::Gather,DataDistribution::Broadcast}) {
        auto repeated=data;
        for(size_t branch=1;branch<3;++branch) {
            repeated.operators[branch].inputs[0].distribution=distribution;
            repeated.operators[branch].inputs[0].key_field=0;
        }
        const auto shared_layout=plan_rdds(repeated,3,scan);
        require(shared_layout.exchanges.size()==4 && shared_layout.operators[1].inputs[0].exchange!=shared_layout.operators[2].inputs[0].exchange,
            "explicit non-Hash requirements were unexpectedly rewritten");
    }
    const auto fused_plan=compile_rdd_graph(shared_diamond_rdds(data,scan,true));
    require(fused_plan.stages.size()==2,"narrow diamond branches introduced extra Stages");
    {
        cspark::test::RegisteredCoordinator coordinator(root/"diamond-fused",{server.endpoint()});
        const auto result=coordinator.execute(fused_plan);
        require(db.query("SELECT * FROM read_parquet("+sql_string(result.string())+")").rows==11,
            "two reads of one Exchange in a fused Stage lost multiplicity");
    }
    const auto diamond=compile_rdd_graph(rdds);
    const auto baseline=compile_rdd_graph(shared_diamond_rdds(data,scan,false));
    require(diamond.stages.size()==2 && baseline.stages.size()==4,"explicit narrow and wide diamond fixtures have unexpected Stages");
    const auto shared=std::find_if(diamond.stages.begin(),diamond.stages.end(),[](const auto &s){return s.local_plan->outputs.size()==2;});
    require(shared!=diamond.stages.end() && shared->tasks.size()==2,"diamond lost multi-output producer partitions");
    const auto wire=encode_plan(diamond,"diamond");
    require(encode_plan(decode_plan(wire,"diamond"),"diamond")==wire,"diamond roundtrip changed shared dependencies");
    for(bool loss:{false,true}) {
        bool removed=false;SchedulingHooks hooks;
        hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &id) {
            if(loss && id.stage_id!=shared->id && !removed) {
                const auto key=remote_task_key({id.query_id,shared->id,0,0});
                require(fs::remove(root/"worker"/("session-"+server.incarnation())/"tasks"/key/"output"/
                    output_file_name(TaskOperation::LocalPlan,0,0)),"cannot remove shared diamond output");
                removed=true;
            }
            return true;
        };
        const auto job=root/(loss?"diamond-loss":"diamond");
        std::string query;
        {
            cspark::test::RegisteredCoordinator coordinator(job,{server.endpoint()},{},hooks);query=coordinator.query_id();
            const auto result=coordinator.execute(diamond);
            const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"])";
            const auto expected="SELECT * FROM "+source+" WHERE k>=1 UNION ALL SELECT * FROM "+source+" WHERE k<=2";
            const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
            require(db.query("WITH actual AS MATERIALIZED ("+actual+"), expected AS MATERIALIZED ("+expected+") "
                "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL "
                "(SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"diamond lost branch multiplicity or NULL semantics");
            size_t original=0,repaired=0;
            for(const auto &attempt:coordinator.attempts())if(attempt.identity.stage_id==shared->id) {
                if(attempt.identity.attempt_id==0)++original;
                else {require(attempt.identity.task_id==0 && attempt.identity.attempt_id==1,"shared loss recomputed an unaffected partition");++repaired;}
            }
            require(original==2 && repaired==(loss?1u:0u) && removed==loss,"shared producer was duplicated or repaired more than once");
        }
        require(encode_plan(load_plan(job/"execution.plan",query),"diamond")==wire &&
            !fs::exists(job/"execution.context") && !fs::exists(job/"tasks"),
            "live execution persisted recovery state or changed its diagnostic plan");
    }
}

}
int main(int argc, char **argv) {
    const auto root=fs::temp_directory_path()/("cspark-typed-execution-"+std::to_string(getpid()));
    try {
        fs::create_directories(root);
        {
            Schema schema{{1,"v",{},false}};LocalPlan source;source.version=52;
            LocalPlanNode values;values.id=1;values.schema=schema;source.inputs={{0,schema}};
            source.nodes={values};source.outputs={{0,1,true}};auto producer=typed(0,source);
            for(uint32_t i=0;i<2;++i){PlanTask task;task.id=i;task.inputs={{{root/("coverage-"+std::to_string(i)+".parquet")},{}}};task.input_ports={{0,{0},PartitionReadKind::Source,0}};task.output_ports={{0,OutputLayout::Single,1,0,0}};producer.tasks.push_back(task);}
            LocalPlan window;window.version=52;window.inputs={{0,schema}};LocalPlanNode input;input.id=1;input.schema=schema;
            LocalPlanNode count;count.id=2;count.kind=LocalNodeKind::WindowAggregate;count.children={1};count.schema=schema;count.schema.push_back({2,"n",{},false});count.aggregates={{LocalAggregateKind::CountStar,{}}};
            window.nodes={input,count};window.outputs={{0,2,true}};auto consumer=typed(1,window);PlanTask task;
            task.inputs={{{},ProducerPartition{0,0,0,0}},{{},ProducerPartition{0,1,0,0}}};task.input_ports={{0,{0,1},PartitionReadKind::Narrow,0}};task.output_ports={{0,OutputLayout::Single,1,0,0}};consumer.tasks={task};
            ExecutionPlan plan;plan.stages={producer,consumer};plan.result_stage=1;plan.result_port=0;validate_plan(plan);
            for(unsigned fault=0;fault<3;++fault){auto bad=plan;auto &read=bad.stages.back().tasks[0];
                if(fault==0)read.input_ports[0].inputs.pop_back();
                else if(fault==1)read.input_ports[0].inputs.push_back(0);
                else read.inputs[1].producer->port=1;
                bool rejected=false;try{validate_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"complete Narrow matching proof accepted missing/duplicate/foreign output");
            }
        }
        {
            LocalPlanNode node;node.window_offsets={{false,integer_expression(1),cast_expression(integer_expression(1),{TypeKind::Integer}),integer_expression(0)}};
            using adaptive_comparison_detail::Comparison;
            auto copy=node;require(Comparison::same(node,copy),"offset contract copy differs");
            copy.window_offsets[0].lead=true;require(!Comparison::same(node,copy),"adaptive comparison ignores LAG/LEAD direction");
            copy=node;copy.window_offsets[0].offset=cast_expression(integer_expression(2),{TypeKind::Integer});require(!Comparison::same(node,copy),"adaptive comparison ignores offset");
            copy=node;copy.window_offsets[0].default_value=integer_expression(9);require(!Comparison::same(node,copy),"adaptive comparison ignores default");
            copy=node;copy.window_offsets[0].value=integer_expression(2);require(!Comparison::same(node,copy),"adaptive comparison ignores value");
            copy=node;copy.window_exclusion=LocalWindowExclusion::Group;require(!Comparison::same(node,copy),"adaptive comparison ignores exclusion");
            node.rows_frame=LocalRowsFrame{};copy=node;copy.rows_frame->groups=true;require(!Comparison::same(node,copy),"adaptive comparison ignores frame units");
            node.window_values={{LocalValueWindowKind::Nth,integer_expression(1),cast_expression(integer_expression(2),{TypeKind::Integer})}};
            copy=node;copy.window_values[0].kind=LocalValueWindowKind::First;require(!Comparison::same(node,copy),"adaptive comparison ignores frame value kind");
            copy=node;copy.window_values[0].value=integer_expression(2);require(!Comparison::same(node,copy),"adaptive comparison ignores frame value input");
            copy=node;copy.window_values[0].index.reset();require(!Comparison::same(node,copy),"adaptive comparison ignores frame value index");


        }
        DuckDBExecutor db((root/"fixture").string());
        const auto a=root/"a.parquet",b=root/"b.parquet",r=root/"r.parquet";
        db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,10),(1,20),(NULL,30),(2,NULL)) t(k,v)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
        db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,40),(2,50),(3,60)) t(k,v)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
        db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,1),(1,2),(2,3),(NULL,4)) t(k,v)) TO "+sql_string(r.string())+" (FORMAT PARQUET)");
        const auto plan=fixture({a,b},r); require(validate_plan(plan)==std::vector<uint32_t>({0,1,2,3}),"typed Stage order");
        {
            auto invalid=plan;auto &fragment=*invalid.stages[0].local_plan;
            const auto root=fragment.outputs[0].node;
            const auto schema=std::find_if(fragment.nodes.begin(),fragment.nodes.end(),[&](const auto &n){return n.id==root;})->schema;
            LocalPlanNode sort;sort.id=90;sort.kind=LocalNodeKind::Sort;sort.children={root};sort.schema=schema;sort.sort_keys={{column(0,schema[0]),false,false}};
            fragment.nodes.push_back(sort);fragment.outputs[0].node=sort.id;fragment.version=2;
            validate_local_plan(fragment);bool rejected=false;
            try{validate_plan(invalid);}catch(const std::invalid_argument &e){rejected=std::string(e.what()).find("global operator")!=std::string::npos;}
            require(rejected,"distributed per-partition sort was accepted as global ordering");
        }
        const auto encoded=encode_plan(plan,"roundtrip");
        require(encoded.find("CSPARK_EXECUTION_PLAN 3")==0 && encode_plan(decode_plan(encoded,"roundtrip"),"roundtrip")==encoded,"plan v3 roundtrip");
        auto rejects=[&](const std::function<void(ExecutionPlan &)> &change) {
            auto invalid=plan; change(invalid); bool failed=false;
            try { validate_plan(invalid); } catch(const std::exception &) { failed=true; }
            require(failed,"invalid typed execution plan accepted");
        };
        rejects([](auto &p){p.stages[2].tasks[0].inputs.pop_back();});
        rejects([](auto &p){p.stages[2].tasks[0].inputs[0].producer->port=11;});
        rejects([](auto &p){p.stages[2].tasks[0].inputs[0].producer->partition=9;});
        rejects([](auto &p){p.stages[2].tasks[1].inputs[0].producer->partition=0;});
        rejects([](auto &p){p.stages[0].tasks[0].output_ports[0].buckets=5;});
        rejects([](auto &p){p.stages[2].tasks[0].input_ports[0].exchange=21;});
        rejects([](auto &p){p.result_port=123;});
        require(PlanStage{}.operation == TaskOperation::LocalPlan, "unexpected default Stage operation");
        WorkerServer server({"127.0.0.1",0},"127.0.0.1",root/"worker"); server.start();
        if(argc==2 && std::string(argv[1])=="--fixed-layout-only") {
            diamond_execution(db,root,server,a,b);
            std::cout<<"PASS fixed layouts, shared Exchange and diamond recovery artifacts="<<root<<'\n';return 0;
        }
        diamond_execution(db,root,server,a,b);

        {
            auto data=diamond_fixture(a,b);
            // Explicitly retain both result exchanges; no automatic layout
            // satisfaction or Exchange equivalence is requested.
            const auto local_rows=db.query(bind_local_output(data.operators.back().computation,{{0,{a.string(),b.string()},false},{1,{a.string(),b.string()},false}},0)).rows;
            require(local_rows==14,
                "multi-file local UnionAll lost an input");
            ScanPlanningOptions scan;scan.max_partition_bytes=1;
            const auto rdds=shared_diamond_rdds(data,scan,false);
            require(rdds.exchanges.size()==3 && rdds.operators[1].inputs[0].exchange==rdds.operators[2].inputs[0].exchange,
                "explicit wide diamond lost its selected shared Exchange");
            for(bool other_source:{false,true}) {
                auto distinct=data;
                if(other_source)distinct.operators[2].inputs[0].dataset_id=8;
                else distinct.operators[2].inputs[0].key_field=18;
                const auto separate=plan_rdds(distinct,3,scan);
                require(separate.exchanges.size()==4 && separate.operators[1].inputs[0].exchange!=separate.operators[2].inputs[0].exchange,
                    "different RDD output or Hash key shared an Exchange");
            }
            for(auto distribution:{DataDistribution::Gather,DataDistribution::Broadcast}) {
                auto repeated=data;
                for(size_t branch=1;branch<3;++branch) {
                    repeated.operators[branch].inputs[0].distribution=distribution;
                    repeated.operators[branch].inputs[0].key_field=0;
                }
                const auto shared_layout=plan_rdds(repeated,3,scan);
                require(shared_layout.exchanges.size()==4 && shared_layout.operators[1].inputs[0].exchange!=shared_layout.operators[2].inputs[0].exchange,
                    "explicit non-Hash requirements were unexpectedly rewritten");
            }
            const auto fused_plan=compile_rdd_graph(shared_diamond_rdds(data,scan,true));
            require(fused_plan.stages.size()==2,"narrow diamond branches introduced extra Stages");
            {
                cspark::test::RegisteredCoordinator coordinator(root/"diamond-no-satisfaction-fused",{server.endpoint()});
                const auto result=coordinator.execute(fused_plan);
                require(db.query("SELECT * FROM read_parquet("+sql_string(result.string())+")").rows==11,
                    "two reads of one Exchange in a fused Stage lost multiplicity");
            }
            const auto diamond=compile_rdd_graph(rdds);
            require(diamond.stages.size()==4,"diamond-no-satisfaction did not share its Exchange producer");
            const auto shared=std::find_if(diamond.stages.begin(),diamond.stages.end(),[](const auto &s){return s.local_plan->outputs.size()==2;});
            require(shared!=diamond.stages.end() && shared->tasks.size()==2,"diamond-no-satisfaction lost multi-output producer partitions");
            const auto wire=encode_plan(diamond,"diamond-no-satisfaction");
            require(encode_plan(decode_plan(wire,"diamond-no-satisfaction"),"diamond-no-satisfaction")==wire,"diamond-no-satisfaction roundtrip changed shared dependencies");
            for(bool loss:{false,true}) {
                bool removed=false;SchedulingHooks hooks;
                hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &id) {
                    if(loss && id.stage_id!=shared->id && !removed) {
                        const auto key=remote_task_key({id.query_id,shared->id,0,0});
                        require(fs::remove(root/"worker"/("session-"+server.incarnation())/"tasks"/key/"output"/
                            output_file_name(TaskOperation::LocalPlan,0,0)),"cannot remove shared diamond output");
                        removed=true;
                    }
                    return true;
                };
                const auto job=root/(loss?"diamond-no-satisfaction-loss":"diamond-no-satisfaction");
                std::string query;
                {
                    cspark::test::RegisteredCoordinator coordinator(job,{server.endpoint()},{},hooks);query=coordinator.query_id();
                    const auto result=coordinator.execute(diamond);
                    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"])";
                    const auto expected="SELECT * FROM "+source+" WHERE k>=1 UNION ALL SELECT * FROM "+source+" WHERE k<=2";
                    const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
                    require(db.query("WITH actual AS MATERIALIZED ("+actual+"), expected AS MATERIALIZED ("+expected+") "
                        "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL "
                        "(SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"diamond-no-satisfaction lost branch multiplicity or NULL semantics");
                    size_t original=0,repaired=0;
                    for(const auto &attempt:coordinator.attempts())if(attempt.identity.stage_id==shared->id) {
                        if(attempt.identity.attempt_id==0)++original;
                        else {require(attempt.identity.task_id==0 && attempt.identity.attempt_id==1,"shared loss recomputed an unaffected partition");++repaired;}
                    }
                    require(original==2 && repaired==(loss?1u:0u) && removed==loss,"shared producer was duplicated or repaired more than once");
                }
                const auto checkpoint=live_plan_diagnostics(job,query);
                require(encode_plan(checkpoint.plan,"diamond-no-satisfaction")==wire && fs::is_regular_file(job/"result.parquet"),
                    "diamond-no-satisfaction repair changed the saved graph or lost publication");
            }
        }
        {
            auto multiple = plan;
            auto &stage = multiple.stages.back();
            stage.local_plan->outputs.push_back({99,stage.local_plan->outputs.front().node,true});
            for (auto &task : stage.tasks) { auto port = task.output_ports.front(); port.port = 99; task.output_ports.push_back(port); }
            const auto before = encode_plan(multiple,"multiple-required");
            bool rejected = false;
            try { plan_table_output(multiple,stage_output_schema(stage,plan.result_port)); }
            catch (const std::invalid_argument &) { rejected = true; }
            require(rejected && encode_plan(multiple,"multiple-required") == before,
                "table planning discarded required roots or changed a rejected plan");
        }
        // Table output is a purpose of the existing partition tasks, not a
        // SQL computation or a new Gather Stage. Preserve target IDs and NULL
        // acceptance independently of inferred fragment nullability.
        for (bool loss : {false,true}) {
            auto writing = plan;
            auto target = stage_output_schema(plan.stages.back(),plan.result_port);
            target[0].id = 501; target[0].name = "target_key"; target[0].nullable = false;
            target[1].id = 502; target[1].name = "target_total";
            // Keep a different but equivalent fragment on one partition, so
            // output planning and v11 recovery must honor task overrides.
            auto fragment = *writing.stages.back().local_plan;
            auto &root_output = fragment.outputs.front();
            const auto root_node = std::find_if(fragment.nodes.begin(),fragment.nodes.end(),[&](const auto &n){ return n.id == root_output.node; });
            LocalPlanNode identity; identity.kind = LocalNodeKind::Project; identity.children = {root_node->id}; identity.schema = root_node->schema;
            for (const auto &node : fragment.nodes) identity.id = std::max(identity.id,node.id+1);
            for (const auto &field : identity.schema) identity.expressions.push_back(column(0,field));
            root_output.node = identity.id; fragment.nodes.push_back(identity);
            writing.stages.back().tasks[1].local_plan = fragment;
            plan_table_output(writing,target);
            require(writing.stages.size() == plan.stages.size() && writing.stages.back().tasks.size() == plan.stages.back().tasks.size(),"table output changed partition work or used SQL");
            const auto wire = encode_plan(writing,"table-fragment");
            require(wire.find("CSPARK_EXECUTION_PLAN 11") == 0 &&
                encode_plan(decode_plan(wire,"table-fragment"),"table-fragment") == wire,"table intent plan roundtrip");
            bool mismatch = false;
            try { validate_output_action(writing,false); } catch (const std::exception &) { mismatch = true; }
            require(mismatch,"query action accepted a table output");
            auto wrong = writing; wrong.stages[0].table_output = writing.stages.back().table_output; mismatch = false;
            try { validate_plan(wrong); } catch (const std::exception &) { mismatch = true; }
            require(mismatch,"nonterminal table output accepted");
            const auto job = root/(loss ? "table-fragment-loss" : "table-fragment");
            bool removed = false; std::string query;
            SchedulingHooks hooks;
            if (loss) hooks.reserve = [&](const SchedulingWorker &, const TaskIdentity &id) {
                if (id.stage_id == 3 && !removed) {
                    const auto producer = remote_task_key({id.query_id,2,0,0});
                    require(fs::remove(root/"worker"/("session-"+server.incarnation())/"tasks"/producer/"output"/
                        output_file_name(TaskOperation::LocalPlan,6,0)),"cannot remove table input");
                    removed = true;
                }
                return true;
            };
            {
                cspark::test::RegisteredCoordinator coordinator(job,{server.endpoint()},{},hooks); query = coordinator.query_id();
                const auto selected = coordinator.execute_table(writing);
                require(selected.size() == writing.stages.back().tasks.size(),"table handoff lost partition tasks");
                std::string files = "[";
                for (const auto &result : selected) {
                    require(result.operation == TaskOperation::LocalPlan && result.table_output && result.outputs.size() == 1,
                        "typed table handoff lost output purpose");
                    const auto &file = result.outputs[0];
                    require(db.query("SELECT * FROM parquet_schema("+sql_string(file.path.string())+") WHERE "
                        "(name='target_key' AND field_id=501) OR (name='target_total' AND field_id=502)").rows == 2,
                        "table writer lost target field IDs");
                    if (files.size() > 1) files += ',';
                    files += sql_string(file.path.string());
                }
                files += ']';
                const auto actual = "SELECT target_key k,target_total total FROM read_parquet("+files+")";
                const auto expected = "SELECT l.k,SUM(l.v)::DECIMAL(38,0) total FROM read_parquet(["+
                    sql_string(a.string())+","+sql_string(b.string())+"]) l JOIN read_parquet("+sql_string(r.string())+") r ON l.k=r.k GROUP BY l.k";
                require(db.query("("+actual+" EXCEPT ALL "+expected+") UNION ALL ("+expected+" EXCEPT ALL "+actual+")").rows == 0,
                    "typed table output changed bag semantics");
                if (loss) {
                    bool repaired = false;
                    for (const auto &attempt : coordinator.attempts())
                        repaired |= attempt.identity.stage_id == 2 && attempt.identity.task_id == 0 && attempt.identity.attempt_id == 1;
                    require(removed && repaired,"table output did not repair its missing input");
                }
            }
            require(read_table_outputs(job/"table-output",target).size() == writing.stages.back().tasks.size(),
                "typed table manifest restore failed");
            require(fs::is_regular_file(job/"table-output/selected.txt"),"table handoff not published");
        }

        for (bool loss:{false,true}) {
            const auto job=root/(loss?"loss":"normal"); bool removed=false;
            SchedulingHooks hooks;
            if (loss) hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &id) {
                if(id.stage_id==2 && !removed) {
                    const auto key=remote_task_key({id.query_id,0,0,0});
                    const auto name=output_file_name(TaskOperation::LocalPlan,10,0);
                    require(fs::remove(root/"worker"/("session-"+server.incarnation())/"tasks"/key/"output"/name),"cannot remove typed shuffle output");
                    require(!fs::exists(job/"mirror"),"typed shuffle retained a Master mirror"); removed=true;
                }
                return true;
            };
            std::string query;
            {
                cspark::test::RegisteredCoordinator coordinator(job,{server.endpoint()},{},hooks); query=coordinator.query_id();
                equivalent(db,coordinator.execute(plan),a,b,r);
                if(loss) {
                    bool repaired=false;
                    for(const auto &attempt:coordinator.attempts()) repaired|=attempt.identity.stage_id==0 && attempt.identity.task_id==0 && attempt.identity.attempt_id==1;
                    require(removed && repaired,"typed producer was not recomputed from the saved task graph");
                }
            }
            const auto diagnostics=live_plan_diagnostics(job,query);
            require(diagnostics.plan.result_port==7 && fs::is_regular_file(job/"result.parquet"),"typed query lost ports or result");
        }
        auto graph=graph_fixture({a,b},r);
        auto automatic=compile_rdd_graph(graph);
        require(automatic.stages.size()==3,"Narrow Join/Aggregate must share a Stage");
        size_t fused=0,multiple=0;
        for(const auto &stage:automatic.stages) {
            bool join=false,aggregate=false,filter=false,project=false;
            for(const auto &node:stage.local_plan->nodes) {
                join|=node.kind==LocalNodeKind::InnerJoin;aggregate|=node.kind==LocalNodeKind::Aggregate;
                filter|=node.kind==LocalNodeKind::Filter;project|=node.kind==LocalNodeKind::Project;
            }
            fused+=join && aggregate;
            multiple+=stage.local_plan->outputs.size()==2 && filter && project;
        }
        require(fused==1 && multiple==1,"dependency-based fusion or multi-output planning missing");
        // Split the bucket containing the repeated matching key, rather than
        // accidentally exercising only an empty partition under this hash ABI.
        uint32_t hot_bucket=0,matched_buckets=0;
        for(uint32_t bucket=0;bucket<3;++bucket)
            if(db.query("SELECT 1 WHERE hash(1::BIGINT) % 3 = "+std::to_string(bucket)).rows) {
                hot_bucket=bucket;++matched_buckets;
            }
        require(matched_buckets==1,"fixture cannot locate the matching-key hash bucket");
        for(bool both_sides:{false,true}) {
            auto candidate_graph=graph;
            if(both_sides) {
                // Repeated physical files are distinct bag inputs and must not
                // be deduplicated when forming the Cartesian split pairing.
                candidate_graph.rdds[1].partitions={0,1};
                candidate_graph.rdds[1].source_partitions.push_back({1,{{r,{}}}});
            }
            // Preserve AQE coverage on the explicit pre-existing materialized
            // topology. Fixed-graph Stage planning no longer creates its cuts.
            auto candidate=fixture({a,b},r);
            candidate.stages[2].exchanges.clear();
            candidate.stages[3].tasks.clear();
            for(auto &task:candidate.stages[2].tasks) {
                task.output_ports={{6,OutputLayout::Single,1,0,0}};
                PlanTask consumer;consumer.id=task.id;consumer.inputs={{{},ProducerPartition{2,task.id,0,6}}};
                consumer.input_ports={{8,{0},PartitionReadKind::Narrow,0}};
                consumer.output_ports={{7,OutputLayout::Single,1,0,0}};candidate.stages[3].tasks.push_back(consumer);
            }
            if(both_sides) {auto duplicate=candidate.stages[1].tasks.front();duplicate.id=1;candidate.stages[1].tasks.push_back(duplicate);
                for(auto &task:candidate.stages[2].tasks) {
                    auto &port=task.input_ports[1];port.inputs.push_back(task.inputs.size());
                    task.inputs.push_back({{},ProducerPartition{1,1,task.id,10}});
                }
            }
            const auto join=std::find_if(candidate.stages.begin(),candidate.stages.end(),[](const auto &stage) {
                return std::any_of(stage.local_plan->nodes.begin(),stage.local_plan->nodes.end(),
                    [](const auto &node){return node.kind==LocalNodeKind::InnerJoin;});
            });
            require(join!=candidate.stages.end(),"missing independent Join Stage");
            MaterializationState selected(candidate,"split-aggregation",std::string(64,'a'));
            std::vector<Materialization> views;
            for(const auto &port:join->tasks.front().input_ports) {
                const auto id=join->tasks.front().inputs[port.inputs.front()].producer->stage_id;
                const auto parent=std::find_if(candidate.stages.begin(),candidate.stages.end(),[&](const auto &s){return s.id==id;});
                std::vector<ResultManifest> manifests;
                for(const auto &task:parent->tasks) {
                    ResultManifest manifest{{"split-aggregation",id,task.id,0},parent->operation,{}};
                    for(const auto &output:task.output_ports)for(uint32_t bucket=0;bucket<output.buckets;++bucket)
                        manifest.outputs.push_back({bucket,"/tmp/split-aggregation-"+std::to_string(id)+"-"+
                            std::to_string(task.id)+"-"+std::to_string(output.port)+"-"+std::to_string(bucket),
                            1,bucket==hot_bucket?100u:1u,output.port});
                    manifests.push_back(std::move(manifest));
                }
                views.push_back(selected.commit(id,manifests));
            }
            const auto split=split_skew_join_with_consumers(candidate,join->id,views[0],views[1],64);
            require(split.has_value(),"normal planned Join cannot split before aggregation");
            const auto original=std::find_if(candidate.stages.begin(),candidate.stages.end(),[&](const auto &s){return s.id==candidate.result_stage;});
            const auto revised=std::find_if(split->plan.stages.begin(),split->plan.stages.end(),[&](const auto &s){return s.id==candidate.result_stage;});
            require(encode_local_plan(*original->local_plan)==encode_local_plan(*revised->local_plan) &&
                original->tasks.size()==revised->tasks.size(),"skew split changed aggregate acceptance or task domain");
            require(revised->tasks[hot_bucket].inputs.size()==(both_sides?4u:2u) && revised->tasks[hot_bucket].input_ports[0].kind==PartitionReadKind::Narrow,
                "aggregate must gather all replacement Join tasks before grouping");
            const auto wire=encode_plan(split->plan,"split-aggregation");
            require(encode_plan(decode_plan(wire,"split-aggregation"),"split-aggregation")==wire,"split aggregation plan lost recovery layout");
            // Execute the rewritten graph as well as checking its shape: all
            // Join task outputs for one old bucket must enter one aggregation,
            // including duplicate keys, nullable values and unmatched rows.
            const auto job=root/(both_sides?"split-paired-aggregation":"split-aggregation");
            std::string query;
            {
                cspark::test::RegisteredCoordinator coordinator(job,{server.endpoint()});query=coordinator.query_id();
                equivalent(db,coordinator.execute(split->plan),a,b,r,both_sides);
            }
            const auto checkpoint=live_plan_diagnostics(job,query);
            require(encode_plan(checkpoint.plan,query)==encode_plan(split->plan,query),
                "persisted execution graph lost split Join or aggregate inputs");
            require(fs::is_regular_file(job/"result.parquet"),
                "split Join aggregation result is missing");
        }
        {
            cspark::test::RegisteredCoordinator coordinator(root/"automatic",{server.endpoint()});
            equivalent(db,coordinator.execute(automatic),a,b,r);
        }
        auto invalid=graph;invalid.operators[2].inputs[0].partition_map={{0,{0}},{1,{0}},{2,{2}}};
        bool rejected=false;try{compile_rdd_graph(invalid);}catch(const std::exception &){rejected=true;}
        require(rejected,"duplicate/missing Shuffle bucket mapping accepted");
        invalid=graph;invalid.operators[0].inputs[0].rdd_id=12;rejected=false;
        try{compile_rdd_graph(invalid);}catch(const std::exception &){rejected=true;}
        require(rejected,"cyclic Dataset/Operator graph accepted");
        invalid=graph;invalid.exchanges[1].buckets=5;
        invalid.operators[2].inputs[1].partition_map={{0,{0,3}},{1,{1,4}},{2,{2}}};rejected=false;
        try{compile_rdd_graph(invalid);}catch(const std::exception &){rejected=true;}
        require(rejected,"incompatible Join layouts accepted despite individually complete coverage");
        auto broadcast=graph;broadcast.exchanges[1]={21,20,ExchangeKind::Broadcast,1,0};
        broadcast.operators[2].inputs[1].kind=DependencyKind::Broadcast;
        {
            const auto broadcast_plan=compile_rdd_graph(broadcast);
            require(broadcast_plan.stages.size()==3,"Broadcast preparation introduced a non-Exchange Stage");
            cspark::test::RegisteredCoordinator coordinator(root/"automatic-broadcast",{server.endpoint()});
            equivalent(db,coordinator.execute(broadcast_plan),a,b,r);
        }
        // Non-one-to-one NarrowDependency maps three parent partitions into one
        // consumer without joining rows from different parent Join partitions.
        auto combined=graph;
        combined.rdds.back().partitions={7};
        combined.operators.back().inputs[0].partition_map={{7,{0,1,2}}};
        auto coalesced=compile_rdd_graph(combined);
        require(coalesced.stages.size()==3,"Narrow grouping unexpectedly created a Stage");
        const auto grouped_wire=encode_plan(coalesced,"grouped-rdd");
        require(grouped_wire.find("CSPARK_EXECUTION_PLAN 9")==0 &&
            encode_plan(decode_plan(grouped_wire,"grouped-rdd"),"grouped-rdd")==grouped_wire,"dependency read groups lost in saved plan");
        auto missing_group=coalesced;
        auto &grouped_task=missing_group.stages.front().tasks.front();
        require(grouped_task.input_ports.size()>2,"fixture did not clone dependency inputs");
        grouped_task.input_ports.back().read_group.reset();
        bool incomplete_group=false;try{validate_plan(missing_group);}catch(const std::exception &){incomplete_group=true;}
        require(incomplete_group,"incomplete cloned dependency accepted");
        {
            cspark::test::RegisteredCoordinator coordinator(root/"coalesced-join",{server.endpoint()});
            equivalent(db,coordinator.execute(coalesced),a,b,r);
        }
        // Rowwise narrow chains can combine parent ranges directly, without
        // manufacturing one materialized Stage for every Dataset.
        auto rowwise=graph;
        rowwise.rdds.erase(rowwise.rdds.begin()+1); // right source
        rowwise.rdds.resize(3); // source, Filter, Project
        rowwise.rdds.back().partitions={7};
        rowwise.operators.resize(2);rowwise.operators.back().outputs.resize(1);
        rowwise.operators.back().local_plan.nodes.erase(rowwise.operators.back().local_plan.nodes.begin()+1); // count root
        rowwise.operators.back().local_plan.outputs.resize(1);
        rowwise.operators.back().inputs[0].partition_map={{7,{0,1}}};
        rowwise.exchanges.clear();rowwise.result_rdd=12;
        const auto pipelined=compile_rdd_graph(rowwise);
        require(pipelined.stages.size()==1 && pipelined.stages[0].tasks.size()==1 &&
            pipelined.stages[0].tasks[0].inputs.size()==2,"rowwise narrow mapping was unnecessarily materialized");
        {
            cspark::test::RegisteredCoordinator coordinator(root/"rowwise",{server.endpoint()});
            auto result=coordinator.execute(pipelined);
            require(db.query("SELECT * FROM read_parquet("+sql_string(result.string())+")").rows==7,"coalesced narrow rows lost");
        }
        auto ranged=graph;
        ranged.rdds.resize(3); // sources A/B and filtered A
        RDD united;united.id=50;united.schema=ranged.rdds[0].schema;united.partitions={0,1,2};
        ranged.rdds.push_back(united);ranged.operators.resize(1);ranged.exchanges.clear();ranged.result_rdd=50;
        RDDOperator un;un.id=8;un.local_plan.inputs={{1,united.schema},{2,united.schema}};
        LocalPlanNode ul;ul.id=0;ul.input_port=1;ul.schema=united.schema;
        auto ur=ul;ur.id=1;ur.input_port=2;
        LocalPlanNode root_union;root_union.id=2;root_union.kind=LocalNodeKind::UnionAll;root_union.children={0,1};root_union.schema=united.schema;
        un.local_plan.nodes={ul,ur,root_union};un.local_plan.outputs={{0,2,true}};
        un.inputs={{11,DependencyKind::Narrow,1,{{0,{0}},{1,{1}},{2,{}}},0},
            {20,DependencyKind::Narrow,2,{{0,{}},{1,{}},{2,{0}}},0}};un.outputs={{0,50}};
        ranged.operators.push_back(un);
        auto range_plan=compile_rdd_graph(ranged);
        require(range_plan.stages.size()==1 && range_plan.stages[0].tasks.size()==3,"RangeDependency-style Union was not pipelined");
        {
            cspark::test::RegisteredCoordinator coordinator(root/"narrow-union",{server.endpoint()});
            auto result=coordinator.execute(range_plan);
            require(db.query("SELECT * FROM read_parquet("+sql_string(result.string())+")").rows==11,"range mapping lost UnionAll inputs");
        }
        std::cout<<"PASS typed Stage DAG, independent 3/5 bucket Exchanges, multi-port outputs, Join/aggregate, live loss handling and memory state\n";
    } catch(const std::exception &e) {std::cerr<<e.what()<<" root="<<root<<'\n';return 1;}
    fs::remove_all(root);
}
