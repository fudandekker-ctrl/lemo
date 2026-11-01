#include "../registered_cluster_fixture.hpp"
#include "../native_task_fragment_fixture.hpp"
#include "cspark/native_planning/adaptive.hpp"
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
    scan.nodes={input}; scan.outputs={{10,1,true}};
    auto a=typed(0,scan); a.exchanges={{20,10,ExchangeKind::Hash,3,17}};
    for (size_t i=0;i<left.size();++i) {
        PlanTask task; task.id=i; task.inputs={{left[i],{}}};
        task.input_ports={{4,{0},PartitionReadKind::Source,0}};
        task.output_ports={{10,OutputLayout::Hash,3,0,17}};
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
// Bind each computation independently; keep the original four-Stage 3/5-bucket
// work definition instead of letting the distributed compiler choose a topology.
ExecutionPlan native_fixture(const std::vector<fs::path> &left, const fs::path &right) {
    require(!left.empty(),"native fixture requires left inputs");
    const Schema source_schema{{17,"k",{},true},{18,"v",{},true}};
    const Schema joined_schema{{101,"k",{},true},{102,"v",{},true}};
    const TableDefinition source(left,source_schema);
    auto scan_query=test::scan_query_fixture("native_scan",source);
    scan_query.native_blocks.front().output_schema=source_schema;
    PlanStage a;a.id=0;a.native_fragment=test::fixed_task_fragment(scan_query,{{"native_scan",source}});
    require(a.native_fragment->partitioning.scope==NativePartitionScope::RowLocal,"native scan lost RowLocal proof");
    a.exchanges={{20,0,ExchangeKind::Hash,3,17}};
    for(const auto &file:left) {
        PlanTask task;task.id=a.tasks.size();task.inputs={{file,{}}};
        task.input_ports={{a.native_fragment->sources.at(0).port,{0},PartitionReadKind::Source,0}};
        task.output_ports={{0,OutputLayout::Hash,3,0,17}};a.tasks.push_back(std::move(task));
    }
    auto b=a;b.id=1;b.exchanges={{21,0,ExchangeKind::Hash,3,17}};
    b.tasks.resize(1);b.tasks[0].inputs={{right,{}}};
    const TableCatalog join_sources{{"native_left",source},{"native_right",TableDefinition({right},source_schema)}};
    auto join_query=test::join_query_fixture(join_sources,"native_left","native_right");
    test::query_outputs(join_query,{{"k",test::query_column(join_query,1,"k")},{"v",test::query_column(join_query,1,"v")}});
    join_query.native_blocks.front().output_schema=joined_schema;
    PlanStage c;c.id=2;c.native_fragment=test::fixed_task_fragment(join_query,join_sources);
    require(c.native_fragment->partitioning.scope==NativePartitionScope::HashJoin &&
        c.native_fragment->partitioning.keys.size()==2,"native Join lacks HashJoin proof");
    c.exchanges={{22,0,ExchangeKind::Hash,5,101}};
    for(uint32_t bucket=0;bucket<3;++bucket) {
        PlanTask task;task.id=bucket;
        for(const auto &input:c.native_fragment->sources) {
            require(input.identity=="native_left" || input.identity=="native_right","unknown native Join source");
            const auto &parent=input.identity=="native_left"?a:b;
            PlanInputPort port{input.port,{},PartitionReadKind::Shuffle,parent.id==0?20u:21u};
            for(const auto &producer:parent.tasks) {
                port.inputs.push_back(task.inputs.size());task.inputs.push_back({{},ProducerPartition{parent.id,producer.id,bucket,0}});
            }
            task.input_ports.push_back(std::move(port));
        }
        task.output_ports={{0,OutputLayout::Hash,5,0,101}};c.tasks.push_back(std::move(task));
    }
    const TableDefinition joined(left,joined_schema);
    auto aggregate_query=test::scan_query_fixture("native_joined",joined);
    auto &block=aggregate_query.native_blocks.front();block.aggregation=true;
    const auto key=test::query_column(aggregate_query,1,"k");block.groups={key};
    const DataType decimal{TypeKind::Decimal,38,0};
    block.aggregates={{"sum",decimal,{test::query_column(aggregate_query,1,"v")}}};
    BoundExpression checked{ExpressionKind::Cast,decimal,true};checked.children={test::aggregate_reference(decimal,1)};
    test::query_outputs(aggregate_query,{{"k",key},{"total",std::make_shared<const BoundExpression>(checked)}});
    block.output_schema={{101,"k",{},true},{201,"total",decimal,true}};
    PlanStage d;d.id=3;d.native_fragment=test::fixed_task_fragment(aggregate_query,{{"native_joined",joined}});
    require(d.native_fragment->partitioning.scope==NativePartitionScope::HashAggregate &&
        d.native_fragment->partitioning.keys.size()==1,"native SUM lacks HashAggregate proof");
    for(uint32_t bucket=0;bucket<5;++bucket) {
        PlanTask task;task.id=bucket;
        PlanInputPort port{d.native_fragment->sources.at(0).port,{},PartitionReadKind::Shuffle,22};
        for(const auto &producer:c.tasks) {
            port.inputs.push_back(task.inputs.size());task.inputs.push_back({{},ProducerPartition{2,producer.id,bucket,0}});
        }
        task.input_ports={port};task.output_ports={{0,OutputLayout::Single,1,0,0}};d.tasks.push_back(std::move(task));
    }
    ExecutionPlan plan;plan.partition_count=1;plan.partition_rule=PartitionRule::DuckDBHash;
    plan.stages={a,b,c,d};plan.result_stage=3;plan.result_port=0;
    require(validate_plan(plan)==std::vector<uint32_t>({0,1,2,3}),"native fixture changed Stage order");
    return plan;
}
void equivalent(DuckDBExecutor &db,const fs::path &result,const fs::path &a,const fs::path &b,const fs::path &right,bool duplicate_right=false) {
    const auto right_input=duplicate_right?"["+sql_string(right.string())+","+sql_string(right.string())+"]":sql_string(right.string());
    const auto reference="SELECT l.k, SUM(l.v)::DECIMAL(38,0) total FROM read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"]) l JOIN read_parquet("+right_input+") r ON l.k=r.k GROUP BY l.k";
    const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
    require(db.query("("+reference+" EXCEPT ALL "+actual+") UNION ALL ("+actual+" EXCEPT ALL "+reference+")").rows==0,"distributed typed bag result differs from DuckDB");
}

// Fixed runtime fixture: two ports read disjoint pieces of one selected Exchange.
// This describes one test topology and performs no planning or optimization.
ExecutionPlan diamond_plan(const fs::path &a,const fs::path &b) {
    const Schema schema{{17,"k",{},true},{18,"v",{},true}};
    const TableDefinition source({a,b},schema);
    auto query=test::scan_query_fixture("diamond_source",source);query.native_blocks[0].output_schema=schema;
    PlanStage producer;producer.id=0;producer.native_fragment=test::fixed_task_fragment(query,{{"diamond_source",source}});
    require(producer.native_fragment->partitioning.scope==NativePartitionScope::RowLocal && producer.native_fragment->sources[0].port==1,
        "diamond producer lost scan proof or mapped input port");
    producer.exchanges={{20,0,ExchangeKind::Hash,3,17}};
    for(const auto &file:{a,b}) {
        PlanTask task;task.id=producer.tasks.size();task.inputs={{file,{}}};
        task.input_ports={{1,{0},PartitionReadKind::Source,0}};
        task.output_ports={{0,OutputLayout::Hash,3,0,17}};
        producer.tasks.push_back(task);
    }
    PlanStage consumer;consumer.id=1;
    consumer.native_fragment=test::fixed_task_fragment(test::diamond_query_fixture(source),{{"diamond_left",source},{"diamond_right",source}});
    require(consumer.native_fragment->partitioning.scope==NativePartitionScope::GroupedUnionLocal &&
        consumer.native_fragment->sources.size()==2 && consumer.native_fragment->sources[0].port==1 && consumer.native_fragment->sources[1].port==2,
        "diamond normalization or mapped source ports were not proved");
    for(uint32_t bucket=0;bucket<3;++bucket) {
        PlanTask task;task.id=bucket;
        for(uint32_t port=0;port<2;++port) {
            PlanInputPort read{port+1,{},PartitionReadKind::Shuffle,20};read.read_group=0;
            read.inputs.push_back(task.inputs.size());task.inputs.push_back({{},ProducerPartition{0,port,bucket,0}});
            task.input_ports.push_back(read);
        }
        task.output_ports={{0,OutputLayout::Single,1,0,0}};consumer.tasks.push_back(task);
    }
    ExecutionPlan plan;plan.stages={producer,consumer};plan.result_stage=1;plan.result_port=0;validate_plan(plan);return plan;
}
void diamond_execution(DuckDBExecutor &db,const fs::path &root,WorkerServer &server,
    const fs::path &a,const fs::path &b) {
    const auto diamond=diamond_plan(a,b);
    auto missing_group=diamond;missing_group.stages.back().tasks.front().input_ports.back().read_group.reset();
    bool rejected=false;try{validate_plan(missing_group);}catch(const std::exception &){rejected=true;}
    require(rejected,"incomplete cloned dependency accepted");
    require(diamond.stages[0].tasks.size()==2 && diamond.stages[1].tasks.size()==3 && diamond.stages[0].exchanges[0].buckets==3,
        "diamond changed Task count or three-bucket Exchange");
    for(unsigned fault=0;fault<8;++fault) {
        auto bad=diamond;auto &task=bad.stages[1].tasks[0];
        if(fault==0)task.input_ports[1].read_group=1;
        if(fault==1)task.input_ports[1].inputs.clear();
        if(fault==2)task.inputs[1].producer->task_id=0;
        if(fault==3)task.inputs[1].producer->partition=1;
        if(fault==4)task.input_ports[1].exchange=21;
        if(fault==5)task.input_ports[1].kind=PartitionReadKind::Gather;
        if(fault==6)task.input_ports.pop_back();
        if(fault==7)bad.stages[1].tasks[1].inputs=task.inputs;
        bool refused=false;try{validate_plan(bad);}catch(const std::exception &){refused=true;}
        require(refused,"diamond admitted mixed/incomplete/repeated grouped input");
    }
    const auto shared=std::find_if(diamond.stages.begin(),diamond.stages.end(),[](const auto &s){return s.id==0;});
    require(shared!=diamond.stages.end() && shared->tasks.size()==2,"diamond lost shared producer partitions");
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
            const Schema schema{{1,"v",{},false}};
            const TableDefinition source({root/"coverage-0.parquet",root/"coverage-1.parquet"},schema);
            auto query=test::scan_query_fixture("coverage_input",source);query.native_blocks.front().output_schema=schema;
            PlanStage producer;producer.id=0;producer.native_fragment=test::fixed_task_fragment(query,{{"coverage_input",source}});
            require(producer.native_fragment->partitioning.scope==NativePartitionScope::RowLocal,"coverage producer lost RowLocal proof");
            const auto source_port=producer.native_fragment->sources.at(0).port;
            for(uint32_t i=0;i<2;++i){PlanTask task;task.id=i;task.inputs={{{root/("coverage-"+std::to_string(i)+".parquet")},{}}};task.input_ports={{source_port,{0},PartitionReadKind::Source,0}};task.output_ports={{0,OutputLayout::Single,1,0,0}};producer.tasks.push_back(task);}
            NativeQueryWindow count;count.function="count_star";count.type={};count.end=NativeWindowBoundary::UnboundedFollowing;
            query.native_blocks.front().windows={count};
            BoundExpression reference{ExpressionKind::Scalar,{},false};reference.name="__cspark_native_window";reference.integer=1;
            query.native_blocks.front().projections.push_back({"n",std::make_shared<const BoundExpression>(reference)});
            query.native_blocks.front().output_schema.push_back({2,"n",{},false});
            PlanStage consumer;consumer.id=1;consumer.native_fragment=test::fixed_task_fragment(query,{{"coverage_input",source}});
            require(consumer.native_fragment->partitioning.scope==NativePartitionScope::Single,"coverage window lost complete-input proof");
            PlanTask task;task.inputs={{{},ProducerPartition{0,0,0,0}},{{},ProducerPartition{0,1,0,0}}};
            task.input_ports={{consumer.native_fragment->sources.at(0).port,{0,1},PartitionReadKind::Narrow,0}};
            task.output_ports={{0,OutputLayout::Single,1,0,0}};consumer.tasks={task};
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
        {
            auto deep=*plan.stages[1].local_plan;
            const auto schema=deep.inputs.front().schema;uint32_t previous=deep.nodes.front().id;
            for(uint32_t level=2;level<=65;++level) {
                LocalPlanNode project;project.id=level;project.kind=LocalNodeKind::Project;project.children={previous};project.schema=schema;
                for(const auto &field:schema)project.expressions.push_back(column(0,field));
                deep.nodes.push_back(project);previous=level;
            }
            LocalPlanNode united;united.id=66;united.kind=LocalNodeKind::UnionAll;united.children={previous,previous};united.schema=schema;
            deep.nodes.push_back(united);deep.outputs={{0,66,true}};std::reverse(deep.nodes.begin(),deep.nodes.end());
            auto stage=typed(0,deep);
            for(const auto &file:{a,b}) {PlanTask task;task.id=stage.tasks.size();task.inputs={{file,{}}};task.input_ports={{4,{0},PartitionReadKind::Source,0}};task.output_ports={{0,OutputLayout::Single,1,0,0}};stage.tasks.push_back(task);}
            ExecutionPlan repeated;repeated.stages={stage};repeated.result_stage=0;repeated.result_port=0;validate_plan(repeated);
            const auto wire=encode_plan(repeated,"deep");const auto restored=decode_plan(wire,"deep");
            require(encode_plan(restored,"deep")==wire && restored.stages[0].local_plan->nodes.size()==66,"deep DAG roundtrip changed repeated child identity");
        }
        const auto encoded=encode_plan(plan,"roundtrip");
        require(encoded.find("CSPARK_EXECUTION_PLAN 3")==0 && encode_plan(decode_plan(encoded,"roundtrip"),"roundtrip")==encoded,"plan v3 roundtrip");
        // Saved plans retain the historical slot, but it cannot authorize master-side SQL.
        const std::string identity_sql = "\"SELECT * FROM input\"";
        const auto result_sql_offset = encoded.find(identity_sql);
        require(result_sql_offset != std::string::npos, "missing reserved result SQL slot");
        for (const auto replacement : {"\"SELECT count(*) FROM input\"", "\"\"", "\"SELECT * FROM input \""}) {
            auto invalid = encoded;
            invalid.replace(result_sql_offset, identity_sql.size(), replacement);
            bool failed = false;
            try { decode_plan(invalid, "roundtrip"); } catch (const std::exception &) { failed = true; }
            require(failed, "retired result SQL accepted");
        }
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

        const auto native_plan=native_fixture({a,b},r);
        for (bool loss:{false,true}) {
            const auto job=root/(loss?"loss":"normal"); bool removed=false;
            SchedulingHooks hooks;
            if (loss) hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &id) {
                if(id.stage_id==2 && !removed) {
                    const auto key=remote_task_key({id.query_id,0,0,0});
                    const auto name=output_file_name(TaskOperation::LocalPlan,native_plan.stages[0].tasks[0].output_ports[0].port,0);
                    require(fs::remove(root/"worker"/("session-"+server.incarnation())/"tasks"/key/"output"/name),"cannot remove typed shuffle output");
                    require(!fs::exists(job/"mirror"),"typed shuffle retained a Master mirror"); removed=true;
                }
                return true;
            };
            std::string query;
            {
                cspark::test::RegisteredCoordinator coordinator(job,{server.endpoint()},{},hooks); query=coordinator.query_id();
                equivalent(db,coordinator.execute(native_plan),a,b,r);
                if(loss) {
                    bool repaired=false;
                    for(const auto &attempt:coordinator.attempts()) repaired|=attempt.identity.stage_id==0 && attempt.identity.task_id==0 && attempt.identity.attempt_id==1;
                    require(removed && repaired,"typed producer was not recomputed from the saved task graph");
                }
            }
            const auto diagnostics=live_plan_diagnostics(job,query);
            require(diagnostics.plan.result_port==native_plan.result_port && fs::is_regular_file(job/"result.parquet"),"typed query lost ports or result");
        }
        // Split the bucket containing the repeated matching key, rather than
        // accidentally exercising only an empty partition under this hash ABI.
        uint32_t hot_bucket=0,matched_buckets=0;
        for(uint32_t bucket=0;bucket<3;++bucket)
            if(db.query("SELECT 1 WHERE hash(1::BIGINT) % 3 = "+std::to_string(bucket)).rows) {
                hot_bucket=bucket;++matched_buckets;
            }
        require(matched_buckets==1,"fixture cannot locate the matching-key hash bucket");
        for(bool both_sides:{false,true}) {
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
            auto broadcast=native_plan;
            auto &join=*broadcast.stages[2].native_fragment;
            const auto proof=inspect_native_adaptive_join(join);
            require(proof.has_value(),"fixed Broadcast lacks a native Join proof");
            const auto source_identity=[&](uint32_t port) {
                const auto found=std::find_if(join.sources.begin(),join.sources.end(),[&](const auto &source){return source.port==port;});
                require(found!=join.sources.end(),"Broadcast proof references an unknown source");
                return found->identity;
            };
            require(source_identity(proof->build_port)=="native_right" &&
                source_identity(proof->probe_port)=="native_left","Broadcast proof changed build/probe identities");
            join=proof->broadcast_fragment;
            broadcast.stages[1].exchanges={{21,0,ExchangeKind::Broadcast,1,0}};
            broadcast.stages[1].tasks[0].output_ports={{0,OutputLayout::Single,1,0,0}};
            for(auto &task:broadcast.stages[2].tasks) {
                for(auto &port:task.input_ports) {
                    const bool build=port.port==proof->build_port;
                    require(build || port.port==proof->probe_port,"Broadcast Task has an unknown source port");
                    require(port.kind==PartitionReadKind::Shuffle && port.exchange==(build?21u:20u),
                        "Broadcast Task changed its original Exchange");
                    for(auto index:port.inputs) {
                        auto &input=task.inputs.at(index);
                        require(input.producer && input.producer->stage_id==(build?1u:0u),
                            "Broadcast Task changed its source Stage");
                        if(build)input.producer->partition=0;
                    }
                    if(build)port.kind=PartitionReadKind::Broadcast;
                }
            }
            validate_plan(broadcast);
            cspark::test::RegisteredCoordinator coordinator(root/"fixed-broadcast",{server.endpoint()});
            equivalent(db,coordinator.execute(broadcast),a,b,r);
        }
        {
            const Schema schema{{17,"k",{},true},{18,"v",{},true}};
            const TableDefinition source({a,b},schema);
            auto row_query=test::scan_query_fixture("rowwise_input",source);
            const auto key=test::query_column(row_query,1,"k");
            row_query.native_blocks.front().filter=boolean_expression(ExpressionKind::Or,{
                null_test_expression(key,false),comparison_expression(">=",key,integer_expression(0))});
            PlanStage stage;stage.id=0;
            stage.native_fragment=test::fixed_task_fragment(row_query,{{"rowwise_input",source}});
            PlanTask task;task.id=7;task.inputs={{a,{}},{b,{}}};
            task.input_ports={{stage.native_fragment->sources.at(0).port,{0,1},PartitionReadKind::Source,0}};
            task.output_ports={{0,OutputLayout::Single,1,0,0}};stage.tasks={task};
            ExecutionPlan rowwise;rowwise.stages={stage};rowwise.result_stage=0;rowwise.result_port=0;validate_plan(rowwise);
            cspark::test::RegisteredCoordinator coordinator(root/"rowwise",{server.endpoint()});
            const auto result=coordinator.execute(rowwise);
            require(db.query("SELECT * FROM read_parquet("+sql_string(result.string())+")").rows==7,"multi-file rowwise input lost rows");
            auto united=test::scan_query_fixture("union_left",source);united.native_blocks.front().output_schema=schema;
            united.relational->relations.push_back({2,"union_right","s",TableDefinition({},schema)});
            auto right_block=united.native_blocks.front();right_block.inputs.front().source=2;
            NativeQueryBlock combined;combined.kind=NativeQueryKind::UnionAll;combined.left=1;combined.right=2;combined.output_schema=schema;
            united.native_blocks.push_back(std::move(right_block));united.native_blocks.push_back(std::move(combined));united.native_root=3;
            PlanStage union_stage;union_stage.id=0;
            union_stage.native_fragment=test::fixed_task_fragment(united,{{"union_left",source},{"union_right",TableDefinition({r},schema)}});
            require(union_stage.native_fragment->partitioning.scope==NativePartitionScope::UnionLocal &&
                union_stage.native_fragment->sources.size()==2 && union_stage.native_fragment->sources[0].port==1 &&
                union_stage.native_fragment->sources[1].port==2,"Union changed independent source ports or proof");
            for(uint32_t i=0;i<3;++i) {
                PlanTask read;read.id=i;
                read.inputs={i<2?PlanInput{i==0?a:b,{}}:PlanInput{{},{},{},true},i==2?PlanInput{r,{}}:PlanInput{{},{},{},true}};
                read.input_ports={{1,{0},PartitionReadKind::Source,0},{2,{1},PartitionReadKind::Source,0}};
                read.output_ports={{0,OutputLayout::Single,1,0,0}};union_stage.tasks.push_back(read);
            }
            ExecutionPlan union_plan;union_plan.stages={union_stage};union_plan.result_stage=0;union_plan.result_port=0;validate_plan(union_plan);
            require(union_plan.stages[0].tasks.size()==3,"Union changed its three-Task work definition");
            for(unsigned fault=0;fault<3;++fault) {
                auto bad=union_plan;auto &reads=bad.stages[0].tasks[0].input_ports;
                if(fault==0)reads[0].kind=PartitionReadKind::Narrow;
                if(fault==1)reads[0].read_group=0;
                if(fault==2)reads.pop_back();
                bool rejected=false;try{validate_plan(bad);}catch(const std::exception &){rejected=true;}
                require(rejected,"Union local accepted dependency/grouped/missing source ports");
            }
            const auto union_wire=encode_plan(union_plan,"union-empty");
            require(encode_plan(decode_plan(union_wire,"union-empty"),"union-empty")==union_wire,"Union native roundtrip changed topology");
            cspark::test::RegisteredCoordinator unions(root/"union-empty-branches",{server.endpoint()});
            const auto union_result=unions.execute(union_plan);
            const auto expected="SELECT * FROM read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(r.string())+"])";
            const auto actual="SELECT * FROM read_parquet("+sql_string(union_result.string())+")";
            require(db.query("("+expected+" EXCEPT ALL "+actual+") UNION ALL ("+actual+" EXCEPT ALL "+expected+")").rows==0,"Union empty branches changed the complete input bag");
        }
        std::cout<<"PASS typed Stage DAG, independent 3/5 bucket Exchanges, complete bucket outputs, Join/aggregate, live loss handling and memory state\n";
    } catch(const std::exception &e) {std::cerr<<e.what()<<" root="<<root<<'\n';return 1;}
    fs::remove_all(root);
}
