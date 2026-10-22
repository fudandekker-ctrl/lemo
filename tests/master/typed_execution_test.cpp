#include "cspark/master/coordinator.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/master/stage_statistics.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/executor/executor.hpp"
#include <algorithm>
#include <filesystem>
#include <functional>
#include <iostream>
#include <unistd.h>

namespace {
using namespace cspark;
namespace fs = std::filesystem;
void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
Expression column(uint32_t input, const ColumnField &field) {
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,field.type,field.nullable,input,field.id,{},field.name,0,{}});
}
PlanStage typed(uint32_t id, LocalPlan local) {
    PlanStage stage; stage.id = id; stage.operation = TaskOperation::LocalPlan;
    stage.input_schema.clear(); stage.output_schema.clear(); stage.local_plan = std::move(local); return stage;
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
void equivalent(DuckDBExecutor &db,const fs::path &result,const fs::path &a,const fs::path &b,const fs::path &right) {
    const auto reference="SELECT l.k, SUM(l.v)::DECIMAL(38,0) total FROM read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"]) l JOIN read_parquet("+sql_string(right.string())+") r ON l.k=r.k GROUP BY l.k";
    const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
    require(db.query("("+reference+" EXCEPT ALL "+actual+") UNION ALL ("+actual+" EXCEPT ALL "+reference+")").rows==0,"distributed typed bag result differs from DuckDB");
}
}
int main() {
    const auto root=fs::temp_directory_path()/("cspark-typed-execution-"+std::to_string(getpid()));
    try {
        fs::create_directories(root);
        DuckDBExecutor db((root/"fixture").string());
        const auto a=root/"a.parquet",b=root/"b.parquet",r=root/"r.parquet";
        db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,10),(1,20),(NULL,30),(2,NULL)) t(k,v)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
        db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,40),(2,50),(3,60)) t(k,v)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
        db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,1),(1,2),(2,3),(NULL,4)) t(k,v)) TO "+sql_string(r.string())+" (FORMAT PARQUET)");
        const auto plan=fixture({a,b},r); require(validate_plan(plan)==std::vector<uint32_t>({0,1,2,3}),"typed Stage order");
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
        WorkerServer server({"127.0.0.1",0},"127.0.0.1",root/"worker"); server.start();
        for (bool loss:{false,true}) {
            const auto job=root/(loss?"loss":"normal"); bool removed=false;
            SchedulingHooks hooks;
            if (loss) hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &id) {
                if(id.stage_id==2 && !removed) {
                    const auto key=remote_task_key({id.query_id,0,0,0});
                    const auto name=output_file_name(TaskOperation::LocalPlan,10,0);
                    require(fs::remove(root/"worker"/("session-"+server.incarnation())/"tasks"/key/"output"/name),"cannot remove typed shuffle output");
                    require(fs::remove(job/"mirror"/key/name),"cannot remove typed mirror"); removed=true;
                }
                return true;
            };
            std::string query;
            {
                NetworkCoordinator coordinator(job,{server.endpoint()},{},hooks); query=coordinator.query_id();
                equivalent(db,coordinator.execute(plan),a,b,r);
                if(loss) {
                    bool repaired=false;
                    for(const auto &attempt:coordinator.attempts()) repaired|=attempt.identity.stage_id==0 && attempt.identity.task_id==0 && attempt.identity.attempt_id==1;
                    require(removed && repaired,"typed producer was not recomputed from the saved task graph");
                }
            }
            auto checkpoint=load_coordinator_checkpoint(job,query);
            require(checkpoint.plan.result_port==7 && !checkpoint.input_attempts.empty(),"typed Coordinator recovery lost ports/lineage");
            auto publication=check_query_publication(job,checkpoint);
            require(publication.artifact.has_value(),"typed query publication not recoverable");
        }
        std::cout<<"PASS typed Stage DAG, independent 3/5 bucket Exchanges, multi-port outputs, Join/aggregate, loss repair and recovery\n";
    } catch(const std::exception &e) {std::cerr<<e.what()<<" root="<<root<<'\n';return 1;}
    fs::remove_all(root);
}
