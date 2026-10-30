#include "cspark/master/coordinator.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/master/relational_planning.hpp"
#include "../plan/relational_fixture.hpp"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/master/stage_statistics.hpp"
#include "cspark/master/optimizer_feedback.hpp"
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

void anti_join_reassociation_execution(DuckDBExecutor &db,const fs::path &root,WorkerServer &server) {
    const auto sales=root/"anti-reassoc-sales.parquet",returns=root/"anti-reassoc-returns.parquet",books=root/"anti-reassoc-books.parquet";
    db.query("COPY (SELECT CAST(k AS BIGINT) k,CAST(v AS BIGINT) amount FROM (VALUES (1,10),(1,20),(2,30),(3,40),(NULL,50),(4,60)) t(k,v)) TO "+sql_string(sales.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT CAST(k AS BIGINT) k,CAST(v AS BIGINT) refund FROM (VALUES (1,2),(1,3),(2,4),(NULL,9),(6,9)) t(k,v)) TO "+sql_string(returns.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT CAST(k AS BIGINT) k,CAST(v AS VARCHAR) category FROM (VALUES (1,'Books'),(1,'Books'),(2,'Games'),(3,'Books'),(NULL,'Books'),(7,'Books')) t(k,v)) TO "+sql_string(books.string())+" (FORMAT PARQUET)");
    const std::array<fs::path,3> files{{sales,returns,books}};std::array<fs::path,3> empty;
    for(size_t i=0;i<3;++i){empty[i]=root/("anti-reassoc-empty-"+std::to_string(i)+".parquet");db.query("COPY (SELECT * FROM read_parquet("+sql_string(files[i].string())+") WHERE false) TO "+sql_string(empty[i].string())+" (FORMAT PARQUET)");}
    for(bool mirrored:{false,true})for(bool null_safe:{false,true})for(unsigned scenario=0;scenario<4;++scenario)for(auto strategy:{JoinStrategy::Shuffle,JoinStrategy::Auto}) {
        const auto relation=relational_anti_reassociation_fixture(mirrored,null_safe);const auto original=encode_bound_plan(relation);
        auto inputs=files;if(scenario)inputs[scenario-1]=empty[scenario-1];TableCatalog tables;
        for(size_t i=0;i<3;++i)tables.emplace(relation.graph->sources[i].table,TableDefinition({inputs[i]},relation.graph->sources[i].definition.schema));
        tables.at("books").statistics=TableStatistics{6,1024};
        const auto compiled=compile_bound_graph(relation,tables,3,strategy);
        require(std::any_of(compiled.rewrites.begin(),compiled.rewrites.end(),[](const auto &r){return r.rule=="reassociate_left_anti_join";}),"Anti preserved-side reassociation was not applied");
        const std::string equal=null_safe?" IS NOT DISTINCT FROM ":"=";
        const auto expected="SELECT a.k,c.category,a.amount FROM read_parquet("+sql_string(inputs[0].string())+") a JOIN read_parquet("+sql_string(inputs[2].string())+") c ON a.k"+equal+"c.k WHERE c.category='Books' AND NOT EXISTS (SELECT 1 FROM read_parquet("+sql_string(inputs[1].string())+") b WHERE a.k"+equal+"b.k)";
        if(!scenario)require(db.query(expected).rows==1u,"Anti reassociation fixture lost surviving-row coverage");
        const auto label=std::to_string(mirrored)+std::to_string(null_safe)+std::to_string(scenario)+(strategy==JoinStrategy::Auto?"auto":"hash");
        NetworkCoordinator coordinator(root/("anti-reassoc-"+label),{server.endpoint()});
        const auto output=coordinator.execute(decode_plan(encode_plan(compiled.plan,"anti-reassoc"),"anti-reassoc"));
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        require(db.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,"LEFT reassociation changed duplicate/NULL/unmatched bag semantics");
        require(encode_bound_plan(relation)==original,"LEFT reassociation mutated input plan");
    }
    const auto checked=root/"anti-reassoc-checked.parquet";
    for(unsigned mode=0;mode<3;++mode) {
        if(fs::exists(checked))fs::remove(checked);
        db.query("COPY (SELECT k::BIGINT k,v::BIGINT amount FROM (VALUES (1,40000),(3,"+std::to_string(mode==1?40000:10)+")) t(k,v)) TO "+sql_string(checked.string())+" (FORMAT PARQUET)");
        auto relation=relational_anti_reassociation_fixture();auto &output=relation.graph->operators.nodes.back();
        output.expressions[2]=cast_expression(output.expressions[2],{TypeKind::SmallInt});output.schema[2].type={TypeKind::SmallInt};
        TableCatalog tables{{"sales",TableDefinition({checked},relation.graph->sources[0].definition.schema)},
            {"returns",TableDefinition({returns},relation.graph->sources[1].definition.schema)},
            {"books",TableDefinition({mode==2?empty[2]:books},relation.graph->sources[2].definition.schema)}};
        const auto compiled=compile_bound_graph(relation,tables,3,JoinStrategy::Shuffle);
        require(std::any_of(compiled.rewrites.begin(),compiled.rewrites.end(),[](const auto &r){return r.rule=="reassociate_left_anti_join";}),"checked Anti projection prevented reassociation");
        bool failed=false;try {
            NetworkCoordinator coordinator(root/("anti-reassoc-checked-"+std::to_string(mode)),{server.endpoint()});
            const auto result=coordinator.execute(compiled.plan);
            require(db.query("SELECT * FROM read_parquet("+sql_string(result.string())+")").rows==(mode==2?0u:1u),"checked Anti projection changed filtered rows");
        }catch(const std::exception &error){const std::string text=error.what();failed=text.find("range")!=std::string::npos || text.find("overflow")!=std::string::npos || text.find("Overflow")!=std::string::npos;if(!failed)throw;}
        require(failed==(mode==1),"Anti reassociation changed checked output demand");
    }
    std::cout<<"PASS Anti reassociation: duplicates, NULL-safe keys, empty inputs, mirrored Hash/Auto plans\n";
}

void left_join_reassociation_execution(DuckDBExecutor &db,const fs::path &root,WorkerServer &server) {
    const auto sales=root/"left-reassoc-sales.parquet",returns=root/"left-reassoc-returns.parquet",books=root/"left-reassoc-books.parquet";
    db.query("COPY (SELECT CAST(k AS BIGINT) k,CAST(v AS BIGINT) amount FROM (VALUES (1,10),(1,20),(2,30),(3,40),(NULL,50),(4,60)) t(k,v)) TO "+sql_string(sales.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT CAST(k AS BIGINT) k,CAST(v AS BIGINT) refund FROM (VALUES (1,2),(1,3),(2,4),(NULL,9),(6,9)) t(k,v)) TO "+sql_string(returns.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT CAST(k AS BIGINT) k,CAST(v AS VARCHAR) category FROM (VALUES (1,'Books'),(1,'Books'),(2,'Games'),(3,'Books'),(NULL,'Books'),(7,'Books')) t(k,v)) TO "+sql_string(books.string())+" (FORMAT PARQUET)");
    const std::array<fs::path,3> files{{sales,returns,books}};std::array<fs::path,3> empty;
    for(size_t i=0;i<3;++i){empty[i]=root/("left-reassoc-empty-"+std::to_string(i)+".parquet");db.query("COPY (SELECT * FROM read_parquet("+sql_string(files[i].string())+") WHERE false) TO "+sql_string(empty[i].string())+" (FORMAT PARQUET)");}
    for(bool mirrored:{false,true})for(bool null_safe:{false,true})for(unsigned scenario=0;scenario<4;++scenario)for(auto strategy:{JoinStrategy::Shuffle,JoinStrategy::Auto}) {
        const auto relation=relational_left_reassociation_fixture(mirrored,null_safe);const auto original=encode_bound_plan(relation);
        auto inputs=files;if(scenario)inputs[scenario-1]=empty[scenario-1];TableCatalog tables;
        for(size_t i=0;i<3;++i)tables.emplace(relation.graph->sources[i].table,TableDefinition({inputs[i]},relation.graph->sources[i].definition.schema));
        tables.at("books").statistics=TableStatistics{6,1024};
        const auto compiled=compile_bound_graph(relation,tables,3,strategy);
        require(std::any_of(compiled.rewrites.begin(),compiled.rewrites.end(),[](const auto &r){return r.rule=="reassociate_left_join";}),"LEFT preserved-side reassociation was not applied");
        const std::string equal=null_safe?" IS NOT DISTINCT FROM ":"=";
        const auto expected="SELECT a.k,b.refund,c.category,a.amount FROM (read_parquet("+sql_string(inputs[0].string())+") a LEFT JOIN read_parquet("+sql_string(inputs[1].string())+") b ON a.k"+equal+"b.k) JOIN read_parquet("+sql_string(inputs[2].string())+") c ON a.k"+equal+"c.k WHERE c.category='Books'";
        if(!scenario)require(db.query(expected).rows==(null_safe?10u:9u),"LEFT reassociation fixture lost duplicate/NULL coverage");
        const auto label=std::to_string(mirrored)+std::to_string(null_safe)+std::to_string(scenario)+(strategy==JoinStrategy::Auto?"auto":"hash");
        NetworkCoordinator coordinator(root/("left-reassoc-"+label),{server.endpoint()});
        const auto output=coordinator.execute(decode_plan(encode_plan(compiled.plan,"left-reassoc"),"left-reassoc"));
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        require(db.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,"LEFT reassociation changed duplicate/NULL/unmatched bag semantics");
        require(encode_bound_plan(relation)==original,"LEFT reassociation mutated input plan");
    }
    // Checked final projection stays after both Joins: a rejected sales row
    // must not raise, while the same value on a surviving row must still fail.
    const auto bad=root/"left-reassoc-checked.parquet",all_books=root/"left-reassoc-all-books.parquet";
    db.query("COPY (SELECT CAST(k AS BIGINT) k,CAST(v AS BIGINT) amount FROM (VALUES (1,10),(2,40000)) t(k,v)) TO "+sql_string(bad.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT CAST(k AS BIGINT) k,CAST('Books' AS VARCHAR) category FROM (VALUES (1),(2)) t(k)) TO "+sql_string(all_books.string())+" (FORMAT PARQUET)");
    for(unsigned mode=0;mode<3;++mode) {
        auto relation=relational_left_reassociation_fixture();auto &output=relation.graph->operators.nodes.back();
        output.expressions[3]=cast_expression(output.expressions[3],{TypeKind::SmallInt});output.schema[3].type={TypeKind::SmallInt};
        TableCatalog tables{{"sales",TableDefinition({bad},relation.graph->sources[0].definition.schema)},
            {"returns",TableDefinition({returns},relation.graph->sources[1].definition.schema)},
            {"books",TableDefinition({mode==0?books:mode==1?all_books:empty[2]},relation.graph->sources[2].definition.schema)}};
        const auto compiled=compile_bound_graph(relation,tables,3,JoinStrategy::Shuffle);
        require(std::any_of(compiled.rewrites.begin(),compiled.rewrites.end(),[](const auto &r){return r.rule=="reassociate_left_join";}),"checked final projection prevented safe LEFT reassociation");
        bool failed=false;try {
            NetworkCoordinator coordinator(root/("left-reassoc-checked-"+std::to_string(mode)),{server.endpoint()});
            const auto result=coordinator.execute(compiled.plan);
            require(db.query("SELECT * FROM read_parquet("+sql_string(result.string())+")").rows==(mode==0?4u:0u),"checked final projection changed filtered/empty rows");
        } catch(const std::exception &error) {
            const std::string text=error.what();failed=text.find("range")!=std::string::npos || text.find("overflow")!=std::string::npos || text.find("Overflow")!=std::string::npos;
            if(!failed)throw;
        }
        require(failed==(mode==1),"LEFT reassociation changed checked final projection demand");
    }
    std::cout<<"PASS LEFT preserved-side reassociation: mirrored inputs, NULL-safe keys, duplicates, unmatched rows, empty sources, Hash and Auto MapJoin\n";

}

void rbo_execution(DuckDBExecutor &db,const fs::path &root,WorkerServer &server) {
    left_join_reassociation_execution(db,root,server);
    const auto fixture=relational_rbo_fixture();
    std::array<fs::path,4> files;
    for(size_t i=0;i<files.size();++i) {
        files[i]=root/("rbo-"+std::to_string(i)+".parquet");
        db.query("COPY (SELECT k::BIGINT k,v::BIGINT v,999::BIGINT unused FROM (VALUES (1,10),(1,10),(2,NULL),(NULL,9),(3,-1)) t(k,v)) TO "+sql_string(files[i].string())+" (FORMAT PARQUET)");
    }
    const auto empty=root/"rbo-empty.parquet";
    db.query("COPY (SELECT * FROM read_parquet("+sql_string(files[2].string())+") WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
    for(unsigned scenario=0;scenario<3;++scenario) {
        auto bound=fixture;auto &g=bound.graph->operators;
        const auto output=g.nodes.back().schema;
        if(scenario==1) {
            g.version=26;
            std::function<Expression(const Expression &)> null_safe=[&](const Expression &e)->Expression {
                if(e->kind==ExpressionKind::Compare && e->name=="=")return scalar_expression("not",{scalar_expression("distinct_from",e->children)});
                auto copy=*e;copy.children.clear();for(const auto &child:e->children)copy.children.push_back(null_safe(child));
                if(e->kind==ExpressionKind::And || e->kind==ExpressionKind::Or)return boolean_expression(e->kind,copy.children);
                return std::make_shared<const BoundExpression>(copy);
            };
            for(auto &n:g.nodes)if(n.predicate)n.predicate=null_safe(*n.predicate);
        }
        LocalPlanNode filter;filter.id=8;filter.kind=LocalNodeKind::Filter;filter.children={7};filter.schema=output;
        filter.predicate=boolean_expression(ExpressionKind::And,{
            comparison_expression(">",column(0,output[1]),integer_expression(0)),
            boolean_expression(ExpressionKind::Or,{null_test_expression(column(0,output[2]),false),comparison_expression("<",column(0,output[2]),integer_expression(100))})});
        auto upper=filter;upper.id=9;upper.children={8};upper.predicate=null_test_expression(column(0,output[3]),true);
        LocalPlanNode project;project.id=10;project.kind=LocalNodeKind::Project;project.children={9};
        project.schema={output[0],output[3]};project.expressions={column(0,output[0]),column(0,output[3])};
        g.nodes.insert(g.nodes.end(),{filter,upper,project});g.outputs={{0,10,true}};
        const auto original=encode_bound_plan(bound);
        auto inputs=files;if(scenario==2)inputs[2]=empty;
        TableCatalog tables;for(size_t i=0;i<inputs.size();++i)tables.emplace(bound.graph->sources[i].table,TableDefinition({inputs[i]},bound.graph->sources[i].definition.schema));
        const auto equality=scenario==1?" IS NOT DISTINCT FROM ":"=";
        const auto expected="SELECT a.k,c.v FROM read_parquet("+sql_string(inputs[0].string())+") a,read_parquet("+sql_string(inputs[1].string())+") b,read_parquet("+sql_string(inputs[2].string())+") c,read_parquet("+sql_string(inputs[3].string())+") d WHERE a.k"+equality+"c.k AND b.k"+equality+"d.k AND c.k"+equality+"d.k AND a.v>0 AND (b.v IS NULL OR b.v<100) AND c.v IS NOT NULL";
        require(db.query(expected).rows==(scenario==2?0u:scenario==1?17u:16u),"RBO fixture lost duplicate/NULL/empty coverage");
        for(bool enabled:{false,true})for(auto strategy:{JoinStrategy::Shuffle,JoinStrategy::BroadcastRight}) {
            RelationalOptimizerOptions options;options.enabled=enabled;
            const auto compiled=compile_bound_graph(bound,tables,3,strategy,{},options);
            validate_relational_compilation(compiled);
            const auto saved=decode_plan(encode_plan(compiled.plan,"rbo-roundtrip"),"rbo-roundtrip");
            const auto job=root/("rbo-"+std::to_string(scenario)+(enabled?"-on":"-off")+(strategy==JoinStrategy::Shuffle?"-hash":"-broadcast"));
            NetworkCoordinator query(job,{server.endpoint()},{},{},{},make_optimizer_feedback_plan(compiled));
            const bool diagnostic_failure=scenario==0 && !enabled && strategy==JoinStrategy::Shuffle;
            if(diagnostic_failure)fs::create_directory(job/"optimizer-feedback.tmp");
            const auto result=query.execute(saved);
            std::ifstream feedback_file(job/"optimizer-feedback.txt");
            std::ostringstream feedback; feedback<<feedback_file.rdbuf();
            if(diagnostic_failure)require(!fs::exists(job/"optimizer-feedback.txt"),"failed diagnostic published a partial report");
            else {
                require(feedback.str().find("availability available")!=std::string::npos,"missing compiled optimizer feedback");
                require(feedback.str().find("complete-selected-stage-output")!=std::string::npos,"no complete runtime feedback boundary");
                require(feedback.str().find("actual_logical_bytes unknown not-collected")!=std::string::npos,"stored bytes masqueraded as logical payload");
                require(feedback.str().find(query.query_id())!=std::string::npos,"feedback query identity mismatch");
            }
            const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
            require(db.query("WITH expected AS MATERIALIZED ("+expected+"),actual AS MATERIALIZED ("+actual+") SELECT * FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences").rows==0,"RBO changed four-way Join bags/NULLs/filters");
            if(enabled) {
                for(const auto &stage:compiled.plan.stages)for(const auto &exchange:stage.exchanges) {
                    const auto fields=stage_output_schema(stage,exchange.port);
                    require(std::none_of(fields.begin(),fields.end(),[](const auto &f){return f.name=="unused";}),"RBO left an unused source column in Exchange output");
                }
                require(std::any_of(compiled.rewrites.begin(),compiled.rewrites.end(),[](const auto &r){return r.rule=="combine_filters";}),"RBO did not combine filters");
                require(std::any_of(compiled.rewrites.begin(),compiled.rewrites.end(),[](const auto &r){return r.rule=="push_join_predicates";}),"RBO did not push Join predicates");
                require(std::any_of(compiled.rewrites.begin(),compiled.rewrites.end(),[](const auto &r){return r.rule=="prune_join_input";}),"RBO did not narrow Exchange inputs");
            }
        }
        require(encode_bound_plan(bound)==original,"RBO mutated the source plan");
    }
    // Ordinary native output expressions are demanded only by retained rows.
    // Keep a paired consumed-error case rather than forcing materialization
    // merely to evaluate output that a rejecting filter makes irrelevant.
    for(bool enabled:{false,true})for(bool consumed:{false,true}) {
        auto guarded=fixture;auto &g=guarded.graph->operators;
        auto &join=g.nodes.back();join.expressions[1]=arithmetic_expression(ExpressionKind::Add,join.expressions[1],integer_expression(INT64_MAX));
        LocalPlanNode filter;filter.id=8;filter.kind=LocalNodeKind::Filter;filter.children={7};filter.schema=join.schema;
        filter.predicate=comparison_expression(consumed?">":"<",column(0,join.schema[0]),integer_expression(0));
        g.nodes.push_back(filter);g.outputs={{0,8,true}};
        TableCatalog tables;for(size_t i=0;i<files.size();++i)tables.emplace(guarded.graph->sources[i].table,TableDefinition({files[i]},guarded.graph->sources[i].definition.schema));
        RelationalOptimizerOptions options;options.enabled=enabled;
        const auto compiled=compile_bound_graph(guarded,tables,3,JoinStrategy::Shuffle,{},options);
        const auto job=root/(std::string(enabled?"rbo-error-on":"rbo-error-off")+(consumed?"-consumed":"-rejected"));
        NetworkCoordinator query(job,{server.endpoint()});
        bool failed=false;
        try {
            const auto output=query.execute(compiled.plan);
            require(!consumed,"RBO published a consumed failing Join expression");
            require(db.query("SELECT * FROM read_parquet("+sql_string(output.string())+")").rows==0,"rejecting Join filter retained a row");
        }catch(const std::exception &e) {
            const auto text=std::string(e.what());failed=text.find("Overflow")!=text.npos || text.find("overflow")!=text.npos;
            if(!failed)throw;
        }
        require(failed==consumed,"RBO changed ordinary Join expression consumption");
        if(consumed)require(!fs::exists(job/"result.parquet"),"failed consumed Join expression published a result");
    }
    std::cout<<"PASS RBO four-way Join: on/off, Shuffle/broadcast, duplicates, NULL-safe keys, empty input and saved plans\n";
}

void diamond_execution(DuckDBExecutor &db,const fs::path &root,WorkerServer &server,
    const fs::path &a,const fs::path &b) {
    const auto data=diamond_fixture(a,b);
    const auto local_rows=db.query(bind_local_output(data.operators.back().computation,{{0,{a.string(),b.string()},false},{1,{a.string(),b.string()},false}},0)).rows;
    require(local_rows==14,
        "multi-file local UnionAll lost an input");
    ScanPlanningOptions scan;scan.max_partition_bytes=1;
    const auto rdds=plan_rdds(data,3,scan);
    require(rdds.exchanges.size()==1 && rdds.operators[1].inputs[0].exchange==rdds.operators[2].inputs[0].exchange &&
        std::all_of(rdds.operators.back().inputs.begin(),rdds.operators.back().inputs.end(),
            [](const auto &input){return input.kind==DependencyKind::Narrow;}),
        "identical Dataset distribution requirements duplicated a shared Exchange");
    for(bool other_source:{false,true}) {
        auto distinct=data;
        if(other_source)distinct.operators[2].inputs[0].dataset_id=8;
        else distinct.operators[2].inputs[0].key_field=18;
        const auto separate=plan_rdds(distinct,3,scan);
        require(separate.exchanges.size()==(other_source?2u:3u) && separate.operators[1].inputs[0].exchange!=separate.operators[2].inputs[0].exchange,
            "different RDD output or Hash key shared an Exchange");
    }
    for(auto distribution:{DataDistribution::Gather,DataDistribution::Broadcast}) {
        auto repeated=data;
        for(size_t branch=1;branch<3;++branch) {
            repeated.operators[branch].inputs[0].distribution=distribution;
            repeated.operators[branch].inputs[0].key_field=0;
        }
        const auto shared_layout=plan_rdds(repeated,3,scan);
        require(shared_layout.exchanges.size()==3 && shared_layout.operators[1].inputs[0].exchange==shared_layout.operators[2].inputs[0].exchange,
            "identical non-Hash Exchange was not shared");
    }
    auto fused_data=data;
    for(auto &input:fused_data.operators.back().inputs) {input.distribution=DataDistribution::Preserve;input.key_field=0;}
    const auto fused_plan=compile_rdd_graph(plan_rdds(fused_data,3,scan));
    require(fused_plan.stages.size()==2,"narrow diamond branches introduced extra Stages");
    {
        NetworkCoordinator coordinator(root/"diamond-fused",{server.endpoint()});
        const auto result=coordinator.execute(fused_plan);
        require(db.query("SELECT * FROM read_parquet("+sql_string(result.string())+")").rows==11,
            "two reads of one Exchange in a fused Stage lost multiplicity");
    }
    const auto diamond=compile_rdd_graph(rdds);
    auto unsatisfied=data;unsatisfied.optimizations.hash_satisfaction=false;
    const auto baseline=compile_rdd_graph(plan_rdds(unsatisfied,3,scan));
    require(diamond.stages.size()==2 && baseline.stages.size()==4,"diamond did not reuse its proven Hash layout");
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
            NetworkCoordinator coordinator(job,{server.endpoint()},{},hooks);query=coordinator.query_id();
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
        require(PlanStage{}.operation == TaskOperation::LocalPlan && PlanStage{}.legacy.empty(),
            "default Stage depends on a legacy aggregate schema");
        rejects([](auto &p){p.stages[0].legacy.local_sql="SELECT * FROM input";});
        rejects([](auto &p){p.stages[0].legacy.input_schema=raw_schema();});
        rejects([](auto &p){p.stages[0].tasks[0].legacy.output_partition=1;});
        rejects([](auto &p){p.stages[0].tasks[0].legacy.left_input_count=1;});
        for (unsigned field = 0; field < 2; ++field) {
            auto mixed = plan.stages[0];
            if (field) mixed.tasks[0].legacy.output_partition = 1;
            else mixed.legacy.local_sql = "SELECT * FROM input";
            bool failed = false;
            try { plan_task_spec(plan,mixed,mixed.tasks[0],{"mixed",0,0,0},root/"mixed"); }
            catch (const std::invalid_argument &) { failed = true; }
            require(failed,"dispatch silently discarded a legacy Stage/Task contract");
        }

        auto table_plan=plan;
        PlanStage sink;sink.id=4;sink.operation=TaskOperation::WriteTable;
        sink.legacy.input_schema=stage_output_schema(plan.stages.back(),plan.result_port);
        sink.legacy.output_schema=sink.legacy.input_schema;sink.legacy.local_sql="SELECT * FROM input";
        PlanTask sink_task;
        for(const auto &producer:plan.stages.back().tasks)
            sink_task.inputs.push_back({{},ProducerPartition{3,producer.id,producer.output_ports[0].partition,7}});
        sink.tasks={sink_task};table_plan.stages.push_back(sink);table_plan.result_stage=4;table_plan.result_port=0;
        const auto table_wire=encode_plan(table_plan,"table-roundtrip");
        require(table_wire.find("CSPARK_EXECUTION_PLAN 4")==0 && encode_plan(decode_plan(table_wire,"table-roundtrip"),"table-roundtrip")==table_wire,"typed table sink v4 roundtrip");
        for(int fault=0;fault<4;++fault){auto invalid=table_plan;
            if(fault==0)invalid.stages.back().tasks[0].inputs.pop_back();
            if(fault==1)invalid.stages.back().tasks[0].inputs.push_back(invalid.stages.back().tasks[0].inputs[0]);
            if(fault==2)invalid.stages.back().legacy.input_schema[0].id=500;
            if(fault==3)invalid.stages.back().local_plan=plan.stages.back().local_plan;
            bool failed=false;try{validate_plan(invalid);}catch(const std::exception &){failed=true;}
            require(failed,"malformed typed table sink accepted");
        }
        WorkerServer server({"127.0.0.1",0},"127.0.0.1",root/"worker"); server.start();
        if(argc==2 && std::string(argv[1])=="--fixed-layout-only") {
            diamond_execution(db,root,server,a,b);
            std::cout<<"PASS fixed layouts, shared Exchange and diamond recovery artifacts="<<root<<'\n';return 0;
        }
        if(argc==2 && std::string(argv[1])=="--join-reassociation-only") {
            left_join_reassociation_execution(db,root,server);
            anti_join_reassociation_execution(db,root,server);
            std::cout<<"artifacts="<<root<<'\n';return 0;
        }
        if(argc==2 && std::string(argv[1])=="--rbo-only") {
            rbo_execution(db,root,server);
            std::cout<<"artifacts="<<root<<'\n';return 0;
        }
        for(unsigned mode=0;mode<4;++mode){
            BoundPlan bound;bound.format_version=4;bound.graph=BoundOperatorGraph{};auto &graph=bound.graph->operators;graph.version=52;
            Schema schema{{1,"k",{},true},{2,"v",{},true}};
            LocalPlanNode left;left.id=1;left.kind=LocalNodeKind::Values;left.schema=schema;
            left.expressions={integer_expression(1),integer_expression(10),integer_expression(1),integer_expression(20),null_expression(),integer_expression(30),integer_expression(2),null_expression()};
            LocalPlanNode right=left;right.id=2;right.expressions={integer_expression(1),integer_expression(1),integer_expression(2),integer_expression(3),null_expression(),integer_expression(4)};
            graph.nodes={left};uint32_t result=1;
            const auto a="(VALUES (1::BIGINT,10::BIGINT),(1,20),(NULL,30),(2,NULL))";
            const auto b="(VALUES (1::BIGINT,1::BIGINT),(2,3),(NULL,4))";std::string expected="SELECT * FROM "+std::string(a)+" t(k,v)";
            if(mode==1 || mode==2){graph.nodes.push_back(right);LocalPlanNode node;node.id=3;node.children={1,2};node.schema=schema;
                if(mode==1){node.kind=LocalNodeKind::UnionAll;expected+=" UNION ALL SELECT * FROM "+std::string(b)+" t(k,v)";}
                else{node.kind=LocalNodeKind::InnerJoin;node.schema={{11,"k",{},true},{12,"v",{},true},{13,"other",{},true}};
                    node.predicate=comparison_expression("=",column(0,schema[0]),column(1,schema[0]));node.expressions={column(0,schema[0]),column(0,schema[1]),column(1,schema[1])};
                    expected="SELECT a.k,a.v,b.v FROM "+std::string(a)+" a(k,v) JOIN "+b+" b(k,v) ON a.k=b.k";
                }
                graph.nodes.push_back(node);result=3;
            }
            if(mode==3){LocalPlanNode node;node.id=3;node.kind=LocalNodeKind::Aggregate;node.children={1};node.expressions={column(0,schema[0])};
                node.aggregates={{LocalAggregateKind::Sum,column(0,schema[1])},{LocalAggregateKind::CountStar,{}}};node.schema={{11,"k",{},true},{12,"total",{TypeKind::Decimal,38,0},true},{13,"n",{},false}};
                graph.nodes.push_back(node);result=3;expected="SELECT k,SUM(v)::DECIMAL(38,0),COUNT(*) FROM "+std::string(a)+" t(k,v) GROUP BY k";
            }
            graph.outputs={{0,result,true}};const auto wire=encode_bound_plan(bound);bound=decode_bound_plan(wire);
            auto compiled=compile_bound_graph(bound,{},7,JoinStrategy::Auto);
            bool zero_input=false;for(const auto &stage:compiled.plan.stages)if(stage.local_plan)for(const auto &node:stage.local_plan->nodes)if(node.kind==LocalNodeKind::Values){
                require(stage.tasks.size()==1,"VALUES cloned into multiple task partitions");for(const auto &task:stage.tasks)zero_input|=task.inputs.empty();
            }
            require(zero_input,"VALUES lacks zero-input task");
            const auto saved=encode_plan(compiled.plan,"values");auto persisted=decode_plan(saved,"values");
            NetworkCoordinator coordinator(root/("values-"+std::to_string(mode)),{server.endpoint()});auto output=coordinator.execute(persisted);
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            require(db.query("WITH actual AS MATERIALIZED ("+actual+"),expected AS MATERIALIZED ("+expected+") (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"VALUES master composition/NULL/duplicate mismatch");
        }

        for (bool eliminate_gather : {false, true}) {
            // The input requirement survives both retained Gather and its
            // replacement by a proven complete Narrow read.
            BoundPlan bound;bound.format_version=4;bound.graph=BoundOperatorGraph{};
            auto &g=bound.graph->operators;g.version=52;
            LocalPlanNode values;values.id=1;values.kind=LocalNodeKind::Values;
            values.schema={{1,"k",{},true}};values.expressions={integer_expression(2),integer_expression(1),integer_expression(1),null_expression()};
            LocalPlanNode window;window.id=2;window.kind=LocalNodeKind::WindowRowNumber;window.children={1};
            window.schema=values.schema;window.schema.push_back({2,"n",{},false});
            window.sort_keys={{column(0,values.schema[0]),false,false}};
            g.nodes={values,window};g.outputs={{0,2,true}};
            RelationalOptimizerOptions options;
            set_optimizer_rule(options,"single-satisfaction",eliminate_gather);
            const auto mode=eliminate_gather?"elided":"retained";
            auto physical=compile_bound_graph(bound,{},3,JoinStrategy::Auto,{},options).plan;
            validate_plan(decode_plan(encode_plan(physical,"single-window"),"single-window"));
            auto consumer=std::find_if(physical.stages.begin(),physical.stages.end(),[&](const auto &stage){return stage.id==physical.result_stage;});
            require(consumer->tasks.size()==1 && !consumer->tasks[0].input_ports.empty(),"single window lacks producer read");
            require(consumer->tasks[0].input_ports[0].kind==(eliminate_gather?PartitionReadKind::Narrow:PartitionReadKind::Gather),"Gather on/off matrix did not exercise different reads");
            auto bad=physical;auto &task=bad.stages[consumer-physical.stages.begin()].tasks[0];
            const auto index=task.input_ports[0].inputs.at(0);
            task.inputs[index]={};task.inputs[index].empty=true;
            bool rejected=false;try{validate_plan(bad);}catch(const std::exception &){rejected=true;}
            require(rejected,"global window accepted incomplete input with Gather retained/elided");
            NetworkCoordinator coordinator(root/(std::string("single-window-")+mode),{server.endpoint()});
            const auto output=coordinator.execute(physical);
            const std::string expected="SELECT * FROM (VALUES (1::BIGINT,1::BIGINT),(1::BIGINT,2::BIGINT),(2::BIGINT,3::BIGINT),(NULL::BIGINT,4::BIGINT)) t(k,n)";
            const auto compare=[&](const fs::path &file,const std::string &query){
                require(db.query("WITH actual AS MATERIALIZED (SELECT * FROM read_parquet("+sql_string(file.string())+")),expected AS MATERIALIZED ("+query+") (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"Gather retained/elided changed window values or bag multiplicity");
            };
            compare(output,expected);
            LocalPlanNode united;united.id=3;united.kind=LocalNodeKind::UnionAll;
            united.children={2,2};united.schema=window.schema;g.nodes.push_back(united);g.outputs={{0,3,true}};
            const auto repeated=compile_bound_graph(bound,{},3,JoinStrategy::Auto,{},options).plan;
            bool matching=false;
            for(const auto &stage:repeated.stages)for(const auto &task:stage.tasks){
                const auto &local=task.local_plan?*task.local_plan:*stage.local_plan;
                for(const auto &node:local.nodes)if(is_window_node(node.kind)){
                    matching=true;require(stage.tasks.size()==1,"UNION cloned a Single matching operator into a multi-Task Stage");
                }
            }
            require(matching,"UNION dropped its window");
            NetworkCoordinator union_coordinator(root/(std::string("single-window-union-")+mode),{server.endpoint()});
            const auto union_output=union_coordinator.execute(repeated);
            compare(union_output,expected+" UNION ALL "+expected);
        }

        for(bool empty_input:{false,true})for(bool constants:{false,true}){
            const Schema schema{{1,"k",{},true},{2,"v",{},true}};const auto empty=root/"input-values-empty.parquet";
            if(empty_input && !fs::exists(empty))db.query("COPY (SELECT * FROM read_parquet("+sql_string(a.string())+") WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
            BoundPlan bound;bound.format_version=4;bound.graph=BoundOperatorGraph{};auto &g=*bound.graph;g.sources={{1,"values_source","s",TableDefinition({},schema)}};g.operators.version=57;g.operators.inputs={{1,schema}};
            LocalPlanNode input;input.id=1;input.input_port=1;input.schema=schema;
            LocalPlanNode values;values.id=2;values.kind=LocalNodeKind::Values;values.children={1};values.schema={{31,"cell",{},true}};values.expressions={column(0,schema[1]),integer_expression(7)};
            if(constants)values.expressions={integer_expression(7),integer_expression(8)};
            g.operators.nodes={input,values};g.operators.outputs={{0,2,true}};
            const auto restored=decode_bound_plan(encode_bound_plan(bound));const std::vector<fs::path> files=empty_input?std::vector<fs::path>{empty}:std::vector<fs::path>{a,b,a};
            ScanPlanningOptions scan;scan.max_partition_bytes=1;const auto compiled=compile_bound_graph(restored,{{"values_source",TableDefinition(files,schema)}},7,JoinStrategy::Auto,scan);
            bool found=false;for(const auto &stage:compiled.plan.stages)if(stage.local_plan)for(const auto &node:stage.local_plan->nodes)if(node.kind==LocalNodeKind::Values && !node.children.empty()){
                found=true;require(stage.tasks.size()==1 && stage.local_plan->version>=57,"input VALUES missing complete input/version");}
            require(found,"input VALUES absent from physical plan");auto persisted=decode_plan(encode_plan(compiled.plan,"input-values"),"input-values");
            NetworkCoordinator coordinator(root/(std::string("input-values-")+(empty_input?"empty-":"")+(constants?"constant-job":"column-job")),{server.endpoint()});const auto result=coordinator.execute(persisted);
            std::string source="SELECT v FROM read_parquet("+sql_string(files[0].string())+")";for(size_t i=1;i<files.size();++i)source+=" UNION ALL SELECT v FROM read_parquet("+sql_string(files[i].string())+")";
            const auto expected="WITH source AS MATERIALIZED ("+source+") "+(constants?"SELECT 7::BIGINT FROM source UNION ALL SELECT 8::BIGINT FROM source":"SELECT v FROM source UNION ALL SELECT 7::BIGINT FROM source");
            const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
            require(db.query("WITH actual AS MATERIALIZED ("+actual+"),expected AS MATERIALIZED ("+expected+") (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"input VALUES master Gather/bag/empty mismatch");
        }

        {
            const Schema schema{{17,"k",{},true},{18,"v",{},true}};
            for(unsigned mode=0;mode<9;++mode){
                const bool broadcast=mode==5;
                BoundPlan bound;bound.format_version=4;bound.graph=BoundOperatorGraph{};auto &g=*bound.graph;
                g.sources={{1,"common","l",TableDefinition({},schema)},{2,mode==3?"other":"common","r",TableDefinition({},schema)}};
                g.operators.version=5;g.operators.inputs={{1,schema},{2,schema}};
                LocalPlanNode l;l.id=1;l.input_port=1;l.schema=schema;
                auto rinput=l;rinput.id=2;rinput.input_port=2;
                g.operators.nodes={l,rinput};uint32_t left=1,right=2;
                Schema right_schema=schema;
                if(mode==1){
                    LocalPlanNode f;f.id=3;f.kind=LocalNodeKind::Filter;f.children={1};f.schema=schema;
                    f.predicate=comparison_expression(">=",column(0,schema[0]),integer_expression(1));g.operators.nodes.push_back(f);left=3;
                    f.id=4;f.children={2};f.predicate=comparison_expression(">=",column(0,schema[0]),integer_expression(2));g.operators.nodes.push_back(f);right=4;
                }
                if(mode==4 || mode==6 || mode==8){
                    LocalPlanNode p;p.id=4;p.kind=LocalNodeKind::Project;p.children={2};p.schema={{117,"rk",{},true},{118,"rv",{},true}};
                    p.expressions={column(0,schema[0]),column(0,schema[1])};if(mode==6)std::reverse(p.expressions.begin(),p.expressions.end());g.operators.nodes.push_back(p);right=4;right_schema=p.schema;
                }
                LocalPlanNode join;join.id=5;join.kind=LocalNodeKind::InnerJoin;join.children={left,right};
                join.predicate=comparison_expression("=",column(0,schema[0]),column(1,right_schema[mode==2?1:0]));
                if(mode==8)join.predicate=boolean_expression(ExpressionKind::And,{*join.predicate,comparison_expression("=",column(0,schema[1]),column(1,right_schema[1]))});
                if(mode==7){join.predicate=scalar_expression("not",{scalar_expression("distinct_from",{column(0,schema[0]),column(1,right_schema[0])})});g.operators.version=26;}
                join.schema={{101,"lv",{},true},{102,"rv",{},true}};join.expressions={column(0,schema[1]),column(1,right_schema[1])};
                g.operators.nodes.push_back(join);g.operators.outputs={{0,5,true}};
                if(broadcast){
                    g.sources.push_back({3,"common","l2",TableDefinition({},schema)});g.sources.push_back({4,"common","r2",TableDefinition({},schema)});
                    g.operators.inputs.push_back({3,schema});g.operators.inputs.push_back({4,schema});
                    l.id=11;l.input_port=3;rinput.id=12;rinput.input_port=4;g.operators.nodes.push_back(l);g.operators.nodes.push_back(rinput);
                    join.id=15;join.children={11,12};g.operators.nodes.push_back(join);
                    LocalPlanNode u;u.id=20;u.kind=LocalNodeKind::UnionAll;u.children={5,15};u.schema=join.schema;g.operators.nodes.push_back(u);g.operators.outputs={{0,20,true}};
                }
                const auto before=encode_bound_plan(bound);
                TableCatalog sources{{"common",TableDefinition({a,b,a},schema)},{"other",TableDefinition({a,b,a},schema)}};
                ScanPlanningOptions scan;scan.max_partition_bytes=1;
                const auto compiled=compile_bound_graph(bound,sources,3,broadcast?JoinStrategy::BroadcastRight:JoinStrategy::Auto,scan);
                size_t exchanges=0;for(const auto &stage:compiled.plan.stages)for(const auto &e:stage.exchanges){
                    ++exchanges;require(e.kind==(broadcast?ExchangeKind::Broadcast:ExchangeKind::Hash),"Exchange reuse changed distribution kind");
                }
                require(exchanges==((mode==0 || mode==4 || mode==7 || mode==8 || broadcast)?1u:2u),"Exchange reuse crossed key/predicate/source/field-layout boundary");
                require(compiled.plan.stages.size()==exchanges+1,"Exchange reuse introduced a neutral materialization Stage");
                if(mode==4 || mode==8){
                    const auto alias=std::find_if(compiled.links.begin(),compiled.links.end(),[](const auto &link){return bool(link.reused_exchange);});
                    require(alias!=compiled.links.end() && compiled.exchange_evidence,"renamed Exchange read lacks mapping evidence");
                    auto invalid=compiled;
                    auto stage=std::find_if(invalid.plan.stages.begin(),invalid.plan.stages.end(),[&](const auto &s){return s.id==alias->stage;});
                    auto task=std::find_if(stage->tasks.begin(),stage->tasks.end(),[&](const auto &t){return t.id==alias->task;});
                    auto &fragment=task->local_plan?*task->local_plan:*stage->local_plan;
                    auto project=std::find_if(fragment.nodes.begin(),fragment.nodes.end(),[&](const auto &n){return n.id==alias->node;});
                    std::swap(project->expressions[0],project->expressions[1]);bool rejected=false;
                    try{validate_relational_compilation(invalid);}catch(const std::invalid_argument &){rejected=true;}
                    require(rejected,"Exchange alias accepted swapped same-type fields");
                    invalid=compiled;invalid.exchange_evidence.reset();rejected=false;
                    try{validate_relational_compilation(invalid);}catch(const std::invalid_argument &){rejected=true;}
                    require(rejected,"Exchange alias accepted missing production proof");
                }
                const auto data=plan_bound_graph(bound,sources,3,broadcast?JoinStrategy::BroadcastRight:JoinStrategy::Auto).graph;
                require(std::none_of(data.datasets.begin(),data.datasets.end(),[](const auto &d){return d.shared_materialization;}),"Exchange reuse introduced shared_materialization");
                if(mode==0 || broadcast){
                    auto original=plan_rdds(data,3,scan);for(auto &rdd:original.rdds)rdd.source_identity.clear();
                    const auto unshared=compile_rdd_graph(original);
                    require(unshared.stages.size()==3,"untagged producer must retain independent Exchanges");
                    if(mode==0){
                        auto mixed=plan_rdds(data,3,scan);
                        auto &dependency=mixed.operators.back().inputs.back();dependency.kind=DependencyKind::Broadcast;
                        auto exchange=std::find_if(mixed.exchanges.begin(),mixed.exchanges.end(),[&](const auto &e){return e.id==dependency.exchange;});
                        exchange->kind=ExchangeKind::Broadcast;exchange->buckets=1;exchange->key_field=0;
                        const auto physical=compile_rdd_graph(mixed);size_t hashes=0,broadcasts=0;
                        for(const auto &stage:physical.stages)for(const auto &e:stage.exchanges){hashes+=e.kind==ExchangeKind::Hash;broadcasts+=e.kind==ExchangeKind::Broadcast;}
                        require(hashes==1 && broadcasts==1,"same computation with different Exchange contracts was shared");
                    }
                }
                const auto wire=encode_plan(compiled.plan,"exchange-reuse");const auto saved=decode_plan(wire,"exchange-reuse");
                require(encode_plan(saved,"exchange-reuse")==wire,"reused Exchange saved graph changed");
                NetworkCoordinator coordinator(root/("exchange-reuse-"+std::to_string(mode)),{server.endpoint()});
                const auto result=coordinator.execute(saved);
                const auto files="["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"]";
                auto expected="SELECT l.v lv,r."+std::string(mode==6?"k":"v")+" rv FROM read_parquet("+files+") l JOIN read_parquet("+files+") r ON l.k"+
                    std::string(mode==7?" IS NOT DISTINCT FROM ":"=")+"r."+std::string(mode==2 || mode==6?"v":"k");
                if(mode==8)expected+=" AND l.v=r.v";
                if(mode==1)expected+=" WHERE l.k>=1 AND r.k>=2";
                if(broadcast)expected="("+expected+") UNION ALL ("+expected+")";
                const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
                require(db.query("WITH expected AS MATERIALIZED ("+expected+"), actual AS MATERIALIZED ("+actual+") (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)").rows==0,"Exchange reuse changed duplicate/NULL/field semantics");
                require(encode_bound_plan(bound)==before,"Exchange reuse mutated public source/field identity");
            }
            std::cout<<"PASS Exchange semantic reuse: Hash/Broadcast, source/key/predicate/schema fences, bags/NULLs, saved DAG and no added materialization\n";
        }
        {
            // A second Join can consume the first Join's Hash domain through
            // Filter and renamed columns. Use distinct source identities so
            // Exchange producer reuse cannot hide a missing distribution proof.
            const Schema schema{{17,"k",{},true},{18,"v",{},true}};
            for (unsigned mode=0;mode<7;++mode) {
                BoundPlan bound;bound.format_version=4;bound.graph=BoundOperatorGraph{};
                auto &g=*bound.graph;g.operators.version=26;
                TableCatalog sources;
                for (uint32_t i=1;i<=(mode==4?2u:3u);++i) {
                    auto name="chain"+std::to_string(i);
                    g.sources.push_back({i,name,name,TableDefinition({},schema)});
                    g.operators.inputs.push_back({i,schema});
                    LocalPlanNode input;input.id=i;input.input_port=i;input.schema=schema;
                    g.operators.nodes.push_back(input);
                    sources.emplace(name,TableDefinition({a,b,a},schema));
                }
                auto predicate=[&](const ColumnField &left,const ColumnField &right) {
                    if(mode==1) return scalar_expression("not",{scalar_expression("distinct_from",{column(0,left),column(1,right)})});
                    return comparison_expression("=",column(0,left),column(1,right));
                };
                LocalPlanNode join;join.id=4;join.kind=mode==5?LocalNodeKind::LeftSemiJoin:LocalNodeKind::InnerJoin;join.children={1,2};
                join.schema={{101,"k",{},true},{102,"v",{},true}};
                join.expressions={column(0,schema[0]),column(0,schema[1])};
                join.predicate=predicate(schema[0],schema[0]);g.operators.nodes.push_back(join);
                if(mode==6) {
                    LocalPlanNode grouped;grouped.id=8;grouped.kind=LocalNodeKind::Aggregate;grouped.children={4};
                    grouped.schema=join.schema;grouped.expressions={column(0,join.schema[0])};
                    grouped.aggregates={{LocalAggregateKind::Max,column(0,join.schema[1])}};
                    g.operators.nodes.push_back(grouped);
                }
                LocalPlanNode filter;filter.id=5;filter.kind=LocalNodeKind::Filter;filter.children={mode==6?8u:4u};filter.schema=join.schema;
                filter.predicate=comparison_expression(">=",column(0,join.schema[1]),integer_expression(0));g.operators.nodes.push_back(filter);
                LocalPlanNode project;project.id=6;project.kind=LocalNodeKind::Project;project.children={5};
                project.schema={{201,"renamed_k",{},true},{202,"v",{},true}};
                project.expressions={column(0,join.schema[0]),column(0,join.schema[1])};
                if(mode==3)project.expressions[0]=integer_expression(1);
                g.operators.nodes.push_back(project);
                join.id=7;join.kind=LocalNodeKind::InnerJoin;join.children={6,3};join.schema={{301,"k",{},true},{302,"v",{},true},{303,"rv",{},true}};
                join.expressions={column(0,project.schema[0]),column(0,project.schema[1]),column(1,schema[1])};
                join.predicate=predicate(project.schema[mode==2?1:0],schema[0]);
                if(mode==4) {
                    join.children={6,6};
                    join.expressions[2]=column(1,project.schema[1]);
                    join.predicate=predicate(project.schema[0],project.schema[0]);
                }
                g.operators.nodes.push_back(join);g.operators.outputs={{0,7,true}};
                ScanPlanningOptions scan;scan.max_partition_bytes=1;
                if(mode==0) {
                    const auto data=plan_bound_graph(bound,sources,3,JoinStrategy::Auto);
                    const auto rdds=plan_rdds(data.graph,3,scan);
                    require(rdds.operators.back().inputs[0].kind==DependencyKind::Narrow,
                        "satisfied Hash requirement did not produce Narrow dependency");
                    auto invalid=rdds;
                    invalid.operators.back().inputs[0].partition_map={{0,{1}},{1,{0}},{2,{2}}};
                    bool rejected=false;try{validate_rdd_graph(invalid);}catch(const std::invalid_argument &){rejected=true;}
                    require(rejected,"Hash validator accepted mismatched bucket ownership after Narrow selection");
                    invalid=rdds;invalid.exchanges.front().buckets=4;
                    rejected=false;try{validate_rdd_graph(invalid);}catch(const std::invalid_argument &){rejected=true;}
                    require(rejected,"Hash validator accepted mismatched bucket count");
                }
                auto compiled=compile_bound_graph(bound,sources,3,JoinStrategy::Auto,scan);
                size_t exchanges=0;for(const auto &stage:compiled.plan.stages)exchanges+=stage.exchanges.size();
                require(exchanges==(mode==4?2u:(mode<2 || mode>=5)?3u:4u),"Hash satisfaction ignored renamed/different/computed key boundary");
                if(mode==0) {
                    bool fused=false;
                    for(const auto &stage:compiled.plan.stages) if(stage.local_plan &&
                        std::count_if(stage.local_plan->nodes.begin(),stage.local_plan->nodes.end(),
                            [](const auto &node){return node.kind==LocalNodeKind::InnerJoin;})>1) {
                        fused=true;Materialization left,right;left.generation=right.generation=1;
                        require(!broadcast_join_partitions(compiled.plan,stage.id,left,right),
                            "fused multi-Join unexpectedly admitted single-Join broadcast AQE");
                    }
                    require(fused,"satisfied Hash did not fuse chained Join execution");
                }
                const auto wire=encode_plan(compiled.plan,"hash-chain");
                auto saved=decode_plan(wire,"hash-chain");
                NetworkCoordinator coordinator(root/("hash-chain-"+std::to_string(mode)),{server.endpoint()});
                const auto actual="SELECT * FROM read_parquet("+sql_string(coordinator.execute(saved).string())+")";
                const auto files="["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"]";
                const std::string op=mode==1?" IS NOT DISTINCT FROM ":"=";
                const auto key=mode==3?"1":"l.k";
                auto expected="SELECT "+std::string(key)+",l.v,c.v FROM read_parquet("+files+") l JOIN read_parquet("+files+") r ON l.k"+op+"r.k JOIN read_parquet("+files+") c ON "+(mode==2?"l.v":key)+op+"c.k WHERE l.v>=0";
                if(mode==6) expected="WITH x AS (SELECT l.k,MAX(l.v) v FROM read_parquet("+files+") l JOIN read_parquet("+files+") r ON l.k=r.k GROUP BY l.k) SELECT l.k,l.v,c.v FROM x l JOIN read_parquet("+files+") c ON l.k=c.k WHERE l.v>=0";
                if(mode==5) expected="WITH x AS (SELECT l.k,l.v FROM read_parquet("+files+") l SEMI JOIN read_parquet("+files+") r ON l.k=r.k WHERE l.v>=0) SELECT l.k,l.v,c.v FROM x l JOIN read_parquet("+files+") c ON l.k=c.k";
                if(mode==4) expected="WITH x AS (SELECT l.k,l.v FROM read_parquet("+files+") l JOIN read_parquet("+files+") r ON l.k=r.k WHERE l.v>=0) SELECT l.k,l.v,c.v FROM x l JOIN x c ON l.k=c.k";
                require(db.query("WITH expected AS MATERIALIZED ("+expected+"), actual AS MATERIALIZED ("+actual+") (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)").rows==0,"Hash satisfaction changed Join bag/NULL semantics");
            }
            std::cout<<"PASS Hash distribution satisfaction: chained Join, SemiJoin, Aggregate, Filter, renamed/computed/different keys, NULL-safe bags and saved plan\n";
        }
        {
            // A gathered complete AVG remains Single through ScalarSubquery.
            // Raw sources remain unknown even when their current file count is one.
            for (bool aggregate : {false, true}) {
                Schema source{{1,"value",{TypeKind::Double},true}};
                const auto file = root / "single-average.parquet";
                db.query("COPY (SELECT v::DOUBLE AS value FROM (VALUES (1),(3),(NULL)) t(v)) TO " + sql_string(file.string()) + " (FORMAT PARQUET)");
                BoundPlan bound; bound.format_version=4; bound.graph=BoundOperatorGraph{};
                auto &g=*bound.graph; g.sources={{1,"single","s",TableDefinition({},source)}};
                g.operators.version=13; g.operators.inputs={{1,source}};
                LocalPlanNode input; input.id=1; input.input_port=1; input.schema=source;
                g.operators.nodes.push_back(input);
                if (aggregate) {
                    LocalPlanNode avg; avg.id=2; avg.kind=LocalNodeKind::Aggregate; avg.children={1}; avg.schema=source;
                    avg.aggregates={{LocalAggregateKind::Average,column(0,source[0])}};
                    g.operators.nodes.push_back(avg);
                }
                LocalPlanNode scalar; scalar.id=3; scalar.kind=LocalNodeKind::ScalarSubquery;
                scalar.children={aggregate?2u:1u}; scalar.schema=source;
                g.operators.nodes.push_back(scalar); g.operators.outputs={{0,3,true}};
                const TableCatalog sources{{"single",TableDefinition({file},source)}};
                const auto data=plan_bound_graph(bound,sources,3,JoinStrategy::Auto);
                const auto prepared=prepare_dataset_physical(data.graph,3);
                size_t satisfied=0; for (const auto &choice:prepared.inputs) satisfied+=choice.second.satisfied;
                require(satisfied==(aggregate?1u:0u),"Dataset Single proof used source file count or lost gathered AVG");
                const auto compiled=compile_bound_graph(bound,sources,3,JoinStrategy::Auto);
                size_t gathers=0; for(const auto &stage:compiled.plan.stages) for(const auto &exchange:stage.exchanges) gathers+=exchange.kind==ExchangeKind::Gather;
                require(gathers==1,"Scalar Gather requirement was not satisfied exactly once");
                NetworkCoordinator coordinator(root/(aggregate?"single-avg":"scalar-cardinality"),{server.endpoint()});
                bool rejected=false;
                try {
                    const auto output=coordinator.execute(decode_plan(encode_plan(compiled.plan,"single"),"single"));
                    require(aggregate,"scalar accepted multiple source rows");
                    require(db.query("SELECT * FROM read_parquet("+sql_string(output.string())+") WHERE value=2").rows==1,"Single AVG changed result");
                } catch(const std::exception &error) {
                    rejected=std::string(error.what()).find("more than one row")!=std::string::npos;
                    if(!rejected)throw;
                }
                require(rejected==!aggregate,"Scalar cardinality error was hidden");
            }
            std::cout<<"PASS Dataset Single satisfaction: AVG, source-unknown fence and scalar cardinality\n";
        }
        {
            const Schema schema{{17,"k",{},true},{18,"v",{},true}};
            for (unsigned mode=0;mode<6;++mode) {
                BoundPlan bound;bound.format_version=4;bound.graph=BoundOperatorGraph{};
                auto &g=*bound.graph;g.operators.version=5;
                for(uint32_t id=1;id<=4;++id) {
                    const auto name=id%2?"bucket-left":mode==4 && id==2?"bucket-other":"bucket-right";
                    g.sources.push_back({id,name,name,TableDefinition({},schema)});
                    g.operators.inputs.push_back({id,schema});
                    LocalPlanNode input;input.id=id;input.input_port=id;input.schema=schema;
                    g.operators.nodes.push_back(input);
                }
                LocalPlanNode join;join.id=5;join.kind=LocalNodeKind::InnerJoin;join.children={1,2};
                join.schema={{101,"k",{},true},{102,"v",{},true},{103,"rv",{},true}};
                join.expressions={column(0,schema[0]),column(0,schema[1]),column(1,schema[1])};
                join.predicate=comparison_expression("=",column(0,schema[0]),column(1,schema[0]));
                g.operators.nodes.push_back(join);join.id=6;join.children={3,4};g.operators.nodes.push_back(join);
                LocalPlanNode united;united.id=7;united.kind=LocalNodeKind::UnionAll;united.children={5,6};united.schema=join.schema;
                g.operators.nodes.push_back(united);g.operators.outputs={{0,7,true}};
                const TableCatalog sources{{"bucket-left",TableDefinition({a,b,a},schema)},
                    {"bucket-right",TableDefinition({r,b},schema)},{"bucket-other",TableDefinition({r,b},schema)}};
                auto data=plan_bound_graph(bound,sources,3,JoinStrategy::Shuffle);
                uint32_t first=0,second=0;
                for(const auto &binding:data.bindings) {
                    if(binding.node==5)first=binding.dataset;
                    if(binding.node==6)second=binding.dataset;
                }
                require(first && second,"bucket fixture Join bindings");
                for(auto &op:data.graph.operators)for(const auto &output:op.outputs)
                    if(output.dataset_id==first || output.dataset_id==second)
                        for(auto &input:op.inputs)if(input.distribution==DataDistribution::Hash)
                            input.buckets=output.dataset_id==first?(mode==1?2u:4u):(mode==1?4u:mode==2?3u:2u);
                ScanPlanningOptions scan;scan.max_partition_bytes=1;
                auto rdds=plan_rdds(data.graph,3,scan);
                if(mode==3)for(auto &rdd:rdds.rdds)rdd.source_identity.clear();
                if(mode==5)for(const auto &exchange:rdds.exchanges)if(exchange.buckets==2) {
                    auto &source=*std::find_if(rdds.rdds.begin(),rdds.rdds.end(),[&](const auto &rdd){return rdd.id==exchange.rdd_id;});
                    require(!source.source_partitions.empty(),"scan packing fixture requires direct source");
                    std::vector<PlanInput> inputs;
                    for(const auto &partition:source.source_partitions)inputs.insert(inputs.end(),partition.inputs.begin(),partition.inputs.end());
                    source.partitions={0};source.source_partitions={{0,std::move(inputs)}};
                }
                const auto choices=prepare_exchange_reuse(rdds);
                size_t aliased=0;for(const auto &choice:choices)aliased+=choice.first!=choice.second;
                require(aliased==((mode<2 || mode==5)?2u:mode==4?1u:0u),"bucket reuse ignored divisibility or source proof");
                if(mode==0 || mode==5) {
                    for(unsigned gate=0;gate<3;++gate) {
                        auto disabled=rdds;
                        if(gate==0)disabled.optimizations.exchange_reuse=false;
                        if(gate==1)disabled.optimizations.bucket_reuse=false;
                        if(gate==2)disabled.optimizations.source_packing_reuse=false;
                        if(gate==2 && mode!=5)continue;
                        const auto independent=prepare_exchange_reuse(disabled);
                        require(std::all_of(independent.begin(),independent.end(),[](const auto &p){return p.first==p.second;}),"disabled reuse rule still selected a representative");
                    }
                }
                const auto compiled=compile_rdd_graph(rdds);
                size_t hashes=0;for(const auto &stage:compiled.stages)for(const auto &exchange:stage.exchanges)
                    if(exchange.kind==ExchangeKind::Hash){++hashes;if(mode<2)require(exchange.buckets==4,"reuse built smaller producer first");}
                require(hashes==((mode<2 || mode==5)?2u:mode==4?3u:4u),"bucket sharing did not remove existing Exchange producers");
                if(mode==4) {
                    auto invalid=compiled;bool changed=false;
                    for(auto &stage:invalid.stages)for(auto &task:stage.tasks)for(const auto &port:task.input_ports) {
                        if(changed || port.kind!=PartitionReadKind::Shuffle)continue;
                        std::set<uint32_t> owned;
                        for(auto index:port.inputs)owned.insert(task.inputs[index].producer->partition);
                        if(owned!=std::set<uint32_t>{0,2})continue;
                        for(auto index:port.inputs)if(task.inputs[index].producer->partition==2)task.inputs[index].producer->partition=1;
                        changed=true;
                    }
                    bool rejected=false;try{validate_plan(invalid);}catch(const std::invalid_argument &){rejected=true;}
                    require(changed && rejected,"validator accepted non-modulo bucket mapping against two-bucket input");
                }
                const auto saved=decode_plan(encode_plan(compiled,"bucket-sharing"),"bucket-sharing");
                NetworkCoordinator coordinator(root/("bucket-sharing-"+std::to_string(mode)),{server.endpoint()});
                const auto output=coordinator.execute(saved);
                const auto left="["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"]";
                const auto right="["+sql_string(r.string())+","+sql_string(b.string())+"]";
                const auto one="SELECT l.k,l.v,r.v rv FROM read_parquet("+left+") l JOIN read_parquet("+right+") r ON l.k=r.k";
                const auto expected="("+one+") UNION ALL ("+one+")";
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                require(db.query("WITH e AS MATERIALIZED ("+expected+"), a AS MATERIALIZED ("+actual+") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,"bucket reuse changed bag/NULL result");
            }
            std::cout<<"PASS Dataset Exchange sharing: 4-to-2 modulo buckets, reverse discovery, 4/3 fallback, missing identity, mixed bucket domains, corrupt mapping, source task packing, saved Worker execution\n";
        }
        {
            const Schema source{{1,"v",{TypeKind::Decimal,38,0},true}};
            for(unsigned mode=0;mode<11;++mode) {
                const bool average=mode==0 || mode==2 || mode==3 || mode==4 || mode==6 || mode==10;
                const bool raw_scalar=mode==8;
                const bool fails=mode==7 || mode==8 || mode==9;
                const bool equal=mode!=4 && mode!=5 && mode!=6 && mode!=9 && mode!=10;
                const auto file=root/("production-"+std::to_string(mode)+".parquet");
                const auto values=mode==3?"(NULL),(NULL)":mode==7 || mode==9?
                    "('60000000000000000000000000000000000000'),('-60000000000000000000000000000000000000'),('1')":"('1'),('1'),('3'),(NULL)";
                db.query("COPY (SELECT v::DECIMAL(38,0) v FROM (VALUES "+std::string(values)+") t(v)"+(mode==2?" WHERE false":"")+") TO "+sql_string(file.string())+" (FORMAT PARQUET)");
                BoundPlan bound;bound.format_version=4;bound.graph=BoundOperatorGraph{};auto &g=*bound.graph;
                g.operators.version=17;
                for(uint32_t id=1;id<=2;++id) {
                    g.sources.push_back({id,"production","p",TableDefinition({},source)});
                    g.operators.inputs.push_back({id,source});
                    LocalPlanNode input;input.id=id;input.input_port=id;input.schema=source;g.operators.nodes.push_back(input);
                }
                const Schema result{{50,"value",average?DataType{TypeKind::Double}:source[0].type,true}};
                std::vector<std::string> expected;
                for(uint32_t side=0;side<2;++side) {
                    uint32_t child=side+1;
                    std::string where;
                    if(mode==5 || (mode==9 && side==0)) {
                        const auto literal=mode==5 && side==1?3:1;
                        LocalPlanNode filter;filter.id=8+side;filter.kind=LocalNodeKind::Filter;filter.children={child};filter.schema=source;
                        filter.predicate=comparison_expression("=",column(0,source[0]),cast_expression(integer_expression(literal),source[0].type));
                        g.operators.nodes.push_back(filter);child=filter.id;where=" WHERE v="+std::to_string(literal);
                    }
                    const auto factor=mode==4 && side==1?3:2;
                    const bool distinct=mode==6 && side==1;
                    const bool avg_function=average && !(mode==10 && side==1);
                    if(!raw_scalar) {
                        LocalPlanNode aggregate;aggregate.id=3+side;aggregate.kind=LocalNodeKind::Aggregate;
                        aggregate.children={child};aggregate.schema=result;
                        auto argument=multiply_expression(column(0,source[0]),integer_expression(factor));
                        if(average)argument=cast_expression(argument,{TypeKind::Double});
                        aggregate.aggregates={{avg_function?LocalAggregateKind::Average:LocalAggregateKind::Sum,argument,distinct}};
                        g.operators.nodes.push_back(aggregate);child=aggregate.id;
                    }
                    LocalPlanNode scalar;scalar.id=5+side;scalar.kind=LocalNodeKind::ScalarSubquery;scalar.children={child};
                    scalar.schema=raw_scalar?source:result;g.operators.nodes.push_back(scalar);
                    const auto files="["+sql_string(file.string())+","+sql_string(file.string())+"]";
                    expected.push_back("SELECT "+std::string(avg_function?"AVG(": "SUM(")+(distinct?"DISTINCT ":"")+
                        (average?"CAST(v*":"v*")+std::to_string(factor)+(average?" AS DOUBLE)": "")+") AS value FROM read_parquet("+files+")"+where);
                }
                LocalPlanNode united;united.id=7;united.kind=LocalNodeKind::UnionAll;united.children={5,6};
                united.schema=raw_scalar?source:result;g.operators.nodes.push_back(united);g.operators.outputs={{0,7,true}};
                const TableCatalog sources{{"production",TableDefinition({file,file},source)}};
                auto data=plan_bound_graph(bound,sources,3,JoinStrategy::Auto);
                // These are already-declared output boundaries. The reuse pass
                // must merge them without adding a cache/materialization node.
                DatasetOperator *consumer=nullptr;
                for(auto &op:data.graph.operators)for(const auto &output:op.outputs)
                    if(output.dataset_id==data.graph.result_dataset)consumer=&op;
                require(consumer && consumer->inputs.size()==2,"production fixture output boundaries");
                for(auto &input:consumer->inputs)input.distribution=DataDistribution::Broadcast;
                const auto left=consumer->inputs[0].dataset_id,right=consumer->inputs[1].dataset_id;
                ScanPlanningOptions scan;scan.max_partition_bytes=1;
                const auto rdds=plan_rdds(data.graph,1,scan);
                const auto choices=prepare_exchange_reuse(rdds);
                uint32_t le=0,re=0;
                for(const auto &exchange:rdds.exchanges)if(exchange.kind==ExchangeKind::Broadcast) {
                    if(exchange.rdd_id==left)le=exchange.id;
                    if(exchange.rdd_id==right)re=exchange.id;
                }
                require(le && re && ((choices.at(le)==choices.at(re))==equal),"complete producer equivalence lost aggregate/argument/filter/DISTINCT identity");
                if(mode==0) {
                    auto disabled=rdds;disabled.optimizations.aggregate_exchange_reuse=false;
                    const auto independent=prepare_exchange_reuse(disabled);
                    require(independent.at(le)!=independent.at(re),"disabled aggregate reuse still shared AVG");
                }
                const auto plan=compile_rdd_graph(rdds);
                if(equal) {
                    auto independent=rdds;for(auto &rdd:independent.rdds)rdd.source_identity.clear();
                    const auto baseline=compile_rdd_graph(independent);
                    require(plan.stages.size()<baseline.stages.size(),"equal aggregate producers did not reduce Stages");
                }
                NetworkCoordinator coordinator(root/("production-run-"+std::to_string(mode)),{server.endpoint()});
                bool rejected=false;
                try {
                    const auto output=coordinator.execute(decode_plan(encode_plan(plan,"production"),"production"));
                    require(!fails,"failing producer published a result");
                    const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                    const auto oracle="("+expected[0]+") UNION ALL ("+expected[1]+")";
                    require(db.query("WITH e AS MATERIALIZED ("+oracle+"), a AS MATERIALIZED ("+actual+") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,"shared complete aggregate changed values/NULLs/bags");
                } catch(const std::exception &error) {
                    const std::string message=error.what();
                    rejected=mode==8?message.find("more than one row")!=std::string::npos:
                        message.find("Overflow")!=std::string::npos || message.find("overflow")!=std::string::npos || message.find("exceeds declared DECIMAL precision")!=std::string::npos;
                    if(!rejected)throw;
                }
                require(rejected==fails,"producer errors were suppressed by sharing");
                if(fails)require(!fs::exists(root/("production-run-"+std::to_string(mode))/"result.parquet"),"failed producer published final result");
            }
            std::cout<<"PASS complete production equivalence: AVG/SUM, checked expressions, Gather/scalar, empty/NULL/duplicates, differing arguments/filters/DISTINCT, overflow and cardinality\n";
        }
        {
            const Schema source{{17,"k",{},true},{18,"v",{},true}};
            const auto large=root/"projection-large.parquet";
            db.query("COPY (SELECT 1::BIGINT k,9223372036854775807::BIGINT v) TO "+sql_string(large.string())+" (FORMAT PARQUET)");
            for(unsigned mode=0;mode<8;++mode)for(bool enabled:{false,true}) {
                const auto bound=relational_projection_normalization_fixture(mode);
                RelationalOptimizerOptions optimizer;optimizer.projection_normalization=enabled;
                const TableCatalog sources{{"projection",TableDefinition(mode==3?std::vector<fs::path>{large}:std::vector<fs::path>{a,b,a},source)}};
                ScanPlanningOptions scan;scan.max_partition_bytes=1;
                const auto compiled=compile_bound_graph(bound,sources,3,JoinStrategy::Auto,scan,optimizer);
                require(compiled.plan.strategy_reason.find(enabled?"projection_normalization=on":"projection_normalization=off")!=std::string::npos,"projection switch was not recorded");
                const auto directory=root/("projection-"+std::to_string(mode)+(enabled?"-on":"-off"));
                NetworkCoordinator coordinator(directory,{server.endpoint()});bool failed=false;
                try {
                    const auto output=coordinator.execute(decode_plan(encode_plan(compiled.plan,"projection"),"projection"));
                    require(mode!=3,"projection normalization suppressed consumed evaluation error");
                    const auto files="["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"]";
                    auto expected=mode==2?"SELECT 1::BIGINT FROM read_parquet("+files+")":"SELECT k,v FROM read_parquet("+files+")";
                    if(mode==7)expected="SELECT CAST(NULL AS DECIMAL(18,2)) FROM read_parquet("+files+")";
                    if(mode==4)expected="("+expected+") UNION ALL ("+expected+")";
                    if(mode==1 || mode==6)expected+=" WHERE false";
                    const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                    require(db.query("WITH e AS MATERIALIZED ("+expected+"), a AS MATERIALIZED ("+actual+") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,"projection switch changed values/NULLs/bags");
                }catch(const std::exception &error){
                    const std::string message=error.what();
                    failed=message.find("overflow")!=std::string::npos || message.find("Overflow")!=std::string::npos || message.find("out of range")!=std::string::npos;
                    if(!failed)throw;
                }
                require(failed==(mode==3),"projection error boundary changed");
                if(failed)require(!fs::exists(directory/"result.parquet"),"failed projection published result");
            }
            std::cout<<"PASS projection normalization on/off: long chains, typed NULLs, conservative metadata, error/filter, narrowing, multi-consumer/shared and LIMIT boundaries\n";
        }
        {
            RelationalOptimizerOptions defaults;
            require(defaults.physical.auto_map_join,"initial MapJoin must be enabled by default");
            const auto settings=optimizer_rule_settings(defaults);
            const std::set<std::string> expected_rules{"cost-based-reorder","redundant-sort","cost-based-join","combine-filters","push-join-predicates",
                "prune-columns","reorder-inner-joins","remove-identity-project","collapse-project","push-filter","prune-project",
                "reassociate-join","project-join-keys","top-k","range-sort","projection-normalization","hash-satisfaction",
                "single-satisfaction","semi-hash-propagation","aggregate-hash-propagation","exchange-reuse",
                "aggregate-exchange-reuse","bucket-reuse","source-packing-reuse","composite-hash-satisfaction","auto-mapjoin"};
            std::set<std::string> registered;
            for(const auto &entry:settings)require(registered.insert(entry.first).second,"duplicate optimizer rule");
            require(registered==expected_rules,"optimizer rule registry incomplete");
            require(!defaults.remove_redundant_sort && !defaults.cost_based_join && !defaults.cost_based_reorder,"new optimizer rules must remain opt-in");
            for(const auto &entry:settings) {
                auto changed=defaults;set_optimizer_rule(changed,entry.first,!entry.second);
                const auto actual=optimizer_rule_settings(changed);
                for(size_t i=0;i<settings.size();++i)
                    require(actual[i].second==(settings[i].first==entry.first?!settings[i].second:settings[i].second),"optimizer switches are coupled");
            }
            bool rejected=false;try{set_optimizer_rule(defaults,"unknown",false);}catch(const std::invalid_argument &){rejected=true;}
            require(rejected,"unknown optimizer rule accepted");
            const auto left=root/"composite-left.parquet",right=root/"composite-right.parquet",third=root/"composite-third.parquet";
            const std::string values="SELECT k::VARCHAR k,v::DECIMAL(20,2) v,d::DATE d FROM (VALUES ('a',1.25,'2000-01-01'),('a',1.25,'2000-01-01'),(NULL,3.75,NULL),(NULL,NULL,NULL),('b',2.50,NULL)) t(k,v,d)";
            db.query("COPY ("+values+") TO "+sql_string(left.string())+" (FORMAT PARQUET)");
            db.query("COPY ("+values+" LIMIT 4) TO "+sql_string(right.string())+" (FORMAT PARQUET)");
            db.query("COPY ("+values+" OFFSET 1) TO "+sql_string(third.string())+" (FORMAT PARQUET)");
            for(auto kind:{LocalNodeKind::Intersect,LocalNodeKind::IntersectAll,LocalNodeKind::Except,LocalNodeKind::ExceptAll}) {
                size_t off_stages=0;
                for(bool enabled:{false,true}) {
                    auto bound=relational_set_fixture(kind);auto &g=*bound.graph;
                    const auto schema=g.sources.front().definition.schema;
                    g.sources.push_back({4,"third","c",TableDefinition({},schema)});g.operators.inputs.push_back({4,schema});
                    auto input=g.operators.nodes[0];input.id=4;input.input_port=4;
                    auto set=g.operators.nodes[2];set.id=5;set.children={3,4};
                    g.operators.nodes.push_back(input);g.operators.nodes.push_back(set);g.operators.outputs={{0,5,true}};
                    RelationalOptimizerOptions options;options.physical.composite_hash_satisfaction=enabled;
                    // This rule must work independently of ordinary single-field satisfaction.
                    options.physical.hash_satisfaction=false;
                    const TableCatalog tables{{"left",TableDefinition({left},schema)},{"right",TableDefinition({right},schema)},{"third",TableDefinition({third},schema)}};
                    ScanPlanningOptions scan;scan.max_partition_bytes=1;
                    const auto compiled=compile_bound_graph(bound,tables,3,JoinStrategy::Auto,scan,options);
                    if(!enabled)off_stages=compiled.plan.stages.size();
                    else require(compiled.plan.stages.size()<off_stages,"composite Hash rule did not reduce Stages");
                    const auto name=std::to_string(static_cast<unsigned>(kind))+(enabled?"-on":"-off");
                    NetworkCoordinator coordinator(root/("composite-"+name),{server.endpoint()});
                    const auto output=coordinator.execute(decode_plan(encode_plan(compiled.plan,"composite"),"composite"));
                    const std::string op=kind==LocalNodeKind::Intersect?" INTERSECT ":kind==LocalNodeKind::IntersectAll?" INTERSECT ALL ":kind==LocalNodeKind::Except?" EXCEPT ":" EXCEPT ALL ";
                    const auto expected="(SELECT * FROM read_parquet("+sql_string(left.string())+")"+op+"SELECT * FROM read_parquet("+sql_string(right.string())+"))"+op+"SELECT * FROM read_parquet("+sql_string(third.string())+")";
                    const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                    require(db.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,"composite Hash changed NULL/duplicate set semantics");
                }
            }
            std::cout<<"PASS independent optimizer switches and composite Hash on/off: four chained set kinds, typed NULL/duplicate bags and real Stage reduction\n";
        }
        {
            const Schema schema{{17,"k",{},true},{18,"v",{},true}};
            auto make_bound=[&](bool semi,bool null_safe) {
                BoundPlan bound;bound.format_version=4;bound.graph=BoundOperatorGraph{};auto &g=*bound.graph;
                g.sources={{1,"map-left","l",TableDefinition({},schema)},{2,"map-right","r",TableDefinition({},schema)}};
                g.operators.version=null_safe?26:14;g.operators.inputs={{1,schema},{2,schema}};
                LocalPlanNode l;l.id=1;l.input_port=1;l.schema=schema;
                auto r=l;r.id=2;r.input_port=2;
                LocalPlanNode join;join.id=3;join.kind=semi?LocalNodeKind::LeftSemiJoin:LocalNodeKind::InnerJoin;join.children={1,2};
                join.predicate=null_safe?scalar_expression("not",{scalar_expression("distinct_from",{column(0,schema[0]),column(1,schema[0])})}):comparison_expression("=",column(0,schema[0]),column(1,schema[0]));
                for(unsigned side=0;side<(semi?1u:2u);++side)for(auto f:schema){join.expressions.push_back(column(side,f));f.id=71+join.schema.size();f.name=std::string(side?"r":"l")+f.name;join.schema.push_back(f);}
                g.operators.nodes={l,r,join};g.operators.outputs={{0,3,true}};return bound;
            };
            const auto empty=root/"map-empty.parquet";
            db.query("COPY (SELECT * FROM read_parquet("+sql_string(r.string())+") WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
            for(bool semi:{false,true})for(bool null_safe:{false,true})for(unsigned build=semi?1:0;build<2;++build)for(bool no_rows:{false,true})for(bool enabled:{false,true}) {
                auto bound=make_bound(semi,null_safe);
                if(null_safe) {
                    auto &g=bound.graph->operators;
                    LocalPlanNode filter;filter.id=5;filter.kind=LocalNodeKind::Filter;filter.children={build+1};filter.schema=schema;
                    filter.predicate=comparison_expression("=",integer_expression(1),integer_expression(1));
                    LocalPlanNode project;project.id=4;project.kind=LocalNodeKind::Project;project.children={5};project.schema=schema;
                    for(const auto &field:schema)project.expressions.push_back(column(0,field));
                    g.nodes[2].children[build]=4;g.nodes.push_back(filter);g.nodes.push_back(project);
                }
                TableDefinition left({a,b,a},schema),right({no_rows?empty:r},schema);
                // Intentionally supplied planning hints, never an exact runtime size assertion.
                left.statistics=TableStatistics{build==0?12u:200001u,build==0?1024u:16777216u};
                right.statistics=TableStatistics{build==1?12u:200001u,build==1?1024u:16777216u};
                RelationalOptimizerOptions options;
                if (!enabled) set_optimizer_rule(options,"auto-mapjoin",false);
                options.remove_identity_project=false;
                ScanPlanningOptions scan;scan.max_partition_bytes=1;
                const auto compiled=compile_bound_graph(bound,{{"map-left",left},{"map-right",right}},3,JoinStrategy::Auto,scan,options);
                const auto &choice=compiled.bindings.back().decision;
                require((choice.inputs[build].distribution==DataDistribution::Broadcast)==enabled,"MapJoin selected wrong build side or ignored switch");
                size_t hashes=0,broadcasts=0;for(const auto &stage:compiled.plan.stages)for(const auto &e:stage.exchanges){hashes+=e.kind==ExchangeKind::Hash;broadcasts+=e.kind==ExchangeKind::Broadcast;}
                require(hashes==(enabled?0u:2u) && broadcasts==(enabled?1u:0u),"initial MapJoin did not replace Hash Exchanges");
                const auto label=std::to_string(semi)+std::to_string(null_safe)+std::to_string(build)+std::to_string(no_rows)+std::to_string(enabled);
                NetworkCoordinator coordinator(root/("map-"+label),{server.endpoint()});
                const auto output=coordinator.execute(decode_plan(encode_plan(compiled.plan,"map"),"map"));
                const auto left_files="["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"]";
                const auto expected="SELECT l.k,l.v"+std::string(semi?"":",r.k,r.v")+" FROM read_parquet("+left_files+") l "+(semi?"SEMI JOIN ":"JOIN ")+"read_parquet("+sql_string((no_rows?empty:r).string())+") r ON l.k "+(null_safe?"IS NOT DISTINCT FROM":"=")+" r.k";
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                require(db.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,"MapJoin changed NULL/duplicate/empty bag semantics");
            }
            for(unsigned guard=0;guard<7;++guard) {
                auto bound=make_bound(false,false);TableDefinition left({a},schema),right({r},schema);
                if(guard!=0)right.statistics=TableStatistics{12,1024};
                if(guard==1)right.statistics->rows=100001;
                if(guard==2)right.statistics->data_bytes=8388609;
                if(guard==3)right.statistics->data_bytes=8388608; // 16-way fanout exceeds transfer hint budget.
                if(guard==6)bound.graph->operators.nodes[2].kind=LocalNodeKind::LeftJoin;
                if(guard==5){auto &g=bound.graph->operators;auto filter=g.nodes[1];filter.id=4;filter.input_port=0;filter.kind=LocalNodeKind::Filter;filter.children={2};filter.predicate=comparison_expression(">",cast_expression(column(0,schema[1]),{TypeKind::Integer}),integer_expression(0));g.nodes.push_back(filter);g.nodes[2].children[1]=4;}
                RelationalOptimizerOptions options;options.physical.auto_map_join=true;
                const auto planned=plan_bound_graph(bound,{{"map-left",left},{"map-right",right}},guard==3?16:3,guard==4?JoinStrategy::Shuffle:JoinStrategy::Auto,options);
                const auto &choice=planned.bindings.back().decision;
                require(choice.inputs[0].distribution==DataDistribution::Hash && choice.inputs[1].distribution==DataDistribution::Hash,"MapJoin ignored missing/large/fallible/forced-Shuffle guard");
            }
            std::cout<<"PASS initial MapJoin on/off: both inner build sides, SemiJoin, NULL-safe keys, empty/duplicate bags, size guards and explicit Shuffle\n";
        }
        if(argc==2 && std::string(argv[1])=="--exchange-reuse-only"){
            std::cout<<"artifacts="<<root<<'\n';return 0;
        }

        for(auto key_type:{TypeKind::Uuid,TypeKind::Blob,TypeKind::Timestamp,TypeKind::Time,TypeKind::TimestampTz,TypeKind::TinyInt,TypeKind::UTinyInt,TypeKind::USmallInt,TypeKind::UInteger,TypeKind::UBigInt}){
            const auto label=type_sql({key_type});
            const auto ua=root/(label+"-a.parquet"),ub=root/(label+"-b.parquet"),ur=root/(label+"-r.parquet");
            for(const auto &pair:std::vector<std::pair<fs::path,fs::path>>{{a,ua},{b,ub},{r,ur}})
                db.query(std::string("COPY (SELECT CASE WHEN k IS NULL THEN NULL ELSE ")+(widened_integer_type({key_type})!=DataType{key_type}?"(k%100)::"+label:key_type==TypeKind::Time?"(TIME '00:00:00' + k * INTERVAL '1 microsecond')":key_type==TypeKind::TimestampTz?"to_timestamp(k/8.0)":key_type==TypeKind::Timestamp?"make_timestamp(k)":key_type==TypeKind::Uuid?"md5(k::VARCHAR)::UUID":"from_hex(lpad(hex(k),8,'0'))")+" END k,v FROM read_parquet("+sql_string(pair.first.string())+")) TO "+sql_string(pair.second.string())+" (FORMAT PARQUET)");
            auto uuid_plan=fixture({ua,ub},ur);
            std::function<Expression(const Expression &)> rewrite=[&](const Expression &e)->Expression{
                auto value=*e;if(value.kind==ExpressionKind::Column && (value.column_id==17 || value.column_id==101))value.type={key_type};
                value.children.clear();for(const auto &child:e->children)value.children.push_back(rewrite(child));
                return std::make_shared<const BoundExpression>(std::move(value));
            };
            for(auto &stage:uuid_plan.stages){auto &local=*stage.local_plan;local.version=widened_integer_type({key_type})!=DataType{key_type}?44:(key_type==TypeKind::Time || key_type==TypeKind::TimestampTz)?43:key_type==TypeKind::Timestamp?42:key_type==TypeKind::Uuid?40:41;
                for(auto &port:local.inputs)for(auto &field:port.schema)if(field.name=="k")field.type={key_type};
                for(auto &node:local.nodes){
                    for(auto &field:node.schema)if(field.name=="k")field.type={key_type};
                    for(auto &e:node.expressions)e=rewrite(e);if(node.predicate)node.predicate=rewrite(*node.predicate);
                    for(auto &aggregate:node.aggregates)if(aggregate.argument)aggregate.argument=rewrite(*aggregate.argument);
                }
            }
            const auto wire=encode_plan(uuid_plan,"uuid");auto restored=decode_plan(wire,"uuid");
            require(encode_plan(restored,"uuid")==wire,"UUID saved execution plan changed");
            const auto job=root/(label+"-persisted");std::string query;
            {NetworkCoordinator coordinator(job,{server.endpoint()});query=coordinator.query_id();equivalent(db,coordinator.execute(restored),ua,ub,ur);}
            {
                const auto checkpoint=live_plan_diagnostics(job,query);
                size_t uuid_fields=0;
                for(const auto &stage:checkpoint.plan.stages)for(const auto &node:stage.local_plan->nodes)
                    for(const auto &field:node.schema)if(field.name=="k"){
                        require(field.type==DataType{key_type},"UUID checkpoint lost schema");++uuid_fields;
                    }
                require(uuid_fields>0,"UUID checkpoint has no key fields");
                equivalent(db,job/"result.parquet",ua,ub,ur);
            }
        }
        for(auto kind:{TypeKind::SmallInt,TypeKind::Float,TypeKind::Boolean}){
            const DataType number{kind};const auto label=type_sql(number);Schema schema{{1,"value",number,true}};const auto file=root/(label+"-source.parquet");
            db.query("COPY (SELECT v::"+label+" AS value FROM "+(kind==TypeKind::Boolean?"(VALUES (true),(false),(NULL),(true),(false))":kind==TypeKind::Float?"(VALUES (-2.5),(1.5),(NULL),(1.5),(0))":"(VALUES (-32768),(32767),(NULL),(1),(1))")+" t(v)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
            for(bool grouped:{false,true}){
                BoundPlan bound;bound.format_version=4;bound.graph=BoundOperatorGraph{};auto &g=*bound.graph;
                g.sources={{1,"small","s",TableDefinition({},schema)}};g.operators.version=kind==TypeKind::Float?22:21;g.operators.inputs={{1,schema}};
                LocalPlanNode input;input.id=1;input.input_port=1;input.schema=schema;
                auto value=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,number,true,0,1,{},"value",0,{}});
                LocalPlanNode aggregate;aggregate.id=2;aggregate.kind=LocalNodeKind::Aggregate;aggregate.children={1};
                if(grouped){aggregate.expressions={value};aggregate.schema.push_back({9,"key",number,true});}
                aggregate.schema.push_back({10,"rows",{},false});aggregate.schema.push_back({11,"total",kind==TypeKind::Boolean?number:sum_type(number),true});
                aggregate.aggregates={{LocalAggregateKind::CountStar,{}},{kind==TypeKind::Boolean?LocalAggregateKind::Min:LocalAggregateKind::Sum,value}};
                if(kind==TypeKind::Boolean){aggregate.schema.push_back({12,"any",number,true});aggregate.aggregates.push_back({LocalAggregateKind::Max,value});}
                g.operators.nodes={input,aggregate};g.operators.outputs={{0,2,true}};
                auto compiled=compile_bound_graph(bound,{{"small",TableDefinition({file,file},schema)}},3,JoinStrategy::Auto);
                if(kind==TypeKind::Boolean){unsigned aggregate_nodes=0;
                    for(const auto &stage:compiled.plan.stages)if(stage.local_plan)for(const auto &node:stage.local_plan->nodes)if(node.kind==LocalNodeKind::Aggregate)++aggregate_nodes;
                    require(aggregate_nodes>=2,"boolean aggregate did not retain Partial/Merge stages");
                }
                auto wire=encode_plan(compiled.plan,"smallint");require(encode_plan(decode_plan(wire,"smallint"),"smallint")==wire,"SMALLINT persistence");
                NetworkCoordinator coordinator(root/(label+(grouped?"-grouped":"-global")),{server.endpoint()});auto output=coordinator.execute(compiled.plan);
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                const auto expected="SELECT "+std::string(grouped?"value,":"")+"count(*),"+std::string(kind==TypeKind::Boolean?"min":"sum")+"(value)"+std::string(kind==TypeKind::Boolean?",max(value)":"")+" FROM read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+"])"+(grouped?" GROUP BY value":"");
                require(db.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"SMALLINT shuffle/group/global/NULL/duplicate mismatch");
            }
        }
        {
            Schema schema{{1,"id",{},false},{2,"key",{TypeKind::Integer},true},{3,"label",{TypeKind::Varchar},true}};
            const auto first=root/"topk-a.parquet",second=root/"topk-b.parquet",empty=root/"topk-empty.parquet";
            for(unsigned part=0;part<2;++part)db.query("COPY (SELECT i::BIGINT id,CASE WHEN i%7=0 THEN NULL ELSE (i%4)::INTEGER END AS key,CASE WHEN i%5=0 THEN NULL WHEN i%2=0 THEN '你好' ELSE 'abc' END::VARCHAR AS label FROM range("+std::to_string(part*200)+","+std::to_string((part+1)*200)+") t(i)) TO "+sql_string((part?second:first).string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT * FROM read_parquet("+sql_string(first.string())+") WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
            for(unsigned mode=0;mode<6;++mode){
                BoundPlan bound;bound.format_version=4;bound.graph=BoundOperatorGraph{};auto &g=*bound.graph;g.sources={{1,"top","t",TableDefinition({},schema)}};g.operators.version=2;g.operators.inputs={{1,schema}};
                LocalPlanNode source;source.id=1;source.input_port=1;source.schema=schema;
                LocalPlanNode sort;sort.id=2;sort.kind=LocalNodeKind::Sort;sort.children={1};sort.schema=schema;
                sort.sort_keys={{column(0,schema[1]),bool(mode%2),bool(mode%3)},{column(0,schema[2]),true,false},{column(0,schema[0]),false,false}};
                LocalPlanNode limit;limit.id=3;limit.kind=LocalNodeKind::Limit;limit.children={2};limit.schema=schema;limit.limit=mode==3?0:mode==4?1000:7;limit.offset=mode==2?800:mode==1?3:0;
                g.operators.nodes={source,sort,limit};g.operators.outputs={{0,3,true}};const auto original=encode_bound_plan(bound);
                const std::vector<fs::path> files=mode==5?std::vector<fs::path>{empty,empty}:std::vector<fs::path>{first,second,first,empty};TableCatalog catalog{{"top",TableDefinition(files,schema)}};
                std::string paths="[";for(const auto &file:files){if(paths.size()>1)paths+=",";paths+=sql_string(file.string());}paths+="]";
                const auto ordered="SELECT * FROM read_parquet("+paths+") ORDER BY key "+std::string(mode%2?"DESC":"ASC")+(mode%3?" NULLS FIRST":" NULLS LAST")+",label DESC NULLS LAST,id ASC NULLS LAST LIMIT "+std::to_string(*limit.limit)+" OFFSET "+std::to_string(limit.offset);
                for(bool optimized:{false,true}){
                    RelationalOptimizerOptions options;options.top_k_threshold=optimized?2147483632ULL:0;
                    const auto planned=compile_bound_graph(bound,catalog,3,JoinStrategy::Auto,{},options);
                    const bool zero=*limit.limit==0;
                    require(planned.bindings.back().decision.implementation==(zero?RelationalImplementation::Partition:optimized?RelationalImplementation::GlobalTopK:RelationalImplementation::GlobalLimit),"TopK physical selection");
                    unsigned local_nodes=0,global_nodes=0;
                    for(const auto &stage:planned.plan.stages)if(stage.local_plan)for(const auto &node:stage.local_plan->nodes){
                        if(node.kind==LocalNodeKind::LocalTopK){++local_nodes;require(node.limit==std::optional<uint64_t>(*limit.limit+limit.offset) && !node.offset && stage.local_plan->version>=24,"wrong candidate bound/version");}
                        if(node.kind==LocalNodeKind::Sort){++global_nodes;require(stage.tasks.size()==1,"global sort lost one Task");}
                    }
                    if(*limit.limit)require(bool(local_nodes)==optimized && global_nodes==1,"TopK omitted final sort or claimed global candidate order");
                    else {
                        require(!local_nodes && !global_nodes,"zero LIMIT retained sorting");
                        bool empty_node=false;
                        for(const auto &stage:planned.plan.stages){
                            for(const auto &node:stage.local_plan->nodes)empty_node|=node.kind==LocalNodeKind::Empty;
                            for(const auto &task:stage.tasks)require(task.inputs.empty(),"zero LIMIT initialized an input");
                        }
                        require(empty_node,"zero LIMIT did not lower to Empty");
                        require(planned.bindings.size()==1 && planned.plan.stages.size()==1,"zero LIMIT kept unused bindings/Stages");
                    }
                    if(optimized)require(std::none_of(planned.bindings.begin(),planned.bindings.end(),[](const auto &binding){return binding.node==2;}),"candidate bag claimed complete logical Sort binding");
                    const auto wire=encode_plan(planned.plan,"topk");require(encode_plan(decode_plan(wire,"topk"),"topk")==wire,"TopK saved plan");
                    NetworkCoordinator coordinator(root/("topk-"+std::to_string(mode)+(optimized?"-on":"-off")),{server.endpoint()});const auto result=coordinator.execute(planned.plan);
                    const auto actual="SELECT row_number() OVER() pos,* FROM read_parquet("+sql_string(result.string())+")";
                    const auto expected="SELECT row_number() OVER() pos,* FROM ("+ordered+") expected";
                    require(db.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"TopK changed row order, duplicates, NULL or offset");
                }
                require(encode_bound_plan(bound)==original,"TopK mutated cached BoundPlan");
                if(mode==0){
                    auto single=bound;auto &ops=single.graph->operators;LocalPlanNode count;count.id=4;count.kind=LocalNodeKind::Aggregate;count.children={1};count.schema={{10,"rows",{},false}};count.aggregates={{LocalAggregateKind::CountStar,{}}};
                    auto ordered=ops.nodes[1];ordered.children={4};ordered.schema=count.schema;ordered.sort_keys={{column(0,count.schema[0]),false,false}};
                    auto limited=ops.nodes[2];limited.schema=count.schema;ops.nodes={ops.nodes[0],count,ordered,limited};
                    auto planned=plan_bound_graph(single,catalog,3,JoinStrategy::Auto);require(planned.bindings.back().decision.implementation==RelationalImplementation::GlobalLimit,"TopK added redundant candidates to proven Single input");
                }
                for(unsigned fallback=0;fallback<3;++fallback){auto plain=bound;auto &l=plain.graph->operators.nodes.back();RelationalOptimizerOptions options;
                    if(fallback==0)l.limit.reset();
                    if(fallback==1){l.limit=INT64_MAX;l.offset=INT64_MAX;}
                    if(fallback==2)options.top_k_threshold=*l.limit+l.offset;
                    auto planned=plan_bound_graph(plain,catalog,3,JoinStrategy::Auto,options);
                    if(l.limit==std::optional<uint64_t>(0))require(planned.bindings.back().decision.implementation==RelationalImplementation::Partition,"zero LIMIT fallback did not use Empty");
                    else require(planned.bindings.back().decision.implementation==RelationalImplementation::GlobalLimit,"TopK fallback boundary ignored");
                }
            }
        }
        {
            for(unsigned mode=0;mode<15;++mode){
                const bool grouped=mode<7?mode!=0:mode%2==0;
                auto query=relational_complete_aggregate_fixture({{1,"k",{},true},{2,"v",{},true}},grouped);
                if(mode>=2 && grouped){
                    auto &aggregate=query.graph->operators.nodes.back();
                    aggregate.expressions.push_back(mode==2?aggregate.expressions.front():integer_expression(7));
                    aggregate.schema.insert(aggregate.schema.begin()+1,{102,"extra",{},mode==2});
                }
                if(mode==4){query.graph->operators.version=4;query.graph->operators.nodes.back().aggregates[1].kind=LocalAggregateKind::Average;}
                if(mode>=5){
                    query.graph->operators.version=17;auto &aggregate=query.graph->operators.nodes.back();
                    aggregate.aggregates.back().distinct=true;
                    if(mode==6){aggregate.aggregates[1].kind=LocalAggregateKind::Average;aggregate.aggregates[1].distinct=true;}
                }
                const char *statistic=mode==4 || mode==6?"avg":"stddev_samp";
                if(mode>=7){
                    const auto index=(mode-7)%4;const LocalAggregateKind kinds[]={LocalAggregateKind::StddevSamp,LocalAggregateKind::VarianceSamp,LocalAggregateKind::VariancePop,LocalAggregateKind::StddevPop};
                    const char *names[]={"stddev_samp","var_samp","var_pop","stddev_pop"};statistic=names[index];
                    query.graph->operators.version=23;auto &aggregate=query.graph->operators.nodes.back();aggregate.aggregates[1].kind=kinds[index];aggregate.aggregates[1].distinct=mode>=11;
                }
                TableCatalog sources{{"source",TableDefinition({a,b,a},query.graph->sources[0].definition.schema)}};
                const auto planned=compile_bound_graph(query,sources,3,JoinStrategy::Auto);
                const auto &binding=planned.bindings.back();
                require(binding.decision.implementation==RelationalImplementation::CompleteAggregate,"complete-only aggregate used scalar partial merge");
                require(binding.decision.inputs[0].distribution==(grouped?DataDistribution::Hash:DataDistribution::Gather),"complete aggregate input domain");
                auto encoded=encode_plan(planned.plan,"complete-aggregate");
                require(encode_plan(decode_plan(encoded,"complete-aggregate"),"complete-aggregate")==encoded,"v3 aggregate execution wire");
                NetworkCoordinator coordinator(root/("complete-"+std::to_string(mode)),{server.endpoint()});
                auto result=coordinator.execute(planned.plan);
                const auto actual="SELECT "+std::string(grouped?(mode>=2?"key,extra,":"key,"):"")+"ndv,round(sd,10) sd,n,total FROM read_parquet("+sql_string(result.string())+")";
                const auto expected="SELECT "+std::string(grouped?(mode==2?"k,k,":mode>=3?"k,7::BIGINT,":"k,"):"")+"count(DISTINCT v) ndv,round("+statistic+"("+(mode==6 || mode>=11?"DISTINCT ":"")+"v),10) sd,count(v) n,sum("+(mode>=5?"DISTINCT ":"")+"v)::DECIMAL(38,0) total FROM read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])"+(grouped?" GROUP BY k":"");
                require(db.query("("+actual+" EXCEPT ALL "+expected+") UNION ALL ("+expected+" EXCEPT ALL "+actual+")").rows==0,"complete aggregate duplicate/NULL domain mismatch");
            }
        }
        {
            const auto left=root/"nested-left.parquet",right=root/"nested-right.parquet",empty=root/"nested-empty.parquet";
            db.query("COPY (SELECT k::BIGINT k,v::BIGINT v,g::BIGINT tag FROM (VALUES (1,10,1),(1,10,1),(NULL,NULL,2)) t(k,v,g)) TO "+sql_string(left.string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT k::BIGINT k,v::BIGINT v,g::BIGINT tag FROM (VALUES (2,5,1),(3,20,2),(NULL,NULL,2)) t(k,v,g)) TO "+sql_string(right.string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT * FROM read_parquet("+sql_string(left.string())+") WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
            for(bool scalar:{false,true})for(bool condition:{false,true})for(unsigned empty_side=0;empty_side<3;++empty_side){
                auto bound=scalar?relational_scalar_cross_fixture(condition):relational_nested_loop_fixture(condition);const auto schema=bound.graph->sources.front().definition.schema;
                const auto l=empty_side==1?empty:left,r=empty_side==2?empty:right;
                ScanPlanningOptions scan;scan.max_partition_bytes=1;
                auto compiled=compile_bound_graph(bound,{{"left",TableDefinition({l,l},schema)},{"right",TableDefinition({r,r},schema)}},3,JoinStrategy::Auto,scan);
                const auto join=std::find_if(compiled.bindings.begin(),compiled.bindings.end(),[](const auto &b){return b.node==3;});
                require(join!=compiled.bindings.end() && join->decision.implementation==RelationalImplementation::BroadcastNestedLoopJoin,"nested loop decision");
                require(join->decision.inputs[scalar?0:1].distribution==DataDistribution::Broadcast,"nested broadcast side");
                auto wire=encode_plan(compiled.plan,"nested");require(encode_plan(decode_plan(wire,"nested"),"nested")==wire,"nested saved plan");
                for(unsigned fault=0;fault<2;++fault){
                    auto malformed=compiled.plan;bool changed=false;
                    for(auto &stage:malformed.stages)for(auto &task:stage.tasks)for(auto &port:task.input_ports)
                        if(port.kind==PartitionReadKind::Broadcast && !changed){
                            if(fault==0)port.kind=PartitionReadKind::Narrow;
                            else {task.inputs.erase(task.inputs.begin()+port.inputs.back());port.inputs.pop_back();}
                            changed=true;
                        }
                    require(changed,"nested test lacks Broadcast");bool rejected=false;
                    try{validate_plan(malformed);}catch(const std::exception &){rejected=true;}
                    require(rejected,"malformed nested pair coverage accepted");
                }
                NetworkCoordinator coordinator(root/("nested-"+std::to_string(scalar)+"-"+std::to_string(condition)+"-"+std::to_string(empty_side)),{server.endpoint()});
                const auto output=coordinator.execute(compiled.plan);
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                const auto left_sql="read_parquet(["+sql_string(l.string())+","+sql_string(l.string())+"])";
                const auto expected="SELECT a.v probe,b.v build,a.k k FROM "+
                    (scalar?"(SELECT max(k) k,max(v) v,max(tag) tag FROM "+left_sql+")":left_sql)+
                    " a CROSS JOIN read_parquet(["+sql_string(r.string())+","+sql_string(r.string())+"]) b"+(condition?" WHERE a.v>b.v":"");
                require(db.query("("+actual+" EXCEPT ALL "+expected+") UNION ALL ("+expected+" EXCEPT ALL "+actual+")").rows==0,"nested duplicate/NULL/empty pair coverage");
            }
        }
        {
            const auto left=root/"set-left.parquet",right=root/"set-right.parquet",empty=root/"set-empty.parquet";
            db.query("COPY (SELECT k::VARCHAR AS k,v::DECIMAL(20,2) AS v,d::DATE AS d FROM (VALUES ('a',1.25,'2000-01-01'),('a',1.25,'2000-01-01'),('b',2.50,NULL),(NULL,3.75,NULL),(NULL,3.75,NULL),(NULL,NULL,NULL),('z',999999999999999999.99,NULL)) t(k,v,d)) TO "+sql_string(left.string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT k::VARCHAR AS k,v::DECIMAL(20,2) AS v,d::DATE AS d FROM (VALUES ('a',1.25,'2000-01-01'),(NULL,3.75,NULL),(NULL,NULL,NULL),('c',9.50,'2001-01-01')) t(k,v,d)) TO "+sql_string(right.string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT * FROM read_parquet("+sql_string(left.string())+") WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
            for(auto kind:{LocalNodeKind::Intersect,LocalNodeKind::IntersectAll,LocalNodeKind::Except,LocalNodeKind::ExceptAll})for(unsigned empty_side=0;empty_side<4;++empty_side){
                auto bound=relational_set_fixture(kind);const auto schema=bound.graph->sources.front().definition.schema;
                const auto l=(empty_side&1)?empty:left,r=(empty_side&2)?empty:right;
                ScanPlanningOptions scan;scan.max_partition_bytes=1;
                auto compiled=compile_bound_graph(bound,{{"left",TableDefinition({l,l,l},schema)},{"right",TableDefinition({r,r},schema)}},3,JoinStrategy::Auto,scan);
                require(compiled.bindings.back().decision.implementation==RelationalImplementation::HashSetOperation,"set operation must shuffle complete equality classes");
                const auto wire=encode_plan(compiled.plan,"sets");require(encode_plan(decode_plan(wire,"sets"),"sets")==wire,"set saved plan roundtrip");
                auto malformed=compiled.plan;bool changed=false,rejected=false;
                for(auto &stage:malformed.stages)for(auto &task:stage.tasks)for(auto &port:task.input_ports)
                    if(!changed && (port.kind==PartitionReadKind::Gather || port.kind==PartitionReadKind::Shuffle)){port.kind=PartitionReadKind::Narrow;if(port.inputs.size()>1)port.inputs.pop_back();changed=true;}
                try{validate_plan(malformed);}catch(const std::exception &){rejected=true;}require(changed && rejected,"set operation accepted incomplete input bag");
                NetworkCoordinator coordinator(root/("set-"+std::to_string(unsigned(kind))+"-"+std::to_string(empty_side)),{server.endpoint()});
                const auto output=coordinator.execute(compiled.plan);const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                const std::string operation=kind==LocalNodeKind::Intersect?" INTERSECT ":kind==LocalNodeKind::IntersectAll?" INTERSECT ALL ":kind==LocalNodeKind::Except?" EXCEPT ":" EXCEPT ALL ";
                const auto expected="SELECT * FROM read_parquet(["+sql_string(l.string())+","+sql_string(l.string())+","+sql_string(l.string())+"])"+operation+"SELECT * FROM read_parquet(["+sql_string(r.string())+","+sql_string(r.string())+"])";
                require(db.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"set NULL/duplicate/empty bag mismatch");
            }
        }
        {
            for(unsigned empty=0;empty<4;++empty){
                auto bound=relational_set_fixture(LocalNodeKind::Intersect);auto &g=bound.graph->operators;g.version=15;const auto schema=g.inputs[0].schema;
                LocalPlanNode project;project.id=4;project.kind=LocalNodeKind::Project;project.children={2};project.schema={schema[1]};project.expressions={column(0,schema[1])};
                auto &mark=g.nodes.back();mark.kind=LocalNodeKind::LeftMarkJoin;mark.children={1,4};mark.schema=schema;mark.schema.push_back({4,"matched",{TypeKind::Boolean},true});mark.predicate=comparison_expression("=",column(0,schema[1]),column(1,project.schema[0]));
                g.nodes.insert(g.nodes.end()-1,project);validate_bound_plan(bound);
                const auto l=root/((empty&1)?"set-empty.parquet":"set-left.parquet"),r=root/((empty&2)?"set-empty.parquet":"set-right.parquet");ScanPlanningOptions scan;scan.max_partition_bytes=1;
                auto compiled=compile_bound_graph(bound,{{"left",TableDefinition({l,l},schema)},{"right",TableDefinition({r,r},schema)}},3,JoinStrategy::Auto,scan);
                auto wire=encode_plan(compiled.plan,"mark");require(encode_plan(decode_plan(wire,"mark"),"mark")==wire,"mark persistence");
                auto malformed=compiled.plan;bool changed=false,rejected=false;for(auto &stage:malformed.stages)for(auto &task:stage.tasks)for(auto &port:task.input_ports)if(!changed && port.kind==PartitionReadKind::Broadcast){port.kind=PartitionReadKind::Narrow;if(port.inputs.size()>1)port.inputs.pop_back();changed=true;}
                try{validate_plan(malformed);}catch(const std::exception &){rejected=true;}require(changed && rejected,"mark accepted incomplete RHS");
                NetworkCoordinator coordinator(root/("mark-"+std::to_string(empty)),{server.endpoint()});const auto output=coordinator.execute(compiled.plan);const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                const auto expected="SELECT a.*,a.v IN (SELECT v FROM read_parquet(["+sql_string(r.string())+","+sql_string(r.string())+"])) FROM read_parquet(["+sql_string(l.string())+","+sql_string(l.string())+"]) a";
                require(db.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"mark true/false/NULL/empty/duplicate mismatch");
            }
        }
        {
            Schema schema{{1,"value",{},true}};
            for(unsigned count=0;count<4;++count){
                auto file=root/("scalar-source-"+std::to_string(count)+".parquet");
                db.query("COPY (SELECT CASE WHEN i=0 THEN NULL ELSE i END::BIGINT AS value FROM range("+std::to_string(count)+") t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
                BoundPlan bound;bound.format_version=4;bound.graph=BoundOperatorGraph{};auto &g=*bound.graph;
                g.sources={{1,"scalar","s",TableDefinition({},schema)}};g.operators.version=13;g.operators.inputs={{1,schema}};
                LocalPlanNode input;input.id=1;input.input_port=1;input.schema=schema;
                LocalPlanNode scalar;scalar.id=2;scalar.kind=LocalNodeKind::ScalarSubquery;scalar.children={1};scalar.schema=schema;
                g.operators.nodes={input,scalar};g.operators.outputs={{0,2,true}};
                auto compiled=compile_bound_graph(bound,{{"scalar",TableDefinition({file},schema)}},3,JoinStrategy::Auto);
                auto wire=encode_plan(compiled.plan,"scalar");require(encode_plan(decode_plan(wire,"scalar"),"scalar")==wire,"scalar persistence");
                NetworkCoordinator coordinator(root/("scalar-run-"+std::to_string(count)),{server.endpoint()});
                bool rejected=false;try{const auto output=coordinator.execute(compiled.plan);require(count<2,"scalar accepted many rows");
                    require(db.query("SELECT * FROM read_parquet("+sql_string(output.string())+") WHERE value IS NULL").rows==1,"scalar empty/NULL did not yield one NULL");
                }catch(const std::exception &error){rejected=std::string(error.what()).find("more than one row")!=std::string::npos;if(!rejected)throw;}
                require(rejected==(count>1),"scalar cardinality mismatch");
            }
        }
        {
            const auto file=root/"set-left.parquet";
            for(unsigned first=0;first<3;++first)for(bool descending:{false,true})for(bool nulls_first:{false,true}){
                auto bound=relational_window_fixture(0);auto &graph=bound.graph->operators;
                graph.version=8;graph.nodes.pop_back();const auto source=graph.nodes[0];
                LocalPlanNode sort;sort.id=3;sort.kind=LocalNodeKind::Sort;sort.children={source.id};sort.schema=source.schema;
                sort.sort_keys.push_back({column(0,source.schema[first]),descending,nulls_first});
                std::string ordering=sql_identifier(source.schema[first].name)+(descending?" DESC":" ASC")+(nulls_first?" NULLS FIRST":" NULLS LAST");
                for(unsigned i=0;i<source.schema.size();++i)if(i!=first){sort.sort_keys.push_back({column(0,source.schema[i]),false,false});ordering+=","+sql_identifier(source.schema[i].name)+" ASC NULLS LAST";}
                graph.nodes.push_back(sort);graph.outputs={{0,3,true}};
                ScanPlanningOptions scan;scan.max_partition_bytes=1;
                auto compiled=compile_bound_graph(bound,{{"left",TableDefinition({file,file,file},source.schema)}},3,JoinStrategy::Auto,scan);
                require(compiled.bindings.back().decision.implementation==RelationalImplementation::RangeSort,"terminal global sort did not choose Range Shuffle");
                const auto wire=encode_plan(compiled.plan,"range");require(encode_plan(decode_plan(wire,"range"),"range")==wire,"range plan persistence");
                for(unsigned fault=0;fault<4;++fault){auto bad=compiled.plan;bool changed=false;
                    for(auto &stage:bad.stages)for(auto &task:stage.tasks)for(auto &port:task.input_ports)if(!changed && port.kind==PartitionReadKind::Shuffle){
                        if(fault==0)port.kind=PartitionReadKind::Narrow;
                        if(fault==1){for(auto &node:stage.local_plan->nodes)if(node.kind==LocalNodeKind::PartitionSort)node.sort_keys[0].descending=!node.sort_keys[0].descending;}
                        if(fault==2)task.inputs[port.inputs[0]].producer->partition=(task.id+1)%3;
                        if(fault==3){task.local_plan=*stage.local_plan;for(auto &node:task.local_plan->nodes)if(node.kind==LocalNodeKind::PartitionSort){node.sort_keys[0].nulls_first=!node.sort_keys[0].nulls_first;}}
                        changed=true;
                    }
                    bool rejected=false;try{validate_plan(bad);}catch(const std::exception &){rejected=true;}require(changed && rejected,"invalid range order accepted");
                }
                NetworkCoordinator coordinator(root/("range-"+std::to_string(first)+"-"+std::to_string(descending)+"-"+std::to_string(nulls_first)),{server.endpoint()});
                const auto output=coordinator.execute(compiled.plan);
                const auto actual="SELECT row_number() OVER () __pos,* FROM read_parquet("+sql_string(output.string())+")";
                const auto expected="SELECT row_number() OVER (ORDER BY "+ordering+") __pos,* FROM read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+","+sql_string(file.string())+"])";
                require(db.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"range sort lost global row order/NULL/duplicates");
            }
        }
        {
            for(bool computed:{false,true})for(bool distinct:{false,true})for(bool empty:{false,true}){
                auto bound=relational_grouping_fixture(computed,distinct);const auto source=bound.graph->operators.inputs.front().schema;
                const auto file=root/(empty?"set-empty.parquet":"set-left.parquet");ScanPlanningOptions scan;scan.max_partition_bytes=1;
                auto compiled=compile_bound_graph(bound,{{"left",TableDefinition({file,file,file},source)}},3,JoinStrategy::Auto,scan);
                if(computed) {
                    size_t unions=0;
                    for(const auto &stage:compiled.plan.stages)if(stage.local_plan)
                        for(const auto &node:stage.local_plan->nodes)unions+=node.kind==LocalNodeKind::UnionAll;
                    require(unions==2,"grouping input Union was duplicated across grouping domains");
                }
                auto wire=encode_plan(compiled.plan,"grouping");require(encode_plan(decode_plan(wire,"grouping"),"grouping")==wire,"grouping saved plan");
                auto malformed=compiled.plan;bool changed=false,rejected=false;
                for(auto &stage:malformed.stages)for(auto &task:stage.tasks)for(auto &port:task.input_ports)if(!changed && (port.kind==PartitionReadKind::Gather || port.kind==PartitionReadKind::Shuffle)){port.kind=PartitionReadKind::Narrow;if(port.inputs.size()>1)port.inputs.pop_back();changed=true;}
                try{validate_plan(malformed);}catch(const std::exception &){rejected=true;}require(changed && rejected,"grouping accepted incomplete domain");
                NetworkCoordinator coordinator(root/(std::string(empty?"grouping-empty":"grouping-data")+(computed?"-shared":"-direct")+(distinct?"-distinct":"-all")),{server.endpoint()});
                const auto output=coordinator.execute(compiled.plan);const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                std::string files;
                for(unsigned i=0;i<(computed?6u:3u);++i){if(i)files+=',';files+=sql_string(file.string());}
                const auto expected="SELECT k,d,sum("+std::string(distinct?"DISTINCT ":"")+"v),count("+(distinct?"DISTINCT ":"")+"v),count(*),grouping(k,d) FROM read_parquet(["+files+"]) GROUP BY GROUPING SETS ((k,d),(k),(),(k,d),())";
                require(db.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"grouping NULL/subtotal/duplicate/empty mismatch");
            }
        }
        {
            const auto left=root/"set-left.parquet",empty=root/"set-empty.parquet";
            unsigned distinct_cases=0;
            for(unsigned mode=0;mode<6;++mode)for(bool no_rows:{false,true}){
                auto bound=relational_window_fixture(0);auto &graph=bound.graph->operators;graph.version=16;const auto schema=bound.graph->sources.front().definition.schema;
                auto &node=graph.nodes.back();node.kind=LocalNodeKind::Aggregate;node.schema.clear();node.aggregates.clear();node.expressions.clear();
                std::string keys;
                if(mode<3){const size_t indices[]={0,2,1};for(unsigned i=0;i<=mode;++i){node.expressions.push_back(column(0,schema[indices[i]]));if(i)keys+=",";keys+=schema[indices[i]].name;}}
                if(mode==3){node.expressions={null_expression({TypeKind::Varchar}),integer_expression(1)};keys="NULL::VARCHAR,1::INTEGER";}
                if(mode==4){node.expressions={scalar_expression("lower",{column(0,schema[0])}),column(0,schema[2])};keys="lower(k),d";}
                if(mode==5){graph.version=22;node.expressions={cast_expression(arithmetic_expression(ExpressionKind::Add,column(0,schema[1]),decimal_expression("0.10")),{TypeKind::Float}),column(0,schema[0])};keys="CAST(v+0.10 AS REAL),k";}
                for(const auto &e:node.expressions){auto i=uint32_t(node.schema.size());node.schema.push_back({100+i,"key"+std::to_string(i),e->type,e->nullable});}
                const auto file=no_rows?empty:left;ScanPlanningOptions scan;scan.max_partition_bytes=1;
                auto compiled=compile_bound_graph(bound,{{"left",TableDefinition({file,file,file},schema)}},3,JoinStrategy::Auto,scan);
                require(compiled.bindings.back().decision.implementation==RelationalImplementation::PartialMergeAggregate,"group-only dedup did not select partial");
                unsigned aggregates=0;for(const auto &stage:compiled.plan.stages)if(stage.local_plan)for(const auto &n:stage.local_plan->nodes)if(n.kind==LocalNodeKind::Aggregate){require(n.aggregates.empty(),"dedup invented aggregate states");++aggregates;}
                require(aggregates==2,"dedup missing partial/final operators");
                const auto saved=encode_plan(compiled.plan,"distinct-local");require(encode_plan(decode_plan(saved,"distinct-local"),"distinct-local")==saved,"distinct saved plan");
                NetworkCoordinator coordinator(root/("distinct-local-"+std::to_string(mode)+"-"+std::to_string(no_rows)),{server.endpoint()});
                const auto output=coordinator.execute(compiled.plan);const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                const auto expected="SELECT DISTINCT "+keys+" FROM read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+","+sql_string(file.string())+"])";
                require(db.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"local distinct NULL/empty/constant/computed/duplicate mismatch");++distinct_cases;
            }
            require(distinct_cases==12,"local distinct network coverage not executed");
        }
        {
            const auto left=root/"set-left.parquet",empty=root/"set-empty.parquet";
            unsigned partial_count_cases=0;
            for(unsigned grouped=0;grouped<4;++grouped)for(bool no_rows:{false,true})for(bool distinct:{false,true}){
                auto bound=relational_window_fixture(0);auto &graph=bound.graph->operators;graph.version=31;const auto schema=bound.graph->sources.front().definition.schema;
                auto &node=graph.nodes.back();node.kind=LocalNodeKind::Aggregate;node.schema.clear();node.expressions.clear();node.aggregates.clear();
                const size_t group_indices[]={0,2,1};std::string group_sql;
                for(unsigned i=0;i<grouped;++i){auto index=group_indices[i];node.expressions.push_back(column(0,schema[index]));node.schema.push_back(schema[index]);if(i)group_sql+=",";group_sql+=schema[index].name;}
                node.aggregates={{LocalAggregateKind::Count,{},distinct,{column(0,schema[0]),column(0,schema[2])}},{LocalAggregateKind::CountStar,{}}};
                node.schema.push_back({4,"n",{},false});node.schema.push_back({5,"star",{},false});
                node.aggregates.push_back({LocalAggregateKind::Sum,column(0,schema[1])});node.schema.push_back({6,"total",sum_type(schema[1].type),true});
                node.aggregates.push_back({LocalAggregateKind::Min,column(0,schema[2])});node.schema.push_back({7,"first_date",schema[2].type,true});
                node.aggregates.push_back({LocalAggregateKind::Max,column(0,schema[1])});node.schema.push_back({8,"last_value",schema[1].type,true});
                const auto file=no_rows?empty:left;ScanPlanningOptions scan;scan.max_partition_bytes=1;
                auto compiled=compile_bound_graph(bound,{{"left",TableDefinition({file,file,file},schema)}},3,JoinStrategy::Auto,scan);
                require(compiled.bindings.back().decision.implementation==(distinct?RelationalImplementation::CompleteAggregate:RelationalImplementation::PartialMergeAggregate),"multi-count partial/complete selection");
                const auto saved=encode_plan(compiled.plan,"count-partial");require(encode_plan(decode_plan(saved,"count-partial"),"count-partial")==saved,"partial count saved plan");
                NetworkCoordinator coordinator(root/("count-partial-"+std::to_string(grouped)+"-"+std::to_string(no_rows)+"-"+std::to_string(distinct)),{server.endpoint()});
                const auto output=coordinator.execute(compiled.plan);const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                const auto count=distinct?"COUNT(DISTINCT CASE WHEN k IS NOT NULL AND d IS NOT NULL THEN (k,d) END)":"COUNT(CASE WHEN k IS NOT NULL AND d IS NOT NULL THEN 1 END)";
                const auto expected=std::string("SELECT ")+(grouped?group_sql+",":"")+count+",COUNT(*),SUM(v),MIN(d),MAX(v) FROM read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+","+sql_string(file.string())+"])"+(grouped?" GROUP BY "+group_sql:"");
                require(db.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"multi-count partial/complete NULL/empty/duplicate bag mismatch");
                ++partial_count_cases;
            }
            require(partial_count_cases==16,"partial count network coverage not executed");
        }
        {
            const auto left=root/"set-left.parquet",empty=root/"set-empty.parquet";
            unsigned multi_count_windows=0;
            for(unsigned partition=0;partition<4;++partition)for(bool no_rows:{false,true})for(unsigned mode=0;mode<4;++mode){
                if(partition==3 && mode>0)continue;
                const bool average=mode>0;auto bound=relational_window_fixture(partition,average);const auto schema=bound.graph->sources.front().definition.schema;
                if(mode==2){auto &graph=bound.graph->operators;graph.version=18;auto &node=graph.nodes.back();node.window_rankings={LocalNodeKind::WindowRank,LocalNodeKind::WindowDenseRank};node.schema.push_back({10,"rank",{},false});node.schema.push_back({11,"dense",{},false});}
                if(mode==3){++multi_count_windows;auto &graph=bound.graph->operators;graph.version=32;auto &node=graph.nodes.back();
                    const auto col=[&](size_t i){const auto &f=schema.at(i);return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});};
                    node.aggregates.push_back({LocalAggregateKind::Count,{},false,{col(0),col(2)}});node.schema.push_back({10,"tuple_count",{},false});
                }
                const auto file=no_rows?empty:left;ScanPlanningOptions scan;scan.max_partition_bytes=1;
                auto compiled=compile_bound_graph(bound,{{"left",TableDefinition({file,file,file},schema)}},3,JoinStrategy::Auto,scan);
                require(compiled.bindings.back().decision.implementation==(partition==0?RelationalImplementation::GatherWindowAggregate:RelationalImplementation::HashWindow) && compiled.bindings.back().input_fields.size()==3,"window distribution/direct field mapping");
                const auto wire=encode_plan(compiled.plan,"window");require(encode_plan(decode_plan(wire,"window"),"window")==wire,"window saved plan");
                auto malformed=compiled.plan;bool changed=false,rejected=false;
                for(auto &stage:malformed.stages)for(auto &task:stage.tasks)for(auto &port:task.input_ports)if(!changed && (port.kind==PartitionReadKind::Gather || port.kind==PartitionReadKind::Shuffle)){port.kind=PartitionReadKind::Narrow;if(port.inputs.size()>1)port.inputs.pop_back();changed=true;}
                try{validate_plan(malformed);}catch(const std::exception &){rejected=true;}require(changed && rejected,"window accepted incomplete partitions");
                NetworkCoordinator coordinator(root/("window-"+std::to_string(partition)+"-"+std::to_string(no_rows)+"-"+std::to_string(mode)),{server.endpoint()});
                const auto output=coordinator.execute(compiled.plan);const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                const std::string over=partition==0?"()":partition==1?"(PARTITION BY k)":partition==3?"(PARTITION BY abs(v),d)":"(PARTITION BY k,d)";
                const auto expected="SELECT *,sum(v) OVER "+over+",count(v) OVER "+over+",count(*) OVER "+over+",min(d) OVER "+over+",max(k) OVER "+over+(average?",avg(v) OVER "+over:"")+(mode==2?",rank() OVER "+over+",dense_rank() OVER "+over:"")+(mode==3?",count(CASE WHEN k IS NOT NULL AND d IS NOT NULL THEN (k,d) END) OVER "+over:"")+" FROM read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+","+sql_string(file.string())+"])";
                require(db.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"window whole partition/NULL/duplicate/empty bag mismatch");
            }
            require(multi_count_windows==6,"multi-count window network coverage not executed");
        }
        {
            const auto left=root/"set-left.parquet",empty=root/"set-empty.parquet";
            for(unsigned partition=0;partition<3;++partition)for(unsigned order=0;order<3;++order)for(bool no_rows:{false,true})for(auto kind:{LocalNodeKind::WindowRank,LocalNodeKind::WindowDenseRank,LocalNodeKind::WindowRowNumber}){
                if(kind==LocalNodeKind::WindowRowNumber && order==0)continue;
                auto bound=relational_rank_fixture(partition,order,kind);const auto schema=bound.graph->sources[0].definition.schema;
                const auto file=no_rows?empty:left;ScanPlanningOptions scan;scan.max_partition_bytes=1;
                auto compiled=compile_bound_graph(bound,{{"left",TableDefinition({file,file,file},schema)}},3,JoinStrategy::Auto,scan);
                require(compiled.bindings.back().input_fields.size()==3,"rank lost retained fields");
                auto wire=encode_plan(compiled.plan,"rank");require(encode_plan(decode_plan(wire,"rank"),"rank")==wire,"rank persistence");
                auto malformed=compiled.plan;bool changed=false,rejected=false;
                for(auto &stage:malformed.stages)for(auto &task:stage.tasks)for(auto &port:task.input_ports)if(!changed && (port.kind==PartitionReadKind::Gather || port.kind==PartitionReadKind::Shuffle)){port.kind=PartitionReadKind::Narrow;if(port.inputs.size()>1)port.inputs.pop_back();changed=true;}
                try{validate_plan(malformed);}catch(const std::exception &){rejected=true;}require(changed && rejected,"rank accepted incomplete peer domain");
                NetworkCoordinator coordinator(root/("rank-"+std::to_string(partition)+"-"+std::to_string(order)+"-"+std::to_string(no_rows)+"-"+std::to_string(unsigned(kind))),{server.endpoint()});
                const auto output=coordinator.execute(compiled.plan);const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                const std::string partitions=partition==0?"":partition==1?"PARTITION BY k ":"PARTITION BY k,d ";
                std::string orders=order==0?"":order==1?"ORDER BY v ASC NULLS LAST":"ORDER BY v DESC NULLS FIRST,d ASC NULLS LAST";
                if(kind==LocalNodeKind::WindowRowNumber)orders+=",k ASC NULLS FIRST,d ASC NULLS LAST";
                const std::string function=kind==LocalNodeKind::WindowDenseRank?"dense_rank":kind==LocalNodeKind::WindowRowNumber?"row_number":"rank";
                const auto expected="SELECT *,"+function+"() OVER ("+partitions+orders+") FROM read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+","+sql_string(file.string())+"])";
                require(db.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"rank peer gaps/NULL/order/empty bag mismatch");
            }
        }
        {
            const auto left=root/"set-left.parquet",empty=root/"set-empty.parquet";
            for(unsigned partition=0;partition<3;++partition)for(unsigned frame=0;frame<4;++frame)for(bool no_rows:{false,true}){
                const bool rows=frame!=0;auto bound=relational_cumulative_fixture(partition,rows);const auto schema=bound.graph->sources[0].definition.schema;
                if(frame>=2){bound.graph->operators.version=19;bound.graph->operators.nodes.back().rows_frame=LocalRowsFrame{frame==2?LocalWindowBoundary::Preceding:LocalWindowBoundary::Following,LocalWindowBoundary::Following,2,1};}
                const auto file=no_rows?empty:left;ScanPlanningOptions scan;scan.max_partition_bytes=1;
                auto compiled=compile_bound_graph(bound,{{"left",TableDefinition({file,file,file},schema)}},3,JoinStrategy::Auto,scan);
                require(compiled.bindings.back().input_fields.size()==3,"cumulative window field origins");
                auto wire=encode_plan(compiled.plan,"cumulative");require(encode_plan(decode_plan(wire,"cumulative"),"cumulative")==wire,"cumulative persistence");
                auto malformed=compiled.plan;bool changed=false,rejected=false;
                for(auto &stage:malformed.stages)for(auto &task:stage.tasks)for(auto &port:task.input_ports)if(!changed && (port.kind==PartitionReadKind::Gather || port.kind==PartitionReadKind::Shuffle)){port.kind=PartitionReadKind::Narrow;if(port.inputs.size()>1)port.inputs.pop_back();changed=true;}
                try{validate_plan(malformed);}catch(const std::exception &){rejected=true;}require(changed && rejected,"cumulative accepted partial window");
                NetworkCoordinator coordinator(root/("cumulative-"+std::to_string(partition)+"-"+std::to_string(frame)+"-"+std::to_string(no_rows)),{server.endpoint()});
                const auto output=coordinator.execute(compiled.plan);const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                const std::string partitions=partition==0?"":partition==1?"PARTITION BY k ":"PARTITION BY k,d ";
                const auto over=" OVER ("+partitions+"ORDER BY v DESC NULLS FIRST"+(rows?",k ASC NULLS FIRST,d ASC NULLS LAST":"")+(frame==2?" ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING)":frame==3?" ROWS BETWEEN 2 FOLLOWING AND 1 FOLLOWING)":rows?" ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)":" RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)");
                const auto expected="SELECT *,sum(v)"+over+",count(v)"+over+",count(*)"+over+",min(d)"+over+",max(k)"+over+",avg(v)"+over+",stddev_samp(v)"+over+" FROM read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+","+sql_string(file.string())+"])";
                require(db.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"cumulative ROWS/RANGE NULL/duplicate/empty mismatch");
            }
        }
        {
            const auto left=root/"outer-left.parquet",right=root/"outer-right.parquet",empty=root/"outer-empty.parquet";
            db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,10),(1,10),(2,7),(NULL,8),(3,90)) t(k,v)) TO "+sql_string(left.string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,5),(1,20),(4,6),(NULL,100)) t(k,v)) TO "+sql_string(right.string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT * FROM read_parquet("+sql_string(left.string())+") WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
            for(auto kind:{LocalNodeKind::LeftSemiJoin,LocalNodeKind::LeftJoin,LocalNodeKind::RightJoin,LocalNodeKind::FullJoin,LocalNodeKind::LeftAntiJoin,LocalNodeKind::RightAntiJoin})for(unsigned condition=0;condition<5;++condition)for(unsigned empty_side=0;empty_side<3;++empty_side){
                auto bound=relational_outer_fixture(kind,condition);const auto schema=bound.graph->sources.front().definition.schema;
                const auto l=empty_side==1?empty:left,r=empty_side==2?empty:right;
                ScanPlanningOptions scan;scan.max_partition_bytes=1;
                auto compiled=compile_bound_graph(bound,{{"left",TableDefinition({l,l},schema)},{"right",TableDefinition({r,r},schema)}},3,JoinStrategy::Auto,scan);
                require(compiled.bindings.back().decision.implementation==(condition<2?RelationalImplementation::HashOuterJoin:((kind==LocalNodeKind::LeftSemiJoin || kind==LocalNodeKind::LeftJoin || kind==LocalNodeKind::LeftAntiJoin)?RelationalImplementation::BroadcastLeftJoin:RelationalImplementation::GatherOuterJoin)),"outer Join distribution");
                auto wire=encode_plan(compiled.plan,"outer");require(encode_plan(decode_plan(wire,"outer"),"outer")==wire,"outer saved plan");
                auto malformed=compiled.plan;bool changed=false;
                for(auto &stage:malformed.stages)for(auto &task:stage.tasks)for(auto &port:task.input_ports)
                    if(!changed && (port.kind==PartitionReadKind::Broadcast || port.kind==PartitionReadKind::Gather || port.kind==PartitionReadKind::Shuffle)){port.kind=PartitionReadKind::Narrow;if(port.inputs.size()>1)port.inputs.pop_back();changed=true;}
                require(changed,"outer test lacks distribution boundary");bool rejected=false;try{validate_plan(malformed);}catch(const std::exception &){rejected=true;}
                require(rejected,"outer Join accepted incomplete matching domain");
                NetworkCoordinator coordinator(root/("outer-"+std::to_string(unsigned(kind))+"-"+std::to_string(condition)+"-"+std::to_string(empty_side)),{server.endpoint()});
                const auto output=coordinator.execute(compiled.plan);const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                const std::string operation=kind==LocalNodeKind::LeftJoin?" LEFT JOIN ":kind==LocalNodeKind::RightJoin?" RIGHT JOIN ":" FULL JOIN ";
                const std::string predicate=condition==0?"a.k=b.k":condition==1?"a.k=b.k AND a.v>b.v":condition==2?"a.v>b.v":condition==3?"true":"NULL::BOOLEAN";
                const auto a="read_parquet(["+sql_string(l.string())+","+sql_string(l.string())+"]) a",b="read_parquet(["+sql_string(r.string())+","+sql_string(r.string())+"]) b";
                const auto expected=kind==LocalNodeKind::LeftSemiJoin?"SELECT a.k,a.v FROM "+a+" SEMI JOIN "+b+" ON "+predicate:kind==LocalNodeKind::LeftAntiJoin?"SELECT a.k,a.v FROM "+a+" LEFT JOIN (SELECT *, TRUE __present FROM "+b+") b ON "+predicate+" WHERE b.__present IS NULL":
                    kind==LocalNodeKind::RightAntiJoin?"SELECT b.k,b.v FROM "+b+" LEFT JOIN (SELECT *, TRUE __present FROM "+a+") a ON "+predicate+" WHERE a.__present IS NULL":
                    "SELECT a.k,a.v,b.k,b.v FROM "+a+operation+b+" ON "+predicate;
                require(db.query("("+actual+" EXCEPT ALL "+expected+") UNION ALL ("+expected+" EXCEPT ALL "+actual+")").rows==0,"outer NULL/unmatched/duplicate pair bag mismatch");
            }
        }
        {
            const auto left=root/"computed-left.parquet",right=root/"computed-right.parquet",empty=root/"computed-empty.parquet";
            db.query("COPY (SELECT k::BIGINT k,v::BIGINT v,g::BIGINT tag FROM (VALUES (NULL,10,1),(NULL,30,2),(0,20,2),(0,20,2),(1,40,1)) t(k,v,g)) TO "+sql_string(left.string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT k::BIGINT k,v::BIGINT v,g::BIGINT tag FROM (VALUES (NULL,5,1),(NULL,15,2),(0,10,1),(NULL,5,1),(1,10,1)) t(k,v,g)) TO "+sql_string(right.string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT * FROM read_parquet("+sql_string(right.string())+") WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
            for(bool null_safe:{false,true})for(bool no_rows:{false,true})for(auto strategy:{JoinStrategy::Auto,JoinStrategy::BroadcastRight}){
                const auto relation=relational_computed_join_fixture(null_safe);const auto schema=relation.graph->sources.front().definition.schema;
                const auto build=no_rows?empty:right;TableCatalog tables{{"left",TableDefinition({left,left},schema)},{"right",TableDefinition({build,build},schema)}};
                const auto compiled=compile_bound_graph(relation,tables,3,strategy);
                require(std::any_of(compiled.rewrites.begin(),compiled.rewrites.end(),[](const auto &r){return r.rule=="project_join_keys";}),"computed Join key projection absent");
                size_t hashes=0;for(const auto &stage:compiled.plan.stages)for(const auto &e:stage.exchanges)hashes+=e.kind==ExchangeKind::Hash;
                require(hashes==(strategy==JoinStrategy::Auto?2u:0u),"computed key projection did not reach requested distribution");
                const auto wire=encode_plan(compiled.plan,"computed-key");require(encode_plan(decode_plan(wire,"computed-key"),"computed-key")==wire,"computed key SavedPlan roundtrip");
                NetworkCoordinator coordinator(root/("computed-key-"+std::to_string(null_safe)+"-"+std::to_string(no_rows)+"-"+std::to_string(unsigned(strategy))),{server.endpoint()});
                const auto result=coordinator.execute(compiled.plan);const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
                const auto expected="SELECT l.v,r.v,l.k FROM read_parquet(["+sql_string(left.string())+","+sql_string(left.string())+"]) l JOIN read_parquet(["+sql_string(build.string())+","+sql_string(build.string())+"]) r ON CAST(l.k AS DECIMAL(38,0)) "+std::string(null_safe?"IS NOT DISTINCT FROM":"=")+" CAST(r.k AS DECIMAL(38,0)) AND l.tag>=r.tag AND l.v>r.v";
                require(db.query("("+actual+" EXCEPT ALL "+expected+") UNION ALL ("+expected+" EXCEPT ALL "+actual+")").rows==0,"computed key changed NULL, duplicate, residual or output field semantics");
                require(stage_output_schema(*std::find_if(compiled.plan.stages.begin(),compiled.plan.stages.end(),[&](const auto &s){return s.id==compiled.plan.result_stage;}),compiled.plan.result_port)==relation.graph->operators.nodes.back().schema,"hidden Join key leaked to public Schema");
            }
        }
        {
            const auto relation=relational_null_safe_join_fixture();const auto unchanged=encode_bound_plan(relation);
            const auto left=root/"null-safe-left.parquet",right=root/"null-safe-right.parquet",empty=root/"null-safe-empty.parquet";
            db.query("COPY (SELECT k::BIGINT k,v::BIGINT v,g::BIGINT tag FROM (VALUES (NULL,10,NULL),(NULL,30,NULL),(0,20,NULL),(0,20,NULL),(1,40,0),(NULL,0,NULL),(NULL,30,0)) t(k,v,g)) TO "+sql_string(left.string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT k::BIGINT k,v::BIGINT v,g::BIGINT tag FROM (VALUES (NULL,5,NULL),(NULL,15,NULL),(0,10,NULL),(NULL,5,NULL),(1,10,0),(NULL,5,0)) t(k,v,g)) TO "+sql_string(right.string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT * FROM read_parquet("+sql_string(right.string())+") WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
            const auto schema=relation.graph->sources.front().definition.schema;
            for(bool no_rows:{false,true})for(auto strategy:{JoinStrategy::Auto,JoinStrategy::Shuffle,JoinStrategy::BroadcastRight}){
                const auto build=no_rows?empty:right;TableCatalog tables{{"left",TableDefinition({left,left},schema)},{"right",TableDefinition({build,build},schema)}};
                ScanPlanningOptions scan;scan.max_partition_bytes=1;
                const auto compiled=compile_bound_graph(relation,tables,3,strategy,scan);
                require(compiled.bindings[2].decision.implementation==(strategy==JoinStrategy::BroadcastRight?RelationalImplementation::BroadcastRightJoin:RelationalImplementation::HashJoin),"NULL-safe key did not select requested implementation");
                size_t hashes=0,broadcasts=0;for(const auto &stage:compiled.plan.stages)for(const auto &exchange:stage.exchanges){hashes+=exchange.kind==ExchangeKind::Hash;broadcasts+=exchange.kind==ExchangeKind::Broadcast;}
                require(hashes==(strategy==JoinStrategy::BroadcastRight?0u:2u) && broadcasts==(strategy==JoinStrategy::BroadcastRight?1u:0u),"NULL-safe decision not reflected in actual Exchanges");
                const auto wire=encode_plan(compiled.plan,"null-safe");require(encode_plan(decode_plan(wire,"null-safe"),"null-safe")==wire,"NULL-safe saved plan roundtrip");
                NetworkCoordinator coordinator(root/("null-safe-"+std::to_string(no_rows)+"-"+std::to_string(unsigned(strategy))),{server.endpoint()});
                const auto result=coordinator.execute(compiled.plan);const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
                const auto expected="SELECT l.v,r.v,l.k FROM read_parquet(["+sql_string(left.string())+","+sql_string(left.string())+"]) l JOIN read_parquet(["+sql_string(build.string())+","+sql_string(build.string())+"]) r ON l.k IS NOT DISTINCT FROM r.k AND l.tag IS NOT DISTINCT FROM r.tag AND l.v>r.v";
                require(no_rows || db.query(expected).rows>8,"NULL-safe fixture must exercise duplicate NULL matches");
                require(db.query("("+actual+" EXCEPT ALL "+expected+") UNION ALL ("+expected+" EXCEPT ALL "+actual+")").rows==0,"NULL-safe hash/broadcast lost NULL pairs, multiplicity, zero distinction or residuals");
                require(encode_bound_plan(relation)==unchanged,"NULL-safe planning mutated logical identity");
            }
        }
        {
            const auto relation=relational_join_fixture();const auto unchanged=encode_bound_plan(relation);
            const auto left=root/"rel-left.parquet",right=root/"rel-right.parquet",empty=root/"rel-empty.parquet";
            db.query("COPY (SELECT k::BIGINT k,v::BIGINT v,g::BIGINT tag FROM (VALUES (1,10,1),(1,20,2),(1,10,1),(2,NULL,1),(NULL,30,1)) t(k,v,g)) TO "+sql_string(left.string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT k::BIGINT k,v::BIGINT v,g::BIGINT tag FROM (VALUES (1,5,1),(1,7,2),(1,40,1),(1,5,1),(2,1,1),(NULL,2,1)) t(k,v,g)) TO "+sql_string(right.string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT * FROM read_parquet("+sql_string(right.string())+") WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
            const auto schema=relation.graph->sources.front().definition.schema;
            for(bool no_rows:{false,true})for(auto strategy:{JoinStrategy::Shuffle,JoinStrategy::BroadcastRight}) {
                const auto build=no_rows?empty:right;
                TableCatalog tables{{"left",TableDefinition({left},schema)},{"right",TableDefinition({build},schema)}};
                const auto chosen=compile_bound_graph(relation,tables,3,strategy);
                const auto &physical=chosen.plan;size_t hashes=0,broadcasts=0;
                require(chosen.bindings[3].input_fields.at(81)==(RelationalField{3,72}) &&
                    chosen.bindings[3].input_fields.at(82)==(RelationalField{3,71}),"Join/Project logical output identity changed");
                for(const auto &stage:physical.stages)for(const auto &e:stage.exchanges){hashes+=e.kind==ExchangeKind::Hash;broadcasts+=e.kind==ExchangeKind::Broadcast;}
                require(hashes==(strategy==JoinStrategy::Shuffle?2u:0u) && broadcasts==(strategy==JoinStrategy::BroadcastRight?1u:0u),"v4 selected distribution not present in actual Exchanges");
                const auto expected="SELECT l.v,r.v,l.k FROM read_parquet("+sql_string(left.string())+") l JOIN read_parquet("+sql_string(build.string())+") r ON l.k=r.k AND l.tag=r.tag AND l.v>r.v";
                require(db.query(expected).rows==(no_rows?0u:5u),"v4 fixture must prove duplicates, second equality and residual filtering");
                NetworkCoordinator coordinator(root/(std::string("v4-")+(no_rows?"empty-":"nonempty-")+(strategy==JoinStrategy::Shuffle?"hash":"broadcast")),{server.endpoint()});
                const auto result=coordinator.execute(physical);
                const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
                require(db.query("("+actual+" EXCEPT ALL "+expected+") UNION ALL ("+expected+" EXCEPT ALL "+actual+")").rows==0,"v4 physical decision changed field provenance or Join row bag");
                const auto result_stage=std::find_if(physical.stages.begin(),physical.stages.end(),[&](const auto &s){return s.id==physical.result_stage;});
                require(result_stage!=physical.stages.end() && stage_output_schema(*result_stage,physical.result_port)==relation.graph->operators.nodes.back().schema,"v4 final output Schema changed");
            }
            // Uneven probe partitions produce task-specific fused fragments.
            std::vector<fs::path> shards;
            for(unsigned i=0;i<5;++i) {
                const auto path=root/("link-probe-"+std::to_string(i)+".parquet");
                db.query("COPY (SELECT k,v,tag FROM (SELECT *,row_number() OVER () n FROM read_parquet("+
                    sql_string(left.string())+")) WHERE n="+std::to_string(i+1)+") TO "+sql_string(path.string())+" (FORMAT PARQUET)");
                shards.push_back(path);
            }
            TableCatalog split_tables{{"left",TableDefinition(shards,schema)},{"right",TableDefinition({right},schema)}};
            ScanPlanningOptions split_scan;split_scan.max_partition_bytes=1;split_scan.open_cost_bytes=0;
            const auto split=compile_bound_graph(relational_partition_join_fixture(),split_tables,3,JoinStrategy::BroadcastRight,split_scan);
            require(std::any_of(split.plan.stages.begin(),split.plan.stages.end(),[](const auto &stage){
                return std::any_of(stage.tasks.begin(),stage.tasks.end(),[](const auto &task){return bool(task.local_plan);});
            }),"uneven probe did not exercise task-specific fragments");
            NetworkCoordinator split_coordinator(root/"v4-link-task-overrides",{server.endpoint()});
            const auto split_result=split_coordinator.execute(split.plan);
            const auto expected="SELECT l.v,r.v,l.k FROM read_parquet("+sql_string(left.string())+") l JOIN read_parquet("+
                sql_string(right.string())+") r ON l.k=r.k AND l.tag=r.tag AND l.v>r.v";
            const auto actual="SELECT * FROM read_parquet("+sql_string(split_result.string())+")";
            require(db.query("("+actual+" EXCEPT ALL "+expected+") UNION ALL ("+expected+" EXCEPT ALL "+actual+")").rows==0,
                "task-specific provenance changed duplicate/NULL Join results");
            auto united=relation;auto &ug=united.graph->operators;ug.nodes.resize(2);
            LocalPlanNode union_node;union_node.id=3;union_node.kind=LocalNodeKind::UnionAll;union_node.children={1,2};union_node.schema=schema;
            ug.nodes.push_back(union_node);ug.outputs={{0,3,true}};
            const auto union_plan=compile_bound_graph(united,split_tables,3,JoinStrategy::Auto,split_scan);
            const auto union_rdds=build_bound_rdds(united,split_tables,3,JoinStrategy::Auto,split_scan);
            const auto &union_op=union_rdds.operators.back();
            for(const auto &dep:union_op.inputs) {
                require(dep.kind==DependencyKind::Narrow && !dep.exchange,"UNION ALL introduced an Exchange");
                const auto parent=std::find_if(union_rdds.rdds.begin(),union_rdds.rdds.end(),[&](const auto &r){return r.id==dep.rdd_id;});
                std::vector<uint32_t> covered;for(const auto &mapping:dep.partition_map)covered.insert(covered.end(),mapping.parents.begin(),mapping.parents.end());
                std::sort(covered.begin(),covered.end());require(covered==parent->partitions,"UNION ALL duplicated or omitted an input partition");
            }
            NetworkCoordinator union_coordinator(root/"v4-union-uneven",{server.endpoint()});
            const auto union_result=union_coordinator.execute(union_plan.plan);
            const auto union_actual="SELECT * FROM read_parquet("+sql_string(union_result.string())+")";
            const auto union_expected="SELECT * FROM read_parquet("+sql_string(left.string())+") UNION ALL SELECT * FROM read_parquet("+sql_string(right.string())+")";
            require(db.query("("+union_actual+" EXCEPT ALL ("+union_expected+")) UNION ALL (("+union_expected+") EXCEPT ALL "+union_actual+")").rows==0,
                "UNION ALL uneven domains changed duplicate/NULL row bag");
            require(encode_bound_plan(relation)==unchanged,"physical alternatives mutated the v4 relation");
        }

        {
            const auto relation=relational_reassociation_fixture();const auto original=encode_bound_plan(relation);
            const auto a=root/"reassoc-a.parquet",b=root/"reassoc-b.parquet",r=root/"reassoc-r.parquet";
            db.query("COPY (SELECT k::BIGINT k,z::VARCHAR zip FROM (VALUES (1,'11111a'),(1,'11111b'),(2,'22222'),(NULL,'44444'),(3,NULL),(4,'短'),(5,'éééééx'),(6,'66666')) t(k,z)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT k::BIGINT k,z::VARCHAR zip FROM (VALUES (10,'99999a'),(10,'99999b'),(20,'22222other'),(NULL,'77777'),(30,'33333'),(40,'长'),(50,'éééééy'),(60,NULL)) t(k,z)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
            db.query("COPY (SELECT ak::BIGINT ak,bk::BIGINT bk,CAST(v AS DECIMAL(18,2)) AS value FROM (VALUES (1,10,12.34),(1,10,12.34),(2,20,1.01),(3,30,3.03),(4,40,4.04),(5,50,5.05),(6,60,6.06),(NULL,10,7.07),(1,NULL,8.08)) t(ak,bk,v)) TO "+sql_string(r.string())+" (FORMAT PARQUET)");
            const std::array<fs::path,3> files{{a,b,r}};std::array<fs::path,3> empty;
            for(size_t i=0;i<3;++i){empty[i]=root/("reassoc-empty-"+std::to_string(i)+".parquet");db.query("COPY (SELECT * FROM read_parquet("+sql_string(files[i].string())+") WHERE false) TO "+sql_string(empty[i].string())+" (FORMAT PARQUET)");}
            for(unsigned scenario=0;scenario<4;++scenario)for(auto strategy:{JoinStrategy::Shuffle,JoinStrategy::BroadcastRight}) {
                auto inputs=files;if(scenario)inputs[scenario-1]=empty[scenario-1];TableCatalog tables;
                for(size_t i=0;i<3;++i)tables.emplace(relation.graph->sources[i].table,TableDefinition({inputs[i]},relation.graph->sources[i].definition.schema));
                if(!scenario) {
                    const auto unoptimized=plan_bound_graph(relation,tables,3,strategy,{false,16,256});
                    require(std::any_of(unoptimized.bindings.begin(),unoptimized.bindings.end(),[](const auto &b){return b.decision.implementation==RelationalImplementation::BroadcastNestedLoopJoin;}),"non-equi fallback lost explicit nested loop decision");
                }
                const auto chosen=plan_bound_graph(relation,tables,3,strategy);
                require(std::any_of(chosen.rewrites.begin(),chosen.rewrites.end(),[](const auto &c){return c.rule=="reassociate_inner_join";}),"non-equi boundary was not repaired by the bounded rule");
                const auto physical=compile_rdd_graph(plan_rdds(chosen.graph,3));
                const auto expected="SELECT r.value,a.k,b.k FROM read_parquet("+sql_string(inputs[0].string())+") a JOIN read_parquet("+sql_string(inputs[1].string())+") b ON SUBSTRING(a.zip,1,5)<>SUBSTRING(b.zip,1,5) JOIN read_parquet("+sql_string(inputs[2].string())+") r ON a.k=r.ak AND b.k=r.bk";
                require(db.query(expected).rows==(scenario?0u:9u),"reassociation fixture lost nonempty bag/NULL/prefix coverage");
                NetworkCoordinator query(root/("reassoc-"+std::to_string(scenario)+(strategy==JoinStrategy::Shuffle?"-hash":"-broadcast")),{server.endpoint()});
                const auto result=query.execute(physical);const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
                require(db.query("WITH expected AS MATERIALIZED ("+expected+"),actual AS MATERIALIZED ("+actual+") SELECT * FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences").rows==0,"reassociation changed decimal values, provenance or duplicate/NULL semantics");
                const auto sink=std::find_if(physical.stages.begin(),physical.stages.end(),[&](const auto &stage){return stage.id==physical.result_stage;});
                require(stage_output_schema(*sink,physical.result_port)==relation.graph->operators.nodes.back().schema,"reassociation changed final Schema");
            }
            require(encode_bound_plan(relation)==original,"reassociation mutated the caller's plan");
        }

        rbo_execution(db,root,server);

        {
            const auto input=root/"rel-left.parquet";auto relation=relational_project_fixture();auto &g=relation.graph->operators;
            LocalPlanNode filter;filter.id=4;filter.kind=LocalNodeKind::Filter;filter.children={3};filter.schema=g.nodes.back().schema;
            filter.predicate=null_test_expression(column(0,filter.schema[0]),true);g.nodes.push_back(filter);
            LocalPlanNode sort;sort.id=5;sort.kind=LocalNodeKind::Sort;sort.children={4};sort.schema=filter.schema;
            sort.sort_keys={{column(0,sort.schema[0]),true,false},{column(0,sort.schema[1]),true,false}};g.nodes.push_back(sort);
            LocalPlanNode limit;limit.id=6;limit.kind=LocalNodeKind::Limit;limit.children={5};limit.schema=filter.schema;limit.limit=2;limit.offset=1;
            g.version=2;g.nodes.push_back(limit);g.outputs={{0,6,true}};const auto before=encode_bound_plan(relation);
            const auto schema=relation.graph->sources[0].definition.schema;
            TableCatalog tables{{"left",TableDefinition({input},schema)}};
            for(bool enabled:{false,true}) {
                const auto chosen=plan_bound_graph(relation,tables,3,JoinStrategy::Auto,{enabled,16,256});
                require(enabled?!chosen.rewrites.empty():chosen.rewrites.empty(),"logical optimization did not have a controlled enabled/disabled boundary");
                const auto physical=compile_rdd_graph(plan_rdds(chosen.graph,3));
                NetworkCoordinator coordinator(root/(enabled?"rules-on":"rules-off"),{server.endpoint()});
                const auto result=coordinator.execute(physical);
                const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
                const auto expected="SELECT v,k FROM read_parquet("+sql_string(input.string())+") WHERE v IS NOT NULL ORDER BY v DESC NULLS LAST,k DESC NULLS LAST LIMIT 2 OFFSET 1";
                require(db.query(expected).rows==2 && db.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"bounded rules changed typed rows, NULL or Sort/LIMIT semantics");
            }
            require(encode_bound_plan(relation)==before,"optimizer mutated the cached relation");
            // A rejected row does not demand ordinary output arithmetic; a
            // retained row must still report its checked arithmetic failure.
            auto guarded=relational_project_fixture();auto &h=guarded.graph->operators;h.nodes.pop_back();
            h.nodes[1].expressions[2]=arithmetic_expression(ExpressionKind::Add,column(0,h.nodes[0].schema[1]),integer_expression(INT64_MAX));
            filter.id=3;filter.children={2};filter.schema=h.nodes[1].schema;
            filter.predicate=comparison_expression("<",column(0,filter.schema[0]),integer_expression(0));h.nodes.push_back(filter);h.outputs={{0,3,true}};
            for(bool enabled:{false,true})for(bool consumed:{false,true}) {
                h.nodes.back().predicate=comparison_expression(consumed?">":"<",column(0,filter.schema[0]),integer_expression(0));
                const auto chosen=plan_bound_graph(guarded,tables,3,JoinStrategy::Auto,{enabled,16,256});
                const auto job=root/(std::string(enabled?"rules-overflow-on":"rules-overflow-off")+(consumed?"-consumed":"-rejected"));
                NetworkCoordinator coordinator(job,{server.endpoint()});
                bool failed=false;
                try {
                    const auto output=coordinator.execute(compile_rdd_graph(plan_rdds(chosen.graph,3)));
                    require(!consumed,"logical rules published a consumed failing projection");
                    require(db.query("SELECT * FROM read_parquet("+sql_string(output.string())+")").rows==0,"rejecting projection filter retained a row");
                }catch(const std::exception &e){
                    const auto text=std::string(e.what());failed=text.find("Overflow")!=text.npos || text.find("overflow")!=text.npos;
                    if(!failed)throw;
                }
                require(failed==consumed,"logical rules changed ordinary projection consumption");
                if(consumed)require(!fs::exists(job/"result.parquet"),"failed consumed projection published a result");
            }
        }
        {
            // A complete shared root must survive alias Projects, two layouts,
            // duplicate source files, NULLs, empty output, persistence and repair.
            const Schema schema{{17,"k",{},true},{18,"v",{},true}};
            const auto empty=root/"shared-empty.parquet";
            db.query("COPY (SELECT * FROM read_parquet("+sql_string(a.string())+") WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
            for(unsigned mode=0;mode<6;++mode) {
                const bool loss=mode==1 || mode==3, broadcast=mode>=2 && mode<4, is_empty=mode==4, null_safe=mode==5;
                BoundPlan bound;bound.format_version=5;bound.graph=BoundOperatorGraph{};auto &g=*bound.graph;
                g.sources={{1,"shared","s",TableDefinition({},schema)}};g.shared_roots={2};g.operators.inputs={{1,schema}};
                LocalPlanNode input;input.id=1;input.input_port=1;input.schema=schema;
                LocalPlanNode shared;shared.id=2;shared.kind=LocalNodeKind::Project;shared.children={1};shared.schema=schema;
                for(const auto &f:schema)shared.expressions.push_back(column(0,f));
                auto ref=shared;ref.id=3;ref.children={2};ref.schema={{117,"rk",{},true},{118,"rv",{},true}};
                LocalPlanNode join;join.id=4;join.kind=LocalNodeKind::InnerJoin;join.children={2,3};
                join.predicate=null_safe?scalar_expression("not",{scalar_expression("distinct_from",{column(0,schema[0]),column(1,ref.schema[0])})}):comparison_expression("=",column(0,schema[0]),column(1,ref.schema[0]));
                if(null_safe)g.operators.version=26;
                join.schema={{201,"lv",{},true},{202,"rv",{},true}};join.expressions={column(0,schema[1]),column(1,ref.schema[1])};
                g.operators.nodes={input,shared,ref,join};g.operators.outputs={{0,4,true}};
                const auto bound_wire=encode_bound_plan(bound);const auto restored=decode_bound_plan(bound_wire);
                ScanPlanningOptions scan;scan.max_partition_bytes=1;
                const std::vector<fs::path> files=is_empty?std::vector<fs::path>{empty,empty}:std::vector<fs::path>{a,b,a};
                const TableCatalog sources{{"shared",TableDefinition(files,schema)}};
                const auto compiled=compile_bound_graph(restored,sources,3,broadcast?JoinStrategy::BroadcastRight:JoinStrategy::Shuffle,scan);
                const auto &physical=compiled.plan;const PlanStage *producer=nullptr;unsigned source_stages=0;
                for(const auto &stage:physical.stages) {
                    bool source=false;for(const auto &task:stage.tasks)for(const auto &in:task.inputs)source|=!in.file.empty();
                    if(source){++source_stages;producer=&stage;}
                }
                require(source_stages==1 && producer && producer->exchanges.empty(),"shared root recomputed by consumer layouts");
                require(producer->tasks.size()==files.size(),"shared source partitions changed");
                const auto wire=encode_plan(physical,"shared-root");require(encode_plan(decode_plan(wire,"shared-root"),"shared-root")==wire,"shared execution DAG did not roundtrip");
                bool removed=false;SchedulingHooks hooks;
                hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &id) {
                    if(loss && id.stage_id!=producer->id && !removed) {
                        const auto key=remote_task_key({id.query_id,producer->id,0,0});
                        require(fs::remove(root/"worker"/("session-"+server.incarnation())/"tasks"/key/"output"/output_file_name(TaskOperation::LocalPlan,0,0)),"cannot remove shared root output");removed=true;
                    }
                    return true;
                };
                const auto job=root/("shared-root-"+std::to_string(mode));std::string query;
                {
                    NetworkCoordinator coordinator(job,{server.endpoint()},{},hooks);query=coordinator.query_id();
                    const auto output=coordinator.execute(physical);std::string paths="[";
                    for(const auto &file:files){if(paths.size()>1)paths+=",";paths+=sql_string(file.string());}paths+="]";
                    const auto expected="WITH c AS MATERIALIZED (SELECT * FROM read_parquet("+paths+")) SELECT l.v lv,r.v rv FROM c l JOIN c r ON l.k "+std::string(null_safe?"IS NOT DISTINCT FROM":"=")+" r.k";
                    const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                    require(db.query("WITH expected AS ("+expected+"), actual AS ("+actual+") (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)").rows==0,"shared root self join bag/NULL/empty mismatch");
                    size_t original=0,repaired=0;for(const auto &attempt:coordinator.attempts())if(attempt.identity.stage_id==producer->id) {
                        if(attempt.identity.attempt_id==0)++original;
                        else {require(attempt.identity.task_id==0 && attempt.identity.attempt_id==1,"shared root repaired unaffected partition");++repaired;}
                    }
                    require(original==files.size() && repaired==(loss?1u:0u) && removed==loss,"shared root duplicated or loss repair count changed");
                }
                const auto checkpoint=live_plan_diagnostics(job,query);
                require(encode_plan(load_plan(job/"execution.plan",query),"shared-root")==wire && fs::is_regular_file(job/"result.parquet"),"shared root saved lineage/publication mismatch");
                const auto effective=std::find_if(checkpoint.plan.stages.begin(),checkpoint.plan.stages.end(),[&](const auto &stage){return stage.id==producer->id;});
                require(effective!=checkpoint.plan.stages.end() && effective->tasks.size()==producer->tasks.size() && effective->exchanges.empty() &&
                    encode_local_plan(*effective->local_plan)==encode_local_plan(*producer->local_plan),"AQE rewrote shared producer layout");
                for(size_t i=0;i<producer->tasks.size();++i)require(effective->tasks[i].inputs.size()==producer->tasks[i].inputs.size() &&
                    effective->tasks[i].inputs[0].file==producer->tasks[i].inputs[0].file,"AQE remapped shared source partition");
                require(encode_bound_plan(bound)==bound_wire,"lowering changed cached shared relation");
            }
        }
        diamond_execution(db,root,server,a,b);

        {
            auto data=diamond_fixture(a,b);
            // Exercise Exchange equivalence at each requested boundary, without
            // the independent Hash-satisfaction rule removing those boundaries.
            data.optimizations.hash_satisfaction=false;
            const auto local_rows=db.query(bind_local_output(data.operators.back().computation,{{0,{a.string(),b.string()},false},{1,{a.string(),b.string()},false}},0)).rows;
            require(local_rows==14,
                "multi-file local UnionAll lost an input");
            ScanPlanningOptions scan;scan.max_partition_bytes=1;
            const auto rdds=plan_rdds(data,3,scan);
            require(rdds.exchanges.size()==3 && rdds.operators[1].inputs[0].exchange==rdds.operators[2].inputs[0].exchange,
                "identical Dataset distribution requirements duplicated a shared Exchange");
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
                require(shared_layout.exchanges.size()==3 && shared_layout.operators[1].inputs[0].exchange==shared_layout.operators[2].inputs[0].exchange,
                    "identical non-Hash Exchange was not shared");
            }
            auto fused_data=data;
            for(auto &input:fused_data.operators.back().inputs) {input.distribution=DataDistribution::Preserve;input.key_field=0;}
            const auto fused_plan=compile_rdd_graph(plan_rdds(fused_data,3,scan));
            require(fused_plan.stages.size()==2,"narrow diamond branches introduced extra Stages");
            {
                NetworkCoordinator coordinator(root/"diamond-no-satisfaction-fused",{server.endpoint()});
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
                    NetworkCoordinator coordinator(job,{server.endpoint()},{},hooks);query=coordinator.query_id();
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
            require(writing.stages.size() == plan.stages.size() && writing.stages.back().tasks.size() == plan.stages.back().tasks.size() &&
                writing.stages.back().legacy.empty(),"table output changed partition work or used SQL");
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
                NetworkCoordinator coordinator(job,{server.endpoint()},{},hooks); query = coordinator.query_id();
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
                NetworkCoordinator coordinator(job,{server.endpoint()},{},hooks); query=coordinator.query_id();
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
                NetworkCoordinator coordinator(job,{server.endpoint()});query=coordinator.query_id();
                equivalent(db,coordinator.execute(split->plan),a,b,r,both_sides);
            }
            const auto checkpoint=live_plan_diagnostics(job,query);
            require(encode_plan(checkpoint.plan,query)==encode_plan(split->plan,query),
                "persisted execution graph lost split Join or aggregate inputs");
            require(fs::is_regular_file(job/"result.parquet"),
                "split Join aggregation result is missing");
        }
        {
            NetworkCoordinator coordinator(root/"automatic",{server.endpoint()});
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
            NetworkCoordinator coordinator(root/"automatic-broadcast",{server.endpoint()});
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
            NetworkCoordinator coordinator(root/"coalesced-join",{server.endpoint()});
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
            NetworkCoordinator coordinator(root/"rowwise",{server.endpoint()});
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
            NetworkCoordinator coordinator(root/"narrow-union",{server.endpoint()});
            auto result=coordinator.execute(range_plan);
            require(db.query("SELECT * FROM read_parquet("+sql_string(result.string())+")").rows==11,"range mapping lost UnionAll inputs");
        }
        const Schema logical_schema{{17,"k",{},true},{18,"v",{},true}};
        const auto payload=root/"payload.parquet";
        db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,1),(1,2),(2,1),(NULL,4)) t(k,v)) TO "+sql_string(payload.string())+" (FORMAT PARQUET)");
        LogicalPlan logical;
        logical.relations={{1,"left","l",TableDefinition({a,b,a},logical_schema)},{2,"right","r",TableDefinition({payload},logical_schema)}};
        auto lk=bind_column(1,"l",logical_schema,"k"),lv=bind_column(1,"l",logical_schema,"v"),
            rk=bind_column(2,"r",logical_schema,"k"),rv=bind_column(2,"r",logical_schema,"v");
        logical.join_condition=comparison_expression("=",lk,rk);logical.group_key=lk;
        logical.projections={{"k",lk,AggregateFunction::None},{"total",lv,AggregateFunction::Sum},{"n",{},AggregateFunction::Count},
            {"lo",rv,AggregateFunction::Min},{"hi",rv,AggregateFunction::Max}};
        logical.output_schema={{1,"k",{},true},{2,"total",{TypeKind::Decimal,38,0},true},{3,"n",{},false},{4,"lo",{},true},{5,"hi",{},true}};
        const auto joined_sql=" FROM read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"]) l JOIN read_parquet("+sql_string(payload.string())+") r ON l.k=r.k";
        auto compare=[&](const fs::path &result,const std::string &expected) {
            const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
            require(db.query("("+actual+" EXCEPT ALL "+expected+") UNION ALL ("+expected+" EXCEPT ALL "+actual+")").rows==0,"LogicalPlan native bag result mismatch");
        };
        BoundPlan public_join;public_join.format_version=3;public_join.relational=logical;
        TableCatalog public_sources;
        for(auto &relation:public_join.relational->relations) {
            public_sources.emplace(relation.table,relation.definition);
            relation.definition.files.clear();
        }
        public_join=decode_bound_plan(encode_bound_plan(public_join));
        for(auto strategy:{JoinStrategy::Shuffle,JoinStrategy::BroadcastRight}) {
            auto generated=lower_bound_plan(public_join,public_sources,2,strategy);size_t hashes=0,broadcasts=0;
            for(const auto &stage:generated.stages) {
                bool join=false,aggregate=false;
                for(const auto &node:stage.local_plan->nodes) {
                    join|=node.kind==LocalNodeKind::InnerJoin;
                    aggregate|=node.kind==LocalNodeKind::Aggregate;
                }
                require(generated.stages.size()<=4,"normal BoundPlan added non-Exchange Stages");
                (void)join;(void)aggregate;
            }
            for(const auto &stage:generated.stages)for(const auto &exchange:stage.exchanges) {hashes+=exchange.kind==ExchangeKind::Hash;broadcasts+=exchange.kind==ExchangeKind::Broadcast;}
            require(hashes==(strategy==JoinStrategy::Shuffle?2u:1u) && broadcasts==(strategy==JoinStrategy::BroadcastRight?1u:0u),"Join aggregate added/lost a required Exchange");
            NetworkCoordinator coordinator(root/(strategy==JoinStrategy::Shuffle?"logical-hash":"logical-broadcast"),{server.endpoint()});
            compare(coordinator.execute(generated),"SELECT l.k,SUM(l.v)::DECIMAL(38,0),COUNT(*),MIN(r.v),MAX(r.v)"+joined_sql+" GROUP BY l.k");
        }
        auto regroup=logical;regroup.group_key=rv;regroup.projections[0]={"v",rv,AggregateFunction::None};regroup.output_schema[0].name="v";
        auto regrouped=lower_logical_plan(regroup,3);size_t hashes=0;
        for(const auto &stage:regrouped.stages)for(const auto &exchange:stage.exchanges)hashes+=exchange.kind==ExchangeKind::Hash;
        require(hashes==3,"grouping on a different Join field needs its own Exchange");
        {
            NetworkCoordinator coordinator(root/"logical-regroup",{server.endpoint()});
            compare(coordinator.execute(regrouped),"SELECT r.v,SUM(l.v)::DECIMAL(38,0),COUNT(*),MIN(r.v),MAX(r.v)"+joined_sql+" GROUP BY r.v");
        }
        auto global=logical;global.group_key.reset();global.projections.erase(global.projections.begin());global.output_schema.erase(global.output_schema.begin());
        global.projections.resize(2);global.output_schema.resize(2);
        {
            NetworkCoordinator coordinator(root/"logical-global",{server.endpoint()});
            compare(coordinator.execute(lower_logical_plan(global,3)),"SELECT SUM(l.v)::DECIMAL(38,0),COUNT(*)"+joined_sql);
        }
        global.relations[1].definition.files.clear();global.relations[1].definition.empty_source=true;
        {
            NetworkCoordinator coordinator(root/"logical-empty-global",{server.endpoint()});
            compare(coordinator.execute(lower_logical_plan(global,3)),"SELECT NULL::DECIMAL(38,0),0::BIGINT");
        }
        const auto arithmetic_file=root/"arithmetic.parquet";
        db.query("COPY (SELECT v::DECIMAL(38,0) v FROM (VALUES ('60000000000000000000000000000000000000'),('-60000000000000000000000000000000000000')) t(v)) TO "+sql_string(arithmetic_file.string())+" (FORMAT PARQUET)");
        const Schema decimal_schema{{1,"v",{TypeKind::Decimal,38,0},true}};
        LogicalPlan checked;checked.relations={{1,"decimal","s",TableDefinition({arithmetic_file},decimal_schema)}};
        checked.projections={{"total",multiply_expression(bind_column(1,"s",decimal_schema,"v"),integer_expression(2)),AggregateFunction::Sum}};
        checked.output_schema={{1,"total",{TypeKind::Decimal,38,0},true}};
        {
            NetworkCoordinator coordinator(root/"arithmetic-acceptance",{server.endpoint()});bool failed=false;
            auto checked_plan=lower_logical_plan(checked,2);
            uint32_t arithmetic_stage=UINT32_MAX;
            for(const auto &stage:checked_plan.stages)for(const auto &node:stage.local_plan->nodes)
                if(node.kind==LocalNodeKind::Project)for(const auto &e:node.expressions)
                    if(e->kind==ExpressionKind::Multiply)arithmetic_stage=stage.id;
            try{coordinator.execute(checked_plan);}
            catch(const std::exception &e){const std::string message=e.what();failed=message.find("exceeds declared DECIMAL precision")!=std::string::npos || message.find("Overflow")!=std::string::npos;}
            require(arithmetic_stage!=UINT32_MAX && coordinator.attempts().size()==1 && coordinator.attempts()[0].identity.stage_id==arithmetic_stage,
                "row arithmetic did not fail at its independent acceptance Stage");
            require(failed && !fs::exists(root/"arithmetic-acceptance/result.parquet"),"aggregate cancellation masked a row arithmetic overflow");
        }
        std::cout<<"PASS typed Stage DAG, independent 3/5 bucket Exchanges, multi-port outputs, Join/aggregate, live loss handling and memory state\n";
    } catch(const std::exception &e) {std::cerr<<e.what()<<" root="<<root<<'\n';return 1;}
    fs::remove_all(root);
}
