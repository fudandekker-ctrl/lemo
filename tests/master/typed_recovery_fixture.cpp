#include "cspark/master/coordinator.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/worker/client.hpp"
#include <iomanip>
#include "typed_graph_fixture.hpp"
#include "../plan/relational_fixture.hpp"
#include "cspark/master/relational_planning.hpp"
#include <chrono>
#include <fstream>
#include <thread>
#include <iostream>
#include <algorithm>
#include <cstdlib>
#include "cspark/executor/executor.hpp"

// A coordinator-side test gate stops after in-memory producer selection and
// before consumer reservation. No production Worker or execution hook is added.
int main(int argc, char **argv) {
    if (argc != 5 && argc != 6 && argc != 7) return 2;
    try {
        const std::filesystem::path job = argv[1];
        auto plan = cspark::aggregate_plan({argv[2]}, 3);
        std::optional<uint32_t> shared_source_stage;
        std::vector<std::pair<uint32_t,uint32_t>> prerequisite_tasks;
        if(argc==7) {
            const bool scalar=std::string(argv[5])=="bound-scalar",empty=std::string(argv[5])=="empty",aliases=std::string(argv[5])=="bound-aliases",pruned=std::string(argv[5])=="bound-pruned";
            if(!scalar && !empty && !aliases && !pruned && std::string(argv[5])!="bound")throw std::runtime_error("unknown bound recovery fixture");
            const auto bound=cspark::read_bound_plan(argv[6]);cspark::TableCatalog sources;
            if(!bound.graph)throw std::runtime_error("bound recovery requires operator graph");
            if(empty) {
                if(bound.graph->operators.version<35 || !bound.graph->sources.empty())throw std::runtime_error("empty recovery requires source-less v35 graph");
            } else {
                if(bound.graph->sources.empty() || (scalar ? ((bound.format_version!=6 && bound.format_version!=7) || bound.graph->subqueries.empty()) : ((bound.format_version!=5 && bound.format_version!=7) || (!aliases && bound.graph->sources.size()!=1) || bound.graph->shared_roots.empty())))throw std::runtime_error("bound recovery requires one-source shared graph or explicit identical aliases");
                const auto &source=bound.graph->sources.front();
                const auto binding=cspark::encode_bound_plan(cspark::source_binding(source.table,source.definition));
                for(const auto &alias:bound.graph->sources)if(alias.table!=source.table || cspark::encode_bound_plan(cspark::source_binding(alias.table,alias.definition))!=binding)
                    throw std::runtime_error("bound alias recovery requires identical table/schema/snapshot bindings");
                sources.emplace(source.table,cspark::TableDefinition({argv[2]},source.definition.schema));
            }
            auto compiled=cspark::compile_bound_graph(bound,sources,3,cspark::JoinStrategy::Shuffle);plan=compiled.plan;
            if(pruned)for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
                if(!input.file.empty())throw std::runtime_error("pruned recovery retained a source file");
            if(aliases){
                auto logical=bound.graph->shared_roots.front();
                while(compiled.identity_aliases.count(logical))logical=compiled.identity_aliases.at(logical);
                for(const auto &link:compiled.links)if(link.logical_node==logical && !link.input_port && !link.output_ports.empty()){
                    if(shared_source_stage && *shared_source_stage!=link.stage)throw std::runtime_error("shared alias producer spans stages");
                    shared_source_stage=link.stage;
                }
                for(const auto &stage:plan.stages)if(stage.id!=plan.result_stage)for(const auto &task:stage.tasks)prerequisite_tasks.emplace_back(stage.id,task.id);
            }else for(const auto &stage:plan.stages)for(const auto &task:stage.tasks) {
                bool leaf=(empty || pruned)?task.inputs.empty():std::any_of(task.inputs.begin(),task.inputs.end(),[](const auto &input){return !input.file.empty();});
                if(leaf && (!scalar || !shared_source_stage)){if(shared_source_stage && *shared_source_stage!=stage.id)throw std::runtime_error("producer executed in multiple stages");shared_source_stage=stage.id;}
            }
            if(scalar)for(const auto &stage:plan.stages)if(stage.id!=plan.result_stage)for(const auto &task:stage.tasks)prerequisite_tasks.emplace_back(stage.id,task.id);
            if(!shared_source_stage)throw std::runtime_error("missing shared source stage");
        }
        if(argc==6 && std::string(argv[5])=="cbo") {
            using namespace cspark;
            auto bound=relational_rbo_fixture();const auto directory=job.parent_path()/(job.filename().string()+"-fixture");std::filesystem::create_directories(directory);
            DuckDBExecutor executor((directory/"spill").string());TableCatalog sources;
            const uint64_t factors[]={100,1,10,2};
            for(size_t i=0;i<bound.graph->sources.size();++i) {
                const auto &source=bound.graph->sources[i];const auto path=directory/(source.table+".parquet");
                executor.query("COPY (SELECT user_id k,amount v,1::BIGINT unused FROM read_parquet("+sql_string(argv[2])+") CROSS JOIN range("+std::to_string(factors[i])+")) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
                TableDefinition table({path},source.definition.schema);table.statistics=TableStatistics{5*factors[i],std::filesystem::file_size(path)};
                table.statistics->columns={{17,{{},2,factors[i],{}}},{18,{{},3,factors[i],{}}},{99,{{},1,0,{}}}};
                sources.emplace(source.table,std::move(table));
            }
            RelationalOptimizerOptions optimizer;optimizer.cost_based_reorder=true;
            const auto compiled=compile_bound_graph(bound,sources,3,JoinStrategy::Auto,{},optimizer);
            if(std::none_of(compiled.rewrites.begin(),compiled.rewrites.end(),[](const auto &r){return r.rule=="cost_reorder_inner_joins";}))
                throw std::runtime_error("CBO recovery fixture did not reorder joins");
            plan=compiled.plan;
        }
        const bool table = argc == 6 && std::string(argv[5]) == "table";
        if(argc == 6 && (std::string(argv[5]) == "diamond" || std::string(argv[5]) == "shared")) {
            cspark::ScanPlanningOptions scan;scan.max_partition_bytes=1;
            auto data=diamond_fixture(argv[2],argv[2],cspark::raw_schema());
            if(std::string(argv[5])=="shared") {
                data.datasets[1].shared_materialization=true;
                data.operators[2].inputs[0].key_field=cspark::raw_schema()[1].id;
            }
            plan=cspark::compile_rdd_graph(cspark::plan_rdds(data,3,scan));
        }
        if(argc==6 && std::string(argv[5])=="ordered") {
            cspark::LogicalPlan logical;logical.relations={{1,"source","s",cspark::TableDefinition({argv[2]},cspark::raw_schema())}};
            auto key=cspark::bind_column(1,"s",cspark::raw_schema(),"user_id");logical.group_key=key;
            logical.projections={{"user_id",key,cspark::AggregateFunction::None},{"total",cspark::bind_column(1,"s",cspark::raw_schema(),"amount"),cspark::AggregateFunction::Sum}};
            logical.output_schema=cspark::total_schema();
            auto graph=cspark::build_logical_dataset(logical,3);
            uint32_t next=1;for(const auto &d:graph.datasets)next=std::max(next,d.id+1);
            uint32_t operator_id=1;for(const auto &op:graph.operators)operator_id=std::max(operator_id,op.id+1);
            cspark::LocalPlan fragment;fragment.version=2;fragment.inputs={{0,cspark::total_schema()}};
            cspark::LocalPlanNode input;input.schema=cspark::total_schema();
            cspark::LocalPlanNode sort;sort.id=1;sort.kind=cspark::LocalNodeKind::Sort;sort.children={0};sort.schema=input.schema;
            const auto &f=input.schema.front();auto order=std::make_shared<const cspark::BoundExpression>(cspark::BoundExpression{cspark::ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});
            sort.sort_keys={{order,true,true}};
            cspark::LocalPlanNode limit;limit.id=2;limit.kind=cspark::LocalNodeKind::Limit;limit.children={1};limit.schema=input.schema;limit.limit=2;
            fragment.nodes={input,sort,limit};fragment.outputs={{0,2,true}};
            cspark::DatasetOperator op;op.id=operator_id;op.computation=fragment;op.inputs={{graph.result_dataset,0,cspark::DataDistribution::Gather,0}};op.outputs={{0,next}};
            graph.datasets.push_back({next,input.schema,{}});graph.operators.push_back(op);graph.result_dataset=next;
            plan=cspark::compile_rdd_graph(cspark::plan_rdds(graph,3));
        }
        if(argc==6 && std::string(argv[5])=="complete"){
            const auto bound=relational_complete_aggregate_fixture(cspark::raw_schema());
            cspark::TableCatalog sources{{"source",cspark::TableDefinition({argv[2]},cspark::raw_schema())}};
            plan=cspark::compile_bound_graph(bound,sources,3,cspark::JoinStrategy::Auto).plan;
        }
        if(argc==6 && (std::string(argv[5])=="range" || std::string(argv[5])=="window" || std::string(argv[5])=="offset" || std::string(argv[5])=="fractional" || std::string(argv[5])=="frames" || std::string(argv[5])=="values" || std::string(argv[5])=="lazy" || std::string(argv[5])=="framevalue")){
            using namespace cspark;
            BoundPlan bound;bound.format_version=4;bound.graph=BoundOperatorGraph{};auto &graph=*bound.graph;
            const auto schema=raw_schema();graph.sources={{1,"source","s",TableDefinition({},schema)}};graph.operators.inputs={{1,schema}};
            LocalPlanNode input;input.id=1;input.input_port=1;input.schema=schema;
            const auto col=[](const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});};
            LocalPlanNode root;root.id=2;root.children={1};root.schema=schema;
            if(std::string(argv[5])=="range"){
                graph.operators.version=2;root.kind=LocalNodeKind::Sort;root.sort_keys={{col(schema[0]),true,true},{col(schema[1]),false,false}};
            }else{
                graph.operators.version=7;root.kind=LocalNodeKind::WindowAggregate;root.expressions={col(schema[0])};
                root.aggregates={{LocalAggregateKind::Sum,col(schema[1])}};root.schema.push_back({3,"total",{TypeKind::Decimal,38,0},true});
                if(std::string(argv[5])=="lazy"){
                    graph.operators.version=50;root.sort_keys={{col(schema[1]),false,true}};
                    auto zero=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,{TypeKind::Integer},false,0,0,{},{},0,{}});
                    root.window_offsets={{false,arithmetic_expression(ExpressionKind::Divide,integer_expression(1),col(schema[1])),zero,
                        cast_expression(cast_expression(arithmetic_expression(ExpressionKind::Divide,integer_expression(1),arithmetic_expression(ExpressionKind::Subtract,col(schema[0]),col(schema[0]))),{TypeKind::Integer}),{TypeKind::Double})}};
                    root.schema.push_back({4,"previous",{TypeKind::Double},true});
                }
                if(std::string(argv[5])=="framevalue"){
                    graph.operators.version=51;root.sort_keys={{col(schema[1]),false,true}};
                    auto value=cast_expression(arithmetic_expression(ExpressionKind::Divide,integer_expression(100),col(schema[1])),{TypeKind::Integer});
                    auto nth=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,{TypeKind::Integer},false,0,0,{},{},1,{}});
                    auto guarded=case_expression({comparison_expression("=",col(schema[1]),integer_expression(10)),scalar_expression("mod",{col(schema[1]),integer_expression(0)}),col(schema[1])});
                    root.window_values={{LocalValueWindowKind::First,value,{}},{LocalValueWindowKind::Last,value,{}},{LocalValueWindowKind::Nth,guarded,nth}};
                    root.schema.push_back({4,"first_value",{TypeKind::Integer},true});root.schema.push_back({5,"last_value",{TypeKind::Integer},true});root.schema.push_back({6,"nth_value",{},true});
                }
                if(std::string(argv[5])=="values"){
                    graph.operators.version=49;root.kind=LocalNodeKind::WindowRows;root.sort_keys={{col(schema[1]),false,true}};
                    root.rows_frame=LocalRowsFrame{LocalWindowBoundary::Preceding,LocalWindowBoundary::Following,1,1,true};root.window_exclusion=LocalWindowExclusion::Ties;
                    auto nth=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,{TypeKind::Integer},false,0,0,{},{},2,{}});
                    root.window_values={{LocalValueWindowKind::First,col(schema[1]),{}},{LocalValueWindowKind::Last,col(schema[1]),{}},{LocalValueWindowKind::Nth,col(schema[1]),nth}};
                    root.schema.push_back({4,"first_value",{},true});root.schema.push_back({5,"last_value",{},true});root.schema.push_back({6,"nth_value",{},true});
                }
                if(std::string(argv[5])=="frames"){
                    graph.operators.version=48;root.kind=LocalNodeKind::WindowRows;root.sort_keys={{col(schema[1]),false,true}};
                    root.rows_frame=LocalRowsFrame{LocalWindowBoundary::Preceding,LocalWindowBoundary::Following,1,1,true};
                    root.window_exclusion=LocalWindowExclusion::Ties;
                    root.window_rankings={LocalNodeKind::WindowCumeDist};root.schema.push_back({4,"c",{TypeKind::Double},false});
                }
                if(std::string(argv[5])=="fractional"){
                    graph.operators.version=46;root.sort_keys={{col(schema[1]),false,true}};
                    root.window_rankings={LocalNodeKind::WindowPercentRank,LocalNodeKind::WindowCumeDist};
                    root.schema.push_back({4,"p",{TypeKind::Double},false});root.schema.push_back({5,"c",{TypeKind::Double},false});
                }
                if(std::string(argv[5])=="offset"){
                    graph.operators.version=45;root.sort_keys={{col(schema[1]),false,true}};
                    root.window_offsets={{false,col(schema[1]),std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,{TypeKind::Integer},false,0,0,{}, {},1,{}}),null_expression({})}};
                    root.schema.push_back({4,"previous",{},true});
                }
            }
            graph.operators.nodes={input,root};graph.operators.outputs={{0,2,true}};
            plan=compile_bound_graph(bound,{{"source",TableDefinition({argv[2]},schema)}},3,JoinStrategy::Auto).plan;
        }
        if(argc==6 && std::string(argv[5])=="literal"){
            using namespace cspark;
            BoundPlan bound;bound.format_version=4;bound.graph=BoundOperatorGraph{};auto &graph=bound.graph->operators;graph.version=52;
            const auto schema=raw_schema();LocalPlanNode values;values.id=1;values.kind=LocalNodeKind::Values;values.schema=schema;
            values.expressions={integer_expression(1),integer_expression(10),integer_expression(1),null_expression(),integer_expression(2),integer_expression(5),null_expression(),integer_expression(7),integer_expression(2),integer_expression(5)};
            LocalPlanNode aggregate;aggregate.id=2;aggregate.kind=LocalNodeKind::Aggregate;aggregate.children={1};aggregate.schema=total_schema();
            aggregate.expressions={std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,schema[0].type,true,0,schema[0].id,{},schema[0].name,0,{}})};
            aggregate.aggregates={{LocalAggregateKind::Sum,std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,schema[1].type,true,0,schema[1].id,{},schema[1].name,0,{}})}};
            graph.nodes={values,aggregate};graph.outputs={{0,2,true}};plan=compile_bound_graph(bound,{},3,JoinStrategy::Auto).plan;
        }
        if(argc==6 && std::string(argv[5])=="quantified"){
            using namespace cspark;
            BoundPlan bound;bound.format_version=4;bound.graph=BoundOperatorGraph{};auto &graph=*bound.graph;
            const auto schema=raw_schema();graph.sources={{1,"source","l",TableDefinition({},schema)},{2,"source","r",TableDefinition({},schema)}};
            graph.operators.version=47;graph.operators.inputs={{1,schema},{2,schema}};
            LocalPlanNode left;left.id=1;left.input_port=1;left.schema=schema;
            LocalPlanNode right=left;right.id=2;right.input_port=2;
            const auto col=[](uint32_t side,const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}});};
            LocalPlanNode project;project.id=3;project.kind=LocalNodeKind::Project;project.children={2};project.schema={schema[1]};project.expressions={col(0,schema[1])};
            LocalPlanNode mark;mark.id=4;mark.kind=LocalNodeKind::LeftMarkJoin;mark.children={1,3};mark.schema=schema;mark.schema.push_back({3,"matched",{TypeKind::Boolean},true});
            mark.predicate=comparison_expression("<",col(0,schema[1]),col(1,schema[1]));
            graph.operators.nodes={left,right,project,mark};graph.operators.outputs={{0,4,true}};
            plan=compile_bound_graph(bound,{{"source",TableDefinition({argv[2]},schema)}},3,JoinStrategy::Auto).plan;
        }
        if (table) cspark::plan_table_output(plan,cspark::total_schema());
        const auto consumer = plan.result_stage;
        cspark::SchedulingHooks hooks;
        hooks.reserve = [job,consumer,shared_source_stage,prerequisite_tasks,live_bound=argc==7](const cspark::SchedulingWorker &worker, const cspark::TaskIdentity &id) {
            if (id.stage_id == consumer) {
                if(live_bound){std::ofstream stage(job/"test-consumer-stage");stage<<consumer<<'\n';}
                if(shared_source_stage){std::ofstream producer(job/"test-shared-producer");producer<<*shared_source_stage<<'\n';}
                if(!prerequisite_tasks.empty()){std::ofstream tasks(job/"test-prerequisite-tasks");for(const auto &[stage,task]:prerequisite_tasks)tasks<<stage<<' '<<task<<'\n';}
                { std::ofstream ready(job / "test-consumer-ready"); ready << id.query_id << '\n'; }
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
                while (!std::filesystem::exists(job / "test-release")) {
                    if (std::chrono::steady_clock::now() > deadline) throw std::runtime_error("test gate deadline");
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
            }
            // For saved-bound tests the owned Worker may restart at this address
            // while gated. Leave discovery/fencing to the production backend;
            // do not allocate an attempt to its stale incarnation in the gate race.
            return !live_bound || cspark::NetworkClient(worker.endpoint).health()==worker.incarnation;
        };
        cspark::NetworkOptions options;
        const auto *disable_aqe=std::getenv("CSPARK_TEST_AQE_OFF");
        if(disable_aqe && std::string(disable_aqe)=="1")options.aqe_enabled=false;
        options.max_attempts = static_cast<uint32_t>(std::stoul(argv[4]));
        cspark::NetworkCoordinator coordinator(job,{cspark::Endpoint::parse(argv[3])},options,hooks);
        std::exception_ptr failure;
        try {
            if (table) coordinator.execute_table(plan);
            else coordinator.execute(plan);
        } catch (...) { failure=std::current_exception(); }
        if(argc==7) {
            // Test observation only: this is never read to restore execution.
            std::ofstream report(job/"test-attempts");
            for(const auto &attempt:coordinator.attempts())
                report<<attempt.identity.stage_id<<' '<<attempt.identity.task_id<<' '
                    <<attempt.identity.attempt_id<<' '<<attempt.stage_round<<' '
                    <<std::quoted(attempt.state)<<' '<<std::quoted(attempt.detail)<<'\n';
        }
        if(failure)std::rethrow_exception(failure);
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
