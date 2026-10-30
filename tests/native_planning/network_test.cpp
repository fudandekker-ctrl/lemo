#include "raw_query_fixture.hpp"
// Read the platform declaration before DuckDB's internal __restrict macro.
#include <spawn.h>
#include "../registered_cluster_fixture.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/native_planning/adaptive.hpp"
#include "cspark/native_planning/stage.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/plan/native_query.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/table/table.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/worker/task_execution.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "../rpc_fixture.hpp"
#include <duckdb/parser/parser.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/common/enums/optimizer_type.hpp>
#include <algorithm>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cerrno>
#include <cstdlib>
#include <fcntl.h>
#include <fstream>
#include <functional>
#include <iomanip>
#include <sstream>
#include <set>
#include <map>
#include <optional>
#include <iostream>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

extern char **environ;
namespace {
namespace fs=std::filesystem;
using namespace cspark;
using namespace std::chrono_literals;
void require(bool condition,const std::string &message) {if(!condition)throw std::runtime_error(message);}
template<class F> void rejects(F action) {
    try {action();} catch(const std::exception &) {return;}
    throw std::runtime_error("invalid action accepted");
}
Schema columns() {return {{1,"k",{},true},{2,"v",{},true},{3,"unused",{TypeKind::Varchar,0,0},true}};}
NativeTaskSource source(std::string identity="source@11") {return {1,std::move(identity),columns()};}
NativeTaskFragment compile(const std::string &sql,const std::vector<NativeTaskSource> &sources,Schema output) {
    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
    for(const auto &item:sources) {
        NativeFragmentSource input{item.port,item.identity,{},{}};
        // This fixture uses only BIGINT/VARCHAR. Production conversion is in the bridge.
        for(const auto &field:item.schema) {
            input.names.push_back(field.name);
            input.types.push_back(field.type.kind==TypeKind::Varchar?duckdb::LogicalType::VARCHAR:duckdb::LogicalType::BIGINT);
        }
        register_native_fragment_source(connection,input);
    }
    duckdb::Parser parser(*connection.context);parser.ParseQuery(sql);
    auto plan=plan_native_query(connection,std::move(parser.statements.at(0)));
    return native_task_fragment(serialize_native_fragment(connection,plan),sources,std::move(output));
}
ExecutionPlan compile_automatic(const std::string &sql,const std::vector<NativeSourceFiles> &sources,Schema output,bool aggregate=false) {
    // The planner connection and entire database are destroyed before dispatch.
    duckdb::DBConfig config;
    config.SetDisabledOptimizers({duckdb::OptimizerType::TOP_N_WINDOW_ELIMINATION, duckdb::OptimizerType::WINDOW_SELF_JOIN});
    duckdb::DuckDB database(nullptr, &config);duckdb::Connection connection(database);
    for(const auto &input:sources) register_native_fragment_source(connection,native_source_definition(input.source));
    duckdb::Parser parser(*connection.context);parser.ParseQuery(sql);
    auto plan=plan_native_query(connection,std::move(parser.statements.at(0)));
    if(aggregate)return lower_native_aggregate(connection,plan,sources,std::move(output),5);
    return lower_native_query(connection,plan,sources,std::move(output),5);
}
ExecutionPlan compile_eliminated_outer(const std::string &sql,const std::vector<NativeSourceFiles> &sources,Schema output) {
    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
    for(const auto &input:sources)register_native_fragment_source(connection,native_source_definition(input.source));
    duckdb::Parser parser(*connection.context);parser.ParseQuery(sql);
    auto plan=plan_native_query(connection,std::move(parser.statements.at(0)));
    const auto live=native_fragment_sources(*plan.root);
    require(live.size()+1==sources.size(),"outer-elimination fixture must remove exactly one source");
    std::vector<NativeSourceFiles> inputs;
    for(const auto &input:sources)if(std::any_of(live.begin(),live.end(),[&](const auto &source){return source.port==input.source.port;}))
        inputs.push_back(input);
    return lower_native_query(connection,plan,inputs,std::move(output),5);
}
ExecutionPlan compile_order_automatic(const std::string &sql,const std::vector<NativeSourceFiles> &sources,Schema output,bool aggregate=false) {
    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
    for(const auto &input:sources)register_native_fragment_source(connection,native_source_definition(input.source));
    duckdb::Parser parser(*connection.context);parser.ParseQuery(sql);
    auto plan=plan_native_query(connection,std::move(parser.statements.at(0)));
    return lower_native_order(connection,plan,sources,std::move(output),5,aggregate);
}
using OrderedRows=std::vector<std::vector<std::optional<std::string>>>;
OrderedRows ordered_rows(DuckDBExecutor &executor,const std::string &sql) {
    OrderedRows result;
    executor.query(sql,[&](duckdb_data_chunk raw) {
        auto &chunk=*reinterpret_cast<duckdb::DataChunk *>(raw);
        for(duckdb::idx_t row=0;row<chunk.size();++row) {
            std::vector<std::optional<std::string>> values;
            for(duckdb::idx_t column=0;column<chunk.ColumnCount();++column) {
                auto value=chunk.GetValue(column,row);
                values.push_back(value.IsNull()?std::nullopt:std::optional<std::string>(value.ToString()));
            }
            result.push_back(std::move(values));
        }
        return true;
    });
    return result;
}
struct Worker {
    pid_t pid=-1;
    fs::path root;
    Endpoint endpoint;
    std::string incarnation;
    Worker(const fs::path &executable,fs::path directory):root(std::move(directory)) {
        fs::create_directories(root);
        std::vector<std::string> arguments{executable.string(),"--worker-buffered",root.string()};
        std::vector<char *> argv;for(auto &argument:arguments)argv.push_back(argument.data());argv.push_back(nullptr);
        posix_spawn_file_actions_t actions;posix_spawn_file_actions_init(&actions);
        posix_spawn_file_actions_addopen(&actions,STDOUT_FILENO,(root/"worker.log").c_str(),O_WRONLY|O_CREAT|O_TRUNC,0600);
        posix_spawn_file_actions_adddup2(&actions,STDOUT_FILENO,STDERR_FILENO);
        const int status=posix_spawn(&pid,executable.c_str(),&actions,nullptr,argv.data(),environ);
        posix_spawn_file_actions_destroy(&actions);
        require(status==0,"cannot start native Worker process");
        try {
            const auto deadline=std::chrono::steady_clock::now()+10s;
            while(std::chrono::steady_clock::now()<deadline) {
                std::ifstream ready(root/"ready");std::string address;
                if(ready>>address>>incarnation) {
                    endpoint=Endpoint::parse(address);
                    if(NetworkClient(endpoint).health()==incarnation)return;
                }
                std::this_thread::sleep_for(10ms);
            }
            throw std::runtime_error("native Worker did not become ready");
        } catch(...) {stop();throw;}
    }
    void stop() {
        if(pid<=0)return;
        kill(pid,SIGKILL);while(waitpid(pid,nullptr,0)<0 && errno==EINTR){}pid=-1;
    }
    ~Worker(){stop();}
};
RemoteTask task(const fs::path &root,std::string query,uint32_t stage,NativeTaskFragment fragment,
    std::vector<TaskInput> inputs,std::vector<RemoteFile> files) {
    RemoteTask result;result.spec.identity={std::move(query),stage,0,0};result.spec.operation=TaskOperation::LocalPlan;
    result.spec.native_fragment=std::move(fragment);result.spec.inputs=std::move(inputs);result.files=std::move(files);
    result.spec.output_directory=root/("requested-"+std::to_string(stage));
    TaskInputPort port;port.port=1;
    for(uint32_t i=0;i<result.spec.inputs.size();++i)port.inputs.push_back(i);
    result.spec.input_ports={port};result.spec.output_ports={{0,OutputLayout::Single,1,0,0}};
    return result;
}
RemoteTask empty_capability_request(const fs::path &root,std::string query,uint32_t stage,NativeTaskFragment fragment) {
    auto request=task(root,std::move(query),stage,std::move(fragment),{},{});
    request.spec.input_ports.clear();
    for(const auto &source:request.spec.native_fragment->sources){
        const auto index=static_cast<uint32_t>(request.spec.inputs.size());
        request.spec.inputs.push_back({{},0,{},true});request.files.emplace_back();
        request.spec.input_ports.push_back({source.port,{index}});
    }
    // Capability refusal must observe a valid request, rather than fail the
    // client's mandatory local validation before it even inspects inventory.
    validate_task_spec(request.spec);
    require(required_task_protocol(request.spec)==native_task_protocol(*request.spec.native_fragment),"empty capability fixture changed the feature protocol being tested");
    (void)encode_remote_task(request);return request;
}

RemoteStatus await(const Worker &worker,const TaskIdentity &identity,bool running=false) {
    NetworkClient client(worker.endpoint,1000);
    const auto deadline=std::chrono::steady_clock::now()+15s;
    while(std::chrono::steady_clock::now()<deadline) {
        auto status=client.status(worker.incarnation,identity);
        if(status.state!="queued" && status.state!="running")return status;
        if(running && status.state=="running")return status;
        std::this_thread::sleep_for(5ms);
    }
    throw std::runtime_error("native Worker task deadline");
}
ResultManifest success(const Worker &worker,const RemoteTask &request) {
    auto status=await(worker,request.spec.identity);
    require(status.state=="succeeded" && status.result.has_value(),"native task failed: "+status.state+" "+status.detail);
    validate_result_layout(request.spec,*status.result);
    require(status.executions==1,"native attempt executed more than once");
    return *status.result;
}
std::string key(const ResultManifest &result) {
    return remote_task_key(result.identity)+output_suffix(result.operation,result.outputs.at(0).port,result.outputs.at(0).partition);
}
int64_t scalar(DuckDBExecutor &executor,const std::string &sql) {
    int64_t result=-1;
    executor.query(sql,[&](duckdb_data_chunk chunk) {
        result=reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0,0).GetValue<int64_t>();return true;
    });
    return result;
}
void hash_stages(const fs::path &root, const Worker &first, const Worker &second,
    const fs::path &a, const fs::path &b, DuckDBExecutor &oracle) {
    const auto r1 = root/"dimension-a.parquet", r2 = root/"dimension-b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (2::BIGINT,10::BIGINT,'a'),(2,20,'b'),"
        "(NULL,30,'nil'),(11000,40,'c')) t(k,v,unused)) TO " + sql_string(r1.string()) + " (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (2::BIGINT,50::BIGINT,'d'),(NULL,60,'null'),"
        "(-3,70,'negative'),(99999,80,'unmatched')) t(k,v,unused)) TO " + sql_string(r2.string()) + " (FORMAT PARQUET)");
    auto l = source("left-input"), r = source("right-input");
    auto left = compile("SELECT k,v,unused FROM cspark_fragment_input_1()", {l}, columns());
    auto right_schema=columns();right_schema[0].id=17;
    auto right = compile("SELECT k,v,unused FROM cspark_fragment_input_1()", {r}, right_schema);
    l.identity = "left-exchange"; r.port = 2; r.identity = "right-exchange";
    r.schema=right_schema;
    const std::string lhs = "read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"])";
    const std::string rhs = "read_parquet(["+sql_string(r1.string())+","+sql_string(r2.string())+"])";
    uint32_t case_id = 0;
    for (const auto &kind : {"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "SEMI JOIN", "ANTI JOIN"}) {
        for (bool null_safe : {false, true}) {
            const auto condition = null_safe ? "x.k IS NOT DISTINCT FROM y.k" : "x.k=y.k";
            Schema output{{11,"k",{},true},{12,"v",{},true}};
            const auto select = std::string("SELECT x.k,x.v");
            auto join = compile(select+" FROM cspark_fragment_input_1() x "+kind+
                " cspark_fragment_input_2() y ON "+condition, {l,r}, output);
            require(join.partitioning.scope == NativePartitionScope::HashJoin, "Join not proven partitionable");
            auto plan = native_hash_join_stages(left,{a,b},right,{r1,r2},join,5);
            require(plan.stages[0].tasks.size()==2 && plan.stages[2].tasks.size()==5,
                "missing multi-producer/partition Stage graph");
            const auto wire = encode_plan(plan,"native-plan");
            require(wire.rfind("CSPARK_EXECUTION_PLAN 13\n",0)==0, "native Stage persistence version missing");
            auto restored = decode_plan(wire,"native-plan");
            require(encode_plan(restored,"native-plan")==wire, "native Stage persistence roundtrip mismatch");
            if (!case_id) {
                auto broken=plan; broken.stages[2].tasks.pop_back();
                rejects([&]{validate_plan(broken);}); // Missing whole bucket.
                broken=plan; broken.stages[2].tasks[1].inputs[0].producer->partition=0;
                rejects([&]{validate_plan(broken);}); // Overlapping/split ownership.
                broken=plan;
                for (auto index : broken.stages[2].tasks[0].input_ports[1].inputs)
                    broken.stages[2].tasks[0].inputs[index].producer->partition=1;
                rejects([&]{validate_plan(broken);}); // Different left/right owned buckets.
                broken=plan; broken.stages[0].exchanges[0].key_field=2;
                for (auto &task : broken.stages[0].tasks) task.output_ports[0].key_field=2;
                rejects([&]{validate_plan(broken);}); // Valid field, wrong Join key.
                broken=plan; broken.stages[0].exchanges[0].buckets=6;
                for (auto &task : broken.stages[0].tasks) task.output_ports[0].buckets=6;
                rejects([&]{validate_plan(broken);}); // Incompatible domains.
                broken=plan; auto duplicate=broken.stages[2].tasks[0];duplicate.id=99;
                broken.stages[2].tasks.push_back(duplicate);
                rejects([&]{validate_plan(broken);});
                broken=plan;
                auto &task=broken.stages[2].tasks[0];
                task.inputs.erase(task.inputs.begin());
                task.input_ports[0].inputs.erase(task.input_ports[0].inputs.begin());
                for (auto &port : task.input_ports) for (auto &index : port.inputs) --index;
                rejects([&]{validate_plan(broken);}); // Missing one producer in a bucket.
                broken=plan; broken.stages[2].tasks[0].inputs[0].producer->task_id=999;
                rejects([&]{validate_plan(broken);});
                broken=plan; broken.stages[0].native_fragment->output_schema[0].name="wrong";
                rejects([&]{validate_plan(broken);});
            }
            NetworkOptions options; options.rpc_timeout_ms=1000; // AQE remains enabled: native is explicitly ineligible.
            cspark::test::RegisteredCoordinator coordinator(root/("hash-job-"+std::to_string(case_id++)),
                {first.endpoint,second.endpoint},options);
            const auto result=coordinator.execute(restored);
            const auto expected=select+" FROM "+lhs+" x "+kind+" "+rhs+" y ON "+condition;
            require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+
                sql_string(result.string())+")) SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) "
                "UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,
                std::string("native distributed Join bag mismatch: ")+kind+(null_safe?" NULL-safe":" equality"));
            require(coordinator.attempts().size()==9, "Stage DAG did not execute complete producer/consumer Task sets");
        }
    }
    // No file is a typed empty producer; all five buckets still have complete outputs.
    auto join=compile("SELECT x.k,x.v FROM cspark_fragment_input_1() x LEFT JOIN cspark_fragment_input_2() y ON x.k=y.k",
        {l,r},{{11,"k",{},true},{12,"v",{},true}});
    auto empty=native_hash_join_stages(left,{a,b},right,{},join,5);
    cspark::test::RegisteredCoordinator coordinator(root/"hash-empty",{first.endpoint,second.endpoint});
    auto result=coordinator.execute(empty);
    require(scalar(oracle,"SELECT count(*)::BIGINT FROM read_parquet("+sql_string(result.string())+")")==12002,
        "empty build buckets lost outer Join rows");
}
void automatic_stages(const fs::path &root,const Worker &first,const Worker &second,
    const fs::path &a,const fs::path &b,DuckDBExecutor &oracle) {
    auto left=source("automatic-left");left.port=7;
    auto right=source("automatic-right");right.port=9;right.schema[0].id=17;
    const auto r1=root/"dimension-a.parquet",r2=root/"dimension-b.parquet";
    const std::string lhs="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"])";
    const std::string rhs="read_parquet(["+sql_string(r1.string())+","+sql_string(r2.string())+"])";
    const Schema output{{31,"key",{},true},{32,"total",{},true},{33,"label",{TypeKind::Varchar,0,0},true}};
    const auto query=[&](const std::string &l,const std::string &r,const std::string &kind,bool null_safe) {
        return "SELECT x.key AS key,x.value+coalesce(y.amount,0) AS total,upper(y.label) AS label FROM "
            "(SELECT v AS value,k AS key FROM "+l+" WHERE v IS NOT NULL AND (k%2=0 OR k IS NULL)) x "+kind+
            " (SELECT unused AS label,v AS amount,k AS key FROM "+r+" WHERE v>=20) y ON "+
            (null_safe?"x.key IS NOT DISTINCT FROM y.key":"x.key=y.key")+
            " WHERE x.value IS NULL OR x.value>=0";
    };
    uint32_t case_id=0;
    for(const auto &kind:{"JOIN","LEFT JOIN","RIGHT JOIN","FULL JOIN"}) for(bool null_safe:{false,true}) {
        const auto sql=query("cspark_fragment_input_7()","cspark_fragment_input_9()",kind,null_safe);
        auto plan=compile_automatic(sql,{{right,{r1,r2}},{left,{a,b}}},output);
        require(plan.stages.size()==3 && plan.stages[2].tasks.size()==5,"automatic Exchange boundaries missing");
        require(plan.stages[0].native_fragment->partitioning.scope==NativePartitionScope::RowLocal &&
            plan.stages[1].native_fragment->partitioning.scope==NativePartitionScope::RowLocal,
            "automatic producer pipeline not fused");
        require(stage_output_schema(plan.stages[0]).size()<columns().size() ||
            stage_output_schema(plan.stages[1]).size()<columns().size(),"automatic column pruning lost");
        const auto wire=encode_plan(plan,"automatic");plan=decode_plan(wire,"automatic");
        cspark::test::RegisteredCoordinator coordinator(root/("automatic-job-"+std::to_string(case_id++)),{first.endpoint,second.endpoint});
        const auto result=coordinator.execute(plan);
        const auto expected=query(lhs,rhs,kind,null_safe);
        require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+
            sql_string(result.string())+")) SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) "
            "UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,
            std::string("automatic native graph result mismatch: ")+kind+(null_safe?" NULL-safe":" equality"));
        require(coordinator.attempts().size()==9,"automatic graph did not use existing Stage Task sets");
    }
    auto plan=compile_automatic(query("cspark_fragment_input_7()","cspark_fragment_input_9()","LEFT JOIN",false),
        {{left,{a,b}},{right,{}}},output);
    cspark::test::RegisteredCoordinator coordinator(root/"automatic-empty",{first.endpoint,second.endpoint});
    const auto result=coordinator.execute(plan);
    const auto expected=query(lhs,"(SELECT * FROM "+rhs+" WHERE false)","LEFT JOIN",false);
    require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+
        sql_string(result.string())+")) SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) "
        "UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,
        "automatic typed empty source lost rows or expressions");
    std::cout<<"PASS automatic full native graph split, fused pipelines, remapped fields and two-Worker results\n";
}
uint64_t selected_stage_rows(const fs::path &job,uint32_t wanted) {
    std::ifstream input(job/"stage-statistics.txt");require(bool(input),"missing native aggregate stage statistics");
    uint32_t stage=0;uint64_t rows=0;bool found=false;std::string line;
    while(std::getline(input,line)) {
        std::istringstream record(line);std::string kind;record>>kind;
        if(kind=="stage")record>>stage;
        else if(kind=="end_stage")stage=0;
        else if(stage==wanted && kind=="partition") {
            uint32_t partition;std::string label;uint64_t count;
            require(bool(record>>partition>>label>>count) && label=="rows","invalid native stage row statistics");
            rows+=count;found=true;
        }
    }
    require(found,"partial aggregate selected row statistics missing");return rows;
}
void aggregate_stages(const fs::path &root,const Worker &first,const Worker &second,
    const fs::path &a,const fs::path &b,DuckDBExecutor &oracle) {
    auto left=source("aggregate-left"),right=source("aggregate-right");right.port=2;
    const auto from=" FROM cspark_fragment_input_1() x JOIN cspark_fragment_input_2() y ON x.k=y.k";
    const auto files="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"])";
    const Schema global{{1,"n",{},true},{2,"present",{},true},{3,"total",{},true},{4,"lo",{},true},
        {5,"hi",{},true},{6,"mean",{TypeKind::Decimal,18,2},true}};
    const std::string expressions="count(*) AS n,count(x.v) AS present,CAST(sum(y.v) AS BIGINT) AS total,"
        "min(x.v) AS lo,max(y.v) AS hi,CAST(avg(x.v) AS DECIMAL(18,2)) AS mean";
    for(uint32_t test=0;test<4;++test) {
        auto output=global;
        auto sql="SELECT "+expressions+from;
        if(test==1){output.insert(output.begin(),{7,"g",{TypeKind::Boolean},true});
            sql="SELECT x.v IS NULL AS g,"+expressions+from+" GROUP BY x.v IS NULL HAVING count(*)>1";}
        if(test==2)sql+=" WHERE x.v IS NULL";
        const std::vector<NativeSourceFiles> inputs{{left,{a,b}},{right,test==3?std::vector<fs::path>{}:std::vector<fs::path>{a,b}}};
        auto plan=compile_automatic(sql,inputs,output,true);
        require(plan.stages.size()==4 && plan.stages.back().tasks.size()==(test==1?5u:1u),"aggregate boundary missing");
        require(plan.stages[0].tasks.size()==2 && plan.stages[1].tasks.size()==(test==3?1u:2u),"aggregate source file coverage");
        require(plan.stages[2].native_fragment->format_version==3 &&
            plan.stages[2].native_fragment->partitioning.scope==NativePartitionScope::PartialAggregate &&
            plan.stages.back().native_fragment->format_version==3,"eligible aggregate did not use native partial states");
        const auto &state_schema=stage_output_schema(plan.stages[2]);
        require(state_schema.size()>(test==1?1u:0u),"partial state schema has no aggregate states");
        for(size_t column=test==1?1u:0u;column<state_schema.size();++column)
            require(state_schema[column].type.kind==TypeKind::Blob,"partial state was sent as a final scalar");
        plan=decode_plan(encode_plan(plan,"agg"),"agg");
        const auto job=root/("aggregate-job-"+std::to_string(test));
        std::atomic<bool> removed{false};SchedulingHooks hooks;
        if(test==1)hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &identity) {
            if(identity.stage_id==4 && identity.attempt_id==0 && !removed.exchange(true)) {
                // Test-only Worker output loss after all partial Attempts are selected, before a final Task fetches.
                const TaskIdentity producer{identity.query_id,3,0,0};bool erased=false;
                for(const auto *worker:{&first,&second}) {
                    const auto path=worker->root/("session-"+worker->incarnation)/"tasks"/remote_task_key(producer)/"output"/
                        output_file_name(TaskOperation::LocalPlan,0,0);
                    if(fs::exists(path)){require(fs::remove(path),"failed to remove selected partial output");erased=true;break;}
                }
                require(erased,"selected partial Worker output not found for loss fixture");
            }
            return true;
        };
        cspark::test::RegisteredCoordinator coordinator(job,{first.endpoint,second.endpoint},{},hooks);
        const auto result=coordinator.execute(plan);
        auto expected=sql;
        const auto lpos=expected.find("cspark_fragment_input_1()");expected.replace(lpos,std::string("cspark_fragment_input_1()").size(),files);
        const auto rpos=expected.find("cspark_fragment_input_2()");expected.replace(rpos,std::string("cspark_fragment_input_2()").size(),test==3?"(SELECT * FROM "+files+" WHERE false)":files);
        require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+
            sql_string(result.string())+")) SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) "
            "UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,"native aggregate multi-file bag mismatch");
        const auto partial_rows=selected_stage_rows(job,3);
        require(partial_rows<=(test==1?10u:5u),"partial aggregate did not reduce rows before Exchange");
        if(test==1) {
            bool retried=false,invalidated=false,fetch_failed=false;
            for(const auto &attempt:coordinator.attempts()) {
                retried=retried || (attempt.identity.stage_id==3 && attempt.identity.task_id==0 && attempt.identity.attempt_id>0 && attempt.state=="selected");
                invalidated=invalidated || (attempt.identity.stage_id==3 && attempt.identity.task_id==0 && attempt.state=="invalidated");
                fetch_failed=fetch_failed || (attempt.identity.stage_id==4 && attempt.state=="fetch_failed");
            }
            require(removed && retried && invalidated && fetch_failed,"partial-state loss did not exercise lineage recovery");
            require(coordinator.attempts().size()>14,"partial-state retry fixture did not add Attempts");
        } else require(coordinator.attempts().size()==(test==3?9u:10u),"aggregate did not execute complete Task set");
    }
    const std::vector<std::string> reused_queries{
        "SELECT x.k AS g,count(*) AS n"+std::string(from)+" GROUP BY x.k HAVING count(*)>1",
        "SELECT y.k AS g,count(*) AS n"+std::string(from)+" GROUP BY y.k",
        "SELECT x.v IS NULL AS g,count(*) AS n"+std::string(from)+" GROUP BY x.v IS NULL,x.k",
        "SELECT count(*) AS n"+std::string(from)+" GROUP BY x.k",
        "SELECT x.id AS g,count(*) AS n FROM (SELECT v AS payload,k AS id FROM cspark_fragment_input_1() WHERE v>0) x "
            "JOIN (SELECT v,k AS id FROM cspark_fragment_input_2()) y ON x.id=y.id GROUP BY x.id"};
    for(uint32_t test=0;test<reused_queries.size();++test) {
        const auto &sql=reused_queries[test];
        Schema output{{1,"g",test==2?DataType{TypeKind::Boolean}:DataType{},true},{2,"n",{},true}};
        if(test==3)output={{1,"n",{},true}};
        auto plan=compile_automatic(sql,{{left,{a,b}},{right,{a,b}}},output,true);
        require(plan.stages.size()==3 && plan.stages.back().tasks.size()==5 &&
            plan.stages.back().native_fragment->format_version==4 &&
            plan.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashJoinAggregate,
            "grouping by Join key did not reuse existing Hash Exchange");
        plan=decode_plan(encode_plan(plan,"reuse"),"reuse");
        if(test==0) {
            auto request=task(root,"old-reuse",3,*plan.stages.back().native_fragment,{{a,fs::file_size(a)},{b,fs::file_size(b)}},{});
            request.spec.input_ports={{request.spec.native_fragment->sources[0].port,{0}},
                {request.spec.native_fragment->sources[1].port,{1}}};
            NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-reuse-Worker");
            WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &){
                require(command==worker_rpc::inventory_command,"reused aggregate dispatched to Task v9 Worker");
                return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 9 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};});old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");
            bool rejected=false;try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){rejected=true;}
            require(rejected,"Task v9 Worker accepted reused aggregate");
        }
        cspark::test::RegisteredCoordinator coordinator(root/("reused-group-job-"+std::to_string(test)),{first.endpoint,second.endpoint});
        const auto result=coordinator.execute(plan);
        auto expected=sql;
        auto at=expected.find("cspark_fragment_input_1()");expected.replace(at,std::string("cspark_fragment_input_1()").size(),files);
        at=expected.find("cspark_fragment_input_2()");expected.replace(at,std::string("cspark_fragment_input_2()").size(),files);
        require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+sql_string(result.string())+")) "
            "SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL "
            "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,"reused aggregate bag mismatch");
        require(coordinator.attempts().size()==9,"reused aggregation retained a second Exchange Stage");
    }
    const std::vector<std::string> groups{
        "CASE WHEN x.k%3=0 THEN NULL::BIGINT ELSE x.k%3 END",
        "CASE WHEN x.k%2=0 THEN '相同' ELSE NULL::VARCHAR END",
        "CAST(x.k%3 AS DECIMAL(18,2))",
        "CASE WHEN x.k%3=0 THEN 'NaN'::DOUBLE WHEN x.k%3=1 THEN -0.0::DOUBLE ELSE 0.0::DOUBLE END"};
    for(uint32_t test=0;test<groups.size();++test) {
        auto output=global;
        const auto group_type=test==1?DataType{TypeKind::Varchar}:test==2?DataType{TypeKind::Decimal,18,2}:test==3?DataType{TypeKind::Double}:DataType{};
        output.insert(output.begin(),{7,"g",group_type,true});output.push_back({8,"g2",{TypeKind::Boolean},true});
        const auto sql="SELECT "+groups[test]+" AS g,"+expressions+",x.v IS NULL AS g2"+from+" GROUP BY "+groups[test]+",x.v IS NULL HAVING count(*)>1";
        auto plan=compile_automatic(sql,{{left,{a,b}},{right,{a,b}}},output,true);
        require(plan.stages.back().tasks.size()==5 && plan.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashAggregate,"grouped Hash proof missing");
        if(test==0) {
            auto request=task(root,"old-aggregate",9,*plan.stages.back().native_fragment,{{a,fs::file_size(a)}},{});
            request.spec.input_ports[0].port=request.spec.native_fragment->sources[0].port;
            for(uint32_t protocol:{7u,8u}) {
                NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/("old-state-Worker-"+std::to_string(protocol)));
                WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &){
                    require(command==worker_rpc::inventory_command,"state task dispatched to an old Worker");
                    return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" "+std::to_string(protocol)+" 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};});old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");
                bool rejected=false;try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){rejected=true;}
                require(rejected,"old Worker accepted aggregate states");
            }
        }
        cspark::test::RegisteredCoordinator coordinator(root/("grouped-job-"+std::to_string(test)),{first.endpoint,second.endpoint});
        const auto result=coordinator.execute(plan);
        auto expected=sql;
        auto at=expected.find("cspark_fragment_input_1()");expected.replace(at,std::string("cspark_fragment_input_1()").size(),files);
        at=expected.find("cspark_fragment_input_2()");expected.replace(at,std::string("cspark_fragment_input_2()").size(),files);
        require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+sql_string(result.string())+")) "
            "SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL "
            "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,"grouped Hash result mismatch");
        require(coordinator.attempts().size()==14,"grouped Hash did not execute all buckets");
    }
    for(bool blob:{false,true}) {
        const auto fallback_sql=std::string("SELECT x.v IS NULL AS g,")+
            (blob?"max(CAST(y.unused AS BLOB))":"min(y.unused)")+" AS label,count(*) AS n"+from+" GROUP BY x.v IS NULL";
        const Schema fallback_output{{1,"g",{TypeKind::Boolean},true},
            {2,"label",{blob?TypeKind::Blob:TypeKind::Varchar},true},{3,"n",{},true}};
        const auto fallback=compile_automatic(fallback_sql,{{left,{a,b}},{right,{a,b}}},fallback_output,true);
        require(fallback.stages[2].native_fragment->format_version==2 &&
            fallback.stages[2].native_fragment->partitioning.scope==NativePartitionScope::HashJoin &&
            fallback.stages.back().native_fragment->format_version==2,"variable-width MIN/MAX did not retain complete aggregation");
        cspark::test::RegisteredCoordinator complete(root/(blob?"aggregate-blob-fallback":"aggregate-text-fallback"),{first.endpoint,second.endpoint});
        const auto complete_result=complete.execute(fallback);
        auto expected_fallback=fallback_sql;
        auto offset=expected_fallback.find("cspark_fragment_input_1()");expected_fallback.replace(offset,std::string("cspark_fragment_input_1()").size(),files);
        offset=expected_fallback.find("cspark_fragment_input_2()");expected_fallback.replace(offset,std::string("cspark_fragment_input_2()").size(),files);
        require(scalar(oracle,"WITH expected AS ("+expected_fallback+"),actual AS (SELECT * FROM read_parquet("+sql_string(complete_result.string())+")) "
            "SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL "
            "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,"complete MIN/MAX fallback changed bag semantics");
    }
    std::cout<<"PASS multi-file two-Worker grouped Hash/global Gather, repeated rows, NULL groups, AVG and typed empty input\n";
}
void single_source_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    std::vector<fs::path> files;
    const std::vector<std::string> values{
        "(1::BIGINT,10::BIGINT,'beta'),(1,10,'beta'),(2,NULL,'z'),(NULL,7,NULL)",
        "(1::BIGINT,30::BIGINT,'alpha'),(2,40,'a'),(NULL,NULL,'nil'),(3,60,'q')",
        "(1::BIGINT,NULL::BIGINT,'omega'),(2,20,'b'),(NULL,14,'nil'),(3,60,'q')"};
    for(size_t i=0;i<values.size();++i) {
        const auto path=root/("single-source-"+std::to_string(i)+".parquet");
        oracle.query("COPY (SELECT * FROM (VALUES "+values[i]+") t(k,v,unused)) TO "+
            sql_string(path.string())+" (FORMAT PARQUET)");files.push_back(path);
    }
    const auto empty_file=root/"single-source-empty.parquet";
    oracle.query("COPY (SELECT NULL::BIGINT k,NULL::BIGINT v,NULL::VARCHAR unused WHERE false) TO "+
        sql_string(empty_file.string())+" (FORMAT PARQUET)");files.push_back(empty_file);
    std::string all_files="read_parquet([";
    for(size_t i=0;i<files.size();++i)all_files+=(i?",":"")+sql_string(files[i].string());
    all_files+="])";
    auto input=source("single-source@fixed");input.port=7;
    const std::string proxy="cspark_fragment_input_7()";
    const Schema global{{1,"n",{},true},{2,"present",{},true},{3,"total",{},true},
        {4,"lo",{},true},{5,"hi",{},true},{6,"mean",{TypeKind::Decimal,18,2},true}};
    const std::string aggregate="count(*) AS n,count(v) AS present,CAST(sum(v) AS BIGINT) AS total,"
        "min(v) AS lo,max(v) AS hi,CAST(avg(v) AS DECIMAL(18,2)) AS mean";
    struct Case {
        std::string sql;
        Schema output;
        bool aggregate=false,partial=false,grouped=false,empty=false;
    };
    auto grouped=global;grouped.insert(grouped.begin(),{7,"g",{},true});
    const std::vector<Case> cases{
        {"SELECT k,v+1 AS v,upper(unused) AS unused FROM "+proxy+" WHERE v IS NULL OR v>=10",columns()},
        {"SELECT 42::BIGINT AS marker FROM "+proxy,{{1,"marker",{},true}}},
        {"SELECT "+aggregate+" FROM "+proxy,global,true,true},
        {"SELECT k AS g,"+aggregate+" FROM "+proxy+" WHERE v IS NULL OR v>=10 GROUP BY k HAVING count(*)>1",grouped,true,true,true},
        {"SELECT k AS g,min(unused) AS lo,max(unused) AS hi,count(*) AS n FROM "+proxy+" GROUP BY k",
            {{1,"g",{},true},{2,"lo",{TypeKind::Varchar},true},{3,"hi",{TypeKind::Varchar},true},{4,"n",{},true}},true,false,true},
        {"SELECT k AS g FROM "+proxy+" GROUP BY k",{{1,"g",{},true}},true,false,true},
        {"SELECT k,v,unused FROM "+proxy,columns(),false,false,false,true},
        {"SELECT "+aggregate+" FROM "+proxy,global,true,true,false,true},
        {"SELECT k AS g,"+aggregate+" FROM "+proxy+" GROUP BY k",grouped,true,true,true,true}};
    for(uint32_t test=0;test<cases.size();++test) {
        const auto &item=cases[test];
        auto plan=compile_automatic(item.sql,{{input,item.empty?std::vector<fs::path>{}:files}},item.output,item.aggregate);
        const auto producer_tasks=item.empty?1u:static_cast<uint32_t>(files.size());
        const auto consumer_tasks=item.aggregate?(item.grouped?5u:1u):0u;
        require(plan.stages.size()==(item.aggregate?2u:1u) && plan.stages[0].tasks.size()==producer_tasks,
            "single source did not retain one-file-per-Task/typed-empty Stage coverage");
        if(item.aggregate) {
            require(plan.stages.back().tasks.size()==consumer_tasks,"single aggregate final domain coverage");
            const auto &producer=*plan.stages[0].native_fragment;
            require(producer.partitioning.scope==(item.partial?NativePartitionScope::PartialAggregate:NativePartitionScope::RowLocal) &&
                producer.format_version==(item.partial?3u:2u),"single aggregate used an invalid local scope/state format");
            require(plan.stages.back().native_fragment->partitioning.scope==
                (item.grouped?NativePartitionScope::HashAggregate:NativePartitionScope::Single),
                "single aggregate lost grouped Hash/global complete-domain contract");
        } else require(plan.stages[0].native_fragment->partitioning.scope==NativePartitionScope::RowLocal,
            "single row-local query gained a global operator");
        if(!item.empty)for(uint32_t i=0;i<producer_tasks;++i) {
            const auto &task=plan.stages[0].tasks[i];
            require(task.inputs.size()==1 && task.inputs[0].file==files[i] && !task.inputs[0].producer,
                "single source file repeated or lost during Task construction");
        }
        // Persistence and cross-process restore must preserve the new one-source Stage graph.
        plan=decode_plan(encode_plan(plan,"single"),"single");
        cspark::test::RegisteredCoordinator coordinator(root/("single-source-job-"+std::to_string(test)),{first.endpoint,second.endpoint});
        const auto result=coordinator.execute(plan);
        auto expected=item.sql;
        expected.replace(expected.find(proxy),proxy.size(),item.empty?"(SELECT * FROM "+all_files+" WHERE false)":all_files);
        require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+
            sql_string(result.string())+")) SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) "
            "UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,
            "single-source multi-file bag mismatch case "+std::to_string(test));
        require(coordinator.attempts().size()==producer_tasks+consumer_tasks,
            "single-source query executed an unexpected Task domain");
    }
    std::cout<<"PASS single-source multi-file pipelines, partial Hash/Gather aggregates, complete fallback and typed empty domains\n";
}
void ordered_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    std::vector<fs::path> files;
    const std::vector<std::string> values{
        "(3::BIGINT,30::BIGINT,'r09'),(NULL,70,'r10'),(1,20,'r02'),(1,NULL,'r06')",
        "(2::BIGINT,40::BIGINT,'r08'),(NULL,NULL,'r12'),(1,20,'r03'),(2,10,'r01')",
        "(3::BIGINT,0::BIGINT,'r00'),(1,20,'r04'),(NULL,50,'r11'),(2,NULL,'r07'),(1,25,'r05')"};
    std::string scan="read_parquet([";
    for(size_t i=0;i<values.size();++i) {
        const auto path=root/("order-source-"+std::to_string(i)+".parquet");
        oracle.query("COPY (SELECT * FROM (VALUES "+values[i]+") t(k,v,unused)) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
        files.push_back(path);scan+=(i?",":"")+sql_string(path.string());
    }
    scan+="])";
    const auto dimension=root/"order-dimension.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,100::BIGINT,'j1'),(2,200,'j2'),(3,300,'j3')) t(k,v,unused)) TO "+
        sql_string(dimension.string())+" (FORMAT PARQUET)");
    auto input=source("order-source@fixed"),right=source("order-dimension@fixed");right.port=2;
    const std::string proxy="cspark_fragment_input_1()",rhs="cspark_fragment_input_2()";
    const std::string select="SELECT k,v,unused FROM "+proxy;
    const std::string multi=" ORDER BY k DESC NULLS FIRST,v ASC NULLS LAST,unused ASC";
    const Schema key_count{{1,"g",{},true},{2,"n",{},true}};
    struct Case {
        std::string sql;
        Schema output;
        uint32_t stages;
        bool aggregate=false,join=false,ordered=true,empty=false;
        uint64_t rows=0;
    };
    const std::vector<Case> cases{
        {select+" ORDER BY unused ASC",columns(),2},
        {select+multi,columns(),2},
        {select+multi+" LIMIT 4 OFFSET 3",columns(),2},
        {"SELECT v FROM "+proxy+" ORDER BY k DESC NULLS FIRST,unused ASC LIMIT 4 OFFSET 2",{{1,"v",{},true}},2},
        {select+multi+" LIMIT 0 OFFSET 3",columns(),1},
        {select+multi+" LIMIT 5 OFFSET 50",columns(),2},
        {select+multi+" LIMIT NULL OFFSET 2",columns(),2},
        {select+" ORDER BY v DESC NULLS FIRST,k ASC NULLS LAST,unused DESC LIMIT 8",columns(),2},
        {select+" LIMIT 5 OFFSET 4",columns(),2,false,false,false,false,5},
        {select+" OFFSET 4",columns(),2,false,false,false,false,9},
        {select+" LIMIT NULL OFFSET NULL",columns(),0,false,false,false,false,13},
        {"SELECT x.k,x.v,y.v AS d FROM "+proxy+" x JOIN "+rhs+
            " y ON x.k=y.k ORDER BY x.v DESC NULLS LAST,x.unused ASC LIMIT 4 OFFSET 2",
            {{1,"k",{},true},{2,"v",{},true},{3,"d",{},true}},4,false,true},
        {"SELECT k AS g,count(*) AS n FROM "+proxy+" GROUP BY k HAVING count(*)>0 ORDER BY n DESC,g ASC NULLS LAST LIMIT 2 OFFSET 1",
            key_count,3,true},
        {"SELECT x.k AS g,count(*) AS n FROM "+proxy+" x JOIN "+rhs+
            " y ON x.k=y.k GROUP BY x.k ORDER BY n ASC,g DESC LIMIT 2 OFFSET 1",key_count,4,true,true},
        {select+multi+" LIMIT 4 OFFSET 2",columns(),2,false,false,true,true}};
    for(uint32_t test=0;test<cases.size();++test) {
        const auto &item=cases[test];
        std::vector<NativeSourceFiles> sources{{input,item.empty?std::vector<fs::path>{}:files}};
        if(item.join)sources.push_back({right,{dimension}});
        auto plan=compile_order_automatic(item.sql,sources,item.output,item.aggregate);
        require(item.stages ? plan.stages.size()==item.stages : (plan.stages.size()==1 || plan.stages.size()==2),
            "global order/limit Stage count case "+std::to_string(test));
        if(plan.stages.size()>1) {
            const auto &parent=plan.stages[plan.stages.size()-2],&final=plan.stages.back();
            require(final.tasks.size()==1 && final.native_fragment->partitioning.scope==NativePartitionScope::Single,
                "ordered result is not a single complete Task");
            const auto &task=final.tasks[0];
            require(task.input_ports.size()==1 && task.input_ports[0].kind==PartitionReadKind::Gather &&
                task.inputs.size()==parent.tasks.size(),"global order omitted a producer domain");
            std::set<uint32_t> covered;
            for(const auto &block:task.inputs) {
                require(block.producer && block.producer->stage_id==parent.id && block.producer->partition==0,
                    "global order input does not read complete producer output");
                covered.insert(block.producer->task_id);
            }
            require(covered.size()==parent.tasks.size(),"global order repeats a producer instead of full coverage");
            if(test==2) {
                auto missing=plan;
                auto &consumer=missing.stages.back().tasks[0];
                consumer.inputs.pop_back();consumer.input_ports[0].inputs.pop_back();
                rejects([&]{validate_plan(missing);});
            }
        }
        plan=decode_plan(encode_plan(plan,"order"),"order");
        cspark::test::RegisteredCoordinator coordinator(root/("ordered-job-"+std::to_string(test)),{first.endpoint,second.endpoint});
        const auto result=coordinator.execute(plan);
        auto expected=item.sql;
        expected.replace(expected.find(proxy),proxy.size(),item.empty?"(SELECT * FROM "+scan+" WHERE false)":scan);
        if(item.join)expected.replace(expected.find(rhs),rhs.size(),"read_parquet("+sql_string(dimension.string())+")");
        if(item.ordered) {
            // Read the final file without re-sorting: the output order itself is the contract.
            require(ordered_rows(oracle,"SELECT * FROM read_parquet("+sql_string(result.string())+")")==ordered_rows(oracle,expected),
                "native global order/offset differs from oracle case "+std::to_string(test));
        } else {
            require(scalar(oracle,"SELECT count(*)::BIGINT FROM read_parquet("+sql_string(result.string())+")")==
                static_cast<int64_t>(item.rows),"unordered LIMIT/OFFSET applied independently per source Task");
            require(scalar(oracle,"SELECT count(*)::BIGINT FROM (SELECT * FROM read_parquet("+sql_string(result.string())+") "
                "EXCEPT ALL SELECT * FROM "+scan+") invalid")==0,"unordered limit returned rows outside the input bag");
        }
        size_t attempts=0;for(const auto &stage:plan.stages)attempts+=stage.tasks.size();
        require(coordinator.attempts().size()==attempts,"global order Task domain was not completely executed");
    }
    std::cout<<"PASS native global ordered rows, hidden keys, NULL precedence, LIMIT/OFFSET and complete Gather coverage\n";
}
void local_topn_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    std::vector<fs::path> files;
    std::string scan="read_parquet([";
    for(uint32_t part=0;part<3;++part) {
        const auto path=root/("local-topn-source-"+std::to_string(part)+".parquet");
        const auto input="SELECT CASE WHEN i%23=0 THEN NULL ELSE i%120 END::BIGINT k,"
            "CASE WHEN i%17=0 THEN NULL ELSE (i*7)%997 END::BIGINT v,"
            "'top-'||lpad(i::VARCHAR,4,'0') AS unused FROM range("+std::to_string(part*240)+","+
            std::to_string((part+1)*240)+") t(i)";
        // Identical rows exercise bag multiplicity; unused resolves every observable tie.
        oracle.query("COPY (WITH input_rows AS ("+input+") SELECT * FROM input_rows UNION ALL SELECT * FROM input_rows WHERE unused LIKE '%00') TO "+
            sql_string(path.string())+" (FORMAT PARQUET)");
        files.push_back(path);scan+=(part?",":"")+sql_string(path.string());
    }
    scan+="])";
    const auto dimension=root/"local-topn-dimension.parquet";
    oracle.query("COPY (SELECT i::BIGINT k,(i*10)::BIGINT v,'dimension-'||i::VARCHAR unused FROM range(120) t(i)) TO "+
        sql_string(dimension.string())+" (FORMAT PARQUET)");
    auto input=source("local-topn-source@fixed"),right=source("local-topn-dimension@fixed");right.port=2;
    const std::string proxy="cspark_fragment_input_1()",rhs="cspark_fragment_input_2()";
    const std::string ordering=" ORDER BY k DESC NULLS FIRST,v ASC NULLS LAST,unused ASC LIMIT 3 OFFSET 2";
    struct Case {std::string sql;Schema output;bool aggregate=false,join=false,single_file=false,pruned=true;};
    const Schema group_schema{{1,"g",{},true},{2,"n",{},true},{3,"total",{},true},{4,"mean",{TypeKind::Double,0,0},true}};
    const std::vector<Case> cases{
        {"SELECT k,v,unused FROM "+proxy+ordering,columns()},
        {"SELECT x.k,x.v,x.unused FROM "+proxy+" x JOIN "+rhs+
            " y ON x.k=y.k ORDER BY x.k DESC,x.v ASC NULLS LAST,x.unused ASC LIMIT 3 OFFSET 2",columns(),false,true},
        {"SELECT k AS g,count(*) AS n,CAST(sum(v) AS BIGINT) AS total,CAST(avg(v) AS DOUBLE) AS mean FROM "+proxy+
            " GROUP BY k ORDER BY n DESC,g ASC NULLS LAST LIMIT 3 OFFSET 2",group_schema,true},
        {"SELECT k,v,unused FROM "+proxy+ordering,columns(),false,false,true,false},
        {"SELECT k,v,unused FROM "+proxy+" ORDER BY unused LIMIT 9223372036854775807 OFFSET 1",columns(),false,false,false,false}};
    for(uint32_t test=0;test<cases.size();++test) {
        const auto &item=cases[test];
        const auto source_files=item.single_file?std::vector<fs::path>{files[0]}:files;
        std::vector<NativeSourceFiles> sources{{input,source_files}};
        if(item.join)sources.push_back({right,{dimension}});
        auto plan=compile_order_automatic(item.sql,sources,item.output,item.aggregate);
        require(plan.stages.size()>=2,"local Top-N lost global Stage");
        const auto &parent=plan.stages[plan.stages.size()-2],&final=plan.stages.back();
        if(item.pruned) {
            require(parent.native_fragment->format_version==5 && final.native_fragment->format_version==5 &&
                parent.native_fragment->topn && final.native_fragment->topn,"eligible Top-N did not carry paired format 5 contracts");
            const auto &local=*parent.native_fragment->topn,&global=*final.native_fragment->topn;
            require(local.role==NativeTopNRole::Local && global.role==NativeTopNRole::Global &&
                local.limit==5 && local.offset==0 && global.limit==3 && global.offset==2 && local.keys==global.keys,
                "local Top-N did not retain limit+offset candidates with zero local offset");
            require(parent.native_fragment->partitioning.scope==(item.aggregate?NativePartitionScope::HashAggregate:
                item.join?NativePartitionScope::HashJoin:NativePartitionScope::RowLocal),"Top-N discarded its base input-domain proof");
            require(parent.native_fragment->state_codec==item.aggregate,"Top-N aggregate state codec flag was lost");
            auto invalid=plan;invalid.result_stage=parent.id;rejects([&]{validate_plan(invalid);});
            invalid=plan;invalid.stages.back().tasks[0].inputs.pop_back();invalid.stages.back().tasks[0].input_ports[0].inputs.pop_back();
            rejects([&]{validate_plan(invalid);});
            if(test==0) {
                auto request=task(root,"old-local-topn",parent.id,*parent.native_fragment,{{files[0],fs::file_size(files[0])}},{});
                NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-local-topn-Worker");
                WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &){
                    require(command==worker_rpc::inventory_command,"local Top-N dispatched to Task v10 Worker");
                    return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 10 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};});old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");
                bool rejected=false;try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){rejected=true;}
                require(rejected,"old Worker accepted local Top-N contract");
            }
        } else require(!parent.native_fragment->topn && !final.native_fragment->topn,
            "ineligible Top-N did not preserve complete Gather fallback");
        const auto parent_id=parent.id;const auto parent_tasks=parent.tasks.size();
        plan=decode_plan(encode_plan(plan,"local-topn"),"local-topn");
        const auto job=root/("local-topn-job-"+std::to_string(test));
        cspark::test::RegisteredCoordinator coordinator(job,{first.endpoint,second.endpoint});
        const auto result=coordinator.execute(plan);
        auto expected=item.sql;
        expected.replace(expected.find(proxy),proxy.size(),item.single_file?"read_parquet("+sql_string(files[0].string())+")":scan);
        if(item.join)expected.replace(expected.find(rhs),rhs.size(),"read_parquet("+sql_string(dimension.string())+")");
        require(ordered_rows(oracle,"SELECT * FROM read_parquet("+sql_string(result.string())+")")==ordered_rows(oracle,expected),
            "local Top-N changed global ordered rows case "+std::to_string(test));
        if(item.pruned) {
            const auto candidate_rows=selected_stage_rows(job,parent_id);
            const auto complete_rows=item.aggregate?scalar(oracle,"SELECT count(*)::BIGINT FROM (SELECT k FROM "+scan+" GROUP BY k) complete_groups"):
                item.join?scalar(oracle,"SELECT count(*)::BIGINT FROM "+scan+" x JOIN read_parquet("+sql_string(dimension.string())+") y ON x.k=y.k"):
                scalar(oracle,"SELECT count(*)::BIGINT FROM "+scan);
            require(candidate_rows<=5*parent_tasks && candidate_rows<static_cast<uint64_t>(complete_rows),
                "local Top-N did not reduce selected candidate rows to K per Task");
        }
        size_t attempts=0;for(const auto &stage:plan.stages)attempts+=stage.tasks.size();
        require(coordinator.attempts().size()==attempts,"local Top-N unexpectedly changed Stage Task domain");
    }
    std::cout<<"PASS paired local/global Top-N, candidate row reduction, offset, state codec and old Worker refusal\n";
}
void left_join_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    auto left=source("left-outer-preserved"),right=source("left-outer-null-supplying");right.port=2;
    std::vector<fs::path> left_files,right_files;
    for(uint32_t i=0;i<3;++i) {
        const auto lhs=root/("left-outer-left-"+std::to_string(i)+".parquet");
        const auto rhs=root/("left-outer-right-"+std::to_string(i)+".parquet");
        oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,"+std::to_string(10+i)+"::BIGINT,'left-a'),"
            "(1,"+std::to_string(20+i)+",'left-b'),(2,NULL,'left-null-value'),("+std::to_string(100+i)+",40,'missing-a'),"
            "(NULL,50,'left-null-key'),(3,1,'left-three'),("+std::to_string(200+i)+",60,'missing-b')) t(k,v,unused)) TO "+
            sql_string(lhs.string())+" (FORMAT PARQUET)");
        oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,"+std::to_string(100+i)+"::BIGINT,'right-one'),"
            "(2,"+std::to_string(200+i)+",'right-two'),(NULL,300,'right-null-key'),(3,NULL,'right-null-value'),"
            "("+std::to_string(900+i)+",10,'right-only')) t(k,v,unused)) TO "+sql_string(rhs.string())+" (FORMAT PARQUET)");
        left_files.push_back(lhs);right_files.push_back(rhs);
    }
    const auto scan=[](const std::vector<fs::path> &files) {
        std::string text="read_parquet([";
        for(size_t i=0;i<files.size();++i){if(i)text+=",";text+=sql_string(files[i].string());}
        return text+"])";
    };
    const auto lhs=scan(left_files),rhs=scan(right_files);
    require(scalar(oracle,"SELECT count(DISTINCT hash(k)%5)::BIGINT FROM "+lhs+
        " WHERE k>=100")>1,"LEFT unmatched groups fixture must cross Join buckets");
    const auto empty=root/"left-outer-empty.parquet";
    oracle.query("COPY (SELECT * FROM "+rhs+" WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
    const std::string from=" FROM cspark_fragment_input_1() x LEFT JOIN cspark_fragment_input_2() y ON x.k=y.k";
    const Schema rows{{1,"lk",{},true},{2,"lv",{},true},{3,"rk",{},true},{4,"rv",{},true}};
    const Schema groups{{1,"g",{},true},{2,"n",{},true},{3,"matched",{},true},{4,"total",{},true},
        {5,"mean",{TypeKind::Decimal,18,2},true}};
    const std::string aggregates="count(*) AS n,count(y.k) AS matched,CAST(sum(y.v) AS BIGINT) AS total,"
        "CAST(avg(y.v) AS DECIMAL(18,2)) AS mean";
    struct Case {std::string sql;Schema output;bool aggregate=false,ordered=false,left_empty=false,right_empty=false,right_empty_file=false;};
    const std::vector<Case> cases{
        {"SELECT x.k AS lk,x.v AS lv,y.k AS rk,y.v AS rv"+from,rows},
        {"SELECT x.k AS lk,x.v AS lv,y.k AS rk,y.v AS rv"+from+" AND y.v>100",rows},
        {"SELECT x.k AS lk,x.v AS lv,y.k AS rk,y.v AS rv"+from+" WHERE y.v>100",rows},
        {"SELECT x.k AS lk,x.v AS lv,y.k AS rk,y.v AS rv"+from+" AND x.v>15 AND x.v<y.v",rows},
        {"SELECT y.k AS g,"+aggregates+from+" GROUP BY y.k HAVING count(*)>0",groups,true},
        {"SELECT x.k AS g,"+aggregates+from+" GROUP BY x.k",groups,true},
        {"SELECT x.k AS lk,x.v AS lv,y.k AS rk,y.v AS rv"+from+
            " ORDER BY x.k NULLS LAST,x.v NULLS FIRST,y.k NULLS LAST,y.v NULLS LAST LIMIT 7 OFFSET 3",rows,false,true},
        {"SELECT y.k AS g,"+aggregates+from+" GROUP BY y.k ORDER BY n DESC,y.k NULLS LAST LIMIT 3 OFFSET 1",groups,true,true},
        {"SELECT x.k AS lk,x.v AS lv,y.k AS rk,y.v AS rv"+from,rows,false,false,false,true},
        {"SELECT x.k AS lk,x.v AS lv,y.k AS rk,y.v AS rv"+from,rows,false,false,false,false,true},
        {"SELECT x.k AS lk,x.v AS lv,y.k AS rk,y.v AS rv"+from,rows,false,false,true},
        {"SELECT "+aggregates+from,Schema(groups.begin()+1,groups.end()),true,false,false,true},
        {"SELECT "+aggregates+from,Schema(groups.begin()+1,groups.end()),true,false,true}
    };
    require(scalar(oracle,"SELECT count(*)::BIGINT FROM "+lhs+" x LEFT JOIN "+rhs+" y ON x.k=y.k AND y.v>100")>
        scalar(oracle,"SELECT count(*)::BIGINT FROM "+lhs+" x LEFT JOIN "+rhs+" y ON x.k=y.k WHERE y.v>100"),
        "LEFT ON/WHERE fixture must distinguish unmatched preserved rows");
    for(uint32_t number=0;number<cases.size();++number) {
        const auto &item=cases[number];
        const auto lfiles=item.left_empty?std::vector<fs::path>{}:left_files;
        const auto rfiles=item.right_empty?std::vector<fs::path>{}:item.right_empty_file?std::vector<fs::path>{empty}:right_files;
        const std::vector<NativeSourceFiles> inputs{{left,lfiles},{right,rfiles}};
        auto plan=item.ordered?compile_order_automatic(item.sql,inputs,item.output,item.aggregate):
            compile_automatic(item.sql,inputs,item.output,item.aggregate);
        require(plan.stages.size()==(item.aggregate?4u:3u)+(item.ordered?1u:0u),"LEFT Join Stage boundary mismatch");
        // Do not inherit INNER Join's two-sided key equivalence for null-supplying groups.
        if(item.aggregate)for(const auto &stage:plan.stages)
            require(stage.native_fragment->partitioning.scope!=NativePartitionScope::HashJoinAggregate,
                "LEFT grouping incorrectly reused INNER Join partition equivalence");
        for(const auto &stage:plan.stages) {
            if(stage.native_fragment->sources.size()!=1)continue;
            const auto &identity=stage.native_fragment->sources[0].identity;
            if(identity!=left.identity && identity!=right.identity)continue;
            const auto &expected_files=identity==left.identity?lfiles:rfiles;
            std::set<fs::path> actual_files;
            require(stage.tasks.size()==std::max<size_t>(1,expected_files.size()),"LEFT source file Task domain changed");
            for(const auto &task:stage.tasks) {
                require(task.inputs.size()==1,"LEFT source Task must own one file");
                if(expected_files.empty())require(task.inputs[0].empty,"LEFT typed-empty source lost its empty marker");
                else require(!task.inputs[0].empty && actual_files.insert(task.inputs[0].file).second,"LEFT source file duplicated");
            }
            require(actual_files==std::set<fs::path>(expected_files.begin(),expected_files.end()),"LEFT source file coverage mismatch");
        }
        plan=decode_plan(encode_plan(plan,"left-outer"),"left-outer");
        cspark::test::RegisteredCoordinator coordinator(root/("left-outer-job-"+std::to_string(number)),{first.endpoint,second.endpoint});
        const auto result=coordinator.execute(plan);
        auto expected=item.sql;
        auto at=expected.find("cspark_fragment_input_1()");expected.replace(at,std::string("cspark_fragment_input_1()").size(),
            item.left_empty?"(SELECT * FROM "+lhs+" WHERE false)":lhs);
        at=expected.find("cspark_fragment_input_2()");expected.replace(at,std::string("cspark_fragment_input_2()").size(),
            item.right_empty?"(SELECT * FROM "+rhs+" WHERE false)":item.right_empty_file?"read_parquet("+sql_string(empty.string())+")":rhs);
        if(item.ordered)require(ordered_rows(oracle,"SELECT * FROM read_parquet("+sql_string(result.string())+")")==
            ordered_rows(oracle,expected),"LEFT Join ordered result mismatch");
        else require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+
            sql_string(result.string())+")) SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) "
            "UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,"LEFT Join bag mismatch");
        if(number==4) {
            require(scalar(oracle,"SELECT count(*)::BIGINT FROM read_parquet("+sql_string(result.string())+") WHERE g IS NULL AND n=9 AND matched=0 AND total IS NULL AND mean IS NULL")==1,
                "unmatched right NULL group was not globally combined exactly once");
        }
        size_t attempts=0;for(const auto &stage:plan.stages)attempts+=stage.tasks.size();
        require(coordinator.attempts().size()==attempts,"LEFT Join did not execute exact complete Task domain");
    }
    std::cout<<"PASS LEFT Join null extension, cross-file duplicates, ON/WHERE, regrouping, empty sides and Top-N\n";
}
void right_full_join_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    auto left=source("right-full-left"),right=source("right-full-right");right.port=2;
    std::vector<fs::path> left_files,right_files;
    for(uint32_t i=0;i<3;++i) {
        const auto lhs=root/("right-full-left-"+std::to_string(i)+".parquet");
        const auto rhs=root/("right-full-right-"+std::to_string(i)+".parquet");
        oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,"+std::to_string(10+i)+"::BIGINT,'left-a'),"
            "(1,"+std::to_string(20+i)+",'left-b'),(2,NULL,'left-null-value'),("+std::to_string(100+i)+",40,'left-only'),"
            "(NULL,50,'left-null-key'),(3,1,'left-three')) t(k,v,unused)) TO "+sql_string(lhs.string())+" (FORMAT PARQUET)");
        oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,"+std::to_string(100+i)+"::BIGINT,'right-a'),"
            "(1,"+std::to_string(110+i)+",'right-b'),(2,"+std::to_string(200+i)+",'right-two'),"
            "(NULL,300,'right-null-key'),(3,NULL,'right-null-value'),("+std::to_string(900+i)+",10,'right-only')) t(k,v,unused)) TO "+
            sql_string(rhs.string())+" (FORMAT PARQUET)");
        left_files.push_back(lhs);right_files.push_back(rhs);
    }
    const auto scan=[](const std::vector<fs::path> &files) {
        std::string text="read_parquet([";
        for(size_t i=0;i<files.size();++i){if(i)text+=",";text+=sql_string(files[i].string());}
        return text+"])";
    };
    const auto lhs=scan(left_files),rhs=scan(right_files);
    require(scalar(oracle,"SELECT count(DISTINCT hash(k)%5)::BIGINT FROM "+lhs+" WHERE k>=100")>1 &&
        scalar(oracle,"SELECT count(DISTINCT hash(k)%5)::BIGINT FROM "+rhs+" WHERE k>=900")>1,
        "outer unmatched keys must span several Join buckets");
    const auto empty=root/"right-full-empty.parquet";
    oracle.query("COPY (SELECT * FROM "+rhs+" WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
    const Schema rows{{1,"lk",{},true},{2,"lv",{},true},{3,"rk",{},true},{4,"rv",{},true}};
    const Schema groups{{1,"g",{},true},{2,"n",{},true},{3,"left_count",{},true},{4,"right_count",{},true},
        {5,"total",{},true},{6,"mean",{TypeKind::Decimal,18,2},true}};
    const std::string projection="SELECT x.k AS lk,x.v AS lv,y.k AS rk,y.v AS rv";
    const std::string aggregates="count(*) AS n,count(x.k) AS left_count,count(y.k) AS right_count,"
        "CAST(sum(x.v) AS BIGINT) AS total,CAST(avg(y.v) AS DECIMAL(18,2)) AS mean";
    struct Case {std::string sql;Schema output;bool aggregate=false,ordered=false,left_empty=false,right_empty=false,left_empty_file=false,right_empty_file=false;};
    for(const std::string kind:{"RIGHT","FULL"}) {
        const std::string from=" FROM cspark_fragment_input_1() x "+kind+" JOIN cspark_fragment_input_2() y ON x.k=y.k";
        const std::vector<Case> cases{
            {projection+from,rows},
            {projection+from+" AND y.v>100",rows},
            {projection+from+" WHERE y.v>100",rows},
            {projection+from+" AND x.v>15 AND x.v<y.v",rows},
            {"SELECT x.k AS g,"+aggregates+from+" GROUP BY x.k HAVING count(*)>0",groups,true},
            {"SELECT y.k AS g,"+aggregates+from+" GROUP BY y.k",groups,true},
            {projection+from+" ORDER BY x.k NULLS LAST,x.v NULLS FIRST,y.k NULLS LAST,y.v NULLS LAST LIMIT 9 OFFSET 3",rows,false,true},
            {"SELECT x.k AS g,"+aggregates+from+" GROUP BY x.k ORDER BY n DESC,x.k NULLS LAST LIMIT 3 OFFSET 1",groups,true,true},
            {projection+from,rows,false,false,true},
            {projection+from,rows,false,false,false,true},
            {projection+from,rows,false,false,true,true},
            {projection+from,rows,false,false,false,false,true},
            {projection+from,rows,false,false,false,false,false,true},
            {"SELECT "+aggregates+from,Schema(groups.begin()+1,groups.end()),true,false,true},
            {"SELECT "+aggregates+from,Schema(groups.begin()+1,groups.end()),true,false,false,true},
            {"SELECT "+aggregates+from,Schema(groups.begin()+1,groups.end()),true,false,true,true}
        };
        for(uint32_t number=0;number<cases.size();++number) {
            const auto &item=cases[number];
            const auto lfiles=item.left_empty?std::vector<fs::path>{}:item.left_empty_file?std::vector<fs::path>{empty}:left_files;
            const auto rfiles=item.right_empty?std::vector<fs::path>{}:item.right_empty_file?std::vector<fs::path>{empty}:right_files;
            const std::vector<NativeSourceFiles> inputs{{left,lfiles},{right,rfiles}};
            auto plan=item.ordered?compile_order_automatic(item.sql,inputs,item.output,item.aggregate):
                compile_automatic(item.sql,inputs,item.output,item.aggregate);
            require(plan.stages.size()==(item.aggregate?4u:3u)+(item.ordered?1u:0u),kind+" Join Stage boundary mismatch");
            if(item.aggregate)for(const auto &stage:plan.stages)
                require(stage.native_fragment->partitioning.scope!=NativePartitionScope::HashJoinAggregate,
                    kind+" grouping incorrectly inherited INNER key equivalence");
            for(const auto &stage:plan.stages) {
                if(stage.native_fragment->sources.size()!=1)continue;
                const auto &identity=stage.native_fragment->sources[0].identity;
                if(identity!=left.identity && identity!=right.identity)continue;
                const auto &expected_files=identity==left.identity?lfiles:rfiles;
                require(stage.tasks.size()==std::max<size_t>(1,expected_files.size()),kind+" source Task count changed");
                std::set<fs::path> actual_files;
                for(const auto &task:stage.tasks) {
                    require(task.inputs.size()==1,kind+" source Task must own one file");
                    if(expected_files.empty())require(task.inputs[0].empty,kind+" typed-empty source lost marker");
                    else require(!task.inputs[0].empty && actual_files.insert(task.inputs[0].file).second,kind+" source duplicated file");
                }
                require(actual_files==std::set<fs::path>(expected_files.begin(),expected_files.end()),kind+" source file coverage mismatch");
            }
            plan=decode_plan(encode_plan(plan,"right-full"),"right-full");
            cspark::test::RegisteredCoordinator coordinator(root/("right-full-"+kind+"-"+std::to_string(number)),{first.endpoint,second.endpoint});
            const auto result=coordinator.execute(plan);
            auto expected=item.sql;
            auto at=expected.find("cspark_fragment_input_1()");expected.replace(at,std::string("cspark_fragment_input_1()").size(),
                item.left_empty?"(SELECT * FROM "+lhs+" WHERE false)":item.left_empty_file?"read_parquet("+sql_string(empty.string())+")":lhs);
            at=expected.find("cspark_fragment_input_2()");expected.replace(at,std::string("cspark_fragment_input_2()").size(),
                item.right_empty?"(SELECT * FROM "+rhs+" WHERE false)":item.right_empty_file?"read_parquet("+sql_string(empty.string())+")":rhs);
            if(item.ordered)require(ordered_rows(oracle,"SELECT * FROM read_parquet("+sql_string(result.string())+")")==
                ordered_rows(oracle,expected),kind+" ordered result mismatch");
            else require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+
                sql_string(result.string())+")) SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) "
                "UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,kind+" bag mismatch");
            if(number==4 || number==5)require(scalar(oracle,"SELECT count(*)::BIGINT FROM read_parquet("+sql_string(result.string())+
                ") WHERE g IS NULL")==1,kind+" NULL group was not merged globally");
            size_t attempts=0;for(const auto &stage:plan.stages)attempts+=stage.tasks.size();
            require(coordinator.attempts().size()==attempts,kind+" did not execute exact Task domain");
        }
    }
    std::cout<<"PASS RIGHT/FULL unmatched rows, cross-file duplicates, ON/WHERE, NULL regrouping, empty sides and Top-N\n";
}
void multi_join_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    std::vector<NativeSourceFiles> sources;
    std::vector<std::string> scans;
    for(uint32_t side=0;side<4;++side) {
        auto input=source("multi-join-source-"+std::to_string(side));input.port=side+1;
        NativeSourceFiles fixed{input,{}};
        std::string scan="read_parquet([";
        for(uint32_t file=0;file<3;++file) {
            const auto path=root/("multi-join-"+std::to_string(side)+"-"+std::to_string(file)+".parquet");
            oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,"+std::to_string(10*side+file)+"::BIGINT,'match'),"
                "(1,"+std::to_string(10*side+file)+",'duplicate'),(2,NULL,'null-value'),(NULL,7,'null-key'),("+
                std::to_string(100+10*side+file)+",9,'unmatched')) t(k,v,unused)) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
            if(file)scan+=",";scan+=sql_string(path.string());fixed.files.push_back(path);
        }
        scans.push_back(scan+"])");sources.push_back(std::move(fixed));
    }
    const std::string a="cspark_fragment_input_1() a",b="cspark_fragment_input_2() b",
        c="cspark_fragment_input_3() c",d="cspark_fragment_input_4() d";
    const std::string inner=" FROM "+a+" JOIN "+b+" ON a.k=b.k JOIN "+c+" ON b.k=c.k";
    const std::string right_deep=" FROM "+a+" JOIN ("+b+" JOIN "+c+" ON b.k=c.k) ON a.k=b.k";
    const std::string outer=" FROM ("+a+" FULL JOIN "+b+" ON a.k=b.k) LEFT JOIN "+c+" ON b.k=c.k";
    const std::string right=" FROM "+a+" RIGHT JOIN ("+b+" LEFT JOIN "+c+" ON b.k=c.k AND c.v>15) ON a.k=b.k";
    const std::string bushy=" FROM ("+a+" JOIN "+b+" ON a.k=b.k) JOIN ("+c+" JOIN "+d+" ON c.k=d.k) ON b.k=c.k";
    const Schema rows{{1,"ak",{},true},{2,"av",{},true},{3,"bk",{},true},{4,"bv",{},true},{5,"ck",{},true},{6,"cv",{},true}};
    const std::string projection="SELECT a.k AS ak,a.v AS av,b.k AS bk,b.v AS bv,c.k AS ck,c.v AS cv";
    const Schema groups{{1,"g",{},true},{2,"n",{},true},{3,"matched",{},true},{4,"total",{},true}};
    const std::string aggregate="SELECT c.k AS g,count(*) AS n,count(a.k) AS matched,CAST(sum(b.v) AS BIGINT) AS total";
    struct Case {std::string sql;Schema output;bool aggregate=false,ordered=false;uint32_t count=3,empty=0;bool eliminated=false;};
    const std::vector<Case> cases{
        {projection+inner,rows}, {projection+right_deep,rows},
        {projection+inner+" AND a.v<b.v WHERE c.v>15",rows},
        {projection+outer,rows}, {projection+right,rows},
        {projection+outer+" WHERE c.k IS NULL",rows},
        {projection+outer+" WHERE a.k IS NULL",rows},
        {aggregate+inner+" GROUP BY c.k HAVING count(*)>2",groups,true},
        {aggregate+outer+" GROUP BY c.k HAVING count(*)>0",groups,true},
        {aggregate+right+" GROUP BY c.k",groups,true},
        {projection+inner+" ORDER BY a.k NULLS LAST,a.v,b.v,c.v LIMIT 9 OFFSET 3",rows,false,true},
        {aggregate+outer+" GROUP BY c.k ORDER BY n DESC,c.k NULLS LAST LIMIT 4 OFFSET 1",groups,true,true},
        {projection+inner,rows,false,false,3,2},
        {projection+outer,rows,false,false,3,2},
        {projection+right,rows,false,false,3,1},
        {"SELECT count(*) AS n,count(a.k) AS matched,CAST(sum(b.v) AS BIGINT) AS total"+outer,
            Schema(groups.begin()+1,groups.end()),true,false,3,3},
        {projection+bushy,rows,false,false,4},
        {aggregate+bushy+" GROUP BY c.k ORDER BY n DESC,c.k NULLS LAST LIMIT 3",groups,true,true,4},
        {projection+outer+" AND false",rows,false,false,3,0,true}
    };
    for(uint32_t number=0;number<cases.size();++number) {
        const auto &item=cases[number];auto inputs=std::vector<NativeSourceFiles>(sources.begin(),sources.begin()+item.count);
        if(item.empty)inputs[item.empty-1].files.clear();
        auto plan=item.eliminated?compile_eliminated_outer(item.sql,inputs,item.output):
            item.ordered?compile_order_automatic(item.sql,inputs,item.output,item.aggregate):
            compile_automatic(item.sql,inputs,item.output,item.aggregate);
        // A genuine distributed Join tree has a leaf producer for each source and
        // one consumer per binary Join; it must not collapse to a global Gather.
        const auto active_count=item.count-(item.eliminated?1:0);
        require(plan.stages.size()>=2*active_count-1,"multi Join tree was not split into distributed stages");
        if(item.eliminated)require(plan.stages.size()==4 && plan.stages.back().native_fragment->partitioning.scope==NativePartitionScope::Single,
            "outer-elimination must retain distributed subtree and complete-domain NULL extension");
        std::set<std::string> covered;
        for(const auto &stage:plan.stages) {
            const auto &fragment=*stage.native_fragment;
            if(fragment.sources.size()!=1)continue;
            const auto found=std::find_if(inputs.begin(),inputs.end(),[&](const auto &input){return input.source.identity==fragment.sources[0].identity;});
            if(found==inputs.end())continue;
            require(!item.eliminated || found->source.port!=3,"eliminated outer source was scanned");
            require(covered.insert(found->source.identity).second,"multi Join source duplicated into several scan stages");
            require(stage.tasks.size()==std::max<size_t>(1,found->files.size()),"multi Join source Task domain mismatch");
            std::set<fs::path> actual;
            for(const auto &task:stage.tasks) {
                require(task.inputs.size()==1,"multi Join scan Task must own one source file");
                if(found->files.empty())require(task.inputs[0].empty,"multi Join typed empty marker missing");
                else require(actual.insert(task.inputs[0].file).second,"multi Join duplicate source file");
            }
            require(actual==std::set<fs::path>(found->files.begin(),found->files.end()),"multi Join incomplete source file coverage");
        }
        require(covered.size()==active_count,"multi Join lost active source identity");
        if(item.eliminated)for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
            require(std::find(sources[2].files.begin(),sources[2].files.end(),input.file)==sources[2].files.end(),"eliminated outer source file was read");
        plan=decode_plan(encode_plan(plan,"multi-join"),"multi-join");
        cspark::test::RegisteredCoordinator coordinator(root/("multi-join-job-"+std::to_string(number)),{first.endpoint,second.endpoint});
        const auto result=coordinator.execute(plan);auto expected=item.sql;
        for(uint32_t side=0;side<item.count;++side) {
            const std::string name="cspark_fragment_input_"+std::to_string(side+1)+"()";
            const auto at=expected.find(name);require(at!=std::string::npos,"multi Join expected input absent");
            expected.replace(at,name.size(),item.empty==side+1?"(SELECT * FROM "+scans[side]+" WHERE false)":scans[side]);
        }
        if(item.ordered)require(ordered_rows(oracle,"SELECT * FROM read_parquet("+sql_string(result.string())+")")==ordered_rows(oracle,expected),"multi Join ordered result mismatch");
        else require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+
            sql_string(result.string())+")) SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) "
            "UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,"multi Join bag mismatch");
        size_t attempts=0;for(const auto &stage:plan.stages)attempts+=stage.tasks.size();
        require(coordinator.attempts().size()==attempts,"multi Join incomplete or repeated Task domain");
    }
    std::cout<<"PASS multi Join trees, bushy four sources, outer NULL domains, complete files, grouping and Top-N\n";
}
void complete_join_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    const Schema schema{{1,"k",{},true},{2,"v",{},true},{3,"label",{TypeKind::Varchar},true},
        {4,"d",{TypeKind::Decimal,18,2},true},{5,"x",{TypeKind::Double},true}};
    std::vector<NativeSourceFiles> sources;std::vector<std::string> scans;
    for(uint32_t side=0;side<2;++side) {
        NativeSourceFiles fixed{{side+1,"complete-join-source-"+std::to_string(side),schema},{}};
        std::string scan="read_parquet([";
        for(uint32_t file=0;file<3;++file) {
            const auto path=root/("complete-join-"+std::to_string(side)+"-"+std::to_string(file)+".parquet");
            const auto value=std::to_string(10*side+file);
            oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,"+value+"::BIGINT,'a'::VARCHAR,1.25::DECIMAL(18,2),1.5::DOUBLE),"
                "(1,"+value+",'a',1.25,1.5),(2,NULL,'b',2.5,2.5),(NULL,7,NULL,NULL,NULL),("+
                std::to_string(100+10*side+file)+",9,'unmatched-"+std::to_string(side)+"',99.5,99.5)) t(k,v,label,d,x)) TO "+
                sql_string(path.string())+" (FORMAT PARQUET)");
            if(file)scan+=",";scan+=sql_string(path.string());fixed.files.push_back(path);
        }
        scans.push_back(scan+"])");sources.push_back(std::move(fixed));
    }
    const std::string left="cspark_fragment_input_1() a",right="cspark_fragment_input_2() b";
    const std::string projection="SELECT a.k AS ak,a.v AS av,b.k AS bk,b.v AS bv";
    const Schema rows{{1,"ak",{},true},{2,"av",{},true},{3,"bk",{},true},{4,"bv",{},true}},
        groups{{1,"g",{},true},{2,"n",{},false},{3,"matched",{},false},{4,"total",{},true}};
    struct Case {std::string sql;Schema output;bool complete=true,ordered=false;uint32_t empty=0;bool recovery=false,hash_optional=false,wide_hash=false;};
    std::vector<Case> cases;
    for(const auto &kind:std::vector<std::string>{"INNER","LEFT","RIGHT","FULL"}) {
        cases.push_back({projection+" FROM "+left+" "+kind+" JOIN "+right+" ON a.k<b.k",rows});
        cases.push_back({projection+" FROM "+left+" "+kind+" JOIN "+right+" ON a.label=b.label",rows,false,false,0,false,false,true});
    }
    const std::string full=" FROM "+left+" FULL JOIN "+right;
    cases.push_back({projection+full+" ON false",rows});
    cases.push_back({projection+full+" ON NULL",rows});
    cases.push_back({projection+full+" ON a.d=b.d",rows,false,false,0,false,false,true});
    cases.push_back({projection+full+" ON a.x=b.x",rows,false,false,0,false,false,true});
    cases.push_back({projection+full+" ON a.k+1=b.k",rows,true,false,0,false,true});
    cases.push_back({projection+full+" ON a.k+b.k=a.v+b.v",rows});
    cases.push_back({"SELECT a.k AS g,count(*) AS n,count(b.k) AS matched,CAST(sum(b.v) AS BIGINT) AS total"+
        full+" ON a.label=b.label GROUP BY a.k",groups});
    cases.push_back({projection+full+" ON a.k<b.k ORDER BY ak NULLS LAST,av NULLS FIRST,bk NULLS LAST,bv NULLS FIRST LIMIT 11 OFFSET 2",rows,true,true});
    cases.push_back({projection+" FROM "+left+" LEFT JOIN "+right+" ON a.k<b.k",rows,true,false,2});
    cases.push_back({projection+" FROM "+left+" RIGHT JOIN "+right+" ON a.label=b.label",rows,false,false,1,false,false,true});
    cases.push_back({projection+full+" ON a.d=b.d",rows,false,false,3,false,false,true});
    cases.push_back({projection+full+" ON a.k<b.k",rows,true,false,0,true});
    cases.push_back({projection+" FROM "+left+" JOIN "+right+" ON a.k=b.k",rows,false});
    bool checked_old_worker=false;
    for(uint32_t number=0;number<cases.size();++number) {
        const auto &item=cases[number];auto inputs=sources;
        for(uint32_t side=0;side<2;++side)if(item.empty&(1u<<side))inputs[side].files.clear();
        auto plan=compile_automatic(item.sql,inputs,item.output);
        const auto complete=std::find_if(plan.stages.begin(),plan.stages.end(),[](const auto &stage) {
            return stage.native_fragment->partitioning.scope==NativePartitionScope::Single &&
                stage.tasks.size()==1 && stage.tasks[0].input_ports.size()>=2 &&
                std::all_of(stage.tasks[0].input_ports.begin(),stage.tasks[0].input_ports.end(),[](const auto &port){return port.kind==PartitionReadKind::Gather;});
        });
        if(item.complete && !item.hash_optional)require(complete!=plan.stages.end(),"non-Hash Join lost complete Gather domain case "+std::to_string(number));
        if(!item.complete || (item.hash_optional && complete==plan.stages.end()))require(std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &stage) {
            return stage.native_fragment->partitioning.scope==NativePartitionScope::HashJoin && stage.tasks.size()==5;
        }),"eligible Join lost proved Hash distribution");
        if(item.wide_hash)require(std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &stage){return stage.native_fragment->partitioning.scope==NativePartitionScope::HashJoin && stage.tasks.size()==5 && stage.native_fragment->join_keys && stage.native_fragment->format_version==17 && native_task_protocol(*stage.native_fragment)==26;}),"proved direct wide Join lost exact Task26 Hash qualification case "+std::to_string(number));
        for(uint32_t side=0;side<2;++side)for(const auto &file:sources[side].files) {
            size_t reads=0;for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)reads+=input.file==file;
            require(reads==((item.empty&(1u<<side))?0u:1u),"complete Join duplicated or omitted fixed source file case "+std::to_string(number));
        }
        if(complete!=plan.stages.end()) {
            for(const auto &port:complete->tasks[0].input_ports) {
                std::set<std::pair<uint32_t,uint32_t>> producers;
                for(const auto index:port.inputs) {
                    const auto &input=complete->tasks[0].inputs.at(index);
                    require(bool(input.producer),"complete Join Gather used unselected direct input");
                    require(producers.emplace(input.producer->stage_id,input.producer->task_id).second,"complete Join duplicate producer coverage");
                }
                require(port.inputs.size()==3 || port.inputs.size()==1,"complete Join Gather omitted a file Task or typed empty Task");
            }
            auto missing=plan;auto &consumer=missing.stages[complete-plan.stages.begin()].tasks[0];
            consumer.inputs.pop_back();consumer.input_ports.back().inputs.pop_back();
            rejects([&]{validate_plan(missing);});
        }
        const auto any=std::find_if(plan.stages.begin(),plan.stages.end(),[](const auto &stage){return stage.native_fragment->any_join;});
        if(any!=plan.stages.end() && !checked_old_worker) {
            auto request=task(root,"old-complete-join",any->id,*any->native_fragment,{},{});request.spec.input_ports.clear();
            for(const auto &input:any->native_fragment->sources) {
                const auto &path=sources[0].files[0];const auto index=static_cast<uint32_t>(request.spec.inputs.size());
                request.spec.inputs.push_back({path,fs::file_size(path)});request.spec.input_ports.push_back({input.port,{index}});
            }
            NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-complete-join-Worker");
            WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
                require(command==worker_rpc::inventory_command,"ANY Join dispatched to Task v15 Worker");
                return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 15 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
            });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");bool rejected=false;
            try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){rejected=true;}
            require(rejected,"Task v15 Worker accepted native ANY Join");checked_old_worker=true;
        }
        const auto complete_id=complete==plan.stages.end()?0:complete->id;
        std::optional<ProducerPartition> lost;
        if(item.recovery)lost=complete->tasks[0].inputs.at(complete->tasks[0].input_ports[0].inputs[0]).producer;
        plan=decode_plan(encode_plan(plan,"complete-join"),"complete-join");
        std::atomic<bool> removed{false};SchedulingHooks hooks;
        if(lost)hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &identity) {
            if(identity.stage_id==complete_id && identity.attempt_id==0 && !removed.exchange(true)) {
                const TaskIdentity producer{identity.query_id,lost->stage_id,lost->task_id,0};bool erased=false;
                for(const auto *worker:{&first,&second}) {
                    const auto path=worker->root/("session-"+worker->incarnation)/"tasks"/remote_task_key(producer)/"output"/
                        output_file_name(TaskOperation::LocalPlan,lost->port,lost->partition);
                    if(fs::exists(path)){require(fs::remove(path),"failed to remove complete Join producer output");erased=true;break;}
                }
                require(erased,"selected complete Join input was not found");
            }
            return true;
        };
        cspark::test::RegisteredCoordinator coordinator(root/("complete-join-job-"+std::to_string(number)),{first.endpoint,second.endpoint},{},hooks);
        fs::path result;try{result=coordinator.execute(plan);}catch(const std::exception &error) {
            throw std::runtime_error("complete Join case "+std::to_string(number)+" ["+item.sql+"]: "+error.what());
        }
        auto expected=item.sql;
        for(uint32_t side=0;side<2;++side) {
            const auto name="cspark_fragment_input_"+std::to_string(side+1)+"()";
            const auto replacement=(item.empty&(1u<<side))?"(SELECT * FROM "+scans[side]+" WHERE false)":scans[side];
            for(size_t at=0;(at=expected.find(name,at))!=std::string::npos;at+=replacement.size())expected.replace(at,name.size(),replacement);
        }
        if(item.ordered)require(ordered_rows(oracle,"SELECT * FROM read_parquet("+sql_string(result.string())+")")==ordered_rows(oracle,expected),"complete Join ordered mismatch");
        else require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+sql_string(result.string())+")) "
            "SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL "
            "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,"complete Join bag mismatch case "+std::to_string(number));
        if(lost) {
            size_t invalidated=0,repaired=0;bool failed=false;
            for(const auto &attempt:coordinator.attempts()) {
                if(attempt.identity.stage_id==lost->stage_id && attempt.identity.task_id==lost->task_id) {
                    invalidated+=attempt.state=="invalidated";repaired+=attempt.state=="selected" && attempt.identity.attempt_id==1;
                    require(attempt.identity.attempt_id<=1,"complete Join producer repaired repeatedly");
                } else if(attempt.identity.stage_id==lost->stage_id)require(attempt.identity.attempt_id==0,"unaffected complete Join producer recomputed");
                failed=failed || (attempt.identity.stage_id==complete_id && attempt.state=="fetch_failed");
            }
            require(removed && invalidated==1 && repaired==1 && failed,"complete Join loss did not use selected-output lineage repair");
        } else {
            size_t tasks=0;for(const auto &stage:plan.stages)tasks+=stage.tasks.size();
            require(coordinator.attempts().size()==tasks,"complete Join Task domain repeated or omitted");
        }
    }
    require(checked_old_worker,"complete Join cases did not exercise ANY Join capability");
    std::cout<<"PASS complete non-Hash Join domains, typed keys, outer NULL/empty bags, old Worker refusal and selected-input repair\n";
}
void composition_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    std::vector<NativeSourceFiles> sources;
    std::vector<std::string> scans;
    for(uint32_t side=0;side<2;++side) {
        auto input=source("composition-source-"+std::to_string(side));input.port=side+1;
        NativeSourceFiles fixed{input,{}};std::string scan="read_parquet([";
        for(uint32_t file=0;file<3;++file) {
            const auto path=root/("composition-"+std::to_string(side)+"-"+std::to_string(file)+".parquet");
            oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT,'duplicate'),(1,10,'duplicate'),"
                "(2,NULL,'null-value'),(NULL,7,'null-key'),("+std::to_string(10+side*10+file)+",9,'unique')) t(k,v,unused)) TO "+
                sql_string(path.string())+" (FORMAT PARQUET)");
            if(file)scan+=",";scan+=sql_string(path.string());fixed.files.push_back(path);
        }
        scans.push_back(scan+"])");sources.push_back(std::move(fixed));
    }
    const Schema decimal_source{{1,"k",{},true},{2,"v",{TypeKind::Decimal,7,2},true},{3,"unused",{TypeKind::Varchar},true}};
    NativeSourceFiles decimal_input{{3,"composition-decimal-cte",decimal_source},{}};
    std::string decimal_scan="read_parquet([";
    for(uint32_t file=0;file<3;++file) {
        const auto path=root/("composition-decimal-"+std::to_string(file)+".parquet");
        oracle.query("COPY (SELECT k::BIGINT k,v::DECIMAL(7,2) v,'unused'::VARCHAR unused FROM "
            "(VALUES (1,1.25),(1,1.25),(2,NULL),(NULL,2.50),(3,-3.75)) t(k,v)) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
        if(file)decimal_scan+=",";decimal_scan+=sql_string(path.string());decimal_input.files.push_back(path);
    }
    decimal_input.statistics=TableStatistics{0,0}; // Deliberately false estimates must not prove totality.
    sources.push_back(std::move(decimal_input));scans.push_back(decimal_scan+"])");
    auto wide_schema=decimal_source;wide_schema[1].type={TypeKind::Decimal,38,2};
    const auto wide_path=root/"composition-wide-decimal.parquet";
    oracle.query("COPY (SELECT k,v::DECIMAL(38,2) v,unused FROM "+scans.back()+") TO "+sql_string(wide_path.string())+" (FORMAT PARQUET)");
    NativeSourceFiles wide_input{{4,"composition-wide-decimal",wide_schema},{wide_path}};
    wide_input.statistics=TableStatistics{0,0};
    sources.push_back(std::move(wide_input));scans.push_back("read_parquet("+sql_string(wide_path.string())+")");

    const std::string a="cspark_fragment_input_1()",b="cspark_fragment_input_2()";
    const Schema key{{1,"k",{},true}},pair{{1,"k",{},true},{2,"v",{},true}},
        group{{1,"k",{},true},{2,"n",{},true},{3,"total",{},true}},
        joined{{1,"k",{},true},{2,"av",{},true},{3,"bv",{},true}};
    struct Case {std::string sql;Schema output;bool ordered=false,shared=false,retained=false;};
    const std::vector<Case> cases{
        {"SELECT d.k FROM (SELECT k,abs(k-9223372036854775807::BIGINT-2::BIGINT) AS unused_failure FROM "+a+") d",key},
        {"SELECT d.k,d.safe_value AS v FROM (SELECT k,abs(k-9223372036854775807::BIGINT-2::BIGINT) AS safe_value FROM "+a+") d WHERE d.k>1",pair},
        {"SELECT d.k,d.v FROM (SELECT k,v FROM "+a+" WHERE v>0 OR v IS NULL) d WHERE k<3 OR k IS NULL",pair},
        {"SELECT d.k,d.n,CAST(sum(r.v) AS BIGINT) AS total FROM (SELECT k,count(*) AS n FROM "+a+
            " GROUP BY k HAVING count(*)>1) d LEFT JOIN "+b+" r ON d.k=r.k GROUP BY d.k,d.n",group},
        {"SELECT d.k,d.v AS av,r.v AS bv FROM (SELECT k,v FROM "+a+" ORDER BY k NULLS LAST,v NULLS FIRST LIMIT 4 OFFSET 1) d JOIN "+b+" r ON d.k=r.k",joined},
        {"SELECT DISTINCT k FROM "+a,key},
        {"SELECT DISTINCT k,v FROM "+a,pair},
        {"SELECT DISTINCT l.k,r.v FROM "+a+" l LEFT JOIN "+b+" r ON l.k=r.k",pair},
        {"SELECT DISTINCT d.k FROM (SELECT k FROM "+a+" ORDER BY k NULLS LAST LIMIT 5 OFFSET 1) d",key},
        {"SELECT k FROM "+a+" UNION ALL SELECT k FROM "+a,key},
        {"SELECT k FROM "+a+" UNION ALL SELECT NULL::BIGINT",key},
        {"SELECT k FROM "+a+" UNION SELECT 1::BIGINT UNION SELECT NULL::BIGINT",key},
        {"SELECT k FROM "+a+" UNION SELECT k FROM "+a,key},
        {"SELECT k FROM "+a+" WHERE false UNION ALL SELECT k FROM "+b,key},
        {"SELECT k FROM "+a+" UNION SELECT k FROM "+b+" WHERE false",key},
        {"SELECT k FROM "+a+" WHERE false UNION SELECT k FROM "+b+" WHERE false",key},
        {"SELECT CAST(k AS INTEGER) AS k FROM "+a+" UNION ALL SELECT k FROM "+b,key},
        {"SELECT u.k,count(*) AS n,CAST(sum(u.v) AS BIGINT) AS total FROM (SELECT k,v FROM "+a+
            " UNION ALL SELECT k,v FROM "+b+") u GROUP BY u.k HAVING count(*)>1",group},
        {"SELECT u.k,r.v FROM (SELECT k FROM "+a+" UNION SELECT k FROM "+b+" WHERE false) u LEFT JOIN "+b+" r ON u.k=r.k",pair},
        {"(SELECT k FROM "+a+" ORDER BY k NULLS LAST LIMIT 3) UNION ALL (SELECT k FROM "+b+" ORDER BY k DESC NULLS LAST LIMIT 2)",key},
        {"WITH x AS NOT MATERIALIZED (SELECT k FROM "+a+") SELECT k FROM x UNION ALL SELECT k FROM x",key},
        {"WITH x AS MATERIALIZED (SELECT k,v FROM "+a+") SELECT l.k,l.v AS av,r.v AS bv FROM x l LEFT JOIN x r ON l.k=r.k",joined,false,true},
        {"WITH x AS MATERIALIZED (SELECT DISTINCT k FROM "+a+") SELECT k FROM x UNION ALL SELECT k FROM x",key,false,true},
        {"WITH x AS MATERIALIZED (SELECT k FROM "+a+" ORDER BY k NULLS LAST LIMIT 3), y AS (SELECT k FROM x) SELECT k FROM y UNION SELECT k FROM x",key,false,true},
        {"SELECT DISTINCT k,v FROM "+a+" ORDER BY k NULLS LAST,v NULLS FIRST LIMIT 6 OFFSET 1",pair,true},
        {"SELECT k FROM "+a+" UNION SELECT k FROM "+b+" ORDER BY k NULLS LAST LIMIT 5 OFFSET 1",key,true},
        {"SELECT u.k FROM ((SELECT k FROM "+a+" ORDER BY k NULLS LAST LIMIT 3) UNION ALL (SELECT k FROM "+b+
            " ORDER BY k DESC NULLS LAST LIMIT 2)) u ORDER BY u.k NULLS LAST",key,true},
        {"WITH x AS MATERIALIZED (SELECT k FROM "+a+" ORDER BY k NULLS LAST LIMIT 4) SELECT k FROM x UNION ALL SELECT k FROM x ORDER BY k NULLS LAST LIMIT 5 OFFSET 1",key,true,true},
        {"WITH x AS MATERIALIZED (SELECT k,sum(CASE WHEN k>0 THEN v ELSE NULL END) AS total FROM cspark_fragment_input_3() GROUP BY k) "
            "SELECT l.k,l.total AS av,r.total AS bv FROM x l JOIN x r ON l.k IS NOT DISTINCT FROM r.k",
            {{1,"k",{},true},{2,"av",{TypeKind::Decimal,38,2},true},{3,"bv",{TypeKind::Decimal,38,2},true}},false,true},
        {"WITH x AS MATERIALIZED (SELECT k,sum(CASE WHEN k>0 THEN CAST(v AS DECIMAL(38,0)) ELSE NULL END) AS total "
            "FROM cspark_fragment_input_3() GROUP BY k) SELECT l.k,l.total AS av,r.total AS bv FROM x l JOIN x r ON l.k IS NOT DISTINCT FROM r.k",
            {{1,"k",{},true},{2,"av",{TypeKind::Decimal,38,0},true},{3,"bv",{TypeKind::Decimal,38,0},true}},false,true},
        {"WITH raw AS MATERIALIZED (SELECT k,v FROM cspark_fragment_input_3()), "
            "x AS MATERIALIZED (SELECT k,sum(v) AS total FROM raw GROUP BY k) "
            "SELECT l.k,l.total AS av,r.total AS bv FROM x l JOIN x r ON l.k IS NOT DISTINCT FROM r.k",
            {{1,"k",{},true},{2,"av",{TypeKind::Decimal,38,2},true},{3,"bv",{TypeKind::Decimal,38,2},true}},false,true},
        {"WITH x AS MATERIALIZED (SELECT k,sum(CAST(v AS DECIMAL(5,0))) AS total FROM cspark_fragment_input_3() GROUP BY k) "
            "SELECT l.k,l.total AS av,r.total AS bv FROM x l JOIN x r ON l.k IS NOT DISTINCT FROM r.k",
            {{1,"k",{},true},{2,"av",{TypeKind::Decimal,38,0},true},{3,"bv",{TypeKind::Decimal,38,0},true}},false,false,true},
        {"WITH x AS MATERIALIZED (SELECT k,sum(v) AS total FROM cspark_fragment_input_4() GROUP BY k) "
            "SELECT l.k,l.total AS av,r.total AS bv FROM x l JOIN x r ON l.k IS NOT DISTINCT FROM r.k",
            {{1,"k",{},true},{2,"av",{TypeKind::Decimal,38,2},true},{3,"bv",{TypeKind::Decimal,38,2},true}},false,false,true}
    };

    for(uint32_t number=0;number<cases.size();++number) {
        const auto &item=cases[number];duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
        for(const auto &input:sources)register_native_fragment_source(connection,native_source_definition(input.source));
        duckdb::Parser parser(*connection.context);parser.ParseQuery(item.sql);
        auto native=plan_native_query(connection,std::move(parser.statements.at(0)));
        const auto used=native_fragment_sources(*native.root);std::vector<NativeSourceFiles> active;
        for(const auto &input:sources)if(std::any_of(used.begin(),used.end(),[&](const auto &value){return value.port==input.source.port;}))
            active.push_back(input);
        ExecutionPlan plan;
        try {plan=lower_native_query(connection,native,active,item.output,5);}
        catch(const std::exception &error) {
            throw std::runtime_error("composition planning case "+std::to_string(number)+" ["+item.sql+"]: "+error.what());
        }
        require(!plan.stages.empty(),"composition produced no stages");
        // A materialized CTE is one distributed producer DAG with distinct
        // reference consumers, not a retained central DuckDB CTE region.
        if(item.shared) {
            std::map<uint32_t,std::set<std::pair<uint32_t,uint32_t>>> consumers;
            for(const auto &stage:plan.stages) {
                duckdb::DuckDB inspected_database(nullptr);duckdb::Connection inspected(inspected_database);
                auto graph=restore_native_task_plan(inspected,*stage.native_fragment);
                std::function<void(duckdb::LogicalOperator &)> check=[&](auto &op) {
                    require(op.type!=duckdb::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
                        op.type!=duckdb::LogicalOperatorType::LOGICAL_CTE_REF,"shared CTE retained a central native region");
                    for(auto &child:op.children)check(*child);
                };check(*graph.root);
                for(const auto &task:stage.tasks)for(const auto &port:task.input_ports)for(auto index:port.inputs) {
                    const auto &parent=task.inputs.at(index).producer;
                    if(parent)consumers[parent->stage_id].insert({stage.id,port.port});
                }
            }
            require(std::any_of(consumers.begin(),consumers.end(),[](const auto &entry){return entry.second.size()>=2;}),
                "materialized CTE producer has no independent reference consumers");
        }
        // Shared materialized producers retain one complete source domain even
        // when independently filtered consumers reference their rows twice.
        if(item.shared)for(const auto &fixed:active)for(const auto &file:fixed.files) {
            size_t count=0;for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
                if(input.file==file)++count;
            require(count==1,"shared CTE source domain was duplicated or lost");
        }
        if(item.retained)require(plan.strategy_reason.find("retained demand-sensitive or unproved CTE producer")!=std::string::npos,
            "wide decimal SUM without overflow proof must retain demand semantics");
        plan=decode_plan(encode_plan(plan,"composition"),"composition");
        cspark::test::RegisteredCoordinator coordinator(root/("composition-job-"+std::to_string(number)),{first.endpoint,second.endpoint});
        fs::path result;
        try {result=coordinator.execute(plan);}
        catch(const std::exception &error) {
            throw std::runtime_error("composition execution case "+std::to_string(number)+" ["+item.sql+"]: "+error.what());
        }
        auto expected=item.sql;
        for(uint32_t side=0;side<sources.size();++side) {
            const auto name="cspark_fragment_input_"+std::to_string(side+1)+"()";
            for(size_t at=0;(at=expected.find(name,at))!=std::string::npos;at+=scans[side].size())expected.replace(at,name.size(),scans[side]);
        }
        if(item.ordered)require(ordered_rows(oracle,"SELECT * FROM read_parquet("+sql_string(result.string())+")")==ordered_rows(oracle,expected),
            "composition ordered result mismatch case "+std::to_string(number));
        else require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+
            sql_string(result.string())+")) SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) "
            "UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,
            "composition bag mismatch case "+std::to_string(number));
        size_t attempts=0;for(const auto &stage:plan.stages)attempts+=stage.tasks.size();
        require(coordinator.attempts().size()==attempts,"composition repeated or missing Task execution");
    }
    std::cout<<"PASS native derived scopes, shared CTE domains, DISTINCT and UNION bags/order\n";
}
void distributed_set_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    const Schema tuple{{1,"k",{},true},{2,"s",{TypeKind::Varchar},true},
        {3,"d",{TypeKind::Decimal,18,2},true},{4,"f",{TypeKind::Double},true}};
    const std::string a="cspark_fragment_input_1()",b="cspark_fragment_input_2()";
    std::vector<NativeSourceFiles> sources;std::vector<std::string> scans;
    for(uint32_t side=0;side<2;++side) {
        NativeSourceFiles input{{side+1,"distributed-set-"+std::to_string(side),tuple},{}};
        std::string scan="read_parquet([";
        for(uint32_t file=0;file<3;++file) {
            const auto path=root/("distributed-set-"+std::to_string(side)+"-"+std::to_string(file)+".parquet");
            oracle.query("COPY (SELECT k::BIGINT k,s::VARCHAR s,d::DECIMAL(18,2) d,f::DOUBLE f FROM (VALUES "
                "(1,'a',1.00,'0'),(1,'a',1.00,'-0'),(2,'b',NULL,'NaN'),(2,'b',NULL,'NaN'),"
                "(NULL,NULL,1.25,'Infinity'),(3,'A',-1.25,'-Infinity'),("+
                std::to_string(10+10*side+file)+",'你好',2.50,'1.5')) t(k,s,d,f)) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
            if(file)scan+=",";scan+=sql_string(path.string());input.files.push_back(path);
        }
        sources.push_back(std::move(input));scans.push_back(scan+"])");
    }
    const auto guarded=root/"distributed-set-guarded.parquet";
    oracle.query("COPY (SELECT i::BIGINT k,'guarded'::VARCHAR s,i::DECIMAL(18,2) d,i::DOUBLE f FROM range(10000) t(i)) TO "+sql_string(guarded.string())+" (FORMAT PARQUET)");
    sources.push_back({{3,"distributed-set-guarded",tuple},{guarded}});scans.push_back("read_parquet("+sql_string(guarded.string())+")");
    const Schema key{{1,"k",{},true}},text{{1,"s",{TypeKind::Varchar},true}},
        decimal{{1,"d",{TypeKind::Decimal,18,2},true}},floating{{1,"f",{TypeKind::Double},true}},
        pair{{1,"k",{},true},{2,"s",{TypeKind::Varchar},true}},
        groups{{1,"s",{TypeKind::Varchar},true},{2,"n",{},true}};
    struct Case {std::string sql;Schema output;bool distinct=false,united=false,ordered=false,shared=false,recovery=false,complete=false,fallback=false,expected_error=false,plan_only=false;};
    const auto shared="WITH x AS MATERIALIZED (SELECT k FROM "+a+") SELECT k FROM x WHERE k<3 UNION ALL SELECT k FROM x WHERE k>=2 OR k IS NULL";
    const std::vector<Case> cases{
        {"SELECT DISTINCT k FROM "+a,key,true},
        {"SELECT DISTINCT s FROM "+a,text,true},
        {"SELECT DISTINCT d FROM "+a,decimal,true},
        {"SELECT DISTINCT f FROM "+a,floating,true},
        {"SELECT DISTINCT k,s,d,f FROM "+a,tuple,true},
        {"SELECT k,s,d,f FROM "+a+" UNION SELECT k,s,d,f FROM "+b,tuple,true},
        {"SELECT k,s,d,f FROM "+a+" UNION ALL SELECT k,s,d,f FROM "+b,tuple,false,true},
        {"SELECT k,s FROM "+a+" WHERE false UNION ALL SELECT k,s FROM "+b,pair,false,true},
        {"SELECT DISTINCT k,s FROM (SELECT k,s FROM "+a+" UNION ALL SELECT k,s FROM "+b+") u",pair,true},
        {"SELECT s,count(*) AS n FROM (SELECT DISTINCT s,k FROM "+a+") d GROUP BY s HAVING count(*)>0",groups},
        {"SELECT DISTINCT k,s FROM "+a+" ORDER BY k NULLS LAST,s NULLS FIRST LIMIT 5 OFFSET 1",pair,false,false,true},
        {"SELECT DISTINCT k,s FROM (SELECT k,s FROM "+a+" ORDER BY k NULLS LAST,s NULLS FIRST LIMIT 7 OFFSET 1) d",pair,true,false,false,false,false,true},
        {shared,key,false,true,false,true},
        {shared,key,false,true,false,true,true},
        {"WITH x AS MATERIALIZED (SELECT k,CASE WHEN k>8192 THEN abs(0::BIGINT-k-9223372036854767615::BIGINT) ELSE k END AS v FROM cspark_fragment_input_3()) (SELECT v AS k FROM x LIMIT 1) UNION ALL (SELECT v FROM x LIMIT 1)",key,false,false,false,false,false,true,true,false,true},
        {"WITH x AS MATERIALIZED (SELECT k,abs(k-9223372036854775807::BIGINT-2::BIGINT) AS unused_failure FROM "+a+") SELECT k FROM x UNION ALL SELECT k FROM x",key},
        {"WITH x AS MATERIALIZED (SELECT k,CASE WHEN k>8192 THEN abs(0::BIGINT-k-9223372036854767615::BIGINT) ELSE k END AS v FROM cspark_fragment_input_3()) SELECT v AS k FROM x UNION ALL SELECT v FROM x",key,false,false,false,false,false,true,true,true}
    };
    for(uint32_t number=0;number<cases.size();++number) {
        const auto &item=cases[number];duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
        for(const auto &input:sources)register_native_fragment_source(connection,native_source_definition(input.source));
        duckdb::Parser parser(*connection.context);parser.ParseQuery(item.sql);
        auto native=plan_native_query(connection,std::move(parser.statements.at(0)));
        const auto used=native_fragment_sources(*native.root);std::vector<NativeSourceFiles> active;
        for(const auto &input:sources)if(std::any_of(used.begin(),used.end(),[&](const auto &source){return source.port==input.source.port;}))active.push_back(input);
        ExecutionPlan plan;
        try {plan=lower_native_query(connection,native,active,item.output,5);}
        catch(const std::exception &error){throw std::runtime_error("distributed set planning case "+std::to_string(number)+" ["+item.sql+"]: "+error.what());}
        const auto &result_stage=plan.stages.back();
        if(item.distinct) {
            require(result_stage.native_fragment->partitioning.scope==NativePartitionScope::HashDistinct && result_stage.tasks.size()==5,
                "eligible DISTINCT did not create partitioned complete tuple dedup");
            for(const auto &task:result_stage.tasks)for(const auto &port:task.input_ports)
                require(port.kind==PartitionReadKind::Shuffle,"distributed DISTINCT did not read complete key buckets");
        }
        if((item.distinct && !item.complete) || item.united) {
            for(const auto &stage:plan.stages)for(const auto &edge:stage.exchanges)
                require(edge.kind!=ExchangeKind::Gather,"eligible set operation retained a central Gather");
            require(result_stage.tasks.size()>1,"set operation collapsed into one central Task");
        }
        if(item.fallback) {
            size_t regions=0;
            for(const auto &stage:plan.stages) {
                duckdb::DuckDB inspected_database(nullptr);duckdb::Connection inspected(inspected_database);
                auto graph=restore_native_task_plan(inspected,*stage.native_fragment);
                bool retained=false;std::function<void(duckdb::LogicalOperator &)> find=[&](auto &op) {
                    retained=retained || op.type==duckdb::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE;
                    for(auto &child:op.children)find(*child);
                };find(*graph.root);
                if(retained) {
                    ++regions;require(stage.tasks.size()==1 && stage.native_fragment->partitioning.scope==NativePartitionScope::Single,
                        "fallible CTE early-stop boundary was extracted from its complete region");
                }
            }
            require(regions==1,"fallible CTE did not retain one complete native fallback region");
        }
        std::optional<uint32_t> shared_stage;std::set<uint32_t> shared_consumers;
        if(item.shared) {
            std::map<uint32_t,std::set<std::pair<uint32_t,uint32_t>>> users;
            for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &port:task.input_ports)for(auto index:port.inputs)
                if(const auto &parent=task.inputs.at(index).producer)users[parent->stage_id].insert({stage.id,port.port});
            for(const auto &entry:users)if(entry.second.size()>=2) {
                require(!shared_stage,"shared fixture has ambiguous materialized producer");shared_stage=entry.first;
                for(const auto &consumer:entry.second)shared_consumers.insert(consumer.first);
            }
            require(shared_stage && shared_consumers.size()>=2,"shared CTE did not have independent consumer Stages");
            for(const auto &file:sources[0].files) {
                size_t reads=0;for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)reads+=input.file==file;
                require(reads==1,"shared CTE duplicated its source scan domain");
            }
        }
        plan=decode_plan(encode_plan(plan,"distributed-set"),"distributed-set");
        // STOP_WHEN_UNCONSUMED permits early cancellation, but a native CTE
        // producer can prefetch ahead before both LIMIT consumers unregister.
        // The LIMIT shape proves the retained planning boundary only; runtime
        // error and pruning evidence below use deterministic demand instead.
        if(item.plan_only)continue;
        if(number==0) {
            const auto &fragment=*plan.stages.back().native_fragment;
            auto request=task(root,"old-distributed-distinct",plan.result_stage,fragment,{{sources[0].files[0],fs::file_size(sources[0].files[0])}},{});
            request.spec.input_ports={{fragment.sources[0].port,{0}}};
            NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-distributed-distinct-Worker");
            WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
                require(command==worker_rpc::inventory_command,"distributed DISTINCT dispatched to Task v12 Worker");
                return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 12 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
            });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");bool rejected=false;
            try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){rejected=true;}
            require(rejected,"Task v12 Worker accepted distributed DISTINCT");
        }
        std::atomic<bool> removed{false};SchedulingHooks hooks;
        if(item.recovery)hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &identity) {
            if(shared_consumers.count(identity.stage_id) && !removed.exchange(true)) {
                const TaskIdentity producer{identity.query_id,*shared_stage,0,0};bool erased=false;
                for(const auto *worker:{&first,&second}) {
                    const auto path=worker->root/("session-"+worker->incarnation)/"tasks"/remote_task_key(producer)/"output"/
                        output_file_name(TaskOperation::LocalPlan,0,0);
                    if(fs::exists(path)){require(fs::remove(path),"failed to remove shared producer output");erased=true;break;}
                }
                require(erased,"selected shared producer output not found");
            }
            return true;
        };
        cspark::test::RegisteredCoordinator coordinator(root/("distributed-set-job-"+std::to_string(number)),{first.endpoint,second.endpoint},{},hooks);
        fs::path result;std::optional<std::string> execution_error;
        try{result=coordinator.execute(plan);}
        catch(const std::exception &error) {
            if(!item.expected_error)throw std::runtime_error("distributed set execution case "+std::to_string(number)+" ["+item.sql+"]: "+error.what());
            execution_error=error.what();
        }
        auto expected=item.sql;
        for(uint32_t side=0;side<scans.size();++side) {
            const auto name="cspark_fragment_input_"+std::to_string(side+1)+"()";
            for(size_t at=0;(at=expected.find(name,at))!=std::string::npos;at+=scans[side].size())expected.replace(at,name.size(),scans[side]);
        }
        if(item.expected_error) {
            require(execution_error && execution_error->find("Overflow")!=std::string::npos,"demanded CTE producer did not report native overflow");
            std::optional<std::string> oracle_error;
            try{(void)ordered_rows(oracle,expected);}catch(const std::exception &error){oracle_error=error.what();}
            require(oracle_error && oracle_error->find("Overflow")!=std::string::npos,"bare DuckDB oracle did not report demanded overflow");
            bool failed=false;
            for(const auto &attempt:coordinator.attempts())if(attempt.identity.stage_id==plan.result_stage) {
                failed=true;require(attempt.identity.attempt_id==0 && attempt.state!="selected","permanent CTE error was retried or published an accepted result");
            }
            require(failed,"demanded CTE overflow never reached the native region Task");
            continue;
        }
        try {
            if(item.ordered)
                require(ordered_rows(oracle,"SELECT * FROM read_parquet("+sql_string(result.string())+")")==ordered_rows(oracle,expected),"distributed set ordered mismatch");
            else require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+sql_string(result.string())+
                ")) SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) d")==0,
                "distributed set bag mismatch case "+std::to_string(number));
        } catch(const std::exception &error) {
            throw std::runtime_error("distributed set oracle case "+std::to_string(number)+" ["+item.sql+"]: "+error.what());
        }
        if(item.recovery) {
            size_t repaired=0,invalidated=0;bool fetched=false;
            for(const auto &attempt:coordinator.attempts()) {
                if(attempt.identity.stage_id==*shared_stage && attempt.identity.task_id==0) {
                    repaired+=attempt.identity.attempt_id>0 && attempt.state=="selected";
                    invalidated+=attempt.identity.attempt_id==0 && attempt.state=="invalidated";
                    require(attempt.identity.attempt_id<=1,"shared producer repaired more than once per missing Task");
                }
                fetched=fetched || (shared_consumers.count(attempt.identity.stage_id) && attempt.state=="fetch_failed");
                if(attempt.identity.stage_id==*shared_stage && attempt.identity.task_id!=0)
                    require(attempt.identity.attempt_id==0,"unaffected shared producer Task was recomputed");
            }
            require(removed && repaired==1 && invalidated==1 && fetched,"shared output loss did not make exactly one producer repair");
        } else {
            size_t count=0;for(const auto &stage:plan.stages)count+=stage.tasks.size();
            require(coordinator.attempts().size()==count,"distributed set normal execution repeated or omitted a Task");
        }
    }
    std::cout<<"PASS distributed DISTINCT and UNION, shared producer reuse and selected-output repair\n";
}
void window_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    NativeSourceFiles source_files{source("window-source"),{}};
    std::string scan="read_parquet([";
    for(uint32_t file=0;file<3;++file) {
        const auto path=root/("window-"+std::to_string(file)+".parquet");
        const auto base=10*file;
        oracle.query("COPY (SELECT * FROM (VALUES ("+std::to_string(base+1)+"::BIGINT,1::BIGINT,'a'::VARCHAR),("+
            std::to_string(base+2)+",1,'a'),("+std::to_string(base+3)+",2,'b'),("+
            std::to_string(base+4)+",NULL,NULL),("+std::to_string(base+5)+",2,'b'),("+
            std::to_string(base+6)+",NULL,NULL)) t(k,v,unused)) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
        if(file)scan+=",";scan+=sql_string(path.string());source_files.files.push_back(path);
    }
    scan+="])";
    const std::string input="cspark_fragment_input_1()";
    const Schema pair{{1,"k",{},true},{2,"n",{},true}},
        aggregates{{1,"k",{},true},{2,"n",{},true},{3,"lo",{},true},{4,"hi",{},true},{5,"total",{},true},{6,"mean",{TypeKind::Double},true}},
        joined{{1,"k",{},true},{2,"rk",{},true},{3,"n",{},true}},
        grouped{{1,"g",{TypeKind::Varchar},true},{2,"n",{},true},{3,"r",{},true}},
        fractions{{1,"k",{},true},{2,"p",{TypeKind::Double},false},{3,"c",{TypeKind::Double},false}},
        empty_frame{{1,"k",{},true},{2,"n",{},false},{3,"lo",{},true}};
    struct Case {std::string sql;Schema schema;bool hash=true,ordered=false,empty=false,recovery=false;uint32_t windows=1;bool complete_region=false;};
    const std::string bounded="(PARTITION BY unused ORDER BY k ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)";
    std::vector<Case> cases{
        {"SELECT k,row_number() OVER (PARTITION BY v ORDER BY k) AS n FROM "+input,pair},
        {"SELECT k,rank() OVER (PARTITION BY unused ORDER BY v NULLS FIRST) AS n FROM "+input,pair},
        {"SELECT k,dense_rank() OVER (PARTITION BY unused ORDER BY v DESC NULLS LAST) AS n FROM "+input,pair},
        {"SELECT k,count(*) OVER (PARTITION BY v) AS n FROM "+input,pair},
        {"SELECT k,CAST(sum(v) OVER (PARTITION BY unused ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS BIGINT) AS n FROM "+input,pair},
        {"SELECT k,count(v) OVER "+bounded+" AS n,min(v) OVER "+bounded+" AS lo,max(v) OVER "+bounded+
            " AS hi,CAST(sum(v) OVER "+bounded+" AS BIGINT) AS total,avg(v) OVER "+bounded+" AS mean FROM "+input,aggregates},
        {"SELECT k,count(v) OVER (PARTITION BY unused ORDER BY k ROWS BETWEEN CURRENT ROW AND CURRENT ROW) AS n FROM "+input,pair},
        {"SELECT k,CAST(sum(v) OVER (PARTITION BY unused ORDER BY k ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS BIGINT) AS n FROM "+input,pair},
        {"SELECT k,min(v) OVER (PARTITION BY unused ORDER BY k ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS n FROM "+input,pair},
        {"SELECT k,row_number() OVER (ORDER BY k DESC) AS n FROM "+input,pair,false},
        {"SELECT k,CAST(sum(v) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS BIGINT) AS n FROM "+input,pair,false},
        {"SELECT k,count(*) OVER (PARTITION BY v,unused ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS n FROM "+input,pair},
        {"SELECT k,row_number() OVER (PARTITION BY v ORDER BY k) AS n,dense_rank() OVER (PARTITION BY unused ORDER BY k) AS r FROM "+input,
            Schema{{1,"k",{},true},{2,"n",{},true},{3,"r",{},true}},true,false,false,false,2},
        {"SELECT k,n FROM (SELECT k,row_number() OVER (PARTITION BY v ORDER BY k) AS n FROM "+input+") d WHERE n<=2 ORDER BY n,k LIMIT 5",pair,true,true},
        {"SELECT d.g,d.n,row_number() OVER (ORDER BY d.g NULLS LAST) AS r FROM (SELECT unused AS g,count(*) AS n FROM "+input+" GROUP BY unused) d",grouped,false},
        {"SELECT l.k,r.k AS rk,row_number() OVER (PARTITION BY l.v ORDER BY l.k,r.k) AS n FROM "+input+" l JOIN "+input+" r ON l.v=r.v",joined},
        {"WITH x AS MATERIALIZED (SELECT k,v,unused FROM "+input+") SELECT k,row_number() OVER (PARTITION BY v ORDER BY k) AS n FROM x UNION ALL SELECT k,row_number() OVER (PARTITION BY v ORDER BY k) AS n FROM x",pair,true},
        {"WITH x AS MATERIALIZED (SELECT k,row_number() OVER (PARTITION BY v ORDER BY k) AS n FROM "+input+") SELECT k,n FROM x UNION ALL SELECT k,n FROM x",pair,false},
        {"SELECT k,row_number() OVER (PARTITION BY v ORDER BY k) AS n FROM "+input,pair,true,false,true},
        {"SELECT k,rank() OVER (PARTITION BY unused ORDER BY v DESC NULLS LAST) AS n FROM "+input+" ORDER BY n,k LIMIT 7 OFFSET 2",pair,true,true},
        {"SELECT k,row_number() OVER (PARTITION BY v ORDER BY k) AS n FROM "+input,pair,true,false,false,true},
        {"SELECT k,row_number() OVER w AS n FROM "+input+" WINDOW w AS (PARTITION BY v ORDER BY k)",pair}
    };
    const size_t original_cases=cases.size();
    cases.push_back({"SELECT k,count(*) OVER (PARTITION BY v ORDER BY k%10) AS n FROM "+input,pair});
    cases.push_back({"SELECT k,count(*) OVER (ORDER BY v NULLS FIRST RANGE BETWEEN CURRENT ROW AND CURRENT ROW) AS n FROM "+input,pair,false});
    cases.push_back({"SELECT k,count(*) OVER (PARTITION BY v ORDER BY k%10 GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS n FROM "+input,pair});
    cases.push_back({"SELECT k,count(*) OVER (PARTITION BY v ORDER BY k%10 DESC GROUPS BETWEEN 2 FOLLOWING AND 1 FOLLOWING) AS n,min(v) OVER (PARTITION BY v ORDER BY k%10 DESC GROUPS BETWEEN 2 FOLLOWING AND 1 FOLLOWING) AS lo FROM "+input,empty_frame});
    cases.push_back({"SELECT k,percent_rank() OVER (PARTITION BY v ORDER BY k%10) AS p,cume_dist() OVER (PARTITION BY v ORDER BY k%10) AS c FROM "+input,fractions});
    cases.push_back({"SELECT k,percent_rank() OVER (PARTITION BY k ORDER BY v) AS p,cume_dist() OVER (PARTITION BY k ORDER BY v) AS c FROM "+input,fractions});
    cases.push_back({"SELECT k,percent_rank() OVER () AS p,cume_dist() OVER () AS c FROM "+input,fractions,false});
    cases.push_back({"SELECT k,percent_rank() OVER (ORDER BY v DESC NULLS LAST GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS p,cume_dist() OVER (ORDER BY v DESC NULLS LAST ROWS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE CURRENT ROW) AS c FROM "+input,fractions,false});
    for(const auto &unit:std::vector<std::string>{"ROWS","RANGE","GROUPS"})
        for(const auto &exclude:std::vector<std::string>{"CURRENT ROW","GROUP","TIES","NO OTHERS"}) {
            const auto frame="(PARTITION BY v ORDER BY k%10 "+unit+" BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE "+exclude+")";
            cases.push_back({"SELECT k,count(*) OVER "+frame+" AS n,min(v) OVER "+frame+" AS lo FROM "+input,empty_frame});
        }
    cases.push_back({"SELECT k,n FROM (SELECT k,count(*) OVER (PARTITION BY v ORDER BY k%10 RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE TIES) AS n FROM "+input+") d WHERE n>1 ORDER BY n,k LIMIT 5",pair,true,true});
    const Schema values{{1,"k",{},true},{2,"a",{},true},{3,"b",{},true},{4,"c",{},true}},
        tiles{{1,"k",{},true},{2,"n",{TypeKind::Integer},true}},
        statistics{{1,"k",{},true},{2,"spread",{TypeKind::Double},true},{3,"variance",{TypeKind::Double},true}},
        booleans{{1,"k",{},true},{2,"a",{TypeKind::Boolean},true},{3,"b",{TypeKind::Boolean},true}};
    const std::string whole="(PARTITION BY unused ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)";
    cases.push_back({"SELECT k,lag(v) OVER "+whole+" AS a,lag(v,2) OVER "+whole+" AS b,lead(v,20,k) OVER "+whole+" AS c FROM "+input,values});
    cases.push_back({"SELECT k,lag(v,-1,99) OVER "+whole+" AS a,lead(v,-2,88) OVER "+whole+" AS b,lag(v,k%3,NULL) OVER "+whole+" AS c FROM "+input,values});
    cases.push_back({"SELECT k,first_value(v) OVER "+bounded+" AS a,last_value(v) OVER "+bounded+" AS b,nth_value(v,k%3+1) OVER "+bounded+" AS c FROM "+input,values});
    cases.push_back({"SELECT k,first_value(v) OVER (PARTITION BY unused ORDER BY k%10 RANGE BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE GROUP) AS a,last_value(v) OVER (PARTITION BY unused ORDER BY k%10 GROUPS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE TIES) AS b,nth_value(v,NULL) OVER "+whole+" AS c FROM "+input,values});
    cases.push_back({"SELECT k,CAST(ntile(CASE WHEN k%3=0 THEN NULL ELSE k%3+1 END) OVER "+whole+" AS INTEGER) AS n FROM "+input,tiles});
    cases.push_back({"SELECT k,CAST(ntile(99) OVER (ORDER BY k) AS INTEGER) AS n FROM "+input,tiles,false});
    cases.push_back({"SELECT k,lag(v,-1,99) OVER "+whole+" AS n FROM "+input,pair,true,false,false,true});
    cases.push_back({"SELECT k,first_value(v) OVER "+whole+" AS n FROM "+input,pair,true,false,true});
    cases.push_back({"SELECT k,count(*) FILTER (WHERE k%2=0) OVER "+bounded+" AS n FROM "+input,pair});
    cases.push_back({"SELECT k,stddev_pop(v) FILTER (WHERE k%2=0) OVER "+whole+" AS spread,var_samp(v) FILTER (WHERE k%2=0) OVER "+whole+" AS variance FROM "+input,statistics});
    cases.push_back({"SELECT k,bool_and(v>1) FILTER (WHERE k%2=0) OVER "+whole+" AS a,bool_or(v>1) OVER "+whole+" AS b FROM "+input,booleans});
    cases.push_back({"WITH q AS MATERIALIZED (SELECT k,v,unused FROM "+input+") SELECT k,lead(v,1,99) OVER "+whole+" AS n FROM q",pair,true});
    cases.push_back({"SELECT k,first_value(v) OVER "+whole+" AS n FROM "+input+" EXCEPT ALL SELECT k,first_value(v) OVER "+whole+" AS n FROM "+input+" WHERE false",pair,true,false,false,false,1,true});
    cases.push_back({"SELECT l.k,r.k AS rk,lag(r.v,1,99) OVER (PARTITION BY l.v ORDER BY l.k,r.k) AS n FROM "+input+" l JOIN "+input+" r ON l.v=r.v",joined});
    // Real NULL group and ROLLUP subtotal share g=NULL but have n=6/18.
    // Last-value requires a total order to compare two valid physical plans.
    cases.push_back({"SELECT g,n,last_value(n) OVER (ORDER BY g NULLS LAST,n ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS r FROM (SELECT unused AS g,count(*) AS n FROM "+input+" GROUP BY ROLLUP(unused)) q",grouped,false});
    for(const auto &offset:std::vector<std::string>{"1::BIGINT","0::BIGINT","NULL::BIGINT"})
        cases.push_back({"SELECT k,count(*) OVER (PARTITION BY unused ORDER BY v NULLS FIRST RANGE BETWEEN "+offset+" PRECEDING AND CURRENT ROW) AS n FROM "+input,pair});
    cases.push_back({"SELECT k,count(*) OVER (PARTITION BY unused ORDER BY CAST(v AS FLOAT) DESC NULLS LAST RANGE BETWEEN 0.5::FLOAT PRECEDING AND 1.5::FLOAT FOLLOWING EXCLUDE TIES) AS n FROM "+input,pair});
    cases.push_back({"SELECT k,count(*) OVER (PARTITION BY unused ORDER BY CAST(v AS DECIMAL(12,3)) RANGE BETWEEN 0.125::DECIMAL(12,3) PRECEDING AND 1.500::DECIMAL(12,3) FOLLOWING) AS n FROM "+input,pair,true,false,false,true});
    cases.push_back({"SELECT k,count(*) OVER (PARTITION BY unused ORDER BY v RANGE BETWEEN 2 FOLLOWING AND 1 FOLLOWING) AS n FROM "+input,pair});
    for(const auto &key:std::vector<std::string>{
        "CASE WHEN v IS NULL THEN NULL::DATE ELSE DATE '2024-01-01'+CAST(k AS INTEGER) END",
        "CASE WHEN v IS NULL THEN NULL::TIME ELSE CAST(TIMESTAMP '2024-01-01 23:30:00'+k*INTERVAL '1 hour' AS TIME) END",
        "CASE WHEN v IS NULL THEN NULL::TIMESTAMP ELSE TIMESTAMP '2024-01-31 12:00:00'+k*INTERVAL '1 day' END",
        "CASE WHEN v IS NULL THEN NULL::TIMESTAMPTZ ELSE TIMESTAMPTZ '2024-01-31 12:00:00+00'+k*INTERVAL '1 day' END"})
        cases.push_back({"SELECT k,count(*) OVER (PARTITION BY unused ORDER BY "+key+" DESC NULLS LAST RANGE BETWEEN INTERVAL '1 day' PRECEDING AND INTERVAL '1 day' FOLLOWING EXCLUDE CURRENT ROW) AS n FROM "+input,pair});
    cases.push_back({"SELECT k,count(*) OVER (PARTITION BY unused ORDER BY v RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS n,rank() OVER (PARTITION BY v ORDER BY k) AS r FROM "+input,Schema{{1,"k",{},true},{2,"n",{},true},{3,"r",{},true}},true,false,false,false,2});
    cases.push_back({"SELECT k,count(*) OVER (PARTITION BY unused ORDER BY v RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM "+input,pair,true,false,true});
    bool values_guard_checked=false,range_guard_checked=false;
    for(uint32_t number=0;number<cases.size();++number) {
        const auto &item=cases[number];auto fixed=source_files;if(item.empty)fixed.files.clear();
        auto plan=compile_automatic(item.sql,{fixed},item.schema);
        size_t window_count=0,hash_count=0;const PlanStage *window_stage=nullptr;
        for(const auto &stage:plan.stages)if(stage.native_fragment->window) {
            ++window_count;window_stage=&stage;
            const bool extended=stage.native_fragment->window_frames;
            const bool window_values=native_task_protocol(*stage.native_fragment)==19;
            const bool window_ranges=native_task_protocol(*stage.native_fragment)==20;
            require(stage.native_fragment->format_version==(window_ranges?13u:window_values?12u:extended?9u:8u) && native_task_protocol(*stage.native_fragment)==(window_ranges?20u:window_values?19u:extended?15u:14u),
                "window graph did not retain its required Task capability");
            if(stage.native_fragment->partitioning.scope==NativePartitionScope::HashWindow) {
                ++hash_count;require(stage.tasks.size()==5 && stage.native_fragment->sources.size()==1 &&
                    stage.native_fragment->partitioning.keys.size()==1,"window partition proof missing");
                for(const auto &task:stage.tasks)require(task.input_ports.size()==1 && task.input_ports[0].kind==PartitionReadKind::Shuffle,
                    "partitioned window did not read complete Shuffle buckets");
            } else require(stage.native_fragment->partitioning.scope==NativePartitionScope::Single && stage.tasks.size()==1,
                "unpartitioned window requires complete Single Task");
        }
        if(item.complete_region)std::cout<<"window case "<<number<<" windows="<<window_count<<" hash="<<hash_count<<"\n"<<describe_plan(plan);
        // A retained EXCEPT region owns its complete inputs in one Single
        // Task. If DuckDB removes the empty RHS, the surviving window may
        // instead retain its ordinary HashWindow proof. Both scopes above
        // still require their complete input domain and exact Task coverage.
        require(window_count>=item.windows && (item.complete_region || (item.hash?hash_count>=item.windows:hash_count==0)),
            "window complete partition boundary missing case "+std::to_string(number)+
            " windows="+std::to_string(window_count)+" hash="+std::to_string(hash_count)+"\n"+describe_plan(plan));
        for(const auto &file:source_files.files) {
            size_t reads=0;
            for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)reads+=input.file==file;
            require(reads==(item.empty?0u:item.sql.find(" l JOIN ")!=std::string::npos?2u:1u),"window fixed file domain changed case "+std::to_string(number));
        }
        if(number==0 || number==original_cases) {
            auto request=task(root,"old-window",window_stage->id,*window_stage->native_fragment,{},{});
            request.spec.inputs={{source_files.files[0],fs::file_size(source_files.files[0])}};
            request.spec.input_ports={{window_stage->native_fragment->sources[0].port,{0}}};
            NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-window-Worker");
            WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
                require(command==worker_rpc::inventory_command,"window dispatched to Task v13 Worker");
                return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" "+std::to_string(number==0?13:14)+" 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
            });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");bool rejected=false;
            try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){rejected=true;}
            require(rejected,"old Worker accepted native window");
        }
        if(!values_guard_checked)for(const auto &stage:plan.stages)if(native_task_protocol(*stage.native_fragment)==19) {
            auto request=task(root,"old-window-values",stage.id,*stage.native_fragment,{},{});
            request.spec.inputs={{source_files.files[0],fs::file_size(source_files.files[0])}};
            request.spec.input_ports={{stage.native_fragment->sources[0].port,{0}}};
            NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-window-values-Worker");
            WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
                require(command==worker_rpc::inventory_command,"window values dispatched to Task v18 Worker");
                return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 18 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
            });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");bool rejected=false;
            try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){rejected=true;}
            require(rejected,"Task v18 Worker accepted native window values");values_guard_checked=true;break;
        }
        if(!range_guard_checked)for(const auto &stage:plan.stages)if(native_task_protocol(*stage.native_fragment)==20) {
            auto request=task(root,"old-window-ranges",stage.id,*stage.native_fragment,{},{});
            request.spec.inputs={{source_files.files[0],fs::file_size(source_files.files[0])}};
            request.spec.input_ports={{stage.native_fragment->sources[0].port,{0}}};
            NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-window-ranges-Worker");
            WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
                require(command==worker_rpc::inventory_command,"bound RANGE dispatched to Task v19 Worker");
                return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 19 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
            });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");bool rejected=false;
            try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){rejected=true;}
            require(rejected,"Task v19 Worker accepted bound RANGE");range_guard_checked=true;break;
        }
        const auto window_stage_id=window_stage->id;
        plan=decode_plan(encode_plan(plan,"window"),"window");
        window_stage=&*std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &stage){return stage.id==window_stage_id;});
        std::atomic<bool> removed{false};SchedulingHooks hooks;uint32_t lost_stage=0;
        if(item.recovery) {
            const auto &read=window_stage->tasks[0].inputs.at(window_stage->tasks[0].input_ports[0].inputs[0]);
            lost_stage=read.producer->stage_id;const auto consumer=window_stage->id;
            hooks.reserve=[&,consumer](const SchedulingWorker &,const TaskIdentity &identity) {
                if(identity.stage_id==consumer && identity.attempt_id==0 && !removed.exchange(true)) {
                    const TaskIdentity producer{identity.query_id,lost_stage,0,0};bool erased=false;
                    for(const auto *worker:{&first,&second}) {
                        const auto path=worker->root/("session-"+worker->incarnation)/"tasks"/remote_task_key(producer)/"output"/
                            output_file_name(TaskOperation::LocalPlan,0,0);
                        if(fs::exists(path)){require(fs::remove(path),"failed to remove selected window input");erased=true;break;}
                    }
                    require(erased,"window input loss did not find selected producer");
                }
                return true;
            };
        }
        cspark::test::RegisteredCoordinator coordinator(root/("window-job-"+std::to_string(number)),{first.endpoint,second.endpoint},{},hooks);
        fs::path result;
        try{result=coordinator.execute(plan);}catch(const std::exception &error){throw std::runtime_error("window case "+std::to_string(number)+" ["+item.sql+"]: "+error.what());}
        auto expected=item.sql;const auto replacement=item.empty?"(SELECT * FROM "+scan+" WHERE false)":scan;
        for(size_t at=0;(at=expected.find(input,at))!=std::string::npos;at+=replacement.size())expected.replace(at,input.size(),replacement);
        if(item.ordered)require(ordered_rows(oracle,"SELECT * FROM read_parquet("+sql_string(result.string())+")")==ordered_rows(oracle,expected),
            "window ordered mismatch case "+std::to_string(number));
        else if(item.schema==statistics) {
            const auto actual=ordered_rows(oracle,"SELECT * FROM read_parquet("+sql_string(result.string())+") ORDER BY ALL NULLS FIRST");
            const auto reference=ordered_rows(oracle,"SELECT * FROM ("+expected+") q ORDER BY ALL NULLS FIRST");
            require(actual.size()==reference.size(),"window statistics row count mismatch");
            for(size_t row=0;row<actual.size();++row)for(size_t column=0;column<item.schema.size();++column) {
                require(actual[row][column].has_value()==reference[row][column].has_value(),"window statistics NULL mismatch");
                if(!actual[row][column])continue;
                if(!column)require(actual[row][column]==reference[row][column],"window statistics identity mismatch");
                else {const auto x=std::stod(*actual[row][column]),y=std::stod(*reference[row][column]);
                    require((std::isnan(x)&&std::isnan(y)) || x==y || std::abs(x-y)<=1e-10*(1+std::abs(y)),"window statistics numerical mismatch");}
            }
        }
        else require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+sql_string(result.string())+")) "
            "SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL "
            "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,"window bag mismatch case "+std::to_string(number));
        size_t tasks=0;for(const auto &stage:plan.stages)tasks+=stage.tasks.size();
        if(item.recovery) {
            size_t invalidated=0,repaired=0;bool failed=false;
            for(const auto &attempt:coordinator.attempts()) {
                if(attempt.identity.stage_id==lost_stage && attempt.identity.task_id==0) {
                    invalidated+=attempt.state=="invalidated";repaired+=attempt.state=="selected" && attempt.identity.attempt_id==1;
                    require(attempt.identity.attempt_id<=1,"window input repaired repeatedly");
                }
                failed=failed || (attempt.identity.stage_id==window_stage->id && attempt.state=="fetch_failed");
            }
            require(removed && invalidated==1 && repaired==1 && failed,"window input loss did not use existing lineage repair");
        } else require(coordinator.attempts().size()==tasks,"window Task domain duplicated or omitted");
    }
    require(values_guard_checked && range_guard_checked,"window values/RANGE capability fixture was optimized away");
    std::cout<<"PASS complete window partitions, ranking fractions, ROWS/RANGE/GROUPS exclusions, nested consumers and input repair\n";
}
// Aggregate kernels stay native; only complete groups may consume DISTINCT,
// FILTER or statistical calls without an explicit partial-state contract.
void advanced_aggregate_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    const Schema input{{1,"g",{},true},{2,"x",{TypeKind::Double},true},{3,"y",{TypeKind::Double},true},{4,"p",{TypeKind::Boolean},true}};
    NativeSourceFiles source_files{{1,"advanced-aggregate-source",input},{}};std::string scan="read_parquet([";
    for(uint32_t file=0;file<3;++file) {
        const auto path=root/("advanced-aggregate-"+std::to_string(file)+".parquet");
        oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,1::DOUBLE,3::DOUBLE,true::BOOLEAN),(1,2,5,false),(1,3,7,NULL),"
            "(2,NULL,9,true),(2,4,NULL,false),(NULL,5,11,true)) t(g,x,y,p)) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
        if(file)scan+=",";scan+=sql_string(path.string());source_files.files.push_back(path);
    }scan+="])";
    const std::string a="cspark_fragment_input_1()",b="cspark_fragment_input_2()";
    const Schema distinct{{1,"g",{},true},{2,"n",{},true},{3,"total",{},true},{4,"mean",{TypeKind::Double},true}},
        counts{{1,"g",{},true},{2,"n",{},true},{3,"total",{},true}},booleans{{1,"g",{},true},{2,"a",{TypeKind::Boolean},true},{3,"o",{TypeKind::Boolean},true}};
    Schema statistics{{1,"g",{},true}};
    for(const auto &name:{"sd_pop","sd_samp","v_pop","v_samp","c_pop","c_samp","corr","mean_x","mean_y"})
        statistics.push_back({uint32_t(statistics.size()+1),name,{TypeKind::Double},true});
    const std::string statistical="stddev_pop(x) AS sd_pop,stddev_samp(x) AS sd_samp,var_pop(x) AS v_pop,var_samp(x) AS v_samp,"
        "covar_pop(y,x) AS c_pop,covar_samp(y,x) AS c_samp,corr(y,x) AS corr,regr_avgx(y,x) AS mean_x,regr_avgy(y,x) AS mean_y";
    const std::string dedup="count(DISTINCT x) AS n,CAST(sum(DISTINCT x) AS BIGINT) AS total,avg(DISTINCT x) AS mean";
    struct Case {std::string sql;Schema output;bool empty=false,join=false,recovery=false;};
    auto global_statistics=statistics;global_statistics.erase(global_statistics.begin());
    auto global_distinct=distinct;global_distinct.erase(global_distinct.begin());
    std::vector<Case> cases{
        {"SELECT g,"+dedup+" FROM "+a+" GROUP BY g",distinct},
        {"SELECT "+dedup+" FROM "+a,global_distinct},
        {"SELECT g,"+statistical+" FROM "+a+" GROUP BY g",statistics},
        {"SELECT g,var_samp(DISTINCT x) AS v,covar_pop(DISTINCT y,x) AS c,corr(DISTINCT y,x) AS r,regr_avgx(DISTINCT y,x) AS mx FROM "+a+" GROUP BY g",
            Schema{{1,"g",{},true},{2,"v",{TypeKind::Double},true},{3,"c",{TypeKind::Double},true},{4,"r",{TypeKind::Double},true},{5,"mx",{TypeKind::Double},true}}},
        {"SELECT "+statistical+" FROM "+a,global_statistics},
        {"SELECT g,stddev_pop(x) FILTER (WHERE p) AS sd_pop,covar_pop(y,x) FILTER (WHERE p) AS c_pop FROM "+a+" GROUP BY g",
            Schema{{1,"g",{},true},{2,"sd_pop",{TypeKind::Double},true},{3,"c_pop",{TypeKind::Double},true}}},
        {"SELECT g,bool_and(p) AS a,bool_or(p) AS o FROM "+a+" GROUP BY g",booleans},
        {"SELECT g,count(*) FILTER (WHERE p) AS n,CAST(sum(x) FILTER (WHERE p) AS BIGINT) AS total FROM "+a+" GROUP BY g",counts},
        {"SELECT "+statistical+" FROM "+a,global_statistics,true},
        {"SELECT l.g,count(DISTINCT l.x) AS n,CAST(sum(DISTINCT l.x) AS BIGINT) AS total,avg(DISTINCT l.x) AS mean FROM "+a+" l JOIN "+b+" r ON l.g=r.g GROUP BY l.g",distinct,false,true},
        {"WITH q AS MATERIALIZED (SELECT g,"+dedup+" FROM "+a+" GROUP BY g) SELECT * FROM q",distinct},
        {"SELECT g,"+dedup+" FROM "+a+" GROUP BY g EXCEPT ALL SELECT g,"+dedup+" FROM "+b+" GROUP BY g HAVING count(*)>999999",distinct,false,true},
        {"SELECT g,"+dedup+" FROM "+a+" GROUP BY g ORDER BY mean DESC,g NULLS LAST LIMIT 2",distinct},
        {"SELECT g,"+dedup+" FROM "+a+" GROUP BY g",distinct,false,false,true},
        // PG GROUPING exposes INTEGER; DuckDB's native BIGINT bitmap is
        // explicitly cast here to exercise the public contract as well.
        {"SELECT g,CAST(grouping(g) AS INTEGER) AS mask,count(*) AS n FROM "+a+" GROUP BY ROLLUP(g)",
            Schema{{1,"g",{},true},{2,"mask",{TypeKind::Integer},false},{3,"n",{},true}},false,false,true},
        {"SELECT g,CAST(grouping(g) AS INTEGER) AS mask,count(*) AS n FROM "+a+" GROUP BY GROUPING SETS ((g),(g),(),())",
            Schema{{1,"g",{},true},{2,"mask",{TypeKind::Integer},false},{3,"n",{},true}}},
        {"SELECT g,CAST(grouping(g) AS INTEGER) AS mask,count(*) AS n FROM "+a+" GROUP BY ROLLUP(g)",
            Schema{{1,"g",{},true},{2,"mask",{TypeKind::Integer},false},{3,"n",{},true}},true},
        {"SELECT count(*) AS n,CAST(sum(x) AS BIGINT) AS total FROM "+a+" GROUP BY GROUPING SETS ((),())",Schema{{1,"n",{},true},{2,"total",{},true}}},
        {"SELECT count(*) AS n,CAST(sum(x) AS BIGINT) AS total FROM "+a+" GROUP BY GROUPING SETS ((),())",Schema{{1,"n",{},true},{2,"total",{},true}},true},
        {"SELECT count(*) AS n FROM "+a+" GROUP BY ()",Schema{{1,"n",{},true}},true},
        {"SELECT g,y,CAST(grouping(g,y) AS INTEGER) AS forward,CAST(grouping(y,g) AS INTEGER) AS reverse,count(*) AS n FROM "+a+" GROUP BY CUBE(g,y)",
            Schema{{1,"g",{},true},{2,"y",{TypeKind::Double},true},{3,"forward",{TypeKind::Integer},false},{4,"reverse",{TypeKind::Integer},false},{5,"n",{},true}}},
        {"SELECT g,CAST(grouping(g) AS INTEGER) AS mask,count(DISTINCT x) FILTER (WHERE p) AS n,CAST(sum(DISTINCT x) FILTER (WHERE p) AS BIGINT) AS total,stddev_pop(x) FILTER (WHERE p) AS spread FROM "+a+" GROUP BY ROLLUP(g) HAVING count(*)>0 ORDER BY mask,g NULLS LAST LIMIT 3",
            Schema{{1,"g",{},true},{2,"mask",{TypeKind::Integer},false},{3,"n",{},true},{4,"total",{},true},{5,"spread",{TypeKind::Double},true}}},
        {"WITH q AS MATERIALIZED (SELECT g,CAST(grouping(g) AS INTEGER) AS mask,count(*) AS n FROM "+a+" GROUP BY ROLLUP(g)) SELECT g,mask,n FROM q",
            Schema{{1,"g",{},true},{2,"mask",{TypeKind::Integer},false},{3,"n",{},true}}},
        {"SELECT g,CAST(grouping(g) AS INTEGER) AS mask,count(*) AS n FROM "+a+" GROUP BY g",
            Schema{{1,"g",{},true},{2,"mask",{TypeKind::Integer},false},{3,"n",{},true}}},
        {"SELECT g,CAST(grouping(g) AS INTEGER) AS mask,count(*) AS n FROM "+a+" GROUP BY ROLLUP(g) EXCEPT ALL SELECT g,CAST(grouping(g) AS INTEGER) AS mask,count(*) AS n FROM "+b+" GROUP BY ROLLUP(g) HAVING count(*)>999999",
            Schema{{1,"g",{},true},{2,"mask",{TypeKind::Integer},false},{3,"n",{},true}},false,true},
        {"SELECT g,CAST(grouping(g) AS INTEGER) AS mask,count(*) AS n,row_number() OVER (ORDER BY grouping(g),g NULLS LAST) AS pos FROM "+a+" GROUP BY ROLLUP(g)",
            Schema{{1,"g",{},true},{2,"mask",{TypeKind::Integer},false},{3,"n",{},true},{4,"pos",{},true}}},
        {"SELECT g,CAST(grouping(g) AS INTEGER) AS mask,count(*) AS n FROM "+a+" GROUP BY GROUPING SETS ((g))",
            Schema{{1,"g",{},true},{2,"mask",{TypeKind::Integer},false},{3,"n",{},true}}}
    };
    // Public multi-COUNT/REGR_COUNT are built as these native COUNT forms;
    // STRUCT is internal tuple identity, while every public count stays BIGINT.
    const Schema counted{{1,"g",{},true},{2,"n",{},false},{3,"paired",{},false},{4,"triples",{},false}},
        global_counted{{1,"n",{},false},{2,"paired",{},false},{3,"triples",{},false}};
    const std::string multi_count="count(*) FILTER (WHERE x IS NOT NULL AND y IS NOT NULL) AS n,"
        "count(DISTINCT struct_pack(a:=x,b:=y)) FILTER (WHERE x IS NOT NULL AND y IS NOT NULL) AS paired,"
        "count(DISTINCT struct_pack(a:=g,b:=x,c:=p)) FILTER (WHERE g IS NOT NULL AND x IS NOT NULL AND p IS NOT NULL) AS triples";
    cases.push_back({"SELECT g,"+multi_count+" FROM "+a+" GROUP BY g",counted,false,false,true});
    cases.push_back({"SELECT "+multi_count+" FROM "+a,global_counted});
    cases.push_back({"SELECT "+multi_count+" FROM "+a,global_counted,true});
    cases.push_back({"SELECT g,count(*) FILTER (WHERE p AND x IS NOT NULL AND y IS NOT NULL) AS n,count(*) FILTER (WHERE false AND x IS NOT NULL AND y IS NOT NULL) AS paired,count(*) FILTER (WHERE NULL::BOOLEAN AND g IS NOT NULL AND x IS NOT NULL AND p IS NOT NULL) AS triples FROM "+a+" GROUP BY g",counted});
    cases.push_back({"SELECT g,"+multi_count+" FROM "+a+" GROUP BY ROLLUP(g)",counted});
    cases.push_back({"WITH q AS MATERIALIZED (SELECT g,"+multi_count+" FROM "+a+" GROUP BY g) SELECT * FROM q",counted});
    cases.push_back({"SELECT g,"+multi_count+" FROM "+a+" GROUP BY g EXCEPT ALL SELECT g,"+multi_count+" FROM "+b+" GROUP BY g HAVING count(*)>999999",counted,false,true});
    cases.push_back({"SELECT g,"+multi_count+" FROM "+a+" GROUP BY g ORDER BY paired DESC,g NULLS LAST LIMIT 2",counted});
    cases.push_back({"SELECT l.g,count(*) FILTER (WHERE l.x IS NOT NULL AND r.y IS NOT NULL) AS n,count(DISTINCT struct_pack(a:=l.x,b:=r.y)) FILTER (WHERE l.x IS NOT NULL AND r.y IS NOT NULL) AS paired,count(DISTINCT struct_pack(a:=l.g,b:=r.x,c:=r.p)) FILTER (WHERE l.g IS NOT NULL AND r.x IS NOT NULL AND r.p IS NOT NULL) AS triples FROM "+a+" l JOIN "+b+" r ON l.g=r.g GROUP BY l.g",counted,false,true});
    const std::string count_frame="(PARTITION BY g ORDER BY x NULLS FIRST,y NULLS FIRST,p NULLS FIRST GROUPS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE GROUP)";
    cases.push_back({"SELECT g,count(*) FILTER (WHERE x IS NOT NULL AND y IS NOT NULL) OVER "+count_frame+" AS n,count(*) FILTER (WHERE p AND x IS NOT NULL AND y IS NOT NULL) OVER "+count_frame+" AS paired,count(*) FILTER (WHERE g IS NOT NULL AND x IS NOT NULL AND p IS NOT NULL) OVER "+count_frame+" AS triples FROM "+a,counted});
    cases.push_back({"SELECT g,count(*) FILTER (WHERE x IS NOT NULL AND y IS NOT NULL) OVER (PARTITION BY g ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS n,count(*) FILTER (WHERE p AND x IS NOT NULL AND y IS NOT NULL) OVER (PARTITION BY g) AS paired,count(*) FILTER (WHERE g IS NOT NULL AND x IS NOT NULL AND p IS NOT NULL) OVER (PARTITION BY g) AS triples FROM "+a,counted});
    for(uint32_t number=0;number<cases.size();++number) {
        const auto &item=cases[number];auto fixed=source_files;if(item.empty)fixed.files.clear();
        std::vector<NativeSourceFiles> inputs{fixed};if(item.join){auto rhs=source_files;rhs.source.port=2;rhs.source.identity="advanced-aggregate-rhs";inputs.push_back(rhs);}
        auto plan=compile_automatic(item.sql,inputs,item.output);
        // No nested tuple may become a public Task source/output field.
        for(const auto &stage:plan.stages) {
            for(const auto &source:stage.native_fragment->sources)validate_schema(source.schema);
            validate_schema(stage.native_fragment->output_schema);
            duckdb::DuckDB exchange_database(nullptr);duckdb::Connection exchange_connection(exchange_database);
            const auto restored=restore_native_task_plan(exchange_connection,*stage.native_fragment);
            require(native_intermediate_schema(restored.root->types).size()==stage.native_fragment->output_schema.size(),
                "internal COUNT tuple escaped the public Exchange schema");
        }
        // Check actual restored operators: optimizer rewrites may produce
        // ordinary groups with a valid Hash proof from grouping-set SQL.
        for(const auto &stage:plan.stages)if(stage.native_fragment) {
            duckdb::DuckDB inspected_database(nullptr);duckdb::Connection inspected(inspected_database);
            auto graph=restore_native_task_plan(inspected,*stage.native_fragment);
            std::function<void(duckdb::LogicalOperator &)> check_grouping=[&](duckdb::LogicalOperator &op) {
                if(op.type==duckdb::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
                    const auto &aggregate=op.Cast<duckdb::LogicalAggregate>();
                    bool complete=aggregate.grouping_sets.size()<=1;
                    if(!aggregate.grouping_sets.empty())complete&=aggregate.grouping_sets.front().size()==aggregate.groups.size();
                    if(!complete || !aggregate.grouping_functions.empty())
                        require(stage.native_fragment->partitioning.scope==NativePartitionScope::Single && stage.tasks.size()==1,
                            "grouping-set aggregate lost complete Single input domain");
                }
                for(auto &child:op.children)check_grouping(*child);
            };check_grouping(*graph.root);
        }
        // DuckDB can first lower DISTINCT into a complete deduplication region
        // and then leave an ordinary aggregate above it. Audit the actual
        // exported calls rather than banning all partial stages by SQL spelling.
        for(const auto &stage:plan.stages)if(stage.native_fragment->partitioning.scope==NativePartitionScope::PartialAggregate) {
            duckdb::DuckDB inspected_database(nullptr);duckdb::Connection inspected(inspected_database);
            auto graph=restore_native_task_plan(inspected,*stage.native_fragment);size_t exported=0;
            std::function<void(duckdb::LogicalOperator &)> check_partial=[&](duckdb::LogicalOperator &op) {
                if(op.type==duckdb::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
                    const auto &aggregate=op.Cast<duckdb::LogicalAggregate>();
                    require(aggregate.grouping_sets.size()<=1 && aggregate.grouping_functions.empty(),"unproved grouping sets in partial aggregate");
                    for(const auto &expression:aggregate.expressions) {
                        require(expression->GetExpressionClass()==duckdb::ExpressionClass::BOUND_AGGREGATE,"nonaggregate partial expression");
                        const auto &call=expression->Cast<duckdb::BoundAggregateExpression>();
                        const auto name=call.Function().GetName().GetIdentifierName();
                        require(!call.IsDistinct() && !call.GetFilter() && !call.GetOrderBys() &&
                            call.StateExportMode()==duckdb::AggregateStateExportMode::STATE_EXPORT && call.GetReturnType().IsAggregateState() &&
                            call.Function().HasGetStateTypeCallback() && call.Function().HasStateCombineCallback() &&
                            (name=="count" || name=="count_star" || name=="sum" || name=="min" || name=="max" || name=="avg"),
                            "partial aggregate retained unsupported DISTINCT/FILTER/function case "+std::to_string(number)+"\n"+describe_plan(plan));
                        ++exported;
                    }
                }
                for(auto &child:op.children)check_partial(*child);
            };
            check_partial(*graph.root);require(exported>0,"partial capability lacks exported aggregates");
        }
        for(const auto &file:source_files.files) {
            size_t reads=0;for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)reads+=input.file==file;
            require(reads==(item.empty?0u:1u)+(item.join?1u:0u),"advanced aggregate fixed source domain changed");
        }
        std::optional<ProducerPartition> lost;uint32_t consumer=0;
        if(item.recovery)for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
            if(input.producer && !lost){lost=input.producer;consumer=stage.id;}
        require(!item.recovery || lost.has_value(),"extended aggregate repair lacks producer");
        plan=decode_plan(encode_plan(plan,"advanced-aggregate"),"advanced-aggregate");std::atomic<bool> removed{false};SchedulingHooks hooks;
        if(lost)hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &identity) {
            if(identity.stage_id==consumer && identity.attempt_id==0 && !removed.exchange(true)) {
                const TaskIdentity producer{identity.query_id,lost->stage_id,lost->task_id,0};bool erased=false;
                for(const auto *worker:{&first,&second}) {
                    const auto path=worker->root/("session-"+worker->incarnation)/"tasks"/remote_task_key(producer)/"output"/
                        output_file_name(TaskOperation::LocalPlan,lost->port,lost->partition);
                    if(fs::exists(path)){require(fs::remove(path),"advanced aggregate producer removal failed");erased=true;break;}
                }require(erased,"advanced aggregate selected output not found");
            }return true;
        };
        cspark::test::RegisteredCoordinator coordinator(root/("advanced-aggregate-job-"+std::to_string(number)),{first.endpoint,second.endpoint},{},hooks);
        const auto result=coordinator.execute(plan);auto expected=item.sql;
        for(uint32_t port=1;port<=inputs.size();++port) {
            const auto name="cspark_fragment_input_"+std::to_string(port)+"()";
            const auto replacement=item.empty && port==1?"(SELECT * FROM "+scan+" WHERE false)":scan;
            for(size_t pos=0;(pos=expected.find(name,pos))!=std::string::npos;pos+=replacement.size())expected.replace(pos,name.size(),replacement);
        }
        const auto actual_rows=ordered_rows(oracle,"SELECT * FROM read_parquet("+sql_string(result.string())+") ORDER BY ALL NULLS FIRST");
        const auto expected_rows=ordered_rows(oracle,"SELECT * FROM ("+expected+") expected ORDER BY ALL NULLS FIRST");
        require(actual_rows.size()==expected_rows.size(),"advanced aggregate row count mismatch");
        for(size_t row=0;row<actual_rows.size();++row)for(size_t column=0;column<item.output.size();++column) {
            const auto &actual=actual_rows[row][column],&reference=expected_rows[row][column];
            require(actual.has_value()==reference.has_value(),"advanced aggregate NULL mismatch");
            if(!actual)continue;
            if(item.output[column].type.kind==TypeKind::Double) {
                const auto x=std::stod(*actual),y=std::stod(*reference);
                require((std::isnan(x) && std::isnan(y)) || x==y || std::abs(x-y)<=1e-10*(1+std::abs(y)),"advanced aggregate floating mismatch");
            }else require(*actual==*reference,"advanced aggregate exact value mismatch");
        }
        if(item.sql=="SELECT g,CAST(grouping(g) AS INTEGER) AS mask,count(*) AS n FROM "+a+" GROUP BY ROLLUP(g)" && !item.empty)
            require(scalar(oracle,"SELECT count(*) FROM read_parquet("+sql_string(result.string())+") WHERE g IS NULL AND ((mask=0 AND n=3) OR (mask=1 AND n=18))")==2,
                "GROUPING confused actual NULL group with synthetic grand total");
        if(item.sql=="SELECT "+multi_count+" FROM "+a && !item.empty)
            require(scalar(oracle,"SELECT count(*) FROM read_parquet("+sql_string(result.string())+") WHERE n=12 AND paired=4 AND triples=3")==1,
                "multi-COUNT lost NULL exclusion, duplicate tuple identity or input bag multiplicity");
        if(number==2)require(scalar(oracle,"SELECT count(*) FROM read_parquet("+sql_string(result.string())+") WHERE g=1 AND "
            "abs(v_pop-2.0/3)<1e-12 AND abs(v_samp-0.75)<1e-12 AND abs(c_pop-4.0/3)<1e-12 AND abs(c_samp-1.5)<1e-12 "
            "AND abs(corr-1)<1e-12 AND abs(mean_x-2)<1e-12 AND abs(mean_y-5)<1e-12")==1,
            "advanced statistics violated independent repeated linear-pair formulas");
        if(lost){size_t retried=0,invalidated=0;bool fetched=false;
            for(const auto &attempt:coordinator.attempts()) {
                if(attempt.identity.stage_id==lost->stage_id && attempt.identity.task_id==lost->task_id){retried+=attempt.identity.attempt_id==1 && attempt.state=="selected";invalidated+=attempt.state=="invalidated";}
                fetched|=attempt.identity.stage_id==consumer && attempt.state=="fetch_failed";
            }require(removed && retried==1 && invalidated==1 && fetched,"advanced aggregate selected-output repair failed");
        }
    }
    std::cout<<"PASS extended aggregate DISTINCT/FILTER/statistics and grouping sets, bitmap/NULL/duplicate/empty domains and selected-output repair\n";
}
void set_operation_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    std::vector<NativeSourceFiles> sources;std::vector<std::string> scans;
    for(uint32_t side=0;side<2;++side) {
        auto definition=source("set-operation-"+std::to_string(side));definition.port=side+1;
        NativeSourceFiles fixed{definition,{}};std::string scan="read_parquet([";
        for(uint32_t file=0;file<3;++file) {
            const auto path=root/("set-operation-"+std::to_string(side)+"-"+std::to_string(file)+".parquet");
            auto body="SELECT * FROM (VALUES (1::BIGINT,10::BIGINT,'same'::VARCHAR),(2,NULL,'null-value'),(NULL,7,NULL),(NULL,NULL,'both-null'),(1,"+
                std::to_string(side?12:11)+",'different-tuple'),("+std::to_string(10+side*10+file)+",9,'unique')) t(k,v,unused)";
            if(!side)body+=" UNION ALL SELECT 1::BIGINT,10::BIGINT,'same'::VARCHAR UNION ALL SELECT NULL::BIGINT,7::BIGINT,NULL::VARCHAR";
            oracle.query("COPY ("+body+") TO "+sql_string(path.string())+" (FORMAT PARQUET)");
            if(file)scan+=",";scan+=sql_string(path.string());fixed.files.push_back(path);
        }
        scans.push_back(scan+"])");sources.push_back(std::move(fixed));
    }
    const std::string a="cspark_fragment_input_1()",b="cspark_fragment_input_2()";
    const Schema pair{{1,"k",{},true},{2,"v",{},true}},key{{1,"k",{},true}},group{{1,"k",{},true},{2,"n",{},false}};
    struct Case {std::string sql;Schema output;bool left_empty=false,right_empty=false,ordered=false,objects=false,recovery=false;};
    std::vector<Case> cases;
    for(const auto &op:std::vector<std::string>{"INTERSECT","INTERSECT ALL","EXCEPT","EXCEPT ALL"}) {
        const auto sql="SELECT k,v FROM "+a+" "+op+" SELECT k,v FROM "+b;
        cases.push_back({sql,pair});cases.push_back({sql,pair,true});cases.push_back({sql,pair,false,true});cases.push_back({sql,pair,true,true});
    }
    cases.push_back({"SELECT k FROM "+a+" INTERSECT ALL SELECT k FROM "+b+" UNION ALL SELECT NULL::BIGINT",key});
    cases.push_back({"WITH x AS MATERIALIZED (SELECT k,v FROM "+a+") SELECT k,v FROM x EXCEPT ALL SELECT k,v FROM "+b,pair});
    cases.push_back({"SELECT u.k,count(*) AS n FROM (SELECT k,v FROM "+a+" EXCEPT ALL SELECT k,v FROM "+b+") u GROUP BY u.k",group});
    cases.push_back({"SELECT u.k,r.v FROM (SELECT k FROM "+a+" INTERSECT SELECT k FROM "+b+") u LEFT JOIN "+b+" r ON u.k=r.k",pair});
    cases.push_back({"SELECT k,v FROM "+a+" EXCEPT ALL SELECT k,v FROM "+b+" ORDER BY k NULLS LAST,v NULLS FIRST LIMIT 5 OFFSET 1",pair,false,false,true});
    cases.push_back({"SELECT k,v FROM "+a+" INTERSECT ALL SELECT k,v FROM "+b,pair,false,false,false,true});
    cases.push_back({"SELECT k,v FROM "+a+" EXCEPT ALL SELECT k,v FROM "+b,pair,false,false,false,false,true});
    bool audited=false;
    for(uint32_t number=0;number<cases.size();++number) {
        const auto &item=cases[number];auto fixed=sources;
        if(item.left_empty)fixed[0].files.clear();if(item.right_empty)fixed[1].files.clear();
        if(item.objects)for(auto &input:fixed){for(const auto &file:input.files)input.object_uris.push_back("file://"+file.string());input.files.clear();}
        auto plan=compile_automatic(item.sql,fixed,item.output);const PlanStage *set_stage=nullptr;
        for(const auto &stage:plan.stages)if(stage.native_fragment->set_operations) {
            set_stage=&stage;
            require(stage.native_fragment->format_version==11 && native_task_protocol(*stage.native_fragment)==18 &&
                stage.native_fragment->partitioning.scope==NativePartitionScope::Single && stage.tasks.size()==1,
                "set operation lost complete Task18 domain");
            for(const auto &port:stage.tasks[0].input_ports) {
                const bool direct=item.objects && port.kind==PartitionReadKind::Source &&
                    std::all_of(port.inputs.begin(),port.inputs.end(),[&](const auto index){
                        return stage.tasks[0].inputs.at(index).uri.rfind("file://",0)==0;
                    });
                require(port.kind==PartitionReadKind::Gather || direct,"set operation lost complete fixed input domain");
            }
        }
        require(set_stage,"set operation capability missing");
        for(uint32_t side=0;side<2;++side) {
            size_t reads=0;for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
                reads+=item.objects?!input.uri.empty() && std::find(fixed[side].object_uris.begin(),fixed[side].object_uris.end(),input.uri)!=fixed[side].object_uris.end():
                    !input.file.empty() && std::find(fixed[side].files.begin(),fixed[side].files.end(),input.file)!=fixed[side].files.end();
            const auto listed=fixed[side].files.size()+fixed[side].object_uris.size();
            // The outer Join separately consumes its rhs as well as the set
            // branch. This is a second relational use, not duplicate source
            // entries within a retained set region.
            const bool reused_rhs=side==1 && item.sql.find(" LEFT JOIN ")!=std::string::npos;
            require(reads==listed || (reused_rhs && reads==2*listed),"set operation source domain was duplicated or lost");
        }
        if(!audited) {
            auto incomplete=plan;auto &consumer=*std::find_if(incomplete.stages.begin(),incomplete.stages.end(),[&](const auto &stage){return stage.id==set_stage->id;});
            require(!consumer.tasks[0].inputs.empty(),"set coverage fixture lacks producers");
            consumer.tasks[0].inputs.pop_back();consumer.tasks[0].input_ports.back().inputs.pop_back();bool rejected=false;
            try{validate_plan(incomplete);}catch(const std::exception &){rejected=true;}require(rejected,"set operation accepted missing producer");
            auto request=empty_capability_request(root,"old-set-operations",set_stage->id,*set_stage->native_fragment);
            NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-set-worker");
            WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
                require(command==worker_rpc::inventory_command,"set operation dispatched to old Worker");
                return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 17 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
            });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");rejected=false;
            try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){rejected=true;}
            require(rejected,"Task17 Worker accepted set operation");audited=true;
        }
        std::optional<ProducerPartition> lost;uint32_t consumer_stage=0;
        if(item.recovery)for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
            if(input.producer && !lost){lost=input.producer;consumer_stage=stage.id;}
        require(!item.recovery || lost.has_value(),"set repair fixture missing producer");
        plan=decode_plan(encode_plan(plan,"set-operations"),"set-operations");std::atomic<bool> removed{false};SchedulingHooks hooks;
        if(lost)hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &identity) {
            if(identity.stage_id==consumer_stage && identity.attempt_id==0 && !removed.exchange(true)) {
                const TaskIdentity producer{identity.query_id,lost->stage_id,lost->task_id,0};bool erased=false;
                for(const auto *worker:{&first,&second}) {
                    const auto path=worker->root/("session-"+worker->incarnation)/"tasks"/remote_task_key(producer)/"output"/
                        output_file_name(TaskOperation::LocalPlan,lost->port,lost->partition);
                    if(fs::exists(path)){require(fs::remove(path),"set producer output removal failed");erased=true;break;}
                }
                require(erased,"selected set producer output not found");
            }return true;
        };
        cspark::test::RegisteredCoordinator coordinator(root/("set-operation-job-"+std::to_string(number)),{first.endpoint,second.endpoint},{},hooks);
        const auto result=coordinator.execute(plan);auto expected=item.sql;
        for(uint32_t side=0;side<2;++side) {
            const auto name="cspark_fragment_input_"+std::to_string(side+1)+"()";
            const auto replacement=(side?item.right_empty:item.left_empty)?"(SELECT * FROM "+scans[side]+" WHERE false)":scans[side];
            for(size_t pos=0;(pos=expected.find(name,pos))!=std::string::npos;pos+=replacement.size())expected.replace(pos,name.size(),replacement);
        }
        if(item.ordered)require(ordered_rows(oracle,"SELECT * FROM read_parquet("+sql_string(result.string())+")")==ordered_rows(oracle,expected),"set operation order mismatch");
        else require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+sql_string(result.string())+")) "
            "SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL "
            "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,"set operation bag mismatch case "+std::to_string(number));
        if(lost) {
            size_t repaired=0,invalidated=0;bool fetched=false;
            for(const auto &attempt:coordinator.attempts()) {
                if(attempt.identity.stage_id==lost->stage_id && attempt.identity.task_id==lost->task_id) {
                    repaired+=attempt.identity.attempt_id==1 && attempt.state=="selected";invalidated+=attempt.state=="invalidated";
                }
                fetched|=attempt.identity.stage_id==consumer_stage && attempt.state=="fetch_failed";
            }
            require(removed && repaired==1 && invalidated==1 && fetched,"set operation selected-output repair failed");
        }
    }
    std::cout<<"PASS INTERSECT/EXCEPT DISTINCT/ALL complete tuples, bag counts, empty/URI domains and selected-output repair\n";
}
// Existing exact file:// object identities exercise direct shared-source reads
// across real Worker processes. This is not an S3/HDFS service acceptance test.
void object_source_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    std::vector<NativeSourceFiles> inputs;
    std::vector<std::string> scans;
    for(uint32_t side=0;side<2;++side) {
        auto definition=source("object-source-"+std::to_string(side)+"@snapshot-11");definition.port=side+1;
        NativeSourceFiles fixed{definition,{},{}};std::vector<fs::path> paths;
        for(uint32_t part=0;part<2;++part) {
            const auto path=root/("object-"+std::to_string(side)+"-"+std::to_string(part)+".parquet");
            oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT,'same'::VARCHAR),(1,10,'same'),"
                "(2,NULL,'null-value'),(NULL,7,NULL),("+std::to_string(10+side*10+part)+",9,'unique')) t(k,v,unused)) TO "+
                sql_string(path.string())+" (FORMAT PARQUET)");
            paths.push_back(path);fixed.object_uris.push_back("file://"+path.string());
        }
        // URI inputs are a fixed bag, not a set: repeated object identities retain multiplicity.
        if(!side){paths.push_back(paths.front());fixed.object_uris.push_back(fixed.object_uris.front());}
        std::string scan="read_parquet([";
        for(size_t i=0;i<paths.size();++i){if(i)scan+=",";scan+=sql_string(paths[i].string());}
        scans.push_back(scan+"])");inputs.push_back(std::move(fixed));
    }
    const auto unlisted=root/"object-unlisted.parquet";
    oracle.query("COPY (SELECT 9999::BIGINT AS k,9999::BIGINT AS v,'unlisted'::VARCHAR AS unused) TO "+
        sql_string(unlisted.string())+" (FORMAT PARQUET)");
    const std::string lhs="cspark_fragment_input_1()",rhs="cspark_fragment_input_2()";
    const Schema pair{{1,"k",{},true},{2,"v",{},true}},joined{{1,"k",{},true},{2,"v",{},true},{3,"rv",{},true}},
        count{{1,"n",{},false}};
    struct Case {std::string sql;Schema schema;uint32_t sources=1;bool empty=false,recovery=false;};
    const std::vector<Case> cases{
        {"SELECT k,v FROM "+lhs+" WHERE v IS NULL OR k IS NULL OR k<10",pair},
        {"SELECT k,CAST(sum(v) AS BIGINT) AS v FROM "+lhs+" GROUP BY k",pair},
        {"SELECT a.k,a.v,b.v AS rv FROM "+lhs+" a LEFT JOIN "+rhs+" b ON a.k=b.k",joined,2},
        {"SELECT a.k,a.v,b.v AS rv FROM "+lhs+" a FULL JOIN "+rhs+" b ON a.k<b.k",joined,2},
        {"SELECT a.k,count(*) AS v FROM "+lhs+" a JOIN "+rhs+" b ON a.k=b.k GROUP BY a.k",pair,2},
        {"SELECT count(*) AS n FROM "+lhs,count},
        {"SELECT k,v FROM "+lhs,pair,1,true},
        {"SELECT a.k,a.v,b.v AS rv FROM "+lhs+" a JOIN "+rhs+" b ON a.k=b.k",joined,2,false,true}};
    bool audited=false;
    for(uint32_t number=0;number<cases.size();++number) {
        const auto &item=cases[number];auto fixed=inputs;fixed.resize(item.sources);
        if(item.empty)fixed[0].object_uris.clear();
        auto plan=compile_automatic(item.sql,fixed,item.schema);
        std::map<std::string,size_t> expected_uris,actual_uris;
        for(const auto &input:fixed)for(const auto &uri:input.object_uris)++expected_uris[uri];
        for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs) {
            require(input.file.empty(),"object source became a coordinator file input");
            if(input.uri.empty())continue;
            ++actual_uris[input.uri];
            require(stage.native_fragment.has_value(),"object leaf lost its native source contract");
            const auto index=static_cast<uint32_t>(&input-task.inputs.data());
            const auto port=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &port) {
                return std::find(port.inputs.begin(),port.inputs.end(),index)!=port.inputs.end();
            });
            require(port!=task.input_ports.end() && port->kind==PartitionReadKind::Source,"object leaf lost its fixed source read");
            const auto source=std::find_if(stage.native_fragment->sources.begin(),stage.native_fragment->sources.end(),
                [&](const auto &source){return source.port==port->port;});
            require(source!=stage.native_fragment->sources.end(),"object leaf source port missing");
            const auto &definition=*source;
            require(std::any_of(fixed.begin(),fixed.end(),[&](const auto &source) {
                return source.source.port==definition.port && source.source.identity==definition.identity && source.source.schema==definition.schema;
            }),"object source identity/Schema changed");
            require(stage.native_fragment->payload.find(input.uri)==std::string::npos,
                "physical object location leaked into native computation payload");
        }
        require(actual_uris==expected_uris,"fixed object URI bag was refreshed, omitted or deduplicated");
        if(!audited) {
            const auto &stage=plan.stages.front();const auto &task=stage.tasks.front();
            RemoteTask request;request.spec=plan_task_spec(plan,stage,task,{"object-source-audit",stage.id,task.id,0},root/"object-audit-output");
            request.files.resize(request.spec.inputs.size());
            require(request.spec.inputs.size()==1 && !request.spec.inputs[0].uri.empty(),"object audit requires one direct URI");
            const auto wire=encode_remote_task(request);
            require(decode_remote_task(wire).spec.inputs[0].uri==request.spec.inputs[0].uri,"remote object URI identity was lost");
            NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"object-old-worker");
            WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
                require(command==worker_rpc::inventory_command,"URI task reached old Worker execution");
                return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 16 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
            });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");bool refused=false;
            try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){refused=true;}
            require(refused,"Task16 Worker accepted native object source task");
            NetworkClient client(first.endpoint);client.submit(first.incarnation,request);success(first,request);
            const auto folder=first.root/("session-"+first.incarnation)/"tasks"/remote_task_key(request.spec.identity);
            const auto executed=read_task_spec(folder/"execution.task");
            require(executed.inputs[0].uri==request.spec.inputs[0].uri && executed.inputs[0].path.empty(),
                "object source was replaced with a staged local file");
            require(!fs::exists(folder/"inputs") || fs::is_empty(folder/"inputs"),"object source passed through transfer staging");
            auto missing=request;missing.spec.identity.task_id=99;missing.spec.inputs[0].uri+=".missing";
            missing.spec.output_directory=root/"missing-object-output";
            client.submit(first.incarnation,missing);const auto failed=await(first,missing.spec.identity);
            require(failed.state=="failed" && !failed.result && failed.detail.find("shared local input missing")!=std::string::npos,
                "missing fixed object published an output or hid its error");
            require(client.close_query(first.incarnation,request.spec.identity.query_id),"object audit did not drain");audited=true;
        }
        std::optional<ProducerPartition> lost;uint32_t consumer=0;
        if(item.recovery)for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
            if(input.producer && !lost){lost=input.producer;consumer=stage.id;}
        require(!item.recovery || lost.has_value(),"object recovery case has no Exchange producer");
        plan=decode_plan(encode_plan(plan,"object-sources"),"object-sources");
        std::atomic<bool> removed{false};SchedulingHooks hooks;
        if(lost)hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &identity) {
            if(identity.stage_id==consumer && identity.attempt_id==0 && !removed.exchange(true)) {
                const TaskIdentity producer{identity.query_id,lost->stage_id,lost->task_id,0};bool erased=false;
                for(const auto *worker:{&first,&second}) {
                    const auto path=worker->root/("session-"+worker->incarnation)/"tasks"/remote_task_key(producer)/"output"/
                        output_file_name(TaskOperation::LocalPlan,lost->port,lost->partition);
                    if(fs::exists(path)){require(fs::remove(path),"failed to remove object producer output");erased=true;break;}
                }
                require(erased,"selected object producer output not found");
            }
            return true;
        };
        cspark::test::RegisteredCoordinator coordinator(root/("object-job-"+std::to_string(number)),{first.endpoint,second.endpoint},{},hooks);
        const auto result=coordinator.execute(plan);auto expected=item.sql;
        for(uint32_t side=0;side<item.sources;++side) {
            const auto name="cspark_fragment_input_"+std::to_string(side+1)+"()";
            const auto replacement=item.empty?"(SELECT * FROM "+scans[side]+" WHERE false)":scans[side];
            for(size_t at=0;(at=expected.find(name,at))!=std::string::npos;at+=replacement.size())expected.replace(at,name.size(),replacement);
        }
        require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+sql_string(result.string())+")) "
            "SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL "
            "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,"native object source bag mismatch case "+std::to_string(number));
        if(lost) {
            size_t repaired=0,invalidated=0;bool fetched=false;
            for(const auto &attempt:coordinator.attempts()) {
                if(attempt.identity.stage_id==lost->stage_id && attempt.identity.task_id==lost->task_id) {
                    repaired+=attempt.identity.attempt_id==1 && attempt.state=="selected";invalidated+=attempt.state=="invalidated";
                    require(attempt.identity.attempt_id<=1,"fixed object producer repaired repeatedly");
                }
                fetched=fetched || (attempt.identity.stage_id==consumer && attempt.state=="fetch_failed");
            }
            require(removed && repaired==1 && invalidated==1 && fetched,"object source did not use selected-output repair");
        }
        require(fs::is_regular_file(unlisted),"object execution changed unrelated source file");
    }
    std::cout<<"PASS fixed shared object URI bags, direct Worker reads, typed empty, missing-object failure and selected-output repair\n";
}
void values_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    const Schema output{{1,"k",{},true},{2,"n",{TypeKind::Decimal,12,3},true}};
    bool feature=false;
    for(uint32_t number=0;number<3;++number) {
        auto sql=std::string("SELECT * FROM (VALUES (1::BIGINT,1.500::DECIMAL(12,3)),(NULL,0.125),(1,1.500)) v(k,n)");
        if(number==1)sql+=" WHERE false";
        if(number==2)sql="WITH q AS ("+sql+") SELECT k,n FROM (SELECT k,n FROM q) nested";
        NativeQuery owned;owned.format_version=3;owned.native_query=true;owned.native_query_version=18;owned.native_root=1;owned.relational=LogicalPlan{};
        NativeQueryInput literal;literal.kind=NativeQueryInputKind::Values;literal.alias="s1";literal.schema=output;
        literal.rows={{integer_expression(1),cast_expression(decimal_expression("1.500"),{TypeKind::Decimal,12,3})},
            {null_expression({}),cast_expression(decimal_expression("0.125"),{TypeKind::Decimal,12,3})},
            {integer_expression(1),cast_expression(decimal_expression("1.500"),{TypeKind::Decimal,12,3})}};
        NativeQueryBlock block;block.inputs={literal};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;block.output_schema=output;
        block.projections={{"k",bind_column(1,"s1",output,"k")},{"n",bind_column(1,"s1",output,"n")}};
        if(number==1)block.filter=comparison_expression("=",integer_expression(0),integer_expression(1));
        owned.native_blocks={block};owned.relational->output_schema=output;
        if(number==2){auto outer=block;outer.inputs={{0,1,"s1",output}};owned.native_blocks.push_back(outer);owned.native_root=2;}
        auto plan=compile_native_query(owned,{},5);
        for(const auto &stage:plan.stages)if(stage.native_fragment->values && !feature) {
            feature=true;
            require(stage.native_fragment->format_version==14 && native_task_protocol(*stage.native_fragment)==21,"VALUES capability mismatch");
            auto request=task(root,"old-values",stage.id,*stage.native_fragment,{},{});request.spec.input_ports.clear();
            NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-values-Worker");
            WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
                require(command==worker_rpc::inventory_command,"VALUES dispatched to Task20 Worker");
                return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 20 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
            });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");bool rejected=false;
            try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){rejected=true;}
            require(rejected,"Task20 Worker accepted VALUES");
        }
        for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)require(task.inputs.empty(),"source-free VALUES acquired file input");
        cspark::test::RegisteredCoordinator coordinator(root/("values-job-"+std::to_string(number)),{first.endpoint,second.endpoint});
        const auto result=coordinator.execute(decode_plan(encode_plan(plan,"values"),"values"));
        require(scalar(oracle,"WITH expected AS ("+sql+"), actual AS (SELECT * FROM read_parquet("+sql_string(result.string())+")) SELECT count(*) FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) d")==0,"VALUES Worker bag/type mismatch");
    }
    require(feature,"VALUES execution capability fixture was optimized away");
}
void native_table_outputs(const fs::path &root,const Worker &worker,DuckDBExecutor &oracle) {
    const Schema computed{{1,"computed",{},true}},target{{107,"target_value",{},true}};
    for(uint32_t i=0;i<3;++i) {
        auto sql=std::string("SELECT * FROM (VALUES (7::BIGINT),(7),(NULL)) v(computed)");
        if(i==1)sql+=" WHERE false";
        auto fragment=compile(sql,{},computed);
        auto request=task(root,"native-table-"+std::to_string(i),1,fragment,{},{});
        request.spec.input_ports.clear();request.spec.table_output=TableOutput{0,target};
        if(i==2)request.spec.table_output->schema[0].nullable=false;
        require(required_task_protocol(request.spec)==23,"native table output capability missing");
        if(i==0) {
            NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-table-Worker");
            WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
                require(command==worker_rpc::inventory_command,"native table output dispatched to Task22 Worker");
                return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 22 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
            });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");bool rejected=false;
            try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){rejected=true;}
            require(rejected,"Task22 Worker accepted native table output");
        }
        NetworkClient(worker.endpoint).submit(worker.incarnation,request);
        if(i==2) {
            const auto status=await(worker,request.spec.identity);
            require(status.state=="failed" && !status.result,"native target NOT NULL accepted NULL");
            continue;
        }
        const auto result=success(worker,request);require(result.table_output,"native table manifest lost intent");
        const auto downloaded=root/("native-table-"+std::to_string(i)+".parquet");
        NetworkClient client(worker.endpoint);
        const auto hashes=client.output_hashes(worker.incarnation,result);
        require(hashes.size()==1,"native table output hash coverage mismatch");
        client.download(key(result),result.outputs[0].bytes,downloaded);
        const auto digest=fingerprint_local_file(downloaded);
        require(digest.bytes==result.outputs[0].bytes && digest.sha256==hashes[0],"native table output download digest mismatch");
        const auto path=sql_string(downloaded.string());
        require(scalar(oracle,"SELECT count(*) FROM read_parquet("+path+")")== (i==1?0:3),"native table output bag/empty mismatch");
        require(scalar(oracle,"SELECT count(*) FROM parquet_schema("+path+") WHERE name='target_value' AND field_id=107")==1,
            "native table output target name/field ID lost");
        if(i==0)require(scalar(oracle,"SELECT count(*) FROM read_parquet("+path+") WHERE target_value=7")==2,
            "native table duplicate rows lost");
    }
}
void range_sort_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    const std::vector<std::string> bags{
        "SELECT * FROM (VALUES ((-9223372036854775808)::BIGINT,'min'::VARCHAR),(-2,'negative'),(0,'zero'),(2,'two'),(9223372036854775807,'max'),(NULL,'null')) t(k,v)",
        "SELECT * FROM (VALUES ('-inf'::DOUBLE,'negative'::VARCHAR),(-1,'finite'),(0,'zero'),('inf','positive'),('nan','nan'),(NULL,'null')) t(k,v)",
        "SELECT * FROM (VALUES ('shared-prefix-123456789-a'::VARCHAR,'one'::VARCHAR),('shared-prefix-123456789-b','two'),('z','last'),('', 'empty'),(NULL,'null')) t(k,v)",
        "SELECT * FROM (VALUES (1.000::DECIMAL(38,3),'one'::VARCHAR),(1.001,'near'),(99999999999999999999999999999999.999,'large'),(NULL,'null')) t(k,v)",
        "SELECT * FROM (VALUES (NULL::BIGINT,'a'::VARCHAR),(NULL,'b')) t(k,v)",
        "SELECT * FROM (VALUES (7::BIGINT,'a'::VARCHAR),(7,'b')) t(k,v)",
        "SELECT NULL::BIGINT k,'empty'::VARCHAR v WHERE false",
        "SELECT * FROM (VALUES ('00000000-0000-0000-0000-000000000000'::UUID,'zero'::VARCHAR),('7fffffff-ffff-ffff-ffff-ffffffffffff'::UUID,'low-half'),('80000000-0000-0000-0000-000000000000'::UUID,'high-half'),('ffffffff-ffff-ffff-ffff-ffffffffffff'::UUID,'max'),(NULL,'null')) t(k,v)",
        "SELECT * FROM (VALUES (unhex(''),'empty'::VARCHAR),(unhex('00'),'nul'),(unhex('0000'),'two-nul'),(unhex('00ff'),'nul-high'),(unhex('7f'),'low-half'),(unhex('80'),'high-half'),(unhex('ff'),'max-byte'),(NULL,'null')) t(k,v)",
        "SELECT * FROM (VALUES (DATE '0001-01-01','early'::VARCHAR),(DATE '1970-01-01','epoch'),(DATE '9999-12-31','late'),(NULL,'null')) t(k,v)",
        "SELECT * FROM (VALUES (TIME '00:00:00','start'::VARCHAR),(TIME '12:00:00','noon'),(TIME '23:59:59.999999','last-micro'),(NULL,'null')) t(k,v)",
        "SELECT * FROM (VALUES (TIMESTAMP '0001-01-01 00:00:00','early'::VARCHAR),(TIMESTAMP '1970-01-01 00:00:00','epoch'),(TIMESTAMP '9999-12-31 23:59:59.999999','late'),(NULL,'null')) t(k,v)",
        "SELECT * FROM (VALUES ('0001-01-01 00:00:00+00'::TIMESTAMPTZ,'early'::VARCHAR),('2024-01-01 01:00:00+01'::TIMESTAMPTZ,'same-instant-offset'),('2024-01-01 00:00:00+00'::TIMESTAMPTZ,'same-instant-utc'),('9999-12-31 23:59:59.999999+00'::TIMESTAMPTZ,'late'),(NULL,'null')) t(k,v)",
        "SELECT * FROM (VALUES (false,'false'::VARCHAR),(true,'true'),(NULL,'null')) t(k,v)",
        "SELECT * FROM (VALUES ('0'::UBIGINT,'zero'::VARCHAR),('9223372036854775807'::UBIGINT,'signed-max'),('9223372036854775808'::UBIGINT,'above-signed-max'),('18446744073709551614'::UBIGINT,'near-max'),('18446744073709551615'::UBIGINT,'max'),(NULL,'null')) t(k,v)"
    };
    size_t number=0;bool old_checked=false;
    for(size_t bag=0;bag<bags.size();++bag){
        const auto a=root/("range-input-"+std::to_string(bag)+"-a.parquet"),b=root/("range-input-"+std::to_string(bag)+"-b.parquet");
        for(const auto &file:{a,b})oracle.query("COPY ("+bags[bag]+") TO "+sql_string(file.string())+" (FORMAT PARQUET)");
        const TableCatalog fixed{{"range_input",discover_parquet_table({a,b,a})}};
        for(bool descending:{false,true})for(bool nulls_first:{false,true}){
            const auto order=" ORDER BY k "+std::string(descending?"DESC":"ASC")+" NULLS "+(nulls_first?"FIRST":"LAST")+",v DESC NULLS LAST";
            auto plan=compile_native_sql("SELECT v AS label,k AS original_key FROM range_input"+order,fixed,3);
            require(plan.stages.size()==4 && plan.stages.back().native_fragment->range && plan.stages.back().native_fragment->range->role==NativeRangeRole::Sort && plan.stages.back().tasks.size()==3,"native RangeSort lost terminal bucket task layout");
            for(const auto &stage:plan.stages)if(stage.native_fragment->range)require(native_task_protocol(*stage.native_fragment)==28,"Range stage capability was downgraded");
            plan=decode_plan(encode_plan(plan,"range-sort"),"range-sort");
            const auto route_stage=plan.stages[2].id,sort_stage=plan.result_stage;
            if(!old_checked){
                auto request=empty_capability_request(root,"old-range",sort_stage,*plan.stages.back().native_fragment);
                NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-range-worker");WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &){require(command==worker_rpc::inventory_command,"Range request reached old Task27 Worker");return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 27 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};});old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");bool refused=false;try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){refused=true;}require(refused,"Task27 Worker accepted native range contract");old_checked=true;
            }
            const bool recovery=bag==0 && !descending && nulls_first;std::atomic<bool> removed{false};SchedulingHooks hooks;
            if(recovery)hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &identity){if(identity.stage_id==sort_stage && identity.attempt_id==0 && !removed.exchange(true)){const TaskIdentity producer{identity.query_id,route_stage,0,0};bool erased=false;for(const auto *worker:{&first,&second}){const auto path=worker->root/("session-"+worker->incarnation)/"tasks"/remote_task_key(producer)/"output"/output_file_name(TaskOperation::LocalPlan,0,0);if(fs::exists(path)){require(fs::remove(path),"failed to remove selected Range route bucket");erased=true;break;}}require(erased,"Range repair fixture could not locate selected bucket");}return true;};
            NetworkOptions options;options.aqe_enabled=false;
            cspark::test::RegisteredCoordinator coordinator(root/("range-sort-"+std::to_string(number++)),{first.endpoint,second.endpoint},options,hooks);
            const auto output=coordinator.execute(plan);
            const auto expected="SELECT v AS label,k AS original_key FROM read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])"+order;
            require(ordered_rows(oracle,"SELECT * FROM read_parquet("+sql_string(output.string())+")")==ordered_rows(oracle,expected),"Range sort changed full global row order case "+std::to_string(number));
            if(bag==0 && !descending && !nulls_first){
                auto writing=plan;const auto original=encode_native_task_fragment(*writing.stages.back().native_fragment);
                const Schema target{{501,"target_label",{TypeKind::Varchar},true},{907,"target_key",{},true}};
                plan_table_output(writing,target);
                require(encode_native_task_fragment(*writing.stages.back().native_fragment)==original,"Range table handoff rewrote the actual computation schema/payload");
                for(const auto &task:writing.stages.back().tasks){const auto spec=plan_task_spec(writing,writing.stages.back(),task,{"range-table",writing.result_stage,task.id,0},root/"range-table-spec");require(required_task_protocol(spec)==28 && spec.table_output && spec.table_output->schema==target,"Range table intent lost Task28 or target field mapping");}
                cspark::test::RegisteredCoordinator table(root/"range-table-output",{first.endpoint,second.endpoint},options);
                const auto candidates=table.execute_table(writing);require(candidates.size()==writing.stages.back().tasks.size(),"Range table handoff lost selected bucket tasks");
                std::string files="[";uint64_t rows=0;
                for(const auto &candidate:candidates){require(candidate.table_output && candidate.operation==TaskOperation::LocalPlan && candidate.outputs.size()==1,"Range table handoff lost single-file native table purpose");const auto &file=candidate.outputs[0];rows+=file.rows;if(files.size()>1)files+=',';files+=sql_string(file.path.string());require(scalar(oracle,"SELECT count(*) FROM parquet_schema("+sql_string(file.path.string())+") WHERE (name='target_label' AND field_id=501) OR (name='target_key' AND field_id=907)")==2,"Range candidate Parquet lost target names/field IDs");}
                files+=']';require(rows==18,"Range table candidates lost NULL or duplicate rows");
                const auto actual="SELECT target_label AS label,target_key AS original_key FROM read_parquet("+files+")";
                require(scalar(oracle,"WITH e AS ("+expected+"),a AS ("+actual+") SELECT count(*) FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)) d")==0,"Range table candidates changed complete NULL/duplicate bag");
            }
            if(recovery){size_t invalidated=0,repaired=0;bool fetched=false;for(const auto &attempt:coordinator.attempts()){if(attempt.identity.stage_id==route_stage && attempt.identity.task_id==0){invalidated+=attempt.state=="invalidated";repaired+=attempt.state=="selected" && attempt.identity.attempt_id==1;require(attempt.identity.attempt_id<=1,"Range route repaired repeatedly");}fetched=fetched || (attempt.identity.stage_id==sort_stage && attempt.state=="fetch_failed");}require(removed && invalidated==1 && repaired==1 && fetched,"Range bucket loss bypassed selected lineage repair");}
        }
    }
    std::cout<<"PASS native RangeSort global sequence, min/max boundaries, codec/capability and selected bucket repair\n";
}
void auto_join_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    const auto small_left=root/"auto-small-left.parquet",large_left=root/"auto-large-left.parquet";
    const auto small_right=root/"auto-small-right.parquet",large_right=root/"auto-large-right.parquet",empty_right=root/"auto-empty-right.parquet";
    const auto left_rows="SELECT * FROM (VALUES (1::BIGINT,'one'::VARCHAR),(1,'one'),(2,'two'),(NULL,'null')) t(k,label)";
    const auto right_rows="SELECT * FROM (VALUES (1::BIGINT,7::INTEGER,1.25::DOUBLE),(1,7,1.25),(NULL,8,2.5)) t(k,n,amount)";
    oracle.query("COPY ("+std::string(left_rows)+") TO "+sql_string(small_left.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT (i%3)::BIGINT k,md5(i::VARCHAR) label FROM range(1000) t(i)) TO "+sql_string(large_left.string())+" (FORMAT PARQUET)");
    oracle.query("COPY ("+std::string(right_rows)+") TO "+sql_string(small_right.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT (i%3)::BIGINT k,i::INTEGER n,i::DOUBLE amount FROM range(1000) t(i)) TO "+sql_string(large_right.string())+" (FORMAT PARQUET)");
    oracle.query("COPY ("+std::string(right_rows)+" WHERE false) TO "+sql_string(empty_right.string())+" (FORMAT PARQUET)");
    struct Scenario {fs::path left,right;JoinStrategy strategy;bool known;};
    const std::vector<Scenario> scenarios{{small_left,large_right,JoinStrategy::Auto,true},
        {large_left,small_right,JoinStrategy::Auto,true},{small_left,small_right,JoinStrategy::Auto,true},
        {small_left,small_right,JoinStrategy::Auto,false},{small_left,large_right,JoinStrategy::Shuffle,true},
        {small_left,large_right,JoinStrategy::BroadcastRight,true},{small_left,empty_right,JoinStrategy::Auto,true}};
    for(size_t index=0;index<scenarios.size();++index) {
        const auto &scenario=scenarios[index];
        auto left=discover_parquet_table({scenario.left,scenario.left}),right=discover_parquet_table({scenario.right});
        require(left.statistics && right.statistics,"Auto fixture did not collect real fixed footer statistics");
        if(!scenario.known){left.statistics.reset();right.statistics.reset();}
        const TableCatalog fixed{{"auto_left",left},{"auto_right",right}};
        std::optional<NativeJoinDecision> selected_policy;
        NativePlanningOptions options;options.join_strategy=scenario.strategy;
        options.join_selector=[&](const NativeJoinFacts &facts){auto result=select_native_join_build(facts);if(result)selected_policy=result;return result;};
        const auto sql="SELECT l.label,l.k,r.amount,r.n FROM auto_left l INNER JOIN auto_right r ON l.k=r.k";
        const auto plan=compile_native_sql(sql,fixed,3,options);const auto &consumer=plan.stages.back();
        require(bool(consumer.native_fragment),"Auto fixture missing native consumer");
        const bool broadcast=scenario.known && scenario.strategy!=JoinStrategy::Shuffle;
        if(broadcast) {
            const auto &fragment=*consumer.native_fragment;
            require(fragment.partitioning.scope==NativePartitionScope::BroadcastJoin && fragment.partitioning.broadcast &&
                native_task_protocol(fragment)==26,"fixed statistics did not produce existing scope8/Task26");
            const bool left_build=scenario.strategy==JoinStrategy::Auto && selected_policy && selected_policy->build_port==1;
            if(index==0)require(left_build,"small original left source was not selected for Auto build");
            if(index==1)require(!left_build && selected_policy,"small original right source was not selected for Auto build");
            const auto expected_build=left_build?scenario.left:scenario.right;
            const auto roles=*fragment.partitioning.broadcast;
            for(const auto &task:consumer.tasks) {
                const auto read=std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &port){return port.port==roles.build_port;});
                require(read!=task.input_ports.end() && read->kind==PartitionReadKind::Broadcast,"Auto build port lost complete Broadcast read");
                for(const auto index:read->inputs) {
                    const auto producer=task.inputs.at(index).producer;require(bool(producer),"Auto Broadcast input lacks producer");
                    const auto stage=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &value){return value.id==producer->stage_id;});
                    require(stage!=plan.stages.end(),"Auto build producer stage missing");
                    bool actual_source=false;
                    for(const auto &producer_task:stage->tasks)for(const auto &input:producer_task.inputs)if(!input.file.empty()) {
                        require(input.file==fs::absolute(expected_build).lexically_normal(),"Auto broadcast changed chosen fixed source identity");actual_source=true;
                    }
                    require(actual_source,"Auto build producer did not retain its fixed file source");
                }
            }
            auto forged=fragment;std::swap(forged.partitioning.broadcast->probe_port,forged.partitioning.broadcast->build_port);
            duckdb::DuckDB verification_database(nullptr);duckdb::Connection verification(verification_database);
            rejects([&]{(void)restore_native_task_plan(verification,forged);});
        } else require(consumer.native_fragment->partitioning.scope==NativePartitionScope::HashJoin && !selected_policy,
            "unknown statistics/forced Shuffle selected Auto Broadcast");
        NetworkOptions network;network.aqe_enabled=false;
        cspark::test::RegisteredCoordinator coordinator(root/("auto-join-"+std::to_string(index)),{first.endpoint,second.endpoint},network);
        const auto output=coordinator.execute(plan);
        const auto expected="SELECT l.label,l.k,r.amount,r.n FROM read_parquet(["+sql_string(scenario.left.string())+","+sql_string(scenario.left.string())+"]) l INNER JOIN read_parquet("+sql_string(scenario.right.string())+") r ON l.k=r.k";
        require(scalar(oracle,"WITH e AS ("+expected+"),a AS (SELECT * FROM read_parquet("+sql_string(output.string())+")) SELECT count(*) FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)) d")==0,
            "Auto child normalization changed asymmetric output/NULL/duplicate/empty bag");
    }
    const auto computed_left=root/"computed-key-left.parquet",computed_right=root/"computed-key-right.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES ('MiXeD'::VARCHAR,1::BIGINT),('mixed',2),(NULL,3),('alone',4)) t(k,n)) TO "+sql_string(computed_left.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES ('MIXED'::VARCHAR,1.25::DOUBLE),('mixed',2.5),(NULL,3.75),('other',5)) t(k,x)) TO "+sql_string(computed_right.string())+" (FORMAT PARQUET)");
    const TableCatalog computed{{"computed_left",discover_parquet_table({computed_left,computed_left})},{"computed_right",discover_parquet_table({computed_right})}};
    for(unsigned nullsafe=0;nullsafe<2;++nullsafe)for(unsigned automatic=0;automatic<2;++automatic){
        NativePlanningOptions options;options.join_strategy=automatic?JoinStrategy::Auto:JoinStrategy::Shuffle;options.join_selector=select_native_join_build;
        const std::string predicate="lower(l.k) "+std::string(nullsafe?"IS NOT DISTINCT FROM":"=")+" lower(r.k)";
        const std::string projection="SELECT l.k AS original_left,l.n,r.k AS original_right,r.x ";
        const auto plan=compile_native_sql(projection+"FROM computed_left l JOIN computed_right r ON "+predicate,computed,3,options);
        const auto &fragment=*plan.stages.back().native_fragment;
        require(fragment.partitioning.scope==(automatic?NativePartitionScope::BroadcastJoin:NativePartitionScope::HashJoin) && native_task_protocol(fragment)==26,"computed string key did not retain direct Task26 Hash/Broadcast proof");
        require(fragment.output_schema.size()==4 && fragment.output_schema[0].name=="original_left" && fragment.output_schema[2].name=="original_right" && fragment.output_schema[1].type.kind==TypeKind::BigInt && fragment.output_schema[3].type.kind==TypeKind::Double,"computed hidden keys changed asymmetric public output");
        NetworkOptions network;network.aqe_enabled=false;
        cspark::test::RegisteredCoordinator coordinator(root/("computed-key-"+std::to_string(nullsafe)+"-"+std::to_string(automatic)),{first.endpoint,second.endpoint},network);
        const auto output=coordinator.execute(plan);
        const auto expected=projection+"FROM read_parquet(["+sql_string(computed_left.string())+","+sql_string(computed_left.string())+"]) l JOIN read_parquet("+sql_string(computed_right.string())+") r ON "+predicate;
        require(scalar(oracle,"WITH e AS ("+expected+"),a AS (SELECT * FROM read_parquet("+sql_string(output.string())+")) SELECT count(*) FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)) d")==0,"computed lower/nullsafe key changed NULL/duplicate bag across Exchange");
    }

}
void adaptive_skew_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    std::vector<fs::path> files;
    for(unsigned salt=0;salt<2;++salt) {
        const auto file=root/("skew-payload-"+std::to_string(salt)+".parquet");
        // 32768 rows x 576 high-entropy bytes = 18MiB per file. Streaming
        // COPY avoids an aggregate's giant-cell copies at the unchanged budget.
        std::string bytes;
        for(unsigned part=0;part<36;++part) {
            if(part)bytes+="||";
            bytes+="md5(i::VARCHAR||':"+std::to_string(salt)+":"+std::to_string(part)+"')";
        }
        oracle.query("COPY (SELECT 1::BIGINT k,unhex("+bytes+") payload FROM range(32768) t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)");
        files.push_back(file);
    }
    const auto build=root/"skew-build.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,7::BIGINT),(NULL,8)) t(k,n)) TO "+sql_string(build.string())+" (FORMAT PARQUET)");
    const Schema probe_schema{{1,"k",{},true},{2,"payload",{TypeKind::Blob},true}},build_schema{{1,"k",{},true},{2,"n",{},true}};
    const TableCatalog fixed{{"skew_probe",TableDefinition({files[0],files[1],files[0],files[1]},probe_schema)},
        {"skew_build",TableDefinition({build},build_schema)}};
    NativePlanningOptions planning;planning.join_strategy=JoinStrategy::Shuffle;
    const auto plan=compile_native_sql("SELECT l.k,octet_length(l.payload) AS bytes,sha256(l.payload) AS digest,r.n FROM skew_probe l INNER JOIN skew_build r ON l.k=r.k",fixed,5,planning);
    const auto &consumer=plan.stages.back();
    require(consumer.native_fragment && consumer.native_fragment->partitioning.scope==NativePartitionScope::HashJoin &&
        consumer.id==plan.result_stage && consumer.tasks.size()==5,"skew fixture lost terminal Hash Join");
    std::set<uint32_t> blob_parents;
    for(const auto &input:consumer.tasks.front().inputs)if(input.producer) {
        const auto stage=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &value){return value.id==input.producer->stage_id;});
        if(stage!=plan.stages.end() && stage->native_fragment &&
            std::any_of(stage->native_fragment->output_schema.begin(),stage->native_fragment->output_schema.end(),
                [](const auto &field){return field.type.kind==TypeKind::Blob;}) &&
            std::any_of(stage->exchanges.begin(),stage->exchanges.end(),[&](const auto &exchange){
                return exchange.port==input.producer->port && exchange.kind==ExchangeKind::Hash;}))blob_parents.insert(stage->id);
    }
    require(!blob_parents.empty(),"native optimizer moved digest before Hash Exchange/pruned BLOB workload");
    const auto proof=inspect_native_adaptive_join(*consumer.native_fragment);
    require(proof && proof->skew_fragment.partitioning.scope==NativePartitionScope::SkewJoin &&
        native_task_protocol(proof->skew_fragment)==27,"skew fixture lacks scope9/Task27 strict proof");
    auto old_request=empty_capability_request(root,"old-skew",consumer.id,proof->skew_fragment);
    NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-skew-Worker");
    WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
        require(command==worker_rpc::inventory_command,"skew fragment dispatched to Task26 Worker");
        return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 26 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
    });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");bool rejected=false;
    try{validate_task_spec(old_request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),old_request);}catch(const WorkerCapabilityError &){rejected=true;}
    require(rejected,"Task26 Worker accepted skew fragment");
    bool observed_task=false;
    SchedulingHooks hooks;
    hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &identity) {
        if(identity.stage_id==consumer.id)for(const auto *worker:{&first,&second}) {
            const auto tasks=worker->root/("session-"+worker->incarnation)/"tasks";
            if(!fs::exists(tasks))continue;
            for(const auto &entry:fs::directory_iterator(tasks)) {
                const auto path=entry.path()/"execution.task";
                if(!fs::is_regular_file(path))continue;
                const auto spec=read_task_spec(path);
                if(spec.identity.stage_id==consumer.id && spec.native_fragment) {
                    require(spec.native_fragment->partitioning.scope==NativePartitionScope::SkewJoin && required_task_protocol(spec)==27,
                        "adaptive installed consumer did not execute scope9/Task27");
                    observed_task=true;
                }
            }
        }
        return true;
    };
    NetworkOptions options;options.native_adaptive_inspector=inspect_native_adaptive_join;
    const auto job=root/"adaptive-skew";
    cspark::test::RegisteredCoordinator coordinator(job,{first.endpoint,second.endpoint},options,hooks);
    const auto output=coordinator.execute(plan);
    size_t selected=0;
    for(const auto &attempt:coordinator.attempts())selected+=attempt.identity.stage_id==consumer.id && attempt.state=="selected";
    require(selected==6 && observed_task,"real hot bucket did not split into two native consumers");
    std::ifstream statistics(job/"stage-statistics.txt");std::string line;uint32_t statistics_stage=0;bool hot_bytes=false;
    while(std::getline(statistics,line)) {
        std::istringstream row(line);std::string tag;row>>tag;
        if(tag=="stage")row>>statistics_stage;
        if(tag=="partition" && blob_parents.count(statistics_stage)) {
            uint32_t partition;uint64_t rows,bytes;std::string rows_tag,bytes_tag;
            require(bool(row>>partition>>rows_tag>>rows>>bytes_tag>>bytes) && rows_tag=="rows" && bytes_tag=="stored_bytes",
                "invalid selected stage byte evidence");
            hot_bytes|=bytes>64ULL*1024*1024;
        }
    }
    require(hot_bytes,"selected BLOB Hash bucket did not exceed unchanged 64MiB skew threshold");
    std::ifstream diagnostics(job/"aqe-diagnostics.json");
    const std::string text((std::istreambuf_iterator<char>(diagnostics)),std::istreambuf_iterator<char>());
    require(text.find("\"phase\":\"candidate\",\"outcome\":\"selected\",\"rule\":\"skew\"")!=std::string::npos &&
        text.find("\"phase\":\"coordinator-install\",\"outcome\":\"completed\"")!=std::string::npos,
        "real-byte skew candidate was not selected and installed");
    const auto expected="SELECT 1::BIGINT k,octet_length(payload) bytes,sha256(payload) digest,7::BIGINT n FROM read_parquet(["+
        sql_string(files[0].string())+","+sql_string(files[1].string())+","+sql_string(files[0].string())+","+sql_string(files[1].string())+"])";
    // Native execution hashes the full BLOB after its large Hash Exchange.
    // Compare compact final rows: this covers large Shuffle, not large-result reads.
    const auto expected_digests=root/"skew-expected-digests.parquet",actual_digests=root/"skew-actual-digests.parquet";
    oracle.query("COPY ("+expected+") TO "+sql_string(expected_digests.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM read_parquet("+sql_string(output.string())+")) TO "+sql_string(actual_digests.string())+" (FORMAT PARQUET)");
    require(scalar(oracle,"WITH e AS (SELECT * FROM read_parquet("+sql_string(expected_digests.string())+")),a AS (SELECT * FROM read_parquet("+sql_string(actual_digests.string())+")) SELECT count(*) FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)) d")==0,
        "native skew execution changed full-payload hash/length/duplicate/NULL bag");
}
void adaptive_join_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    const auto left=root/"adaptive-left.parquet",right=root/"adaptive-right.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(1,20),(2,30),(NULL,40),(3,50)) t(k,n)) TO "+sql_string(left.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,60::BIGINT),(1,70),(2,80),(NULL,90)) t(k,n)) TO "+sql_string(right.string())+" (FORMAT PARQUET)");
    const Schema fields{{1,"k",{},true},{2,"n",{},true}};
    const TableCatalog fixed{{"aqe_left",TableDefinition({left,left},fields)},{"aqe_right",TableDefinition({right,right},fields)}};
    NativePlanningOptions planning;planning.join_strategy=JoinStrategy::Shuffle;
    const auto plan=compile_native_sql("SELECT l.k,l.n AS lhs,r.n AS rhs FROM aqe_left l INNER JOIN aqe_right r ON l.k=r.k",fixed,5,planning);
    const auto &consumer=plan.stages.back();
    require(consumer.id==plan.result_stage && consumer.native_fragment &&
        consumer.native_fragment->partitioning.scope==NativePartitionScope::HashJoin && consumer.tasks.size()==5,
        "adaptive fixture is not a terminal five-partition Hash Join");
    const auto proof=inspect_native_adaptive_join(*consumer.native_fragment);
    require(bool(proof),"adaptive fixture actual kernel graph not admitted");
    for(const auto &read:consumer.tasks.front().input_ports) {
        require(read.kind==PartitionReadKind::Shuffle && !read.inputs.empty(),"adaptive fixture lacks actual Hash parents");
        const auto producer=consumer.tasks.front().inputs.at(read.inputs.front()).producer;
        require(producer && std::any_of(plan.stages.begin(),plan.stages.end(),[&](const auto &stage){
            return stage.id==producer->stage_id && std::any_of(stage.exchanges.begin(),stage.exchanges.end(),
                [&](const auto &exchange){return exchange.port==producer->port && exchange.kind==ExchangeKind::Hash;});}),"adaptive parent lacks Hash output");
    }
    const auto expected="SELECT l.k,l.n AS lhs,r.n AS rhs FROM read_parquet(["+sql_string(left.string())+","+sql_string(left.string())+"]) l INNER JOIN read_parquet(["+sql_string(right.string())+","+sql_string(right.string())+"]) r ON l.k=r.k";
    for(unsigned mode=0;mode<4;++mode) {
        NetworkOptions options;options.native_adaptive_inspector=inspect_native_adaptive_join;
        options.aqe_enabled=mode!=0;options.aqe_rules={};
        options.aqe_rules.skew=mode==3;options.aqe_rules.coalesce=mode==2;options.aqe_rules.broadcast=mode==3;
        const auto job=root/("adaptive-join-"+std::to_string(mode));
        cspark::test::RegisteredCoordinator coordinator(job,{first.endpoint,second.endpoint},options);
        const auto output=coordinator.execute(decode_plan(encode_plan(plan,"adaptive-join"),"adaptive-join"));
        require(scalar(oracle,"WITH e AS ("+expected+"),a AS (SELECT * FROM read_parquet("+sql_string(output.string())+")) SELECT count(*) FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)) d")==0,
            "native adaptive Join changed duplicate/NULL result bag");
        size_t selected=0;
        for(const auto &attempt:coordinator.attempts())selected+=attempt.identity.stage_id==consumer.id && attempt.state=="selected";
        require(selected==(mode==2?1u:5u),"native adaptive consumer Task count does not prove selected rule");
        std::ifstream diagnostics(job/"aqe-diagnostics.json");
        const std::string text((std::istreambuf_iterator<char>(diagnostics)),std::istreambuf_iterator<char>());
        require(!text.empty(),"native adaptive diagnostics missing");
        const auto rule=mode==2?"coalesce":"broadcast";
        const auto event=std::string("\"phase\":\"candidate\",\"outcome\":\"selected\",\"rule\":\"")+rule+"\"";
        if(mode>=2) {
            require(text.find(event)!=std::string::npos && text.find("\"phase\":\"coordinator-install\",\"outcome\":\"completed\"")!=std::string::npos,
                "native adaptive candidate was not selected and activated");
        } else require(text.find("\"phase\":\"candidate\",\"outcome\":\"selected\"")==std::string::npos,
            "AQE off/disabled rules unexpectedly selected rewrite");
    }
}
void join_strategy_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    struct Key {const char *sql;DataType type;};
    const std::vector<Key> keys{{"k::VARCHAR",{TypeKind::Varchar}},{"k::DECIMAL(12,3)",{TypeKind::Decimal,12,3}},
        {"k::DOUBLE",{TypeKind::Double}},{"DATE '2024-01-01'+k::INTEGER",{TypeKind::Date}},
        {"md5(k::VARCHAR)::UUID",{TypeKind::Uuid}},{"encode(k::VARCHAR)",{TypeKind::Blob}}};
    bool capability=false;size_t case_id=0;
    for(size_t kind=0;kind<keys.size();++kind) {
        const auto a=root/("join-key-"+std::to_string(kind)+"-a.parquet"),b=root/("join-key-"+std::to_string(kind)+"-b.parquet");
        auto left=std::string("SELECT ")+keys[kind].sql+" AS k,n FROM (VALUES (1,10::BIGINT),(1,20),(2,30),(NULL,40),(3,50)) t(k,n)";
        auto right=std::string("SELECT ")+keys[kind].sql+" AS k,n FROM (VALUES (1,60::BIGINT),(1,70),(2,80),(NULL,90)) t(k,n)";
        if(kind==2) {
            left="SELECT * FROM (VALUES ('NaN'::DOUBLE,10::BIGINT),(0.0,20),('-0.0'::DOUBLE,30),(NULL,40),(1.25,50),(1.25,60)) t(k,n)";
            right="SELECT * FROM (VALUES ('NaN'::DOUBLE,60::BIGINT),(0.0,70),('-0.0'::DOUBLE,80),(NULL,90),(1.25,100)) t(k,n)";
        }
        oracle.query("COPY ("+left+") TO "+sql_string(a.string())+" (FORMAT PARQUET)");
        oracle.query("COPY ("+right+") TO "+sql_string(b.string())+" (FORMAT PARQUET)");
        const Schema fields{{1,"k",keys[kind].type,true},{2,"n",{},true}};
        const TableCatalog fixed{{"left_input",TableDefinition({a,a},fields)},{"right_input",TableDefinition({b,b},fields)}};
        const auto left_scan="read_parquet(["+sql_string(a.string())+","+sql_string(a.string())+"])";
        const auto right_scan="read_parquet(["+sql_string(b.string())+","+sql_string(b.string())+"])";
        for(const auto strategy:{JoinStrategy::Shuffle,JoinStrategy::BroadcastRight}) {
            const std::vector<std::string> joins=strategy==JoinStrategy::BroadcastRight && kind==0?
                std::vector<std::string>{"INNER JOIN","LEFT JOIN","SEMI JOIN","ANTI JOIN"}:std::vector<std::string>{"INNER JOIN"};
            for(const auto &join:joins)for(const bool null_safe:{false,true}) {
                const auto predicate=std::string("l.k")+(null_safe?" IS NOT DISTINCT FROM ":"=")+"r.k";
                const auto sql="SELECT l.k,l.n FROM left_input l "+join+" right_input r ON "+predicate;
                std::cout<<"native Join scenario="<<case_id<<" key="<<kind<<" strategy="<<unsigned(strategy)<<" kind="<<join<<" null_safe="<<null_safe<<std::endl;
                NativePlanningOptions options;options.join_strategy=strategy;
                const auto plan=compile_native_sql(sql,fixed,3,options);
                const auto &consumer=plan.stages.back();const auto &fragment=*consumer.native_fragment;
                require(fragment.join_keys && fragment.format_version==17 && native_task_protocol(fragment)==26,"new Join domain lost actual Task26 feature");
                if(strategy==JoinStrategy::BroadcastRight) {
                    require(fragment.partitioning.scope==NativePartitionScope::BroadcastJoin && fragment.partitioning.broadcast,"explicit Broadcast strategy ignored");
                    const auto proof=*fragment.partitioning.broadcast;
                    for(const auto &task:consumer.tasks)for(const auto &port:task.input_ports)
                        require((port.port==proof.build_port && port.kind==PartitionReadKind::Broadcast) ||
                            (port.port==proof.probe_port && port.kind==PartitionReadKind::Narrow),"Broadcast input roles lost");
                    if(kind==0 && join=="INNER JOIN" && !null_safe) {
                        auto missing=plan;auto &port=*std::find_if(missing.stages.back().tasks[0].input_ports.begin(),missing.stages.back().tasks[0].input_ports.end(),[&](const auto &p){return p.port==proof.build_port;});
                        require(port.inputs.size()>1,"Broadcast fixture lacks multiple build blocks");port.inputs.pop_back();
                        rejects([&]{validate_plan(missing);});
                        auto swapped=plan;std::swap(swapped.stages.back().native_fragment->partitioning.broadcast->build_port,swapped.stages.back().native_fragment->partitioning.broadcast->probe_port);
                        rejects([&]{validate_plan(swapped);});
                        auto repeated=plan;auto &tasks=repeated.stages.back().tasks;require(tasks.size()>1,"Broadcast fixture lacks multiple probe partitions");
                        const auto port0=std::find_if(tasks[0].input_ports.begin(),tasks[0].input_ports.end(),[&](const auto &p){return p.port==proof.probe_port;});
                        const auto port1=std::find_if(tasks[1].input_ports.begin(),tasks[1].input_ports.end(),[&](const auto &p){return p.port==proof.probe_port;});
                        tasks[1].inputs[port1->inputs[0]]=tasks[0].inputs[port0->inputs[0]];
                        rejects([&]{validate_plan(repeated);});
                    }
                } else require(fragment.partitioning.scope==NativePartitionScope::HashJoin && !fragment.partitioning.broadcast,"explicit Shuffle strategy ignored");
                if(!capability) {
                    RemoteTask request;request.spec=plan_task_spec(plan,consumer,consumer.tasks[0],{"old-join",consumer.id,0,0},root/"old-join-output");request.files.resize(request.spec.inputs.size());
                    NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-join-Worker");WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
                        require(command==worker_rpc::inventory_command,"new Join dispatched to Task25 Worker");
                        return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 25 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
                    });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");bool rejected=false;try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){rejected=true;}
                    require(rejected,"Task25 Worker accepted new Join domain");capability=true;
                }
                SchedulingHooks hooks;std::atomic<bool> removed{false};std::optional<ProducerPartition> lost;
                if(kind==0 && strategy==JoinStrategy::BroadcastRight && join=="INNER JOIN" && !null_safe) {
                    const auto build=fragment.partitioning.broadcast->build_port;
                    const auto port=std::find_if(consumer.tasks[0].input_ports.begin(),consumer.tasks[0].input_ports.end(),[&](const auto &p){return p.port==build;});
                    lost=*consumer.tasks[0].inputs[port->inputs[0]].producer;
                    hooks.reserve=[&,consumer_id=consumer.id](const SchedulingWorker &,const TaskIdentity &identity) {
                        if(identity.stage_id==consumer_id && identity.attempt_id==0 && !removed.exchange(true)) {
                            const TaskIdentity producer{identity.query_id,lost->stage_id,lost->task_id,0};bool erased=false;
                            for(const auto *worker:{&first,&second}) {
                                const auto path=worker->root/("session-"+worker->incarnation)/"tasks"/remote_task_key(producer)/"output"/output_file_name(TaskOperation::LocalPlan,lost->port,lost->partition);
                                if(fs::exists(path)){require(fs::remove(path),"Broadcast build output removal failed");erased=true;break;}
                            }require(erased,"Broadcast selected build output missing before injection");
                        }return true;
                    };
                }
                cspark::test::RegisteredCoordinator coordinator(root/("join-strategy-"+std::to_string(case_id++)),{first.endpoint,second.endpoint},{},hooks);
                const auto output=coordinator.execute(decode_plan(encode_plan(plan,"join-strategy"),"join-strategy"));
                if(lost) {
                    size_t repaired=0,invalidated=0;bool fetched=false;
                    for(const auto &attempt:coordinator.attempts()) {
                        if(attempt.identity.stage_id==lost->stage_id && attempt.identity.task_id==lost->task_id) {
                            repaired+=attempt.identity.attempt_id==1 && attempt.state=="selected";
                            invalidated+=attempt.identity.attempt_id==0 && attempt.state=="invalidated";
                        }
                        fetched|=attempt.identity.stage_id==consumer.id && attempt.state=="fetch_failed";
                    }
                    require(removed && repaired==1 && invalidated==1 && fetched,"Broadcast build loss did not use selected-output lineage repair");
                }
                const auto expected="SELECT l.k,l.n FROM "+left_scan+" l "+join+" "+right_scan+" r ON "+predicate;
                require(scalar(oracle,"WITH e AS ("+expected+"),a AS (SELECT * FROM read_parquet("+sql_string(output.string())+")) SELECT count(*) FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)) d")==0,
                    "Join strategy changed NULL/NaN/zero/duplicate bag");
            }
        }
    }
    require(capability,"new Join domain capability fixture absent");
}
void scan_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    const Schema fields{{1,"k",{},true},{2,"n",{},true}};
    const auto a=root/"scan-a.parquet",b=root/"scan-b.parquet";
    oracle.query("COPY (SELECT CASE WHEN i%7=0 THEN NULL ELSE i%9 END::BIGINT k,i::BIGINT n FROM range(6000) t(i)) TO "+sql_string(a.string())+" (FORMAT PARQUET, ROW_GROUP_SIZE 2048)");
    oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,1::BIGINT),(1,1),(NULL,NULL)) t(k,n)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    TableDefinition source({a,a,b},fields);
    for(const auto &file:{a,b}) {
        uint64_t start=0;
        oracle.query("SELECT row_group_id,min(row_group_num_rows),sum(total_compressed_size)::UBIGINT FROM parquet_metadata("+sql_string(file.string())+") GROUP BY row_group_id ORDER BY row_group_id",[&](duckdb_data_chunk raw) {
            auto &chunk=*reinterpret_cast<duckdb::DataChunk *>(raw);
            for(duckdb::idx_t row=0;row<chunk.size();++row) {
                const auto rows=chunk.GetValue(1,row).GetValue<uint64_t>();
                source.file_row_groups[file.string()].push_back({start,rows,chunk.GetValue(2,row).GetValue<uint64_t>()});start+=rows;
            }return true;
        });
        source.file_statistics[file.string()]=TableStatistics{start,fs::file_size(file)};
    }
    require(source.file_row_groups[a.string()].size()>=3,"native scan fixture lacks multiple row groups");
    const auto scan="read_parquet(["+sql_string(a.string())+","+sql_string(a.string())+","+sql_string(b.string())+"])";
    const std::vector<std::string> queries{"SELECT k,n FROM scan","SELECT k,count(*) AS n FROM scan GROUP BY k","SELECT k,n FROM scan ORDER BY n NULLS LAST LIMIT 7"};
    const char *scenarios[]={"row-local-ranges","grouped-count-ranges","ordered-prefix-ranges"};
    for(size_t number=0;number<queries.size();++number) {
        std::cout<<"native scan scenario="<<scenarios[number]<<std::endl;
        NativePlanningOptions options;ScanPlanningOptions policy;policy.max_partition_bytes=1;policy.open_cost_bytes=0;
        options.source_partitioner=[&](const TableDefinition &fixed){return plan_source_partitions(fixed,policy);};
        auto plan=compile_native_sql(queries[number],{{"scan",source}},5,options);
        size_t ranged=0;for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)ranged+=bool(input.range);
        require(ranged>=6,"native scan ignored row-group policy or duplicate file occurrences");
        if(number==0) {
            const auto &stage=plan.stages.front();
            const auto task_it=std::find_if(stage.tasks.begin(),stage.tasks.end(),[](const auto &task){return !task.inputs.empty() && task.inputs[0].range.has_value();});
            require(task_it!=stage.tasks.end(),"native range Task fixture absent");
            RemoteTask request;request.spec=plan_task_spec(plan,stage,*task_it,{"old-range",stage.id,task_it->id,0},root/"old-range-output");
            request.files.resize(request.spec.inputs.size());require(required_task_protocol(request.spec)==25,"native range lost Task25");
            NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-range-Worker");
            WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
                require(command==worker_rpc::inventory_command,"native range dispatched to Task24 Worker");
                return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 24 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
            });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");bool rejected=false;
            try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){rejected=true;}
            require(rejected,"Task24 Worker accepted native row ranges");
        }
        cspark::test::RegisteredCoordinator coordinator(root/("scan-job-"+std::to_string(number)),{first.endpoint,second.endpoint});
        const auto output=coordinator.execute(decode_plan(encode_plan(plan,"scan"),"scan"));
        auto expected=queries[number];expected.replace(expected.find("scan"),4,scan);
        require(scalar(oracle,"WITH e AS ("+expected+"),a AS (SELECT * FROM read_parquet("+sql_string(output.string())+")) SELECT count(*) FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)) d")==0,
            "native row range changed bag/NULL/aggregate/order result");
    }
    std::cout<<"native scan scenario=whole-file-packing"<<std::endl;
    NativePlanningOptions packed;ScanPlanningOptions policy;policy.max_partition_bytes=UINT64_MAX;policy.open_cost_bytes=0;
    packed.source_partitioner=[&](const TableDefinition &fixed){return plan_source_partitions(fixed,policy);};
    const auto plan=compile_native_sql("SELECT k,n FROM scan",{{"scan",source}},5,packed);
    require(plan.stages.front().tasks.size()==1 && plan.stages.front().tasks[0].inputs.size()==3,"native scan did not pack whole files and duplicates");
    cspark::test::RegisteredCoordinator coordinator(root/"scan-packed",{first.endpoint,second.endpoint});
    const auto output=coordinator.execute(plan);
    require(scalar(oracle,"SELECT count(*) FROM read_parquet("+sql_string(output.string())+")")==12003,"native packed scan lost duplicate files");
    std::cout<<"native scan scenario=restore-contract-rejections"<<std::endl;
    const auto wrong=root/"scan-wrong-type.parquet";
    oracle.query("COPY (SELECT 1::INTEGER k,2::BIGINT n) TO "+sql_string(wrong.string())+" (FORMAT PARQUET)");
    NativeTaskSource fixed{1,"scan-restore",fields};
    const auto fragment=compile("SELECT k,n FROM cspark_fragment_input_1()",{fixed},fields);
    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
    rejects([&]{restore_native_task(connection,fragment,{{1,{a.string(),b.string()},false,{ParquetReadRange{0,4}}}});});
    rejects([&]{restore_native_task(connection,fragment,{{1,{a.string()},false,{ParquetReadRange{4,4}}}});});
    rejects([&]{restore_native_task(connection,fragment,{{1,{a.string(),wrong.string()},false,{}}});});

}
void generator_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    const Schema result_schema{{1,"k",{},true},{2,"n",{},true}},series_schema{{1,"n",{},false}};
    const auto file=root/"generator-seed.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT),(1),(NULL)) t(k)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    const char *scenarios[]={"source-free","fixed-seed-bag","NULL-start","zero-step","large-prefix","zero-step-LIMIT0","filtered-seed"};
    bool capability=false;
    for(uint32_t number=0;number<7;++number) {
        NativeQuery owned;owned.format_version=3;owned.native_query=true;owned.native_query_version=22;owned.native_root=1;owned.relational=LogicalPlan{};
        NativeQueryBlock block;NativeQueryInput series;series.kind=NativeQueryInputKind::IntegerSeries;series.alias="g";series.schema=series_schema;
        NativeQueryGenerator generator;generator.type={TypeKind::BigInt};generator.start=number==2?null_expression(DataType{}):integer_expression(1);
        generator.end=integer_expression(number==4?1000000000:3);generator.step=integer_expression(number==3 || number==5?0:1);series.generator=generator;
        const bool seed=number==1 || number==6;
        TableCatalog catalog;
        if(seed) {
            const Schema fields{{1,"k",{},true}};
            owned.relational->relations={{1,"seed","s",TableDefinition({},fields)}};
            catalog.emplace("seed",TableDefinition({file,file},fields));
            block.inputs={{1,0,"s",fields},series};block.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},{0,1,2,NativeJoinKind::Inner,comparison_expression("=",integer_expression(1),integer_expression(1))}};block.join_root=3;
            block.projections={{"k",bind_column(1,"s",fields,"k")},{"n",bind_column(2,"g",series_schema,"n")}};
            if(number==6)block.filter=comparison_expression("=",integer_expression(0),integer_expression(1));
        } else {
            block.inputs={series};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
            block.projections={{"k",integer_expression(7)},{"n",bind_column(1,"g",series_schema,"n")}};
        }
        if(number==4 || number==5){block.has_slice=true;block.limit=number==5?0:1;}
        block.output_schema=result_schema;owned.native_blocks={block};owned.relational->output_schema=result_schema;
        std::cout<<"native generator scenario="<<number<<" name="<<scenarios[number]<<" fixed_seed="<<seed<<std::endl;
        auto plan=compile_native_query(owned,catalog,5);
        if(number==0) {
            const auto &fragment=*plan.stages.back().native_fragment;
            auto request=task(root,"generator-table-output",1,fragment,{},{});request.spec.input_ports.clear();
            request.spec.table_output=TableOutput{0,{{107,"target_k",{},false},{509,"target_n",{},false}}};
            require(required_task_protocol(request.spec)==24,"generator table output downgraded below actual capability");
            NetworkClient client(first.endpoint);client.submit(first.incarnation,request);const auto result=success(first,request);
            require(result.table_output && result.outputs.size()==1,"generator table output intent/coverage lost");
            const auto hashes=client.output_hashes(first.incarnation,result);require(hashes.size()==1,"generator table digest coverage");
            const auto downloaded=root/"generator-table.parquet";client.download(key(result),result.outputs[0].bytes,downloaded);
            const auto digest=fingerprint_local_file(downloaded);
            require(digest.bytes==result.outputs[0].bytes && digest.sha256==hashes[0],"generator table download digest mismatch");
            const auto path=sql_string(downloaded.string());
            require(scalar(oracle,"SELECT count(*) FROM read_parquet("+path+") WHERE target_k=7 AND target_n BETWEEN 1 AND 3")==3,
                "generator table output rows/types changed");
            require(scalar(oracle,"SELECT count(*) FROM parquet_schema("+path+") WHERE (name='target_k' AND field_id=107) OR (name='target_n' AND field_id=509)")==2,
                "generator table output target field identities lost");
        }
        for(const auto &stage:plan.stages)if(stage.native_fragment->generators) {
            require(stage.native_fragment->format_version==16 && native_task_protocol(*stage.native_fragment)==24 &&
                stage.native_fragment->partitioning.scope==NativePartitionScope::Single && stage.tasks.size()==1,"streaming generator domain was split");
            if(!capability) {
                auto request=task(root,"old-generator",stage.id,*stage.native_fragment,{},{});request.spec.input_ports.clear();
                for(const auto &source:stage.native_fragment->sources) {
                    const auto index=static_cast<uint32_t>(request.spec.inputs.size());request.spec.inputs.push_back({file,fs::file_size(file)});
                    request.spec.input_ports.push_back({source.port,{index}});request.files.push_back({});
                }
                NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-generator-Worker");
                WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
                    require(command==worker_rpc::inventory_command,"generator dispatched to Task23 Worker");
                    return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 23 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
                });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");bool rejected=false;
                try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){rejected=true;}
                require(rejected,"Task23 Worker accepted streaming generator");capability=true;
            }
        }
        cspark::test::RegisteredCoordinator coordinator(root/("generator-job-"+std::to_string(number)),{first.endpoint,second.endpoint});
        if(number==3) {
            bool failed=false;try{coordinator.execute(plan);}catch(const std::exception &error){failed=std::string(error.what()).find("interval cannot be 0")!=std::string::npos;}
            require(failed,"streaming zero step was not rejected");continue;
        }
        const auto result=coordinator.execute(decode_plan(encode_plan(plan,"generator"),"generator"));
        const auto actual="read_parquet("+sql_string(result.string())+")";
        const auto expected=number==1?"SELECT k,n FROM read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+"]) CROSS JOIN generate_series(1,3) g(n)":
            number==2 || number==5 || number==6?"SELECT 7::BIGINT k,1::BIGINT n WHERE false":
            number==4?"SELECT 7::BIGINT k,1::BIGINT n":"SELECT 7::BIGINT k,n FROM generate_series(1,3) g(n)";
        require(scalar(oracle,"WITH e AS ("+expected+"),a AS (SELECT * FROM "+actual+") SELECT count(*) FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)) d")==0,
            "streaming generator NULL/empty/duplicate/LIMIT bag mismatch");
    }
    require(capability,"streaming generator fixture optimized away all capability graphs");
}
void subquery_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    auto lhs=source("subquery-left"),rhs=source("subquery-right");rhs.port=2;
    std::vector<fs::path> files;std::string scan="read_parquet([";
    for(uint32_t i=0;i<2;++i) {
        auto file=root/("subquery-"+std::to_string(i)+".parquet");files.push_back(file);
        oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT,'a'::VARCHAR),(1,20,'a'),(NULL,30,'n'),(2,NULL,'b'),(3,40,'c')) v(k,v,unused)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
        if(i)scan+=",";scan+=sql_string(file.string());
    }scan+="])";
    const std::string a="cspark_fragment_input_1()",b="cspark_fragment_input_2()";
    const Schema number{{1,"k",{},true},{2,"n",{},true}},truth{{1,"k",{},true},{2,"n",{TypeKind::Boolean},true}};
    struct Case {std::string sql;Schema schema;bool error=false;bool values=false;};
    const std::vector<Case> cases{
        {"SELECT a.k,(SELECT count(*) FROM "+b+" b WHERE b.k=a.k) AS n FROM "+a+" a",number},
        {"SELECT a.k,(SELECT count(*) FROM "+b+" b WHERE b.k IS NOT DISTINCT FROM a.k) AS n FROM "+a+" a",number},
        {"SELECT a.k,(SELECT min(b.v) FROM "+b+" b WHERE b.k=a.k) AS n FROM "+a+" a",number},
        {"SELECT a.k,EXISTS(SELECT 1 FROM "+b+" b WHERE b.k<a.k) AS n FROM "+a+" a",truth},
        {"SELECT a.k,a.v IN (SELECT b.v FROM "+b+" b WHERE b.k=a.k) AS n FROM "+a+" a",truth},
        {"SELECT a.k,a.v NOT IN (SELECT b.v FROM "+b+" b) AS n FROM "+a+" a",truth},
        {"SELECT a.k,(SELECT b.v FROM "+b+" b WHERE b.k=99999) AS n FROM "+a+" a",number},
        {"SELECT a.k,(SELECT b.v FROM "+b+" b) AS n FROM "+a+" a",number,true},
        {"SELECT n AS k,coalesce(n,0) AS n FROM (VALUES ((SELECT max(v) FROM "+a+" WHERE k<3)),(NULL::BIGINT)) t(n) ORDER BY 1 NULLS LAST",number,false,true}};
    bool checked=false;
    for(size_t i=0;i<cases.size();++i) {
        const auto &item=cases[i];
        std::vector<NativeSourceFiles> inputs{{lhs,files}};if(!item.values)inputs.push_back({rhs,files});
        auto plan=compile_automatic(item.sql,inputs,item.schema);
        if(item.values) {
            const auto &stage=plan.stages.back();const auto &fragment=*stage.native_fragment;
            require(fragment.values && !fragment.subqueries && fragment.format_version==14 && native_task_protocol(fragment)==21 &&
                fragment.partitioning.scope==NativePartitionScope::Single && stage.tasks.size()==1,
                "source-dependent VALUES did not preserve actual format14 complete Single domain");
        }
        for(const auto &stage:plan.stages)if(stage.native_fragment->subqueries) {
            require(stage.native_fragment->format_version==15 && native_task_protocol(*stage.native_fragment)==22 &&
                stage.native_fragment->partitioning.scope==NativePartitionScope::Single && stage.tasks.size()==1,"subquery domain was partitioned");
            if(!checked) {
                auto request=task(root,"old-subquery",stage.id,*stage.native_fragment,{},{});
                for(const auto &input:stage.native_fragment->sources) {
                    const auto index=static_cast<uint32_t>(request.spec.inputs.size());request.spec.inputs.push_back({files[0],fs::file_size(files[0])});
                    request.spec.input_ports.push_back({input.port,{index}});request.files.push_back({});
                }
                // The task() helper creates a placeholder input port.
                request.spec.input_ports.erase(request.spec.input_ports.begin());
                NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-subquery-Worker");
                WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
                    require(command==worker_rpc::inventory_command,"subquery dispatched to Task21 Worker");
                    return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" 21 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
                });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");bool rejected=false;
                try{validate_task_spec(request.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),request);}catch(const WorkerCapabilityError &){rejected=true;}
                require(rejected,"Task21 Worker accepted subquery graph");checked=true;
            }
        }
        std::atomic<bool> removed{false};SchedulingHooks hooks;
        const auto consumer=plan.stages.back().id;
        const auto lost=*plan.stages.back().tasks[0].inputs[0].producer;
        if(i==0) {
            hooks.reserve=[&,consumer,lost](const SchedulingWorker &,const TaskIdentity &identity) {
                if(identity.stage_id==consumer && identity.attempt_id==0 && !removed.exchange(true)) {
                    const TaskIdentity producer{identity.query_id,lost.stage_id,lost.task_id,0};bool erased=false;
                    for(const auto *worker:{&first,&second}) {
                        const auto path=worker->root/("session-"+worker->incarnation)/"tasks"/remote_task_key(producer)/"output"/output_file_name(TaskOperation::LocalPlan,lost.port,lost.partition);
                        if(fs::exists(path)){require(fs::remove(path),"subquery input removal failed");erased=true;break;}
                    }require(erased,"subquery selected input missing before injected loss");
                }return true;
            };
        }
        cspark::test::RegisteredCoordinator coordinator(root/("subquery-job-"+std::to_string(i)),{first.endpoint,second.endpoint},{},hooks);
        std::optional<fs::path> result;bool failed=false;
        try{result=coordinator.execute(decode_plan(encode_plan(plan,"subquery"),"subquery"));}catch(const std::exception &error){
            if(!item.error)throw;failed=std::string(error.what()).find("More than one row")!=std::string::npos;
        }
        if(i==0) {
            size_t repaired=0,invalidated=0,consumer_retries=0;bool fetched=false;
            for(const auto &attempt:coordinator.attempts()) {
                if(attempt.identity.stage_id==lost.stage_id && attempt.identity.task_id==lost.task_id) {
                    repaired+=attempt.identity.attempt_id==1 && attempt.state=="selected";
                    invalidated+=attempt.identity.attempt_id==0 && attempt.state=="invalidated";
                }
                if(attempt.identity.stage_id==consumer) {
                    fetched|=attempt.identity.attempt_id==0 && attempt.state=="fetch_failed";
                    consumer_retries+=attempt.identity.attempt_id==1 && attempt.state=="selected";
                }
            }
            require(removed && repaired==1 && invalidated==1 && fetched && consumer_retries==1,
                "subquery input loss did not preserve existing lineage repair: producer repaired="+std::to_string(repaired)+
                " invalidated="+std::to_string(invalidated)+" consumer fetched="+std::to_string(fetched)+
                " retried="+std::to_string(consumer_retries));
        }
        auto expected=item.sql;
        for(const auto &name:{a,b})for(size_t at=0;(at=expected.find(name,at))!=std::string::npos;at+=scan.size())expected.replace(at,name.size(),scan);
        if(item.error){bool oracle_failed=false;try{oracle.query(expected);}catch(const std::exception &error){oracle_failed=std::string(error.what()).find("More than one row")!=std::string::npos;}
            require(failed && oracle_failed,"scalar subquery cardinality error was lost");continue;}
        require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+sql_string(result->string())+")) SELECT count(*) FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) d")==0,"native subquery NULL/count/bag mismatch");
    }
    require(checked,"subquery feature fixture was optimized away");
}
void raw_sql_stages(const fs::path &root,const Worker &first,const Worker &second,DuckDBExecutor &oracle) {
    const auto events=root/"raw-events.parquet",labels=root/"raw-labels.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(1,20),(2,NULL),(NULL,30),(2,40),(1,10)) r(k,v)) TO "+sql_string(events.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,'one'::VARCHAR),(2,'two'),(NULL,'null')) r(k,label)) TO "+sql_string(labels.string())+" (FORMAT PARQUET)");
    oracle.query("CREATE TEMP VIEW events AS SELECT * FROM read_parquet("+sql_string(events.string())+")");
    oracle.query("CREATE TEMP VIEW labels AS SELECT * FROM read_parquet("+sql_string(labels.string())+")");
    TableDefinition e;e.schema={{1,"k",{},true},{2,"v",{},true}};e.files={events};
    TableDefinition l;l.schema={{1,"k",{},true},{2,"label",{TypeKind::Varchar},true}};l.files={labels};
    const TableCatalog fixed{{"events",e},{"labels",l}};size_t index=0;
    for(const auto &sql:std::vector<std::string>{
        "SELECT k,CAST(sum(v) AS DECIMAL(38,0)) AS total FROM events GROUP BY k ORDER BY k NULLS FIRST",
        "SELECT e.k,l.label FROM events e LEFT JOIN labels l ON e.k=l.k ORDER BY e.k NULLS FIRST,l.label NULLS FIRST",
        "SELECT k,v,lag(v) OVER (PARTITION BY k ORDER BY v NULLS FIRST) AS previous FROM events ORDER BY k NULLS FIRST,v NULLS FIRST",
        "WITH c AS (SELECT k,count(*) AS n FROM events GROUP BY k) SELECT k,n FROM c WHERE n>1 ORDER BY k NULLS FIRST",
        "SELECT e.k,e.v=ANY(SELECT q.v FROM events q WHERE q.k=e.k) AS marker FROM events e ORDER BY e.k NULLS FIRST,e.v NULLS FIRST"
    }) {
        const auto plan=compile_native_sql(sql,fixed,3);const auto wire=encode_plan(plan,"raw-sql");
        cspark::test::RegisteredCoordinator coordinator(root/("raw-sql-"+std::to_string(index++)),{first.endpoint,second.endpoint});
        const auto actual=coordinator.execute(decode_plan(wire,"raw-sql"));
        require(scalar(oracle,"WITH expected AS ("+sql+"),actual AS (SELECT * FROM read_parquet("+sql_string(actual.string())+")) SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,"raw native SQL diverged from fixed DuckDB oracle: "+sql);
    }
    auto objects=fixed;objects["events"].files.clear();objects["events"].object_uris={"file://"+events.string()};
    const std::string sql="SELECT e.k,e.v FROM events e LEFT JOIN labels l ON FALSE ORDER BY e.k NULLS FIRST,e.v NULLS FIRST";
    const auto plan=compile_native_sql(sql,objects,3);size_t uris=0;for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)uris+=!input.uri.empty() && !input.empty;
    require(uris==1,"raw outer Join fallback dropped its fixed object URI");
    cspark::test::RegisteredCoordinator coordinator(root/"raw-sql-outer-object",{first.endpoint,second.endpoint});const auto actual=coordinator.execute(plan);
    require(scalar(oracle,"WITH expected AS ("+sql+"),actual AS (SELECT * FROM read_parquet("+sql_string(actual.string())+")) SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,"raw SQL outer object fallback lost rows");
}
void native_writer_receipts(const fs::path &root, DuckDBExecutor &executor) {
    uint32_t stage = 0;
    for (auto mode : {PartitionWriteMode::Immediate, PartitionWriteMode::Buffered}) {
        for (bool empty : {false, true}) {
            auto fragment = compile("SELECT 42::BIGINT AS k" + std::string(empty ? " WHERE false" : ""),
                {}, {{1,"k",{},false}});
            auto request = task(root,"native-writer-receipt",stage++,std::move(fragment),{},{});
            request.spec.input_ports.clear();
            std::vector<std::string> hashes{"stale receipt"};
            execute_task(request.spec,&executor,{},mode,&hashes);
            const auto result = accept_result(request.spec);
            require(hashes.size()==result.outputs.size(),"native writer receipt was not propagated");
            for (size_t i=0;i<hashes.size();++i) {
                const auto actual = fingerprint_local_file(result.outputs[i].path);
                require(actual.bytes==result.outputs[i].bytes && actual.sha256==hashes[i],
                    "native writer receipt differs from closed Parquet bytes");
                require(result.outputs[i].rows==(empty ? 0u : 1u),"native receipt fixture row count changed");
            }
        }
    }
}
void run(const fs::path &executable,const fs::path &root) {
    DuckDBExecutor oracle((root/"oracle-spill").string());
    native_writer_receipts(root,oracle);
    const auto a=root/"source-a.parquet",b=root/"source-b.parquet";
    for(size_t i=0;i<2;++i) {
        const auto path=i?b:a;
        oracle.query("COPY (SELECT CASE WHEN i%13=0 THEN NULL ELSE i END::BIGINT k,"
            "CASE WHEN i%11=0 THEN NULL ELSE i*3 END::BIGINT v,'row-'||i::VARCHAR AS unused "
            "FROM range("+std::to_string(i*6000)+","+std::to_string((i+1)*6000)+") t(i) "
            "UNION ALL SELECT 2::BIGINT,6::BIGINT,'row-2') TO "+sql_string(path.string())+" (FORMAT PARQUET)");
    }
    NetworkServer depot({"127.0.0.1",0},"127.0.0.1",root/"depot");
    depot.publish("source-a",a);depot.publish("source-b",b);depot.start();
    Worker first(executable,root/"first"),second(executable,root/"second");
    // Independently registered focus tests own Join strategy, scan, generator,
    // table output, raw SQL and subquery scenarios; keep this default core disjoint.
    values_stages(root,first,second,oracle);
    hash_stages(root,first,second,a,b,oracle);
    automatic_stages(root,first,second,a,b,oracle);
    aggregate_stages(root,first,second,a,b,oracle);
    single_source_stages(root,first,second,oracle);
    ordered_stages(root,first,second,oracle);
    local_topn_stages(root,first,second,oracle);
    left_join_stages(root,first,second,oracle);
    right_full_join_stages(root,first,second,oracle);
    multi_join_stages(root,first,second,oracle);
    complete_join_stages(root,first,second,oracle);
    composition_stages(root,first,second,oracle);
    distributed_set_stages(root,first,second,oracle);
    NetworkClient left(first.endpoint,1000),right(second.endpoint,1000);
    require(left.inventory(first.incarnation).task_protocol==28 && right.inventory(second.incarnation).task_protocol==28,
        "native capability missing");
    auto producer=compile("SELECT k,v+1 AS v,upper(unused) AS unused FROM cspark_fragment_input_1() WHERE k%2=0 OR k IS NULL",
        {source()},columns());
    auto produce=task(root,"native-network",0,producer,{{a,fs::file_size(a)},{b,fs::file_size(b)}},
        {{depot.endpoint(),"source-a",fs::file_size(a),{},{},InputOrigin::CoordinatorSource},
         {depot.endpoint(),"source-b",fs::file_size(b),{},{},InputOrigin::CoordinatorSource}});
    for (uint32_t old_protocol : {5u,6u}) {
        NetworkServer old({"127.0.0.1",0},"127.0.0.1",root/"old-worker");
        WorkerFixture old_rpc(old,[&](uint8_t command,const std::string &) {
            require(command==worker_rpc::inventory_command,"native task sent to an old Worker");
            return RpcResponse{0,"CSPARK_WORKER_INVENTORY 1 \"old\" \"v2.0.0\" "+std::to_string(old_protocol)+" 8 \"duckdb_hash_2_0_0\" 1 1 64000000 0"};
        });old.start();require(NetworkClient(old.endpoint()).inventory(old.incarnation()).remote_protocol==8,"old capability fixture must use typed Remote8");
        bool rejected=false;
        try {validate_task_spec(produce.spec);NetworkClient(old.endpoint()).submit(old.incarnation(),produce);}
        catch(const WorkerCapabilityError &){rejected=true;}
        require(rejected,"old Worker accepted a native fragment");
        std::atomic<unsigned> completed{0}, acquired{0};
        auto pending = NetworkClient(old.endpoint()).submit_async(old.incarnation(), produce,
            [&] { ++acquired; return std::make_shared<int>(1); }, [&] { ++completed; });
        rejected = false;
        try { (void)pending.get(); } catch (const WorkerCapabilityError &) { rejected = true; }
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!completed && std::chrono::steady_clock::now() < deadline) std::this_thread::yield();
        require(rejected && completed == 1 && acquired == 0,
            "async native capability rejection lost completion or acquired dispatch");
    }
    {
        NetworkServer busy({"127.0.0.1",0},"127.0.0.1",root/"inventory-busy-worker");
        WorkerFixture busy_rpc(busy,[](uint8_t command,const std::string &) {
            require(command==worker_rpc::inventory_command,"busy Inventory dispatched native SubmitTask");
            return RpcResponse{3,"inventory temporarily busy"};
        });
        busy.start();
        std::atomic<unsigned> completed{0}, acquired{0};
        auto pending = NetworkClient(busy.endpoint()).submit_async(busy.incarnation(), produce,
            [&] { ++acquired; return std::make_shared<int>(1); }, [&] { ++completed; });
        const auto outcome = pending.get();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!completed && std::chrono::steady_clock::now() < deadline) std::this_thread::yield();
        require(outcome == 1 && completed == 1 && acquired == 0,
            "busy native Inventory lost retryable outcome or acquired dispatch");
    }
    left.submit(first.incarnation,produce);left.submit(first.incarnation,produce);
    auto forged=produce;forged.spec.identity.stage_id=8;
    forged.spec.native_fragment->partitioning.scope=NativePartitionScope::Single;
    left.submit(first.incarnation,forged);
    auto rejected_contract=await(first,forged.spec.identity);
    require(rejected_contract.state=="failed" && !rejected_contract.result,
        "Worker accepted partition metadata inconsistent with native payload");
    auto produced=success(first,produce);
    require(produced.outputs[0].rows>2048,"native producer did not cross chunk boundaries");
    auto conflicting=produce;conflicting.spec.native_fragment->sources[0].identity="another-identity";
    rejects([&]{left.submit(first.incarnation,conflicting);});
    auto intermediate=source("selected-stage-0@attempt-0");
    const Schema output{{1,"renamed",{},true},{2,"v",{},true},{3,"unused",{TypeKind::Varchar,0,0},true}};
    auto consumer=compile("SELECT k AS renamed,v,unused FROM cspark_fragment_input_1() WHERE v IS NOT NULL ORDER BY renamed NULLS FIRST",
        {intermediate},output);
    const auto &file=produced.outputs[0];
    auto consume=task(root,"native-network",1,consumer,{{file.path,file.bytes}},
        {{first.endpoint,key(produced),file.bytes,{},{},InputOrigin::ExchangeOutput}});
    const auto produced_hashes=left.output_hashes(first.incarnation,produced);
    require(produced_hashes.size()==produced.outputs.size() && produced.outputs.size()==1,
        "selected native producer metadata coverage mismatch");
    consume.input_sha256.emplace(0,produced_hashes[0]);
    right.submit(second.incarnation,consume);auto consumed=success(second,consume);
    auto wrong=consumed;wrong.identity.attempt_id++;
    rejects([&]{validate_result_layout(consume.spec,wrong);});
    const auto downloaded=root/"result.parquet";
    right.download(key(consumed),consumed.outputs[0].bytes,downloaded);
    const auto input="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"])";
    const auto expected="SELECT k AS renamed,v+1 AS v,upper(unused) AS unused FROM "+input+
        " WHERE (k%2=0 OR k IS NULL) AND v IS NOT NULL";
    require(scalar(oracle,"WITH expected AS ("+expected+"),actual AS (SELECT * FROM read_parquet("+sql_string(downloaded.string())+")) "
        "SELECT count(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL "
        "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences")==0,"cross-Worker bag/schema result mismatch");
    require(right.timings().exchange_bytes>=file.bytes && left.timings().source_bytes>=fs::file_size(a)+fs::file_size(b),
        "native input transfer bypassed Worker fetch accounting");

    // Invalid native payload passes value-level framing, fails at Worker restore and publishes nothing.
    auto bad=produce;bad.spec.identity.stage_id=2;bad.spec.native_fragment->payload.resize(bad.spec.native_fragment->payload.size()/2);
    right.submit(second.incarnation,bad);auto failed=await(second,bad.spec.identity);
    require(failed.state=="failed" && !failed.result,"bad native payload published a result");
    rejects([&]{right.download(remote_task_key(bad.spec.identity)+"-port-0-part-0",1,root/"bad-result");});
    auto retry=produce;retry.spec.identity.stage_id=2;retry.spec.identity.attempt_id=1;
    right.submit(second.incarnation,retry);success(second,retry);
    auto schema_failure=produce;schema_failure.spec.identity.stage_id=7;
    schema_failure.spec.native_fragment->sources[0].schema[1].type={TypeKind::Varchar,0,0};
    right.submit(second.incarnation,schema_failure);
    auto wrong_schema=await(second,schema_failure.spec.identity);
    require(wrong_schema.state=="failed" && !wrong_schema.result,"native schema mismatch published a result");
    const auto reordered=root/"reordered.parquet";
    oracle.query("COPY (SELECT v,k,unused FROM read_parquet("+sql_string(a.string())+")) TO "+
        sql_string(reordered.string())+" (FORMAT PARQUET)");
    depot.publish("reordered",reordered);
    auto wrong_fields=produce;wrong_fields.spec.identity.stage_id=9;
    wrong_fields.spec.inputs={{reordered,fs::file_size(reordered)}};wrong_fields.spec.input_ports={{1,{0}}};
    wrong_fields.files={{depot.endpoint(),"reordered",fs::file_size(reordered),{},{},InputOrigin::CoordinatorSource}};
    right.submit(second.incarnation,wrong_fields);
    const auto mismapped=await(second,wrong_fields.spec.identity);
    require(mismapped.state=="failed" && !mismapped.result && mismapped.detail.find("physical schema mismatch")!=std::string::npos,
        "same-type reordered field rejection mismatch: state="+mismapped.state+" detail="+mismapped.detail);
    auto empty=produce;empty.spec.identity.stage_id=8;
    empty.spec.inputs={TaskInput{{},0,{},true}};empty.spec.input_ports={{1,{0}}};empty.files={RemoteFile{}};
    right.submit(second.incarnation,empty);
    require(success(second,empty).outputs[0].rows==0,"native empty input produced a row");

    // Same port, different source identities, same shared Worker database and concurrent task connections.
    auto another_source=source("other-source@19");
    auto other=compile("SELECT k,v,unused FROM cspark_fragment_input_1()",{another_source},columns());
    auto one=produce;one.spec.identity.stage_id=3;
    auto two=produce;two.spec.identity.stage_id=4;two.spec.native_fragment=std::move(other);
    right.submit(second.incarnation,one);right.submit(second.incarnation,two);
    success(second,one);auto two_result=success(second,two);
    require(two_result.outputs[0].rows==12002,"concurrent connection source contracts interfered");

    auto cancelled=produce;cancelled.spec.identity.stage_id=5;
    cancelled.spec.native_fragment=compile("SELECT a.k FROM cspark_fragment_input_1() a CROSS JOIN cspark_fragment_input_1() b CROSS JOIN cspark_fragment_input_1() c",
        {source()},{{1,"k",{},true}});
    right.submit(second.incarnation,cancelled);
    require(await(second,cancelled.spec.identity,true).state=="running","cancellation fixture was not running");
    right.cancel(second.incarnation,cancelled.spec.identity);
    const auto stopped=await(second,cancelled.spec.identity);
    require(stopped.state=="cancelled" && !stopped.result,"cancelled native attempt published a result");
    auto after=produce;after.spec.identity.stage_id=6;
    right.submit(second.incarnation,after);success(second,after);
    require(left.close_query(first.incarnation,"native-network") && right.close_query(second.incarnation,"native-network"),
        "native query did not close/drain");
    rejects([&]{left.submit(first.incarnation,produce);});
    rejects([&]{right.download(key(consumed),consumed.outputs[0].bytes,root/"closed-result");});
    std::cout<<"PASS two native Worker processes, exchange files, deduplication, failure/retry, connection isolation and cancel\n";
}
} // namespace
int main(int argc,char **argv) {
    if(argc==3 && std::string(argv[1])=="--worker-buffered") {
        try {
            require(setenv("CSPARK_SHUFFLE_BUFFERING","partitioned",1)==0,"cannot configure native Worker buffered Shuffle");
            fs::path root=argv[2];WorkerServer server({"127.0.0.1",0},"127.0.0.1",root);server.start();
            {std::ofstream ready(root/"ready");ready<<server.endpoint().str()<<' '<<server.incarnation()<<'\n';}
            server.wait();return 0;
        } catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
    }
    const auto root=fs::temp_directory_path()/("cspark-native-network-"+std::to_string(getpid()));
    try {
        require(fs::create_directory(root),"fresh native network directory required");
        if(argc==2 && (std::string(argv[1])=="--subqueries-only" || std::string(argv[1])=="--table-output-only" || std::string(argv[1])=="--raw-sql-only" || std::string(argv[1])=="--generators-only" || std::string(argv[1])=="--scan-only" || std::string(argv[1])=="--join-strategy-only" || std::string(argv[1])=="--adaptive-join-only" || std::string(argv[1])=="--adaptive-skew-only" || std::string(argv[1])=="--auto-join-only" || std::string(argv[1])=="--range-sort-only" || std::string(argv[1])=="--extended-only")) {
            DuckDBExecutor oracle((root/"oracle-spill").string());
            const auto executable=fs::canonical(argv[0]);
            Worker first(executable,root/"first"),second(executable,root/"second");
            if(std::string(argv[1])=="--extended-only") {
                window_stages(root,first,second,oracle);
                advanced_aggregate_stages(root,first,second,oracle);
                set_operation_stages(root,first,second,oracle);
                object_source_stages(root,first,second,oracle);
            }
            else if(std::string(argv[1])=="--range-sort-only")range_sort_stages(root,first,second,oracle);
            else if(std::string(argv[1])=="--auto-join-only")auto_join_stages(root,first,second,oracle);
            else if(std::string(argv[1])=="--adaptive-skew-only")adaptive_skew_stages(root,first,second,oracle);
            else if(std::string(argv[1])=="--adaptive-join-only")adaptive_join_stages(root,first,second,oracle);
            else if(std::string(argv[1])=="--join-strategy-only")join_strategy_stages(root,first,second,oracle);
            else if(std::string(argv[1])=="--scan-only")scan_stages(root,first,second,oracle);
            else if(std::string(argv[1])=="--generators-only")generator_stages(root,first,second,oracle);
            else if(std::string(argv[1])=="--table-output-only")native_table_outputs(root,first,oracle);
            else if(std::string(argv[1])=="--raw-sql-only")raw_sql_stages(root,first,second,oracle);
            else subquery_stages(root,first,second,oracle);
            std::cout<<"PASS native focused network "<<argv[1]<<"\n";
        } else {
            require(argc==1,"unknown native network test arguments");
            run(fs::canonical(argv[0]),root);
        }
        fs::remove_all(root);return 0;
    } catch(const std::exception &error){std::cerr<<error.what()<<"; evidence: "<<root<<'\n';return 1;}
}
