#include "../task_plan_fixture.hpp"
#include "../registered_cluster_fixture.hpp"
#include "../rpc_fixture.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include "cspark/worker/server.hpp"
#include "network_plan_fixture.hpp"
#include "../legacy_planning_api.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/master/registry.hpp"
#include "cspark/master/fifo_queue.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/master/stage_statistics.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/plan/dataset.hpp"
#include "cspark/table/table.hpp"

#include <arpa/inet.h>
#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <csignal>
#include <fcntl.h>
#include <fstream>
#include <future>
#include <iomanip>
#include <iostream>
#include <map>
#include <spawn.h>
#include <poll.h>
#include <sstream>
#include <set>
#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <tuple>
#include <unistd.h>

extern char **environ;
namespace fs = std::filesystem;
using namespace std::chrono_literals;
namespace {
void check(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error(message);
}
void rejects(const std::function<void()> &action, const std::string &message) {
    bool failed = false;
    try { action(); } catch (const std::exception &) { failed = true; }
    check(failed, "accepted " + message);
}

void verify_statistics(const fs::path &job, const cspark::test::RegisteredCoordinator &query) {
    std::ifstream input(job/"stage-statistics.txt");std::string line;
    check(bool(std::getline(input,line)) && line=="cspark_stage_statistics 1","missing live stage statistics");
    check(bool(std::getline(input,line)) && line=="validity published_query_only","statistics without successful publication");
    const auto digest=cspark::fingerprint_local_file(job/"execution.plan").sha256;
    std::set<std::tuple<uint32_t,uint32_t,uint32_t>> selected,expected;
    uint32_t stage=0;
    while(std::getline(input,line)) {
        std::istringstream row(line);std::string kind;row>>kind;
        if(kind=="stage") {
            std::string key,id,hash;row>>stage>>key>>std::quoted(id)>>key>>hash;
            check(id==query.query_id() && hash==digest,"statistics identity changed");
        } else if(kind=="selected") {
            uint32_t task,attempt;check(bool(row>>task>>attempt),"invalid selected statistics");
            check(selected.emplace(stage,task,attempt).second,"duplicate live selected task");
        }
    }
    for(const auto &attempt:query.attempts())if(attempt.state=="selected")
        expected.emplace(attempt.identity.stage_id,attempt.identity.task_id,attempt.identity.attempt_id);
    check(!selected.empty() && selected==expected,"statistics differ from live selected attempts");
    check(!fs::exists(job/"tasks") && !fs::exists(job/"result-coalescing.plan"),"query persisted restart state");
}
void drop_submit_reply(const cspark::Endpoint &endpoint, const std::string &session, const cspark::RemoteTask &task) {
    struct LostReply : cspark::wire::Worker::Service {
        std::unique_ptr<cspark::wire::Worker::Stub> upstream;
        grpc::Status SubmitTask(grpc::ServerContext *, const cspark::wire::SubmitTaskRequest *request,
                                cspark::wire::Ack *response) override {
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now()+std::chrono::seconds(3));
            const auto status=upstream->SubmitTask(&context,*request,response);
            check(status.ok() && response->state()=="accepted","submit was not accepted before losing response");
            return {grpc::StatusCode::UNAVAILABLE,"injected lost submit reply"};
        }
    } proxy;
    proxy.upstream=cspark::wire::Worker::NewStub(grpc::CreateChannel(endpoint.str(),grpc::InsecureChannelCredentials()));
    grpc::ServerBuilder builder;int port=0;
    builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
    builder.RegisterService(&proxy);auto server=builder.BuildAndStart();
    check(server && port>0,"cannot start lost reply proxy");
    auto stub=cspark::wire::Worker::NewStub(grpc::CreateChannel("127.0.0.1:"+std::to_string(port),grpc::InsecureChannelCredentials()));
    grpc::ClientContext context;context.set_deadline(std::chrono::system_clock::now()+std::chrono::seconds(3));
    cspark::wire::SubmitTaskRequest request;request.set_incarnation(session);*request.mutable_task()=cspark::protobuf::to_wire(task);
    cspark::wire::Ack response;
    check(stub->SubmitTask(&context,request,&response).error_code()==grpc::StatusCode::UNAVAILABLE,"lost submit reply was delivered");
    server->Shutdown();server->Wait();
}

struct Worker {
    pid_t pid = -1;
    fs::path root;
    cspark::Endpoint endpoint;
    Worker(const fs::path &executable, fs::path directory) : root(std::move(directory)) {
        fs::create_directories(root);
        const auto fixture_executable = executable.parent_path() / "worker_server_fixture";
        std::vector<std::string> args = {fixture_executable.string(), "serve", "127.0.0.1", "0", root.string()};
        std::vector<char *> argv;
        for (auto &arg : args) argv.push_back(arg.data());
        argv.push_back(nullptr);
        posix_spawn_file_actions_t actions;
        posix_spawn_file_actions_init(&actions);
        posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, (root / "worker.log").c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
        posix_spawn_file_actions_adddup2(&actions, STDOUT_FILENO, STDERR_FILENO);
        const int status = posix_spawn(&pid, fixture_executable.c_str(), &actions, nullptr, argv.data(), environ);
        posix_spawn_file_actions_destroy(&actions);
        check(status == 0, "cannot launch network worker");
        const auto deadline = std::chrono::steady_clock::now() + 10s;
        while (std::chrono::steady_clock::now() < deadline) {
            std::ifstream ready(root / "endpoint");
            std::string address, session;
            if (ready >> address >> session) {
                endpoint = cspark::Endpoint::parse(address);
                try { if (cspark::NetworkClient(endpoint).health() == session) return; } catch (...) {}
            }
            std::this_thread::sleep_for(10ms);
        }
        stop();
        throw std::runtime_error("worker did not become ready: " + root.string());
    }
    void stop() {
        if (pid <= 0) return;
        kill(pid, SIGKILL);
        while (waitpid(pid, nullptr, 0) < 0 && errno == EINTR) {}
        pid = -1;
    }
    ~Worker() { stop(); }
};

std::string scan(const std::vector<fs::path> &files) {
    std::string sql = "read_parquet([";
    for (size_t i = 0; i < files.size(); ++i) {
        if (i) sql += ',';
        sql += cspark::sql_string(files[i].string());
    }
    return sql + "])";
}
int64_t scalar(cspark::DuckDBExecutor &executor, const std::string &sql) {
    int64_t value = -1;
    executor.query(sql, [&](duckdb_data_chunk chunk) {
        value = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0)));
        return true;
    });
    return value;
}
void verify(cspark::DuckDBExecutor &executor, const std::vector<fs::path> &inputs, const fs::path &result,
            const std::string &map_sql = {}) {
    executor.query("CREATE OR REPLACE TEMP VIEW input AS SELECT * FROM " + scan(inputs));
    const auto expected = map_sql.empty() ?
        "SELECT user_id, CAST(SUM(amount) AS DECIMAL(38,0)) AS total FROM input GROUP BY user_id" : map_sql;
    const auto actual = "SELECT * FROM " + scan({result});
    check(scalar(executor, "WITH expected AS MATERIALIZED (" + std::string(expected) +
                 "), actual AS MATERIALIZED (" + actual + ") "
                 "SELECT COUNT(*)::BIGINT FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) "
                 "UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)) differences") == 0,
          "network query differs from single DuckDB");
}

cspark::RemoteTask simple_task(const std::string &query, const cspark::RemoteFile &file) {
    cspark::RemoteTask task;
    task.spec.identity = {query, 0, 0, 0};
    task.spec.inputs = {{"/network/input.parquet", file.bytes}};
    task.spec.local_plan=cspark::test::aggregate_fragment();
    task.spec.input_ports={{0,{0}}};task.spec.output_ports={{0,cspark::OutputLayout::Hash,2,0,1}};
    task.spec.output_directory = "/network/output";
    task.files = {file};
    return task;
}

void run_bound_contract(const fs::path &executable, const fs::path &root) {
    using namespace cspark;
    Worker first(executable, root / "first"), second(executable, root / "second");
    DuckDBExecutor db((root / "fixture-spill").string());
    const auto a = root / "a.parquet", b = root / "b.parquet", empty = root / "empty.parquet";
    db.query("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(11,20),(12,NULL),(11,20)) t(user_id,amount)) TO " + sql_string(a.string()) + " (FORMAT PARQUET)");
    db.query("COPY (SELECT * FROM (VALUES (15::BIGINT,30::BIGINT),(NULL,50),(16,-5)) t(user_id,amount)) TO " + sql_string(b.string()) + " (FORMAT PARQUET)");
    db.query("COPY (SELECT NULL::BIGINT user_id,NULL::BIGINT amount WHERE false) TO " + sql_string(empty.string()) + " (FORMAT PARQUET)");
    BoundPlan p; p.source_name="orders"; p.source_schema=raw_schema();
    PlanExpression key{BoundExprKind::Column,{},1,{},{}}, value{BoundExprKind::Column,{},2,{},{}}, ten{BoundExprKind::Integer,{},0,"10",{}};
    p.nodes={{1,BoundNodeKind::Scan,0,{},{}},
        {2,BoundNodeKind::Filter,1,PlanExpression{BoundExprKind::Compare,{TypeKind::Boolean},0,">",{key,ten}},{}},
        {3,BoundNodeKind::Aggregate,2,{},{{{1,"total",{TypeKind::Decimal,38,0},true},value}}}};
    const TableDefinition source({a,b},p.source_schema);
    const std::vector<Endpoint> workers{first.endpoint,second.endpoint};
    for (unsigned n : {1u,4u}) {
        cspark::test::RegisteredCoordinator query(root / ("sum-"+std::to_string(n)),workers);
        const auto graph=lower_bound_plan(decode_bound_plan(encode_bound_plan(p)),{{"orders",source}},n);
        check(std::find_if(graph.stages.begin(),graph.stages.end(),[&](const auto &s){return s.id==graph.result_stage;})->tasks.size()==1,"global SUM was partitioned into multiple consumers");
        verify(db,{a,b},query.execute(graph),"SELECT CAST(SUM(amount) AS DECIMAL(38,0)) AS total FROM input WHERE user_id>10");
    }
    auto projected=p;projected.nodes.back().kind=BoundNodeKind::Project;
    projected.nodes.back().outputs={{{9,"id",{},true},key}};
    cspark::test::RegisteredCoordinator projection(root / "projection",workers);
    verify(db,{a,b},projection.execute(lower_bound_plan(projected,{{"orders",source}},4)),"SELECT user_id AS id FROM input WHERE user_id>10");
    auto no_values=p;no_values.nodes[1].predicate=PlanExpression{BoundExprKind::IsNull,{TypeKind::Boolean},0,{}, {value}};
    cspark::test::RegisteredCoordinator nulls(root / "nulls",workers);
    const auto null_result=nulls.execute(lower_bound_plan(no_values,{{"orders",source}},4));
    check(scalar(db,"SELECT COUNT(*)::BIGINT FROM read_parquet("+sql_string(null_result.string())+") WHERE total IS NULL")==1,"all-NULL SUM is not one NULL row");
    for (int kind=0;kind<2;++kind) {
        auto empty_source=source;empty_source.files={empty};
        if(kind) {empty_source.files.clear();empty_source.empty_source=true;}
        cspark::test::RegisteredCoordinator query(root / ("empty-"+std::to_string(kind)),workers);
        const auto result=query.execute(lower_bound_plan(p,{{"orders",empty_source}},4));
        check(scalar(db,"SELECT COUNT(*)::BIGINT FROM read_parquet("+sql_string(result.string())+") WHERE total IS NULL")==1,"empty SUM is not one NULL row");
    }
    // Exact large integer arithmetic, above DOUBLE's exact range.
    const auto large=root / "large.parquet";
    db.query("COPY (SELECT * FROM (VALUES (11::BIGINT,9223372036854775807::BIGINT),(12,9223372036854775807)) t(user_id,amount)) TO "+sql_string(large.string())+" (FORMAT PARQUET)");
    cspark::test::RegisteredCoordinator precise(root / "precise",workers);
    verify(db,{large},precise.execute(lower_bound_plan(p,{{"orders",TableDefinition({large},p.source_schema)}})),"SELECT CAST(SUM(amount) AS DECIMAL(38,0)) AS total FROM input WHERE user_id>10");
    // A DECIMAL input lets a tiny fixture hit the same checked SUM state boundary.
    const auto overflow=root / "overflow.parquet";
    db.query("COPY (SELECT 11::BIGINT user_id, CAST('90000000000000000000000000000000000000' AS DECIMAL(38,0)) amount FROM range(2)) TO "+sql_string(overflow.string())+" (FORMAT PARQUET)");
    auto wide=p;wide.source_schema[1].type={TypeKind::Decimal,38,0};wide.nodes.back().outputs[0].expression.type={TypeKind::Decimal,38,0};
    cspark::test::RegisteredCoordinator failure(root / "overflow",workers);
    bool huge_overflow=false;
    try {failure.execute(lower_bound_plan(wide,{{"orders",TableDefinition({overflow},wide.source_schema)}}));}
    catch(const std::exception &e) {huge_overflow=std::string(e.what()).find("Overflow")!=std::string::npos;}
    check(huge_overflow,"SUM did not report backing integer overflow");
    check(!fs::exists(root / "overflow/result.parquet"),"overflow published result");
    const auto edge_a=root / "edge-a.parquet", edge_b=root / "edge-b.parquet";
    for(const auto &path : {edge_a,edge_b})
        db.query("COPY (SELECT 11::BIGINT user_id, CAST('60000000000000000000000000000000000000' AS DECIMAL(38,0)) amount) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
    cspark::test::RegisteredCoordinator decimal_failure(root / "decimal-overflow",workers);
    bool decimal_overflow=false;
    try {decimal_failure.execute(lower_bound_plan(wide,{{"orders",TableDefinition({edge_a,edge_b},wide.source_schema)}}));}
    catch(const std::exception &e) {const std::string detail=e.what();decimal_overflow=detail.find("exceeds declared DECIMAL precision")!=std::string::npos || detail.find("Overflow in SUM of DECIMAL: the result does not fit in DECIMAL(38)")!=std::string::npos;}
    check(decimal_overflow,"SUM did not enforce DECIMAL range across partial states");
    check(!fs::exists(root / "decimal-overflow/result.parquet"),"DECIMAL range overflow published result");
    cspark::test::RegisteredCoordinator retry(root / "retry",workers);
    first.stop(); // Real owned process dies after discovery, before its first submit.
    const auto result=retry.execute(lower_bound_plan(p,{{"orders",source}},4));
    verify(db,{a,b},result,"SELECT CAST(SUM(amount) AS DECIMAL(38,0)) AS total FROM input WHERE user_id>10");
    bool replaced=false;
    for(const auto &a : retry.attempts()) if(a.identity.attempt_id>0 && a.state=="selected") replaced=true;
    check(replaced,"public SUM did not retry after real Worker SIGKILL");
    verify_statistics(root / "retry",retry);
    std::cout<<"PASS public plan network projection/filter/SUM, empty/NULL, exact BIGINT, overflow and real Worker death retry\n";
}

void run_aggregation_v2(const fs::path &executable, const fs::path &root) {
    using namespace cspark;
    Worker first(executable,root/"first"), second(executable,root/"second");
    const std::vector<Endpoint> workers{first.endpoint,second.endpoint};
    DuckDBExecutor db((root/"spill").string());
    const auto a=root/"a.parquet",b=root/"b.parquet",empty=root/"empty.parquet";
    db.query("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(1,20),(2,NULL),(NULL,50),(2,NULL)) t(user_id,amount)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT * FROM (VALUES (1::BIGINT,20::BIGINT),(NULL,-5),(3,-9),(3,NULL)) t(user_id,amount)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT NULL::BIGINT user_id,NULL::BIGINT amount WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
    PlanExpression key{BoundExprKind::Column,{},1,{},{}},value{BoundExprKind::Column,{},2,{}, {}};
    PlanExpression gref{BoundExprKind::Column,{},101,{},{}},sref{BoundExprKind::Column,{TypeKind::Decimal,38,0},102,{}, {}};
    BoundPlan p;p.format_version=2;p.source_name="orders";p.source_schema=raw_schema();
    BoundPlanNode aggregate{2,BoundNodeKind::AggregateSet,1,{},{}};
    aggregate.group=PlanOutput{{101,"__g",{},true},key};
    aggregate.aggregates={{BoundAggregateFunction::Sum,{102,"__sum",{TypeKind::Decimal,38,0},true},value},
        {BoundAggregateFunction::CountStar,{103,"__n",{},false},{}},
        {BoundAggregateFunction::Count,{104,"__nn",{},false},value},
        {BoundAggregateFunction::Min,{105,"__lo",{},true},value},
        {BoundAggregateFunction::Max,{106,"__hi",{},true},value}};
    aggregate.outputs={{{1,"user_id",{},true},gref},{{2,"total",{TypeKind::Decimal,38,0},true},sref}};
    for (uint32_t i=103;i<=106;++i)
        aggregate.outputs.push_back({{i-100,i==103?"n":i==104?"nn":i==105?"lo":"hi",{},i>=105},{BoundExprKind::Column,{},i,{},{}}});
    p.nodes={{1,BoundNodeKind::Scan,0,{},{}},aggregate};
    TableDefinition source({a,b},p.source_schema);
    const auto oracle="SELECT user_id,CAST(SUM(amount) AS DECIMAL(38,0)) AS total,COUNT(*) AS n,COUNT(amount) AS nn,MIN(amount) AS lo,MAX(amount) AS hi FROM input GROUP BY user_id";
    for (unsigned partitions : {1u,4u}) {
        cspark::test::RegisteredCoordinator query(root/("grouped-"+std::to_string(partitions)),workers);
        auto graph=lower_bound_plan(decode_bound_plan(encode_bound_plan(p)),{{"orders",source}},partitions);
        verify(db,{a,b},query.execute(graph),oracle);
        if (partitions == 4) {
            check(!fs::exists(root/"grouped-4"/"result-coalescing.plan"), "normal query persisted AQE restart state");
            size_t selected = 0;
            for (const auto &attempt : query.attempts())
                selected += attempt.identity.stage_id == graph.result_stage && attempt.state == "selected";
            check(selected == 1, "normal query retained uncoalesced final tasks");
            const auto shuffle = std::find_if(graph.stages.begin(), graph.stages.end(), [](const auto &stage) {
                return !stage.tasks.empty() && !stage.tasks[0].input_ports.empty() && stage.tasks[0].input_ports[0].kind == PartitionReadKind::Shuffle;
            });
            check(shuffle != graph.stages.end(), "grouped fixture lacks a Shuffle consumer");
            size_t reduced = 0;
            for (const auto &attempt : query.attempts()) reduced += attempt.identity.stage_id == shuffle->id && attempt.state == "selected";
            check(reduced == 1, "normal query only coalesced the final projection");
            verify_statistics(root/"grouped-4", query);
        }
        check(graph.stages.size()==2 && std::find_if(graph.stages.begin(),graph.stages.end(),[&](const auto &s){return s.id==graph.result_stage;})->tasks.size()==partitions,"v2 aggregate graph incomplete");
        for(const auto &stage:graph.stages) check(stage.operation==TaskOperation::LocalPlan,"aggregate retained a compute SQL task");
    }
    auto global=p;global.nodes.back().group.reset();global.nodes.back().outputs.erase(global.nodes.back().outputs.begin());
    cspark::test::RegisteredCoordinator qglobal(root/"global",workers);
    verify(db,{a,b},qglobal.execute(lower_bound_plan(global,{{"orders",source}},4)),
        "SELECT CAST(SUM(amount) AS DECIMAL(38,0)) AS total,COUNT(*) AS n,COUNT(amount) AS nn,MIN(amount) AS lo,MAX(amount) AS hi FROM input");
    auto hidden=p;hidden.nodes.back().outputs.erase(hidden.nodes.back().outputs.begin()+1);
    hidden.nodes.back().having=PlanExpression{BoundExprKind::Compare,{TypeKind::Boolean},0,">",{sref,{BoundExprKind::Integer,{},0,"0",{}}}};
    cspark::test::RegisteredCoordinator qhidden(root/"hidden-having",workers);
    verify(db,{a,b},qhidden.execute(lower_bound_plan(hidden,{{"orders",source}},4)),
        "SELECT user_id,COUNT(*) AS n,COUNT(amount) AS nn,MIN(amount) AS lo,MAX(amount) AS hi FROM input GROUP BY user_id HAVING SUM(amount)>0");
    for(int no_snapshot=0;no_snapshot<2;++no_snapshot) {
        auto esource=source;esource.files={empty};
        if(no_snapshot){esource.files.clear();esource.empty_source=true;}
        cspark::test::RegisteredCoordinator qg(root/("empty-group-"+std::to_string(no_snapshot)),workers);
        const auto grouped=qg.execute(lower_bound_plan(p,{{"orders",esource}},4));
        check(scalar(db,"SELECT COUNT(*) FROM read_parquet("+sql_string(grouped.string())+")")==0,"empty grouping invented rows");
        cspark::test::RegisteredCoordinator qn(root/("empty-global-"+std::to_string(no_snapshot)),workers);
        const auto result=qn.execute(lower_bound_plan(global,{{"orders",esource}},4));
        check(scalar(db,"SELECT COUNT(*) FROM read_parquet("+sql_string(result.string())+") WHERE total IS NULL AND n=0 AND nn=0 AND lo IS NULL AND hi IS NULL")==1,"empty aggregate NULL/COUNT contract");
    }
    // Tiny DECIMAL fixtures exercise the public API's same scale-zero SUM states.
    auto wide=p;wide.source_schema[1].type={TypeKind::Decimal,38,0};
    auto &root_node=wide.nodes.back();root_node.aggregates.resize(1);root_node.aggregates[0].argument->type={TypeKind::Decimal,38,0};
    root_node.outputs.resize(1); // SUM is hidden behind a false HAVING; still must overflow.
    root_node.having=PlanExpression{BoundExprKind::Compare,{TypeKind::Boolean},0,"<",{sref,{BoundExprKind::Decimal,{TypeKind::Decimal,38,0},0,"0",{}}}};
    const auto edge_a=root/"edge-a.parquet",edge_b=root/"edge-b.parquet",local=root/"local-overflow.parquet";
    for(const auto &path:{edge_a,edge_b}) db.query("COPY (SELECT 1::BIGINT user_id,CAST('60000000000000000000000000000000000000' AS DECIMAL(38,0)) amount) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT 1::BIGINT user_id,CAST('60000000000000000000000000000000000000' AS DECIMAL(38,0)) amount FROM range(2)) TO "+sql_string(local.string())+" (FORMAT PARQUET)");
    for (int kind=0;kind<2;++kind) {
        const auto job=root/(kind?"local-overflow":"merge-overflow");
        cspark::test::RegisteredCoordinator query(job,workers);
        const auto files=kind?std::vector<fs::path>{local}:std::vector<fs::path>{edge_a,edge_b};
        bool overflow=false;
        try {query.execute(lower_bound_plan(wide,{{"orders",TableDefinition(files,wide.source_schema)}},4));}
        catch(const std::exception &e){const std::string detail=e.what();overflow=detail.find("exceeds declared DECIMAL precision")!=std::string::npos || detail.find("Overflow in SUM of DECIMAL: the result does not fit in DECIMAL(38)")!=std::string::npos;}
        check(overflow && !fs::exists(job/"result.parquet"),"hidden aggregate overflow was masked/published");
    }
    // Exercise the same public graph builder with fixed 4-to-2 reads and a
    // deterministic test-driver data loss after all map outputs are selected.
    for (bool loss : {false, true}) {
        auto definition=build_bound_rdds(p,{{"orders",source}},4);
        if(!loss) {
            for(auto &dataset:definition.rdds)if(dataset.partitions==std::vector<uint32_t>({0,1,2,3}))dataset.partitions={0,1};
            for(auto &op:definition.operators)for(auto &dependency:op.inputs)
                if(dependency.kind==DependencyKind::HashExchange)dependency.partition_map={{0,{0,2}},{1,{1,3}}};
        }
        const auto graph=compile_rdd_graph(definition);
        const auto map=std::find_if(graph.stages.begin(),graph.stages.end(),[](const auto &s){return !s.exchanges.empty();});
        const auto merge=std::find_if(graph.stages.begin(),graph.stages.end(),[](const auto &s){
            for(const auto &port:s.tasks[0].input_ports)if(port.kind==PartitionReadKind::Shuffle)return true;
            return false;
        });
        check(map!=graph.stages.end() && merge!=graph.stages.end(),"native aggregate lacks Shuffle boundary");
        const auto job=root/(loss?"coalesced-loss":"coalesced");
        ClusterRegistry registry(3600000);FifoTaskQueue fifo;const auto ticket=fifo.admit("lineage");
        SchedulingHooks hooks;bool removed=false;
        if(loss) {
            NetworkClient client(second.endpoint);const auto instance=client.health();
            registry.register_worker(client.inventory(instance).worker_id,instance,second.endpoint);
            hooks=fifo.scheduling(ticket,registry.scheduling());const auto place=hooks.place_offers;
            check(bool(place),"FIFO resource-offer placement hook missing");
            hooks.place_offers=[&,place,instance](auto &offers,size_t start,const TaskIdentity &id) {
                auto assigned=place(offers,start,id);
                if(assigned && id.stage_id==merge->id && !removed) {
                    const auto key=remote_task_key({id.query_id,map->id,0,0});
                    const auto name=output_file_name(TaskOperation::LocalPlan,map->local_plan->outputs[0].id,0);
                    check(fs::remove(second.root/("session-"+instance)/"tasks"/key/"output"/name),"cannot remove typed coalesced producer block");
                    check(!fs::exists(job/"mirror"),"typed shuffle created Master mirror");removed=true;
                }
                return assigned;
            };
        }
        cspark::test::RegisteredCoordinator query(job,loss?std::vector<Endpoint>{}:std::vector<Endpoint>{second.endpoint},{},hooks);
        verify(db,{a,b},query.execute(graph),oracle);
        if(loss) {
            std::ifstream events(job/"materializations.log");const std::string text{std::istreambuf_iterator<char>(events),std::istreambuf_iterator<char>()};
            check(removed && text.find("invalidated "+std::to_string(map->id)+" 0 0")!=std::string::npos &&
                text.find("ready "+std::to_string(map->id)+" generation 2")!=std::string::npos,"materialization repair lifecycle missing");
            bool repaired=false;
            for(const auto &attempt:query.attempts())repaired|=attempt.identity.stage_id==map->id && attempt.identity.task_id==0 &&
                attempt.identity.attempt_id==1 && attempt.state=="selected";
            check(repaired,"native coalesced lost producer not recomputed");
            check(registry.members().at(0).reserved==0,"lineage repair retained reservations");
            for(const auto &attempt:query.attempts())check(attempt.stage_round>0,"Attempt missing Stage round");
            std::cout<<"PASS shared FIFO typed lineage repair with pending consumer peers and global reservations\n";
        }
        check(merge->tasks.size()==(loss?4u:2u) && std::find_if(graph.stages.begin(),graph.stages.end(),[&](const auto &s){return s.id==graph.result_stage;})->tasks.size()==(loss?4u:2u),
            "coalesced task count did not remain independent of physical buckets");
        verify_statistics(job,query);
    }
    std::cout << "PASS dataset 4-to-2 bucket reads, narrow projection, missing block recomputation and materialization generation\n";
    cspark::test::RegisteredCoordinator retry(root/"retry",workers);
    first.stop(); // Real Worker dies after discovery, before first submission.
    verify(db,{a,b},retry.execute(lower_bound_plan(p,{{"orders",source}},4)),oracle);
    bool replaced=false;
    for(const auto &attempt:retry.attempts()) if(attempt.identity.attempt_id>0 && attempt.state=="selected") replaced=true;
    check(replaced,"v2 grouped aggregate did not replace dead Worker attempt");
    std::cout<<"PASS v2 multi-aggregate, grouped/global/hidden HAVING, NULL/empty, local/merge overflow and real Worker retry\n";
}

void run_concurrent_recovery(const fs::path &executable, const fs::path &root) {
    fs::create_directories(root);
    cspark::DuckDBExecutor db((root/"spill").string());
    const auto a=root/"a.parquet", b=root/"b.parquet";
    db.query("COPY (SELECT i%4::BIGINT user_id,i::BIGINT amount FROM range(32) t(i)) TO "+cspark::sql_string(a.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT i%4::BIGINT user_id,(i+1)::BIGINT amount FROM range(32) t(i)) TO "+cspark::sql_string(b.string())+" (FORMAT PARQUET)");
    Worker worker(executable,root/"worker");
    cspark::NetworkClient client(worker.endpoint);
    const auto instance=client.health();
    auto plan=cspark::test::aggregate_tasks({a,b},1);
    auto source=plan.stages[0], sibling=plan.stages[0], sink=plan.stages[1];
    source.tasks={source.tasks[0]};
    sibling.id=2; sibling.tasks={sibling.tasks[1]}; sibling.tasks[0].id=0;
    cspark::test::slow_fragment(*sibling.local_plan,200000000);
    sibling.exchanges={{3,0,cspark::ExchangeKind::Hash,1,1}};
    cspark::PlanStage middle;middle.id=1;
    middle.local_plan=cspark::test::identity_fragment(cspark::partial_sum_schema());
    cspark::PlanTask task=cspark::test::source_task(0,{{{},cspark::ProducerPartition{0,0,0}}});
    task.input_ports[0].kind=cspark::PartitionReadKind::Shuffle;task.input_ports[0].exchange=1;middle.tasks={task};
    sink.id=3;
    auto fragment=cspark::test::aggregate_fragment(true);fragment.inputs.push_back({1,cspark::partial_sum_schema()});
    cspark::LocalPlanNode peer=fragment.nodes[0];peer.id=2;peer.input_port=1;
    cspark::LocalPlanNode combine;combine.id=3;combine.kind=cspark::LocalNodeKind::UnionAll;
    combine.children={0,2};combine.schema=cspark::partial_sum_schema();
    fragment.nodes[1].children={3};fragment.nodes.insert(fragment.nodes.end(),{peer,combine});sink.local_plan=fragment;
    sink.tasks[0].inputs={{{},cspark::ProducerPartition{1,0,0}},{{},cspark::ProducerPartition{2,0,0}}};
    sink.tasks[0].input_ports={{0,{0},cspark::PartitionReadKind::Narrow,0},{1,{1},cspark::PartitionReadKind::Shuffle,3}};
    plan.stages={source,middle,sibling,sink};plan.result_stage=3;
    cspark::ClusterRegistry registry(3600000);cspark::FifoTaskQueue fifo;
    registry.register_worker(client.inventory(instance).worker_id,instance,worker.endpoint);
    const auto ticket=fifo.admit("concurrent-repair");
    auto hooks=fifo.scheduling(ticket,registry.scheduling());const auto place=hooks.place_offers;
    bool removed=false, repair_started=false, repair_completed=false;
    const auto job=root/"query";
    hooks.place_offers=[&](auto &offers,size_t start,const cspark::TaskIdentity &id) {
        auto assigned=place(offers,start,id);
        if(!assigned)return assigned;
        if(id.stage_id==1 && id.attempt_id==0 && !removed) {
            const auto key=cspark::remote_task_key({id.query_id,0,0,0});
            check(fs::remove(worker.root/("session-"+instance)/"tasks"/key/"output/port-0-part-0.parquet"),"cannot remove concurrent producer output");
            check(!fs::exists(job/"mirror"),"concurrent shuffle created Master mirror");
            removed=true;
        }
        if((id.stage_id==0 || id.stage_id==1) && id.attempt_id==1) {
            check(client.status(instance,{id.query_id,2,0,0}).state=="running","input repair waited for unrelated sibling to finish");
            if(id.stage_id==0)repair_started=true;
            else {
                check(client.status(instance,{id.query_id,0,0,1}).state=="succeeded","producer repair was not complete before downstream retry");
                repair_completed=true;
            }
        }
        return assigned;
    };
    cspark::test::RegisteredCoordinator query(job,{}, {},hooks);
    verify(db,{a,b},query.execute(plan));
    check(removed && repair_started && repair_completed,"concurrent real Worker repair was not exercised");
    std::map<uint32_t,size_t> attempts;
    for(const auto &attempt:query.attempts())++attempts[attempt.identity.stage_id];
    check(attempts[0]==2 && attempts[1]==2 && attempts[2]==1 && attempts[3]==1,"concurrent repair reran an unrelated branch");
    verify_statistics(job,query);
    fifo.close(ticket);
    std::cout<<"PASS real Worker producer repair completes while unrelated sibling remains running\n";
}

// Exercise generated stubs independently of the project client wrapper.
void run_rpc_reuse(const fs::path &root) {
    std::atomic<int> calls{0};
    cspark::NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root / "reuse");
    cspark::test_rpc::EchoService echo(server,
        [&](const std::string &payload) -> std::string {
            ++calls;
            if (payload == "drop") throw cspark::NetworkError("lost reply");
            if (payload == "error") throw std::runtime_error("application error");
            return payload;
        });
    server.start();
    cspark::RpcClient client(server.endpoint(), 500);
    // Long-call stress belongs to transport_rpc; here check the role lifecycle.
    for (int i = 0; i < 100; ++i)
        check(client.health() == server.incarnation(), "reused health mismatch");
    rejects([&] { cspark::test_rpc::echo(client,"error"); }, "application error");
    check(cspark::test_rpc::echo(client,"ok") == "ok", "application error corrupted stream");
    rejects([&] { cspark::test_rpc::echo(client,"drop"); }, "lost reply");
    check(calls == 3, "user request was replayed after lost reply");
    check(client.health() == server.incarnation(), "broken stream was reused");
    const auto file = root / "payload";
    { std::ofstream out(file); out << "payload"; }
    server.publish("payload", file);
    client.download("payload", 7, root / "downloaded");
    check(client.health() == server.incarnation() && client.stats().files_sent == 1,
          "file reply did not preserve frame alignment");
    std::vector<std::shared_ptr<grpc::Channel>> channels;
    for(int i=0;i<8;++i) {
        channels.push_back(grpc::CreateChannel(server.endpoint().str(),grpc::InsecureChannelCredentials()));
        auto stub=cspark::wire::Transport::NewStub(channels.back());
        grpc::ClientContext context;context.set_deadline(std::chrono::system_clock::now()+std::chrono::seconds(1));
        cspark::wire::HealthResponse response;
        check(stub->Health(&context,cspark::wire::Empty{},&response).ok(),"idle channel setup failed");
    }
    check(client.health()==server.incarnation(),"idle channels blocked RPC workers");
    std::cout << "PASS gRPC lifecycle, idle channels, errors, no replay and file transfer\n";
}

void run_lifecycle(const fs::path &root) {
    run_rpc_reuse(root);
    // Exercise both RPC and task waiters, including stop immediately after
    // thread creation and after a completed request. CTest bounds any hang.
    for (int i = 0; i < 40; ++i) {
        const auto exercise = [&](auto &server) {
            server.start();
            if (i % 4 >= 2)
                check(cspark::RpcClient(server.endpoint(), 3000).health() == server.incarnation(),
                      "lifecycle server health mismatch");
        };
        if (i % 2 == 0) {
            cspark::WorkerServer server({"127.0.0.1", 0}, "127.0.0.1", root / ("lifecycle-" + std::to_string(i)));
            exercise(server);
        } else {
            cspark::NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root / ("lifecycle-" + std::to_string(i)));
            exercise(server);
        }
    }
}

}

void run_memory_state(const fs::path &root) {
    cspark::DuckDBExecutor db((root/"fixture-spill").string());
    const auto source=root/"input.parquet";
    db.query("COPY (SELECT i::BIGINT user_id, i::BIGINT amount FROM range(100) t(i)) TO "+cspark::sql_string(source.string())+" (FORMAT PARQUET)");
    cspark::WorkerServer server({"127.0.0.1",0},"127.0.0.1",root/"worker");server.start();
    cspark::test::RegisteredCoordinator query(root/"query",{server.endpoint()});
    const auto output=query.aggregate({source},4);
    int64_t value=0;db.query("SELECT SUM(total)::BIGINT FROM read_parquet("+cspark::sql_string(output.string())+")",[&](duckdb_data_chunk chunk){value=*static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)));return true;});
    check(value==4950 && !query.attempts().empty(),"memory query lost result or task state");
    check(!query.request_cancel(),"late cancellation overwrote successful publication");
    for(const auto &entry:fs::recursive_directory_iterator(root/"query")) {
        const auto name=entry.path().filename().string(),ext=entry.path().extension().string();
        check(ext!=".reservation" && ext!=".remote" && ext!=".selected" && name!="execution.context" && name!="stage-rounds" && name!="coordinator.lock","memory query persisted recovery state");
    }
    cspark::test::RegisteredCoordinator failed(root/"failed",{server.endpoint()});
    rejects([&]{failed.aggregate({root/"missing.parquet"});},"missing input");
    check(!fs::exists(root/"failed/query.failed") && !fs::exists(root/"failed/tasks"),"failed query wrote recovery authority");
    check(!failed.request_cancel(true),"pre-commit cancellation overwrote failed execution");
    cspark::NetworkServer depot({"127.0.0.1",0},"127.0.0.1",root/"replay-source");
    depot.publish("source",source);depot.start();
    const auto request=simple_task("dispatch-replay",{depot.endpoint(),"source",fs::file_size(source),{},{},cspark::InputOrigin::Unknown});
    cspark::NetworkClient client(server.endpoint());const auto session=client.health();
    drop_submit_reply(server.endpoint(),session,request);
    client.submit(session,request);
    const auto deadline=std::chrono::steady_clock::now()+10s;
    do {
        const auto status=client.status(session,request.spec.identity);
        if(status.state=="succeeded") {check(status.executions==1,"lost reply executed same Attempt twice");break;}
        check(status.state!="failed" && std::chrono::steady_clock::now()<deadline,"lost reply task failed/timed out");
        std::this_thread::sleep_for(5ms);
    } while(true);
    check(client.close_query(session,"dispatch-replay"),"replayed query did not close");
    std::cout<<"PASS memory-only outcomes, lost submit reply deduplication and no restart state\n";
}
int main(int argc, char **argv) {
    const auto root = fs::temp_directory_path() / ("cspark network 'quoted'-" + std::to_string(getpid()));
    try {
        if (argc == 3 && std::string(argv[1]) == "--memory") {check(fs::create_directory(root),"fresh memory directory required");run_memory_state(root);fs::remove_all(root);return 0;}
        if (argc == 3 && std::string(argv[1]) == "--lifecycle") {
            check(fs::create_directory(root), "fresh lifecycle test directory required");
            run_lifecycle(root); fs::remove_all(root); return 0;
        }
        if (argc == 3 && std::string(argv[1]) == "--dag-recovery") {
            check(fs::create_directory(root), "fresh recovery test directory required");
            run_concurrent_recovery(fs::canonical(argv[2]),root/"concurrent-repair"); fs::remove_all(root); return 0;
        }
        if (argc == 3 && std::string(argv[1]) == "--aggregate-v2") {
            check(fs::create_directory(root), "fresh aggregate test directory required");
            run_aggregation_v2(fs::canonical(argv[2]),root); fs::remove_all(root); return 0;
        }
        if (argc == 3 && std::string(argv[1]) == "--legacy-plan-fixture") {
            check(fs::create_directory(root), "fresh bound test directory required");
            run_bound_contract(fs::canonical(argv[2]),root); fs::remove_all(root); return 0;
        }
        if (argc == 4 && std::string(argv[1]) == "--consumer-state") {
            cspark::NetworkClient client(cspark::Endpoint::parse(argv[2]));
            std::cout << client.status(client.health(), {argv[3], 1, 0, 0}).state << '\n';
            return 0;
        }
        check(argc == 2 && fs::create_directory(root), "expected executable and fresh test directory");
        run_lifecycle(root);
        run_concurrent_recovery(fs::canonical(argv[1]),root/"concurrent-repair");
        run_memory_state(root);
    } catch (const std::exception &error) {
        std::cerr << error.what() << "\nArtifacts: " << root << '\n';
        return 1;
    }
    fs::remove_all(root);
    return 0;
}
