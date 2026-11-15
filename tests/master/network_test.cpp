#include "../schema_fixture.hpp"
// Read the platform declaration before DuckDB defines its internal __restrict macro.
#include <spawn.h>
#include "../native_resource_fixture.hpp"
#include "../registered_cluster_fixture.hpp"
#include "../rpc_fixture.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include "cspark/worker/server.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/master/registry.hpp"
#include "cspark/master/fifo_queue.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/master/stage_statistics.hpp"
#include "cspark/master/adaptive_plan_state.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/storage/immutable_file.hpp"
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

void verify_statistics(const fs::path &job, const cspark::test::RegisteredCoordinator &query, const cspark::ExecutionPlan &plan) {
    std::ifstream input(job/"stage-statistics.txt");std::string line;
    check(bool(std::getline(input,line)) && line=="cspark_stage_statistics 1","missing live stage statistics");
    check(bool(std::getline(input,line)) && line=="validity published_query_only","statistics without successful publication");
    const auto digest=cspark::make_plan_snapshot(plan,query.query_id())->sha256();
    check(!fs::exists(job/"execution.plan") && !fs::exists(job/"plan.txt"),"query persisted a diagnostic plan");
    std::set<std::tuple<uint32_t,uint32_t,uint32_t>> selected,expected;
    uint32_t stage=0;
    while(std::getline(input,line)) {
        std::istringstream row(line);std::string kind;row>>kind;
        if(kind=="stage") {
            std::string key,id,hash;row>>stage>>key>>std::quoted(id)>>key>>hash;
            check(id==query.query_id() && hash.size()==64 && hash==digest,"statistics identity changed");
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

cspark::RemoteTask simple_task(const std::string &query, const fs::path &file) {
    cspark::RemoteTask task;
    task.spec.identity = {query, 0, 0, 0};
    task.spec.inputs = {{{},0,"file://"+file.string()}};
    const cspark::TableDefinition source({"/fixture/input.parquet"},cspark::raw_schema());
    auto bound=cspark::test::scan_query_fixture("replay_input",source);
    auto &block=bound.native_blocks.front();block.aggregation=true;
    const auto key=cspark::test::query_column(bound,1,"user_id");block.groups={key};
    const cspark::DataType decimal{cspark::TypeKind::Decimal,38,0};
    block.aggregates={{"sum",decimal,{cspark::cast_expression(cspark::test::query_column(bound,1,"amount"),decimal)}}};
    cspark::test::query_outputs(bound,{{"user_id",key},{"partial_sum",cspark::test::aggregate_reference(decimal,1)}});
    task.spec.native_fragment=cspark::test::fixed_task_fragment(bound,{{"replay_input",source}});
    task.spec.input_ports={{task.spec.native_fragment->sources.at(0).port,{0}}};
    task.spec.output_ports={{0,cspark::OutputLayout::Hash,2,0,1}};
    task.spec.output_directory = "/network/output";
    task.files = {{}};
    return task;
}

// The fixture owns this fixed Stage/Task topology; only computation is bound
// and encoded by production APIs. No distributed strategy is selected here.
cspark::NativeQuery aggregate_query(const cspark::TableDefinition &source, bool final = false) {
    using namespace cspark;
    auto query=test::scan_query_fixture("task_input",source);
    auto &block=query.native_blocks.front();block.aggregation=true;
    const auto key=test::query_column(query,1,"user_id");block.groups={key};
    const DataType decimal{TypeKind::Decimal,38,0};
    block.aggregates={{"sum",decimal,{cast_expression(test::query_column(query,1,source.schema[1].name),decimal)}}};
    test::query_outputs(query,{{"user_id",key},{final?"total":"partial_sum",test::aggregate_reference(decimal,1)}});
    return query;
}
cspark::ExecutionPlan aggregate_plan(const std::vector<fs::path> &files, uint32_t partitions = 2) {
    using namespace cspark;
    const TableDefinition input({"/fixture/input.parquet"},raw_schema());
    const TableDefinition partial({"/fixture/partial.parquet"},partial_sum_schema());
    ExecutionPlan plan;plan.partition_count=partitions;
    PlanStage map;map.native_fragment=test::fixed_task_fragment(aggregate_query(input),{{"task_input",input}});
    map.exchanges={{1,0,ExchangeKind::Hash,partitions,1}};
    for(const auto &file:files) {
        PlanTask task;task.id=map.tasks.size();task.inputs={{"file://"+fs::absolute(file).lexically_normal().string(), {}}};
        task.input_ports={{map.native_fragment->sources.at(0).port,{0}}};
        task.output_ports={{0,OutputLayout::Hash,partitions,0,1}};map.tasks.push_back(std::move(task));
    }
    PlanStage reduce;reduce.id=1;
    reduce.native_fragment=test::fixed_task_fragment(aggregate_query(partial,true),{{"task_input",partial}});
    for(uint32_t bucket=0;bucket<partitions;++bucket) {
        PlanTask task;task.id=bucket;
        PlanInputPort port;port.port=reduce.native_fragment->sources.at(0).port;port.kind=PartitionReadKind::Shuffle;port.exchange=1;
        for(const auto &producer:map.tasks) {
            port.inputs.push_back(task.inputs.size());task.inputs.push_back({{},ProducerPartition{0,producer.id,bucket,0}});
        }
        task.input_ports={port};task.output_ports={{0,OutputLayout::Single,1,0,0}};reduce.tasks.push_back(std::move(task));
    }
    plan.stages={map,reduce};plan.result_stage=1;return plan;
}
cspark::NativeTaskFragment combined_fragment() {
    using namespace cspark;
    const TableDefinition source({"/fixture/partial.parquet"},partial_sum_schema());
    auto query=test::scan_query_fixture("left",source);
    auto right=query.native_blocks.front();right.inputs[0].source=2;
    query.relational->relations.push_back({2,"right","s",TableDefinition({},source.schema)});
    NativeQueryBlock combined;combined.kind=NativeQueryKind::UnionAll;
    combined.left=1;combined.right=2;combined.output_schema=source.schema;
    NativeQueryBlock result;result.inputs={{0,3,"u",source.schema}};
    result.joins={{1,0,0,NativeJoinKind::Inner,{}}};result.join_root=1;result.aggregation=true;
    const auto key=bind_column(1,"u",source.schema,"user_id");result.groups={key};
    const DataType decimal{TypeKind::Decimal,38,0};
    result.aggregates={{"sum",decimal,{bind_column(1,"u",source.schema,"partial_sum")}}};
    result.projections={{"user_id",key},{"total",test::aggregate_reference(decimal,1)}};result.output_schema=total_schema();
    query.native_blocks={query.native_blocks.front(),right,combined,result};query.native_root=4;
    return test::fixed_task_fragment(query,{{"left",source},{"right",source}});
}

void run_concurrent_recovery(const fs::path &executable, const fs::path &root) {
    const auto storage=std::getenv("CSPARK_SHUFFLE_OUTPUT_MEMORY_BYTES");
    check(storage && (std::string(storage)=="0" || std::string(storage)=="1"),
        "recovery fixture requires explicit file (0) or managed spill (1) storage");
    const bool managed=std::string(storage)=="1";
    fs::create_directories(root);
    cspark::DuckDBExecutor db((root/"spill").string());
    const auto a=root/"a.parquet", b=root/"b.parquet";
    db.query("COPY (SELECT i%4::BIGINT user_id,i::BIGINT amount FROM range(32) t(i)) TO "+cspark::sql_string(a.string())+" (FORMAT PARQUET)");
    db.query("COPY (SELECT i%4::BIGINT user_id,(i+1)::BIGINT amount FROM range(32) t(i)) TO "+cspark::sql_string(b.string())+" (FORMAT PARQUET)");
    Worker worker(executable,root/"worker");
    cspark::NetworkClient client(worker.endpoint);
    const auto instance=client.health();
    auto plan=aggregate_plan({a,b},1);
    auto source=plan.stages[0], sibling=plan.stages[0], sink=plan.stages[1];
    source.tasks={source.tasks[0]};
    sibling.id=2; sibling.tasks={sibling.tasks[1]}; sibling.tasks[0].id=0;
    const cspark::TableDefinition raw({"/fixture/input.parquet"},cspark::raw_schema());
    auto delayed=cspark::test::delayed_query_fixture(aggregate_query(raw),200000000);
    auto &work=delayed.native_blocks[1].aggregates[0];
    work.arguments[0]=cspark::cast_expression(work.arguments[0],work.type);
    sibling.native_fragment=cspark::test::fixed_task_fragment(delayed,{{"task_input",raw}});
    sibling.tasks[0].input_ports[0].port=sibling.native_fragment->sources.at(0).port;
    // The Union aggregate needs the complete sibling bag. One Gather file
    // preserves the old single-bucket edge without changing the Stage graph.
    sibling.exchanges={{3,0,cspark::ExchangeKind::Gather,1,0}};
    sibling.tasks[0].output_ports={{0,cspark::OutputLayout::Single,1,0,0}};
    cspark::PlanStage middle;middle.id=1;
    const cspark::TableDefinition partial({"/fixture/partial.parquet"},cspark::partial_sum_schema());
    middle.native_fragment=cspark::test::fixed_task_fragment(cspark::test::scan_query_fixture("middle",partial),{{"middle",partial}});
    cspark::PlanTask task;task.id=0;task.inputs={{{},cspark::ProducerPartition{0,0,0}}};
    task.input_ports={{middle.native_fragment->sources.at(0).port,{0},cspark::PartitionReadKind::Shuffle,1}};
    task.output_ports={{0,cspark::OutputLayout::Single,1,0,0}};middle.tasks={task};
    sink.id=3;sink.native_fragment=combined_fragment();
    sink.tasks[0].inputs={{{},cspark::ProducerPartition{1,0,0}},{{},cspark::ProducerPartition{2,0,0}}};
    sink.tasks[0].input_ports.clear();
    for(const auto &input:sink.native_fragment->sources) {
        check(input.identity=="left" || input.identity=="right","unknown combined source");
        const bool left=input.identity=="left";
        sink.tasks[0].input_ports.push_back({input.port,{left?0u:1u},left?cspark::PartitionReadKind::Narrow:cspark::PartitionReadKind::Gather,left?0u:3u});
    }
    plan.stages={source,middle,sibling,sink};plan.result_stage=3;
    // This fixture registers directly and has no status-notification transport.
    // Advertise polling, as RegisteredWorkers does for membership-only hosts.
    cspark::ClusterRegistry registry(3600000, 500, [](const auto &endpoint, const auto &incarnation) {
        auto inventory = cspark::NetworkClient(endpoint, 500).inventory(incarnation);
        inventory.task_status_protocol = 0;
        return inventory;
    });
    cspark::FifoTaskQueue fifo;
    registry.register_worker(client.inventory(instance).worker_id,instance,worker.endpoint);
    const auto ticket=fifo.admit("concurrent-repair");
    auto hooks=fifo.scheduling(ticket,registry.scheduling());const auto place=hooks.place_offers;
    bool removed=false, repair_started=false, repair_completed=false;
    const auto job=root/"query";
    hooks.place_offers=[&](auto &offers,size_t start,const cspark::TaskIdentity &id) {
        if(id.stage_id==1 && id.attempt_id==0 && !removed) {
            // This scenario requires a RUNNING unrelated sibling before
            // injecting FetchFailed. Independent preparation may make the
            // consumer ready before that sibling's first Submit is accepted.
            const cspark::TaskIdentity sibling_id{id.query_id,2,0,0};
            const auto inventory=client.inventory(instance);
            if(std::find(inventory.active_attempts.begin(),inventory.active_attempts.end(),
                    cspark::remote_task_key(sibling_id))==inventory.active_attempts.end() ||
                client.status(instance,sibling_id).state!="running") return decltype(place(offers,start,id)){};
        }
        auto assigned=place(offers,start,id);
        if(!assigned)return assigned;
        if(id.stage_id==1 && id.attempt_id==0 && !removed) {
            const auto key=cspark::remote_task_key({id.query_id,0,0,0});
            if(managed) {
                // The managed recovery entry deliberately uses a sub-page
                // memory budget: the selected block has only a spill copy.
                const auto status=client.status(instance,{id.query_id,0,0,0});
                check(bool(status.result),"producer result missing before managed block loss");
                const auto hashes=client.output_hashes(instance,*status.result);
                check(hashes.size()==1,"managed loss fixture changed output layout");
                unsigned deleted=0;
                for(const auto &file:fs::directory_iterator(worker.root/("session-"+instance)/"tasks"/key/"shuffle-blocks"))
                    if(cspark::fingerprint_local_file(file.path()).sha256==hashes.front()) {
                        check(fs::remove(file.path()),"cannot remove selected managed spill");++deleted;
                    }
                check(deleted==1,"selected managed block loss was not injected exactly once");
            } else check(fs::remove(worker.root/("session-"+instance)/"tasks"/key/"output/port-0-part-0.parquet"),"cannot remove concurrent producer output");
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
    verify_statistics(job,query,plan);
    const auto cleanup_deadline=std::chrono::steady_clock::now()+10s;
    while(!client.close_query(instance,query.query_id())) {
        check(std::chrono::steady_clock::now()<cleanup_deadline,"repaired query cleanup did not drain");
        std::this_thread::sleep_for(5ms);
    }
    for(const auto &attempt:query.attempts())
        check(!fs::exists(worker.root/("session-"+instance)/"tasks"/cspark::remote_task_key(attempt.identity)),
            "closed repaired query retained an Attempt payload directory");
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
    {
        // A one-task query must close only its participant, even though both
        // Workers are registered and available throughout execution.
        const auto directory=root/"participant-cleanup";
        cspark::DuckDBExecutor db((directory/"spill").string());
        const auto file=directory/"input.parquet";
        db.query("COPY (SELECT 1::BIGINT user_id,2::BIGINT amount) TO "+cspark::sql_string(file.string())+" (FORMAT PARQUET)");
        cspark::WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory/"first");first.start();
        cspark::WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory/"second");second.start();
        const cspark::TableDefinition source({file},cspark::raw_schema());
        cspark::PlanStage stage;
        stage.native_fragment=cspark::test::fixed_task_fragment(cspark::test::scan_query_fixture("input",source),{{"input",source}});
        cspark::PlanTask task;task.inputs={{"file://"+file.string(),{}}};
        task.input_ports={{stage.native_fragment->sources.at(0).port,{0}}};
        task.output_ports={{0,cspark::OutputLayout::Single,1,0,0}};stage.tasks={task};
        cspark::ExecutionPlan plan;plan.stages={stage};
        cspark::test::RegisteredCoordinator query(directory/"query",{first.endpoint(),second.endpoint()});
        const auto output=query.execute(plan);
        check(scalar(db,"SELECT amount FROM read_parquet("+cspark::sql_string(output.string())+")")==2,
            "participant cleanup changed query output");
        std::set<std::string> participants;
        for(const auto &attempt:query.attempts())participants.insert(attempt.worker.str());
        check(participants.size()==1,"one-task query used multiple Workers");
        const auto late=simple_task(query.query_id(),file);
        for(auto *worker:{&first,&second}) {
            cspark::NetworkClient client(worker->endpoint());
            if(participants.count(worker->endpoint().str()))
                rejects([&]{client.submit(worker->incarnation(),late);},"late submission to closed participant");
            else {
                client.submit(worker->incarnation(),late);
                const auto deadline=std::chrono::steady_clock::now()+5s;
                while(!client.close_query(worker->incarnation(),late.spec.identity.query_id)) {
                    check(std::chrono::steady_clock::now()<deadline,"unused Worker test cleanup deadline");
                    std::this_thread::sleep_for(5ms);
                }
            }
        }
    }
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
    const auto output=query.execute(aggregate_plan({source},4));
    check(!fs::exists(root/"query"/"depot"),"query created a master source depot");
    int64_t value=0;db.query("SELECT SUM(total)::BIGINT FROM read_parquet("+cspark::sql_string(output.string())+")",[&](duckdb_data_chunk chunk){value=*static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)));return true;});
    check(value==4950 && !query.attempts().empty(),"memory query lost result or task state");
    check(!query.request_cancel(),"late cancellation overwrote successful publication");
    cspark::test::RegisteredCoordinator missing(root/"missing-query",{server.endpoint()});
    bool storage_failed=false;
    try {missing.execute(aggregate_plan({root/"missing-storage.parquet"},1));}
    catch(const std::exception &error) {storage_failed=std::string(error.what()).find("shared local input missing")!=std::string::npos;}
    check(storage_failed && !missing.attempts().empty() && !fs::exists(root/"missing-query"/"depot"),
        "missing storage was not rejected by Worker or master supplied a fallback");
    for(const auto &entry:fs::recursive_directory_iterator(root/"query")) {
        const auto name=entry.path().filename().string(),ext=entry.path().extension().string();
        check(ext!=".reservation" && ext!=".remote" && ext!=".selected" && name!="execution.context" && name!="stage-rounds" && name!="coordinator.lock","memory query persisted recovery state");
    }
    cspark::test::RegisteredCoordinator failed(root/"failed",{server.endpoint()});
    rejects([&]{failed.execute(aggregate_plan({root/"missing.parquet"}));},"missing input");
    check(!fs::exists(root/"failed/query.failed") && !fs::exists(root/"failed/tasks"),"failed query wrote recovery authority");
    check(!failed.request_cancel(true),"pre-commit cancellation overwrote failed execution");
    const auto request=simple_task("dispatch-replay",source);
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
    const auto close_deadline=std::chrono::steady_clock::now()+5s;
    while(!client.close_query(session,"dispatch-replay")) {
        check(std::chrono::steady_clock::now()<close_deadline,"replayed query did not close");
        std::this_thread::sleep_for(5ms);
    }
    std::cout<<"PASS memory-only outcomes, lost submit reply deduplication and no restart state\n";
}
void run_sparse_worker_loss(const fs::path &executable, const fs::path &root) {
    using namespace cspark;
    fs::create_directories(root);
    DuckDBExecutor db((root / "spill").string());
    const auto source = root / "input.parquet";
    db.query("COPY (SELECT 7::BIGINT user_id, 11::BIGINT amount) TO " + sql_string(source.string()) + " (FORMAT PARQUET)");
    Worker primary(executable, root / "primary"), replacement(executable, root / "replacement");
    NetworkClient client(primary.endpoint, 500);
    const auto incarnation = client.health();
    constexpr uint32_t buckets = 65;
    auto plan = aggregate_plan({source}, buckets);
    bool lost = false, replay_reserved = false;
    SchedulingHooks hooks;
    hooks.reserve = [&](const SchedulingWorker &worker, const TaskIdentity &id) {
        const bool original = worker.endpoint.str() == primary.endpoint.str();
        if (id.stage_id == 0) {
            if (!lost) return original;
            if (original) return false;
            check(id.attempt_id == 1, "sparse producer did not advance its Attempt");
            replay_reserved = true;
            return true;
        }
        if (!lost) {
            // The DAG has already accepted the complete sparse producer and
            // is offering its consumer. Kill the actual producing process.
            const auto status = client.status(incarnation, {id.query_id, 0, 0, 0});
            check(status.state == "succeeded" && status.result && status.result->outputs.size() == buckets,
                "worker loss fixture did not select a full sparse manifest");
            const auto empty = std::count_if(status.result->outputs.begin(), status.result->outputs.end(),
                [](const auto &file) { return !file.rows && !file.bytes; });
            check(empty == buckets - 1, "worker loss fixture did not produce sparse buckets");
            primary.stop();
            lost = true;
        }
        // The existing consumer can still read the accepted empty buckets.
        // Its nonempty read forces repair if the producer is already gone.
        return !original;
    };
    test::RegisteredCoordinator query(root / "query", {primary.endpoint, replacement.endpoint}, {}, hooks);
    verify(db, {source}, query.execute(plan));
    check(lost && replay_reserved, "worker loss did not exercise sparse producer re-dispatch");
    unsigned invalidated = 0, selected = 0;
    for (const auto &attempt : query.attempts()) {
        if (attempt.identity.stage_id != 0) continue;
        if (attempt.identity.attempt_id == 0 && attempt.state == "invalidated") ++invalidated;
        if (attempt.identity.attempt_id == 1 && attempt.state == "selected" &&
            attempt.worker.str() == replacement.endpoint.str()) ++selected;
    }
    check(invalidated == 1 && selected == 1, "lost sparse producer did not converge on exactly one replacement");
    std::cout << "PASS sparse Shuffle producer re-dispatched after Worker SIGKILL\n";
}
int main(int argc, char **argv) {
    const auto root = fs::temp_directory_path() / ("cspark network 'quoted'-" + std::to_string(getpid()));
    try {
        if (argc == 3 && std::string(argv[1]) == "--memory") {
            check(fs::create_directory(root), "fresh memory directory required");
            run_memory_state(root);
            run_sparse_worker_loss(fs::canonical(argv[2]), root / "sparse-loss");
            fs::remove_all(root);
            return 0;
        }
        if (argc == 3 && std::string(argv[1]) == "--lifecycle") {
            check(fs::create_directory(root), "fresh lifecycle test directory required");
            run_lifecycle(root); fs::remove_all(root); return 0;
        }
        if (argc == 3 && std::string(argv[1]) == "--dag-recovery") {
            check(fs::create_directory(root), "fresh recovery test directory required");
            run_concurrent_recovery(fs::canonical(argv[2]),root/"concurrent-repair"); fs::remove_all(root); return 0;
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
