// Read the platform declaration before DuckDB defines its internal __restrict macro.
#include <spawn.h>
#include "../task_plan_fixture.hpp"
#include "../native_task_fragment_fixture.hpp"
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
#include "cspark/master/coordinator_checkpoint.hpp"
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
    task.files = {file};
    return task;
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
    const auto output=query.execute(cspark::test::aggregate_tasks({source},4));
    int64_t value=0;db.query("SELECT SUM(total)::BIGINT FROM read_parquet("+cspark::sql_string(output.string())+")",[&](duckdb_data_chunk chunk){value=*static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)));return true;});
    check(value==4950 && !query.attempts().empty(),"memory query lost result or task state");
    check(!query.request_cancel(),"late cancellation overwrote successful publication");
    for(const auto &entry:fs::recursive_directory_iterator(root/"query")) {
        const auto name=entry.path().filename().string(),ext=entry.path().extension().string();
        check(ext!=".reservation" && ext!=".remote" && ext!=".selected" && name!="execution.context" && name!="stage-rounds" && name!="coordinator.lock","memory query persisted recovery state");
    }
    cspark::test::RegisteredCoordinator failed(root/"failed",{server.endpoint()});
    rejects([&]{failed.execute(cspark::test::aggregate_tasks({root/"missing.parquet"}));},"missing input");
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
