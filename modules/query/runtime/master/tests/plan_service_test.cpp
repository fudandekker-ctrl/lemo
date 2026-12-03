#include "lemo/catalog/metadata_client.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "../../../../../tests/log_gate_fixture.hpp"
#include "../../../../../tests/remote_result_fixture.hpp"
#include "../../../../../tests/schema_fixture.hpp"
#include "../../../../../tests/rpc_fixture.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/protocol/task.hpp"
#include "lemo/cli/sql_execution.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include "lemo/cli/query_planning.hpp"
#include "lemo/adaptive/native_planning.hpp"
#include "lemo/compilation/table_output.hpp"
#include "../../../../../tests/native_query_fixture.hpp"
#include "lemo/master/adaptive_plan_state.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/registration.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/transport/client.hpp"
#include "lemo/protocol/result_batch.hpp"
#include "lemo/protocol/query_status.hpp"
#include "lemo/protocol/read_context.hpp"
#include "lemo/common/cancellation.hpp"
#include <atomic>
#include <algorithm>
#include <grpcpp/grpcpp.h>
#include <chrono>
#include <functional>
#include <future>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <set>
#include <thread>
#include <unistd.h>
using namespace lemo;
using lemo::test::read_remote_result;
namespace fs=std::filesystem;
namespace {
void check(bool ok,const char *message) { if (!ok) throw std::runtime_error(message); }
std::string quote(const std::string &value) { std::ostringstream out;out<<std::quoted(value);return out.str(); }
void rejects(const std::function<void()> &action) {
    try { action(); } catch(const std::exception &) { return; }
    throw std::runtime_error("invalid plan request accepted");
}
template<class Fetch>
QueryStatus query_status_until(Fetch fetch,std::chrono::steady_clock::time_point deadline) {
    for (;;) {
        check(std::chrono::steady_clock::now()<deadline,"planning fixture status deadline");
        try {
            auto status=fetch();
            check(std::chrono::steady_clock::now()<deadline,"planning fixture status deadline");
            return status;
        } catch(const WorkerBusy &) {
            std::this_thread::sleep_until(std::min(deadline,std::chrono::steady_clock::now()+std::chrono::milliseconds(1)));
        }
    }
}
class BusyStatusFixture final : public wire::Cluster::Service {
public:
    std::atomic<unsigned> calls{0};std::atomic<bool> wrong_identity{false};
    grpc::Status QueryStatus(grpc::ServerContext *,const wire::QueryId *in,wire::QueryStatus *out) override {
        if(in->request_id()!="q-busy-fixture")wrong_identity=true;
        if(++calls<=3)return {grpc::StatusCode::RESOURCE_EXHAUSTED,"fixture contention"};
        out->set_id(in->request_id());out->set_state("failed");out->set_phase("planning");
        out->set_sqlstate("22012");return grpc::Status::OK;
    }
};
void status_polling_contract() {
    BusyStatusFixture service;grpc::ServerBuilder builder;int port=0;
    builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
    builder.RegisterService(&service);auto server=builder.BuildAndStart();
    check(bool(server) && port>0,"busy status fixture did not listen");
    // Destroy the server before its service, including on an assertion failure.
    struct Stop {grpc::Server &server;~Stop(){server.Shutdown();server.Wait();}} stop{*server};
    ClusterClient client({"127.0.0.1",static_cast<uint16_t>(port)},1000);
    const auto recovered=query_status_until([&]{return client.query_status("q-busy-fixture");},
        std::chrono::steady_clock::now()+std::chrono::seconds(5));
    check(service.calls==4 && !service.wrong_identity && recovered.state=="failed" && recovered.sqlstate=="22012",
        "busy retry changed query identity or authoritative failure");
    unsigned calls=0;
    try {
        (void)query_status_until([&]()->QueryStatus {++calls;throw NetworkError("ordinary status failure");},
            std::chrono::steady_clock::now()+std::chrono::seconds(5));
        throw std::runtime_error("ordinary status error was swallowed");
    } catch(const NetworkError &) {check(calls==1,"ordinary status failure retried");}
    calls=0;bool expired=false;
    try {(void)query_status_until([&]()->QueryStatus {++calls;return {};},std::chrono::steady_clock::now());}
    catch(const std::runtime_error &error){expired=std::string(error.what())=="planning fixture status deadline";}
    check(expired && calls==0,"expired status deadline started an RPC");
    expired=false;
    try {(void)query_status_until([]()->QueryStatus {throw WorkerBusy("persistent fixture contention");},
        std::chrono::steady_clock::now()+std::chrono::milliseconds(5));}
    catch(const std::runtime_error &error){expired=std::string(error.what())=="planning fixture status deadline";}
    check(expired,"persistent busy did not preserve the status deadline");
}
struct QueryWaitGate {
    std::mutex mutex;std::condition_variable changed;size_t entered=0;bool opened=false;
    void open(){std::lock_guard<std::mutex> guard(mutex);opened=true;changed.notify_all();}
    void await(size_t count) {
        std::unique_lock<std::mutex> guard(mutex);
        check(changed.wait_for(guard,std::chrono::seconds(5),[&]{return entered>=count;}),"wait fixture planner did not enter");
    }
    CompiledQuery plan(const NativeQuery &,uint32_t,const std::string &,const PlanningCheck &check_cancelled) {
        {std::unique_lock<std::mutex> guard(mutex);++entered;changed.notify_all();changed.wait(guard,[&]{return opened;});}
        check_cancelled();throw ClusterQueryError("22012","wait fixture authoritative failure");
    }
};
struct PendingQueryWait {
    std::mutex mutex;std::condition_variable changed;grpc::ClientContext *context=nullptr;bool cancelled=false;
    wire::QueryStatus response;std::future<grpc::Status> reply;
    PendingQueryWait(const Endpoint &endpoint,const std::string &id,int timeout=3000) {
        reply=std::async(std::launch::async,[this,endpoint,id,timeout] {
            auto stub=wire::Cluster::NewStub(transport_detail::channel_for(endpoint));
            wire::WaitQueryRequest request;request.set_request_id(id);request.set_wait_ms(1000);
            const auto deadline=std::chrono::system_clock::now()+std::chrono::milliseconds(timeout);
            for(;;) {
                grpc::ClientContext call;call.set_deadline(deadline);
                {std::lock_guard<std::mutex> guard(mutex);
                    if(cancelled)return grpc::Status(grpc::StatusCode::CANCELLED,"fixture cancelled");
                    context=&call;}
                auto result=stub->WaitQuery(&call,request,&response);
                std::unique_lock<std::mutex> guard(mutex);context=nullptr;
                if(result.error_code()!=grpc::StatusCode::RESOURCE_EXHAUSTED ||
                    std::chrono::system_clock::now()>=deadline)return result;
                changed.wait_for(guard,std::chrono::milliseconds(1),[&]{return cancelled;});
            }
        });
    }
    void cancel(){std::lock_guard<std::mutex> guard(mutex);cancelled=true;if(context)context->TryCancel();changed.notify_all();}
    ~PendingQueryWait(){cancel();if(reply.valid())reply.wait();}
    grpc::Status get() {
        check(reply.wait_for(std::chrono::seconds(5))==std::future_status::ready,"query wait did not finish");return reply.get();
    }
};
void query_wait_contract(const fs::path &root,const fs::path &file) {
    const auto query=test::scan_query_fixture("wait",TableDefinition({file},{{1,"k",{TypeKind::BigInt},false}}));
    const auto rejects_wait=[](ClusterClient &client,const std::string &id) {
        bool rejected=false;
        try {(void)query_status_until([&]{return client.wait_query(id,1000);},
            std::chrono::steady_clock::now()+std::chrono::seconds(5));}
        catch(const RpcStatusError &error){rejected=error.status.error_code()==grpc::StatusCode::INVALID_ARGUMENT;}
        check(rejected,"expired/released query did not return permanent wait rejection");
    };
    for(bool expire:{false,true}) {
        QueryWaitGate gate;
        ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",root/(expire?"expired":"renewed"),{},5000,
            [&](const auto &q,auto p,const auto &r,const auto &c){return gate.plan(q,p,r,c);},QueryConsumptionOptions{150,10});
        struct Open {QueryWaitGate &gate;~Open(){gate.open();}} open{gate};
        ClusterClient client(service.endpoint(),1000);
        const auto id=client.submit_plan(1,"reader",query);gate.await(1);
        // Reissuing bounded waits must keep the original query alive beyond its
        // lease, even though no status-poll keepalive runs concurrently.
        const auto until=std::chrono::steady_clock::now()+std::chrono::milliseconds(450);
        do {
            const auto value=query_status_until([&]{return client.wait_query(id,1000);},std::chrono::steady_clock::now()+std::chrono::seconds(5));
            check(value.id==id && value.state=="running","bounded wait changed identity, expired or reported a terminal state");
        } while(std::chrono::steady_clock::now()<until);
        {
            PendingQueryWait lost(service.endpoint(),id,5);
            check(!lost.get().ok(),"short-deadline observation unexpectedly delivered");
        }
        const auto observed=query_status_until([&]{return client.query_status(id);},std::chrono::steady_clock::now()+std::chrono::seconds(5));
        check(observed.state=="running","lost wait reply cancelled the query");
        if(expire) {
            std::this_thread::sleep_for(std::chrono::milliseconds(350));
            rejects_wait(client,id); // A cancelled RPC must not keep renewing forever.
            gate.open();
        } else {
            gate.open();
            auto value=query_status_until([&]{return client.wait_query(id,1000);},std::chrono::steady_clock::now()+std::chrono::seconds(5));
            check(value.id==id && value.state=="failed" && value.sqlstate=="22012","wait lost authoritative failure");
            value=query_status_until([&]{return client.wait_query(id,1000);},std::chrono::steady_clock::now()+std::chrono::seconds(5)); // Completion before waiter registration.
            check(value.state=="failed" && value.sqlstate=="22012","terminal-before-wait was lost");
            client.release_query(id);rejects_wait(client,id);
        }
    }
    {
        QueryWaitGate gate;
        auto service=std::make_unique<ClusterQueryService>(Endpoint{"127.0.0.1",0},"127.0.0.1",root/"admission",NetworkOptions{},5000,
            [&](const auto &q,auto p,const auto &r,const auto &c){return gate.plan(q,p,r,c);});
        struct Open {QueryWaitGate &gate;~Open(){gate.open();}} open{gate};
        const auto endpoint=service->endpoint();ClusterClient client(endpoint,1000);
        std::vector<std::string> ids;std::vector<std::unique_ptr<PendingQueryWait>> pending;
        for(size_t q=0;q<4;++q) {
            ids.push_back(client.submit_plan(1,"reader",query));gate.await(q+1);
            for(size_t i=0;i<4;++i)pending.push_back(std::make_unique<PendingQueryWait>(endpoint,ids.back()));
            // Wait until all four slots are admitted. The fifth call must be
            // rejected without execution or an unbounded queue.
            bool busy=false;
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
            while(!busy) {
                try {(void)client.wait_query(ids.back(),1);}
                catch(const WorkerBusy &error){busy=std::string(error.what()).find("query wait admission full")!=std::string::npos;}
                check(std::chrono::steady_clock::now()<deadline,"query wait admission did not become bounded");
            }
        }
        // Sixteen deferred observations exceed the twelve ordinary control
        // threads. Diagnostics must still run while all waits are pending.
        check(!client.diagnostics().empty(),"deferred observations blocked control dispatch");
        for(auto &wait:pending)check(wait->reply.wait_for(std::chrono::milliseconds(0))!=std::future_status::ready,
            "wait returned before terminal state or bounded window");
        for(auto &wait:pending)wait->cancel();
        for(auto &wait:pending)check(!wait->get().ok(),"cancelled observation reported success");
        pending.clear();
        auto value=query_status_until([&]{return client.query_status(ids[0]);},std::chrono::steady_clock::now()+std::chrono::seconds(5));
        check(value.state=="running","cancelling wait cancelled execution");
        // Slots returned after cancellation must accept a fresh observation.
        auto wait=std::make_unique<PendingQueryWait>(endpoint,ids[0]);
        client.cancel_query(ids[0]);
        check(wait->reply.wait_for(std::chrono::milliseconds(20))!=std::future_status::ready,
            "cancel request was mistaken for query termination");
        gate.open();
        check(wait->get().ok() && wait->response.state()=="cancelled" && wait->response.sqlstate()=="57014",
            "confirmed query cancellation was not delivered");
    }
    {
        QueryWaitGate gate;
        auto service=std::make_unique<ClusterQueryService>(Endpoint{"127.0.0.1",0},"127.0.0.1",root/"shutdown",NetworkOptions{},5000,
            [&](const auto &q,auto p,const auto &r,const auto &c){return gate.plan(q,p,r,c);});
        struct Open {QueryWaitGate &gate;~Open(){gate.open();}} open{gate};
        ClusterClient client(service->endpoint(),1000);const auto id=client.submit_plan(1,"reader",query);gate.await(1);
        std::vector<std::unique_ptr<PendingQueryWait>> waits;
        for(size_t i=0;i<4;++i)waits.push_back(std::make_unique<PendingQueryWait>(service->endpoint(),id));
        bool full=false;const auto admitted_by=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while(!full) {
            try {(void)client.wait_query(id,1);}
            catch(const WorkerBusy &error){full=std::string(error.what()).find("query wait admission full")!=std::string::npos;}
            check(std::chrono::steady_clock::now()<admitted_by,"shutdown fixture waits not admitted");
        }
        // Shutdown must finish observations before waiting for a blocked planner.
        struct Stop {
            QueryWaitGate &gate;std::thread thread;
            ~Stop(){gate.open();if(thread.joinable())thread.join();}
        } stop{gate,std::thread([owned=std::move(service)]() mutable {owned.reset();})};
        for(auto &wait:waits) {const auto status=wait->get();check(!status.ok(),"stopping service reported query success");}
    }
}
void fixed_source_reuse_contract(const fs::path &file) {
    const Schema schema{{1,"k",{TypeKind::BigInt},false}};
    for (bool pinned : {false,true}) {
        TableDefinition table({file},schema);
        if (pinned) table.snapshot=SourceSnapshot{"table-a",7,"/metadata-a",11};
        const TableCatalog tables{{"a",table},{"b",table}};
        auto query=test::join_query_fixture(tables,"a","a");
        unsigned calls=0;
        const auto resolve=[&](const auto &name,const auto &) {++calls;return tables.at(name);};
        const auto fixed=resolve_native_sources(query,resolve);
        check(calls==1 && fixed.size()==1,"same fixed source resolved more than once");
        check(query.relational->relations.size()==2 && query.relational->relations[0].id!=query.relational->relations[1].id,
            "fixed source reuse merged relation identities");
        (void)compile_native_query(query,fixed,2);
        calls=0;
        const auto different=test::join_query_fixture(tables,"a","b");
        check(resolve_native_sources(different,resolve).size()==2 && calls==2,"different sources shared resolution");
        auto alternate=tables;alternate.at("b").schema[0].nullable=true;
        auto schema_conflict=test::join_query_fixture(alternate,"a","b");
        schema_conflict.relational->relations[1].table="a";
        calls=0;
        const auto incompatible_schema=resolve_native_sources(schema_conflict,resolve);
        check(calls==2,"incompatible schema reused a fixed source");
        bool schema_rejected=false;
        try {(void)compile_native_query(schema_conflict,incompatible_schema,2);}
        catch (const NativeQueryPlanningError &error) {schema_rejected=error.code=="stale_source_signature";}
        check(schema_rejected,"source reuse accepted an incompatible schema");
        if (!pinned) continue;
        for (unsigned field=0;field<5;++field) {
            auto conflict=query;
            auto &snapshot=conflict.relational->relations[1].definition.snapshot;
            if (field==0) snapshot->table_id+="-other";
            else if (field==1) ++snapshot->catalog_revision;
            else if (field==2) snapshot->metadata_uri+="-other";
            else if (field==3) ++snapshot->snapshot_id;
            else snapshot.reset();
            calls=0;
            const auto incompatible=resolve_native_sources(conflict,resolve);
            check(calls==2,"incompatible snapshot reused a fixed source");
            bool rejected=false;
            try {(void)compile_native_query(conflict,incompatible,2);}
            catch (const NativeQueryPlanningError &error) {
                rejected=error.code==(field==4?"stale_source_signature":"stale_source_snapshot");
            }
            check(rejected,"source reuse accepted an incompatible snapshot");
        }
    }
}
// Exercise the production dispatch loop with every caller held in planning.
// Entry order is only asserted when a single slot is returned: OS thread start
// order is not the FIFO admission order for concurrently available slots.
void query_admission_contract(const fs::path &root,const fs::path &file) {
    constexpr size_t limit=64;
    std::mutex mutex;std::condition_variable changed;
    std::vector<bool> entered(limit+4,false),released(limit+4,false);
    size_t active=0,peak=0;bool open_all=false;
    const auto query=test::scan_query_fixture("admission",TableDefinition({file},{{1,"k",{TypeKind::BigInt},false}}));
    ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",root,{},5000,
        [&](const NativeQuery &,uint32_t,const std::string &principal,const PlanningCheck &check_cancelled)->CompiledQuery {
            const auto index=static_cast<size_t>(std::stoul(principal));
            {
                std::unique_lock<std::mutex> lock(mutex);
                entered.at(index)=true;++active;peak=std::max(peak,active);changed.notify_all();
                changed.wait(lock,[&]{return open_all || released.at(index);});
                --active;
            }
            check_cancelled();
            throw std::runtime_error("admission fixture planning completed");
        });
    // Open before service destruction, including after any assertion failure.
    struct OpenGate {
        std::mutex &mutex;std::condition_variable &changed;bool &open_all;
        ~OpenGate(){std::lock_guard<std::mutex> lock(mutex);open_all=true;changed.notify_all();}
    } gate{mutex,changed,open_all};
    ClusterClient client(service.endpoint(),1000);
    std::vector<std::string> ids;
    const auto submit=[&](size_t index) {ids.push_back(client.submit_plan(1,std::to_string(index),query));};
    const auto await_entry=[&](size_t index) {
        std::unique_lock<std::mutex> lock(mutex);
        check(changed.wait_for(lock,std::chrono::seconds(5),[&]{return entered.at(index);}),
            "admission did not wake for queued work or returned capacity");
    };
    const auto release=[&](size_t index) {
        std::lock_guard<std::mutex> lock(mutex);released.at(index)=true;changed.notify_all();
    };
    for(size_t i=0;i<limit;++i){submit(i);await_entry(i);}
    for(size_t i=limit;i<limit+3;++i)submit(i);
    for(size_t i=limit;i<limit+3;++i) {
        const auto status=query_status_until([&]{return client.query_status(ids.at(i));},
            std::chrono::steady_clock::now()+std::chrono::seconds(5));
        check(status.state=="queued","query bypassed the caller admission limit");
    }
    client.cancel_query(ids.at(limit+1));
    const auto cancelled=query_status_until([&]{return client.wait_query(ids.at(limit+1),500);},
        std::chrono::steady_clock::now()+std::chrono::seconds(5));
    check(cancelled.state=="cancelled" && cancelled.sqlstate=="57014","queued cancellation was not immediately observable");
    // A cancellation request does not terminate a non-cooperating resolver.
    // Its caller must still count against admission until the real exit.
    client.cancel_query(ids.at(0));
    const auto active_cancelled=query_status_until([&]{return client.query_status(ids.at(0));},
        std::chrono::steady_clock::now()+std::chrono::seconds(5));
    const auto still_queued=query_status_until([&]{return client.query_status(ids.at(limit));},
        std::chrono::steady_clock::now()+std::chrono::seconds(5));
    check(active_cancelled.state=="running" && still_queued.state=="queued",
          "accepted planning cancellation returned capacity before resolver exit");
    release(0);await_entry(limit);
    {
        std::lock_guard<std::mutex> lock(mutex);
        check(!entered.at(limit+1) && !entered.at(limit+2) && active==limit && peak==limit,
            "admission changed FIFO, started a cancelled query or exceeded the caller limit");
    }
    release(1);await_entry(limit+2);
    {
        std::lock_guard<std::mutex> lock(mutex);
        check(!entered.at(limit+1) && active==limit && peak==limit,
            "cancelled queue entry consumed capacity or changed the caller limit");
        open_all=true;changed.notify_all();
    }
    for(const auto &id:ids) {
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        for(;;) {
            const auto status=query_status_until([&]{return client.query_status(id);},deadline);
            if(status.state=="failed" || status.state=="cancelled")break;
            check(std::chrono::steady_clock::now()<deadline,"admission caller did not finish");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    // Reenter after the burst has drained; teardown also wakes an idle dispatcher.
    submit(limit+3);await_entry(limit+3);
}
// Local-lifetime fixture: the ResultAction writes an owned local artifact or
// fails at the real service handoff. It does not emulate Worker execution.
class PreparationActionFactory final : public ResultActionFactory {
public:
    using Body = std::function<DeliveredQueryResult(NetworkCoordinator &)>;
    explicit PreparationActionFactory(Body body) : body_(std::move(body)) {}
    std::unique_ptr<ResultAction> create() const override {
        class Action final : public ResultAction {
        public:
            explicit Action(Body body) : body_(std::move(body)) {}
            DeliveredQueryResult execute(NetworkCoordinator &coordinator, QueryExecutionDefinition,
                    QueryResultDelivery delivery) override {
                check(delivery == QueryResultDelivery::LocalFile, "preparation fixture requires local delivery");
                return body_(coordinator);
            }
        private:
            Body body_;
        };
        return std::make_unique<Action>(body_);
    }
private:
    const Body body_;
};
void preparation_cleanup_contract(const fs::path &root, const fs::path &file) {
    const Schema schema{{1,"k",{TypeKind::BigInt},false}};
    const TableCatalog tables{{"source",TableDefinition({file},schema)}};
    const auto query = test::scan_query_fixture("source", tables.at("source"));
    // Spark registers ShuffleDependency cleanup at construction, and its
    // DAGScheduler has common success/failure teardown. Here local artifacts
    // must be registered before the action, independent of its result.
    for (const auto mode : {"completed", "failed", "cancelled"}) {
        const auto directory = root/mode;
        fs::path session;
        std::promise<void> entered, release;
        auto ready = entered.get_future();
        const auto released = release.get_future().share();
        const ClusterPlanResolver lower = [&](const NativeQuery &bound, uint32_t partitions,
                const std::string &, const PlanningCheck &) {
            return compile_native_query(bound, tables, partitions);
        };
        const ClusterJobPlanResolver jobs = [&](const NativeQuery &bound, uint32_t partitions,
                const std::string &, const PlanningCheck &cancelled, PlanningJobExecutor &runner) -> CompiledQuery {
            std::vector<fs::path> results;
            for (unsigned ordinal = 0; ordinal < (std::string(mode)=="completed" ? 2u : 1u); ++ordinal) {
                auto job = lower(bound, partitions, {}, cancelled);
                auto &stage = *std::find_if(job.stages.begin(), job.stages.end(),
                    [&](const auto &candidate) { return candidate.id==job.result_stage; });
                check(stage.native_fragment && stage.exchanges.empty(), "preparation fixture requires a native leaf action");
                NativeRangeSampleSpec sample;
                sample.partitions=uint32_t(stage.tasks.size()); sample.sample_size=1; sample.keys={{0,false,false}};
                stage.native_fragment=make_native_range_sample(*stage.native_fragment,sample,true);
                stage.checked_computations={make_task_computation_base(*stage.native_fragment)};
                for (auto &variant : stage.native_variants) {
                    variant=make_native_range_sample(variant,sample,true);
                    stage.checked_computations.push_back(make_task_computation_base(variant));
                }
                for (auto &task : stage.tasks) task.partition_id=task.id;
                PlanValidationReuse reuse;
                validate_plan_reusing(job, {}, job.validation, reuse);
                job.result_action_factory=std::make_shared<PreparationActionFactory>(
                    [&, ordinal](NetworkCoordinator &coordinator) {
                        fs::path owned;
                        const auto suffix="-prepare-"+std::to_string(ordinal);
                        for (const auto &entry : fs::directory_iterator(session)) {
                            const auto name=entry.path().filename().string();
                            if (entry.is_directory() && name.size()>=suffix.size() &&
                                    name.compare(name.size()-suffix.size(),suffix.size(),suffix)==0) owned=entry.path();
                        }
                        check(!owned.empty(), "actual preparation directory must exist before its action");
                        const auto result=owned/"fixture-result";
                        { std::ofstream out(result); out<<"owned preparation result"; }
                        coordinator.diagnostics()->events.append_text("preparation cleanup fixture marker");
                        if (std::string(mode)=="failed") throw ClusterQueryError("22012", "preparation cleanup fixture failure");
                        if (std::string(mode)=="cancelled") {
                            entered.set_value();
                            check(released.wait_for(std::chrono::seconds(5))==std::future_status::ready,
                                "preparation cancellation gate timed out");
                            cancelled();
                        }
                        DeliveredQueryResult delivered; delivered.artifact=result; return delivered;
                    });
                results.push_back(runner.run_job(std::move(job)).artifact);
                for (const auto &result : results)
                    check(fs::exists(result), "completed preparation remains readable while its compiler consumes it");
            }
            throw ClusterQueryError("22012", "compiler failed after consuming preparation results");
        };
        ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",directory,{},5000,
            lower,{}, {}, {}, {}, {}, {}, {},jobs);
        for (const auto &entry : fs::directory_iterator(directory))
            if (entry.is_directory() && entry.path().filename().string().rfind("session-",0)==0) session=entry.path();
        check(!session.empty(), "preparation fixture requires the actual service session");
        FixtureClient client(service.endpoint(),1000);
        const auto call=[&](const std::string &text){return client.service(cluster_request(text));};
        struct Release {
            std::promise<void> &signal;
            ~Release(){try{signal.set_value();}catch(const std::future_error &){}}
        } release_on_exit{release};
        check(call("submit_plan 1 \"preparation-cleanup\" 1 \"reader\" "+quote(encode_native_query(query)))=="accepted",
            "preparation cleanup request rejected");
        if (std::string(mode)=="cancelled") {
            check(ready.wait_for(std::chrono::seconds(5))==std::future_status::ready, "preparation action never reached cancellation gate");
            check(call("cancel \"preparation-cleanup\"")=="accepted", "preparation cancellation rejected");
            release.set_value();
        }
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        QueryStatus status;
        do {
            status=query_status_until([&]{return test_rpc::query_status(call("query_status \"preparation-cleanup\""));},deadline);
            if(status.state=="failed" || status.state=="cancelled") break;
            check(std::chrono::steady_clock::now()<deadline,"preparation cleanup did not reach a terminal state");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        } while(true);
        check(status.state==(std::string(mode)=="cancelled" ? "cancelled" : "failed"), "preparation cleanup changed the query outcome");
        if (std::string(mode)!="cancelled") check(status.sqlstate=="22012", "cleanup masked the original SQLSTATE");
        drain_logging();
        for (const auto &entry : fs::directory_iterator(session))
            check(entry.path().filename().string().find("-prepare-")==std::string::npos, "preparation directory escaped terminal cleanup");
        check(fs::is_empty(session/".query-logs"), "preparation diagnostic spool escaped retirement");
        check(call("release \"preparation-cleanup\"")=="released", "preparation parent release failed");
        if (std::string(mode)!="cancelled") {
            const auto tail=directory/"logs"/"failures"/client.query_id("preparation-cleanup")/"events-tail.log";
            std::ifstream in(tail); const std::string text(std::istreambuf_iterator<char>(in),{});
            check(text.find("preparation cleanup fixture marker")!=std::string::npos,
                "retiring preparation files lost the parent's retained failure tail");
        }
    }
}
void coordinator_construction_cleanup_contract(const fs::path &root) {
    ClusterRegistry registry(1000,500);
    auto scheduler=std::make_shared<TaskSchedulerImpl>();
    auto hooks=registry.scheduling();
    hooks.subscribe_changes=[](std::function<void()>) -> std::shared_ptr<void> {
        throw std::runtime_error("fixture scheduler subscription failure");
    };
    const auto job=root/"created",spool=root/"spool";
    rejects([&]{NetworkCoordinator execution(job,{},hooks,scheduler,spool);});
    drain_logging();
    check(!fs::exists(job) && fs::is_empty(spool), "failed Coordinator construction left its owned payload or diagnostic spool");
    fs::create_directories(job);
    {std::ofstream sentinel(job/"sentinel");sentinel<<"pre-existing";}
    rejects([&]{NetworkCoordinator execution(job,{},hooks,scheduler,spool);});
    check(fs::exists(job/"sentinel"), "constructor rollback removed a directory it did not create");
}
void planning_cancellation_contract(const fs::path &root, const fs::path &file) {
    const Schema schema{{1,"k",{TypeKind::BigInt},false}};
    const TableDefinition table({file},schema);
    const TableCatalog tables{{"a",table},{"b",table},{"c",table}};
    auto query=test::join_query_fixture(tables,"a","b");
    query.relational->relations.push_back({3,"c","third",TableDefinition({},schema)});
    auto &block=query.native_blocks[0];block.inputs.push_back({3,0,"third",schema});
    block.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});
    block.joins.push_back({0,3,4,NativeJoinKind::Inner,
        test::join_key_fixture(test::query_column(query,1,"k"),test::query_column(query,3,"k"))});
    block.join_root=5;validate_native_query(query);
    for(bool writing:{false,true}) for(unsigned stop_after:{0u,1u,3u}) {
        const bool cancel=stop_after!=0;
        std::promise<void> entered,release;
        auto entered_future=entered.get_future();auto released=release.get_future().share();
        std::atomic<unsigned> acquired{0},compiled{0},published{0};
        const auto lower=[&](const NativeQuery &bound,uint32_t partitions,const std::string &,const PlanningCheck &check_cancelled)->CompiledQuery {
            const auto fixed=resolve_native_sources(bound,[&](const auto &name,const auto &) {
                if(++acquired==(cancel?stop_after:1u)) {
                    entered.set_value();
                    check(released.wait_for(std::chrono::seconds(5))==std::future_status::ready,"planning fixture gate timed out");
                }
                return tables.at(name);
            },check_cancelled);
            check_cancelled();++compiled;
            (void)compile_native_query(bound,fixed,partitions);
            throw std::runtime_error("control compilation completed");
        };
        const auto directory=root/(std::string(writing?"write-":"read-")+std::to_string(stop_after));
        ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",directory,{},5000,lower,{}, {}, {},
            [&](const StatementPlan &statement,uint32_t partitions,const std::string &principal,
                const std::string &,bool,const PlanningCheck &check_cancelled,PlanningJobExecutor &)->PreparedClusterWrite {
                auto result=lower(statement.query,partitions,principal,check_cancelled);
                return {std::move(result),[&](const auto &,const auto &)->WriteResult {++published;return {};}};
            });
        struct OpenGate {
            std::promise<void> &release;bool opened=false;
            void open(){if(!opened){release.set_value();opened=true;}}
            ~OpenGate(){open();}
        } gate{release};
        FixtureClient client(service.endpoint(),1000);
        const auto call=[&](const std::string &text){return client.service(cluster_request(text));};
        SourceBinding target{"target",schema,SourceSnapshot{"target-table",1,"/target-metadata",1}};
        const auto wire=writing?encode_statement({query,target}):encode_native_query(query);
        check(call(std::string(writing?"submit_write_plan":"submit_plan")+" 1 \"planning\" 1 \"reader\" "+quote(wire))=="accepted",
            "planning fixture submission rejected");
        check(entered_future.wait_for(std::chrono::seconds(5))==std::future_status::ready,"first source did not enter");
        if(cancel) {
            const auto status_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
            call("cancel \"planning\"");
            const auto status=query_status_until([&]{return test_rpc::query_status(call("query_status \"planning\""));},status_deadline);
            check(status.state=="running" && status.phase=="planning","in-flight planning was declared terminated early");
            rejects([&]{call("release \"planning\"");});
        }
        gate.open();
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        for(;;) {
            const auto status=query_status_until([&]{return test_rpc::query_status(call("query_status \"planning\""));},deadline);
            if(status.state=="cancelled" || status.state=="failed") {
                check(status.state==(cancel?"cancelled":"failed"),"planning cancellation changed terminal classification");break;
            }
            check(std::chrono::steady_clock::now()<deadline,"planning fixture completion deadline");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        check(acquired==(cancel?stop_after:3u) && compiled==(cancel?0u:1u) && !published,
            "cancelled planning acquired another source, compiled or published");
        check(call("release \"planning\"")=="released","planning caller did not drain before release");
    }
}

// A real gRPC peer that can commit the acquisition either before or after its
// reply gate. Client cancellation must not be mistaken for remote rollback.
class ReadAcquisitionPeer final : public wire::Metadata::Service {
public:
    std::mutex mutex;
    std::condition_variable changed;
    bool entered=false, opened=false, returned=false;
    bool pin_before_reply=true;
    bool hold_description=false;
    std::string transaction;
    std::map<std::string,std::string> states;
    unsigned cancellations=0, begins=0;
    void open() {
        std::lock_guard<std::mutex> lock(mutex);opened=true;changed.notify_all();
    }
    void await(const std::function<bool()> &ready, const char *message) {
        std::unique_lock<std::mutex> lock(mutex);
        check(changed.wait_for(lock,std::chrono::seconds(5),ready),message);
    }
    grpc::Status DescribeTable(grpc::ServerContext *,const wire::MetadataTable *request,
                               wire::MetadataTableDescription *reply) override {
        std::unique_lock<std::mutex> lock(mutex);
        if(hold_description) {
            entered=true;changed.notify_all();changed.wait(lock,[&]{return opened;});
        }
        *reply->mutable_table()->mutable_table()=*request;
        reply->mutable_table()->set_table_id("fixed-table");
        return grpc::Status::OK;
    }
    grpc::Status BeginReadTransaction(grpc::ServerContext *,const wire::MetadataBeginReadTransactionRequest *request,
                                     wire::MetadataRead *reply) override {
        std::unique_lock<std::mutex> lock(mutex);
        ++begins;transaction=request->transaction_id();
        if(pin_before_reply)states.emplace(transaction,"active");
        entered=true;changed.notify_all();changed.wait(lock,[&]{return opened;});
        // Like CancelReadAcquisition's existing TM tombstone, a late Begin
        // cannot revive an identity already cancelled by journal recovery.
        auto [state,inserted]=states.emplace(transaction,"active");(void)inserted;
        returned=true;changed.notify_all();
        if(state->second=="aborted")return {grpc::StatusCode::INVALID_ARGUMENT,"acquisition cancelled"};
        *reply->mutable_table()=request->table();reply->set_table_id(request->expected_table_id());
        reply->set_transaction_id(transaction);reply->set_revision(request->revision());
        reply->set_metadata("/fixed-metadata");
        return grpc::Status::OK;
    }
    grpc::Status CancelReadAcquisition(grpc::ServerContext *,const wire::MetadataReadTransactionRequest *request,
                                      wire::Empty *) override {
        std::lock_guard<std::mutex> lock(mutex);
        states[request->transaction_id()]="aborted";++cancellations;changed.notify_all();
        return grpc::Status::OK;
    }
};
void planning_read_rpc_capacity_contract(const fs::path &root,const fs::path &file) {
    constexpr size_t limit=64;
    const auto query=test::scan_query_fixture("a",TableDefinition({file},{{1,"k",{TypeKind::BigInt},false}}));
    for(bool writing:{false,true}) {
        const auto directory=root/(writing?"write":"select");
        ReadAcquisitionPeer peer;
        grpc::ServerBuilder builder;int port=0;
        builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
        builder.RegisterService(&peer);auto rpc=builder.BuildAndStart();
        check(bool(rpc) && port>0,"capacity acquisition peer did not listen");
        struct StopPeer {ReadAcquisitionPeer &peer;grpc::Server &rpc;
            ~StopPeer(){peer.open();rpc.Shutdown();rpc.Wait();}} stop_peer{peer,*rpc};
        const Endpoint endpoint{"127.0.0.1",static_cast<uint16_t>(port)};
        MetadataReadManager manager(endpoint,directory/"metadata-reads");
        manager.activate([](const auto &,const auto &,auto){throw std::runtime_error("unexpected capacity participant");});
        auto scope=manager.create();manager.stop();
        std::mutex mutex;std::condition_variable changed;
        std::set<std::string> entered;
        size_t active=0,peak=0;
        bool rpc_exited=false,exit_open=false,fillers_open=false;
        const auto lower=[&](const NativeQuery &,uint32_t,const std::string &principal,
                             const PlanningCheck &cancelled)->CompiledQuery {
            {
                std::lock_guard<std::mutex> guard(mutex);
                entered.insert(principal);++active;peak=std::max(peak,active);changed.notify_all();
            }
            struct Exit {
                std::mutex &mutex;std::condition_variable &changed;size_t &active;
                ~Exit(){std::lock_guard<std::mutex> guard(mutex);--active;changed.notify_all();}
            } exit{mutex,changed,active};
            if(principal=="rpc") {
                try {
                    scope->acquire({"local","default","a"},7,"fixed-table",{},false,cancelled);
                    throw std::runtime_error("capacity RPC unexpectedly acquired its blocked source");
                } catch(const Cancelled &) {
                    scope->finish(false);
                    std::unique_lock<std::mutex> guard(mutex);
                    rpc_exited=true;changed.notify_all();
                    // Model actual resolver cleanup after its client wait has
                    // exited. Admission must not equate those two boundaries.
                    changed.wait(guard,[&]{return exit_open;});
                    throw;
                }
            }
            if(principal!="queued") {
                std::unique_lock<std::mutex> guard(mutex);
                changed.wait(guard,[&]{return fillers_open;});
            }
            cancelled();
            throw ClusterQueryError("22012","capacity control stops before compilation");
        };
        auto service=std::make_unique<ClusterQueryService>(Endpoint{"127.0.0.1",0},"127.0.0.1",directory/"master",
            NetworkOptions{},5000,lower,QueryConsumptionOptions{},ClusterReadContextResolver{},std::vector<ClusterCatalogSource>{},
            [&](const StatementPlan &statement,uint32_t partitions,const std::string &principal,
                const std::string &,bool,const PlanningCheck &cancelled,PlanningJobExecutor &)->PreparedClusterWrite {
                (void)lower(statement.query,partitions,principal,cancelled);
                throw std::runtime_error("cancelled capacity write reached publication preparation");
            });
        struct OpenGates {
            std::mutex &mutex;std::condition_variable &changed;bool &exit_open,&fillers_open;ReadAcquisitionPeer &peer;
            ~OpenGates(){ {std::lock_guard<std::mutex> guard(mutex);exit_open=true;fillers_open=true;changed.notify_all();}peer.open(); }
        } gates{mutex,changed,exit_open,fillers_open,peer};
        const auto await=[&](const std::function<bool()> &ready,const char *message) {
            std::unique_lock<std::mutex> guard(mutex);
            check(changed.wait_for(guard,std::chrono::seconds(5),ready),message);
        };
        ClusterClient client(service->endpoint(),1000);
        const auto status=[&](const std::string &query_id) {
            return query_status_until([&]{return client.query_status(query_id);},
                std::chrono::steady_clock::now()+std::chrono::seconds(5));
        };
        SourceBinding target{"target",{{1,"k",{TypeKind::BigInt},false}},SourceSnapshot{"target",1,"/target",1}};
        const auto id=writing?client.submit_write("capacity-read-rpc",1,"rpc",{query,target}):client.submit_plan(1,"rpc",query);
        peer.await([&]{return peer.entered;},"capacity query did not enter metadata RPC");
        for(size_t i=1;i<limit;++i) {
            const auto principal="filler-"+std::to_string(i);
            client.submit_plan(1,principal,query);
            await([&]{return entered.count(principal)!=0;},"capacity filler did not enter planning");
        }
        const auto queued=client.submit_plan(1,"queued",query);
        check(status(queued).state=="queued","capacity probe bypassed full caller admission");
        client.cancel_query(id);
        await([&]{return rpc_exited;},"planning cancellation did not exit its metadata client wait");
        {
            std::lock_guard<std::mutex> guard(peer.mutex);
            check(!peer.opened && !peer.returned,"client cancellation depended on the remote operation exiting");
        }
        check(status(id).state=="running" && status(queued).state=="queued",
              "RPC client exit prematurely returned the still-active resolver's caller");
        {
            std::lock_guard<std::mutex> guard(mutex);
            check(active==limit && peak==limit && !entered.count("queued"),"cancellation changed active caller accounting");
            exit_open=true;changed.notify_all();
        }
        await([&]{return entered.count("queued")!=0;},"actual cancelled caller exit did not admit the queued query");
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        const auto terminal=[&](const std::string &query_id) {
            for(;;) {
                const auto status=query_status_until([&]{return client.query_status(query_id);},deadline);
                if(status.state=="failed" || status.state=="cancelled")return status;
                check(std::chrono::steady_clock::now()<deadline,"capacity query did not reach its terminal outcome");
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        };
        check(terminal(id).state=="cancelled" && terminal(queued).sqlstate=="22012",
              "returned caller changed cancellation or the independent queued query outcome");
        {
            std::lock_guard<std::mutex> guard(mutex);
            check(peak==limit,"caller admission exceeded its limit during cancellation");
            fillers_open=true;changed.notify_all();
        }
        unsigned journals=0;
        for(const auto &entry:fs::directory_iterator(directory/"metadata-reads"))if(entry.path().extension()==".read")++journals;
        check(journals==1,"caller exit erased an unknown remote acquisition identity");
        service.reset();
        std::cout<<"PASS planning RPC cancellation capacity: "<<(writing?"write":"SELECT")
                 <<" 64 callers, client exit retains slot, actual exit admits peer\n";
    }
}
void planning_read_rpc_cancellation_contract(const fs::path &root,const fs::path &file) {
    const auto query=test::scan_query_fixture("a",TableDefinition({file},{{1,"k",{TypeKind::BigInt},false}}));
    for(bool writing:{false,true}) for(unsigned mode:{0u,1u,2u}) for(bool pin_first:{false,true}) {
        // mode 0: normal reply; mode 1: explicit cancel; mode 2: service shutdown.
        const auto directory=root/(std::to_string(writing)+"-"+std::to_string(mode)+"-"+std::to_string(pin_first));
        ReadAcquisitionPeer peer;peer.pin_before_reply=pin_first;
        grpc::ServerBuilder builder;int port=0;
        builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
        builder.RegisterService(&peer);auto rpc=builder.BuildAndStart();
        check(bool(rpc) && port>0,"read acquisition peer did not listen");
        struct StopPeer {ReadAcquisitionPeer &peer;grpc::Server &rpc;
            ~StopPeer(){peer.open();rpc.Shutdown();rpc.Wait();}} stop_peer{peer,*rpc};
        const Endpoint endpoint{"127.0.0.1",static_cast<uint16_t>(port)};
        auto manager=std::make_unique<MetadataReadManager>(endpoint,directory/"metadata-reads");
        manager->activate([](const auto &,const auto &,auto){throw std::runtime_error("unexpected remote participant");});
        auto scope=manager->create();
        manager->stop(); // Preserve the pending journal for a real manager restart.
        std::atomic<unsigned> acquired{0},published{0};
        const auto lower=[&](const NativeQuery &,uint32_t,const std::string &,const PlanningCheck &cancelled)->CompiledQuery {
            try {
                const auto read=scope->acquire({"local","default","a"},7,"fixed-table",{},false,cancelled);
                check(read.transaction_id==peer.transaction && read.revision==7,"read RPC changed acquisition identity");
                ++acquired;
                throw std::runtime_error("control stops before compilation");
            } catch(...) {scope->finish(false);throw;}
        };
        auto service=std::make_unique<ClusterQueryService>(Endpoint{"127.0.0.1",0},"127.0.0.1",directory/"master",
            NetworkOptions{},5000,lower,QueryConsumptionOptions{},ClusterReadContextResolver{},std::vector<ClusterCatalogSource>{},
            [&](const StatementPlan &statement,uint32_t partitions,const std::string &principal,
                const std::string &,bool,const PlanningCheck &cancelled,PlanningJobExecutor &)->PreparedClusterWrite {
                auto compiled=lower(statement.query,partitions,principal,cancelled);
                return {std::move(compiled),[&](const auto &,const auto &)->WriteResult {++published;return {};}};
            });
        // On any failed assertion, unblock the server before joining callers.
        struct OpenGate {ReadAcquisitionPeer &peer;~OpenGate(){peer.open();}} gate{peer};
        ClusterClient client(service->endpoint(),1000);
        SourceBinding target{"target",{{1,"k",{TypeKind::BigInt},false}},SourceSnapshot{"target",1,"/target",1}};
        const auto id=writing?client.submit_write("read-rpc",1,"reader",{query,target}):client.submit_plan(1,"reader",query);
        peer.await([&]{return peer.entered;},"planning did not enter acquisition RPC");
        if(mode==0)peer.open();
        else if(mode==1)client.cancel_query(id);
        else {
            auto stopped=std::async(std::launch::async,[&]{service.reset();});
            const bool ready=stopped.wait_for(std::chrono::seconds(5))==std::future_status::ready;
            if(!ready)peer.open();
            stopped.get();check(ready,"shutdown waited for metadata reply instead of cancelling RPC");
        }
        if(service) {
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
            for(;;) {
                const auto status=query_status_until([&]{return client.wait_query(id,100);},deadline);
                if(status.state=="failed" || status.state=="cancelled") {
                    check(status.state==(mode?"cancelled":"failed"),"read cancellation changed query outcome");
                    if(mode)check(status.sqlstate=="57014","read RPC cancellation lost SQLSTATE");
                    break;
                }
            }
            client.release_query(id);
        }
        check(acquired==(mode?0u:1u) && !published,"cancelled read reached downstream planning/publication");
        {
            std::lock_guard<std::mutex> lock(peer.mutex);
            check(!peer.cancellations && (!mode || !peer.returned),"client cancel assumed remote exit or lost journal isolation");
        }
        unsigned journals=0;
        for(const auto &entry:fs::directory_iterator(directory/"metadata-reads"))if(entry.path().extension()==".read")++journals;
        check(journals==1,"unknown read acquisition lost its durable recovery identity");
        service.reset();scope.reset();manager.reset();
        MetadataReadManager recovered(endpoint,directory/"metadata-reads");
        recovered.activate([](const auto &,const auto &,auto){throw std::runtime_error("unexpected recovered participant");});
        peer.await([&]{return peer.cancellations>0;},"recovered acquisition did not finish by original identity");
        // Peer entry precedes the RPC acknowledgement and durable local erase.
        // Stopping now would intentionally retain an unknown close outcome.
        const auto recovery_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        for(;;) {
            bool pending=false;
            for(const auto &entry:fs::directory_iterator(directory/"metadata-reads"))
                if(entry.path().extension()==".read")pending=true;
            if(!pending)break;
            check(std::chrono::steady_clock::now()<recovery_deadline,
                "confirmed acquisition retained a pending journal");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        recovered.stop();peer.open();
        peer.await([&]{return peer.returned;},"late acquisition did not leave its reply gate");
        {
            std::lock_guard<std::mutex> lock(peer.mutex);
            check(peer.begins==1 && peer.states.size()==1 && peer.states.at(peer.transaction)=="aborted",
                "late read revived a cancelled identity or recovery used another identity");
        }
        for(const auto &entry:fs::directory_iterator(directory/"metadata-reads"))
            check(entry.path().extension()!=".read","confirmed acquisition retained a pending journal");
    }
    // The identity lookup before BeginReadTransaction is also a blocking RPC.
    ReadAcquisitionPeer peer;peer.hold_description=true;
    grpc::ServerBuilder builder;int port=0;
    builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
    builder.RegisterService(&peer);auto rpc=builder.BuildAndStart();
    check(bool(rpc) && port>0,"description peer did not listen");
    struct StopPeer {ReadAcquisitionPeer &peer;grpc::Server &rpc;
        ~StopPeer(){peer.open();rpc.Shutdown();rpc.Wait();}} stop_peer{peer,*rpc};
    CancellationSource cancellation;
    auto lookup=std::async(std::launch::async,[&] {
        try {
            MetadataClient({"127.0.0.1",static_cast<uint16_t>(port)}).begin_read_transaction(
                {"local","default","a"},"description",0,{}, {},false,CancellationContext{}.with(cancellation.token()));
            return false;
        } catch(const Cancelled &) {return true;}
    });
    struct OpenLookup {ReadAcquisitionPeer &peer;~OpenLookup(){peer.open();}} open_lookup{peer};
    peer.await([&]{return peer.entered;},"read identity lookup did not enter RPC");
    cancellation.cancel();
    const bool ready=lookup.wait_for(std::chrono::seconds(5))==std::future_status::ready;
    peer.open();check(lookup.get() && ready,"read identity lookup ignored cancellation");
    check(!peer.begins,"cancelled identity lookup started a read acquisition");
}
}
int main() {
    struct TraceCapture {
        std::ostringstream text;
        std::streambuf *previous=std::cerr.rdbuf(text.rdbuf());
        TraceCapture() { setenv("LEMO_QUERY_TRACE_ENABLED","1",1); }
        void finish() { if(previous) {drain_logging();std::cerr.rdbuf(previous);previous=nullptr;} }
        ~TraceCapture() { finish();unsetenv("LEMO_QUERY_TRACE_ENABLED"); }
    } trace;
    const auto root=fs::temp_directory_path()/("lemo-plan-service-"+std::to_string(getpid()));
    try {
        fs::create_directories(root);
        test::ScopedRemoteDiagnostics diagnostics(root/"remote-diagnostics");DuckDBExecutor db((root/"fixture").string());const auto source=root/"source.parquet";
        db.query("COPY (SELECT a::BIGINT user_id,b::BIGINT amount FROM (VALUES (1,10),(1,NULL),(2,5),(NULL,7)) t(a,b)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
        const auto planning_source=root/"planning-source.parquet";
        db.query("COPY (SELECT 1::BIGINT k) TO "+sql_string(planning_source.string())+" (FORMAT PARQUET)");
        query_admission_contract(root/"query-admission",planning_source);
        query_wait_contract(root/"query-wait",planning_source);
        status_polling_contract();
        fixed_source_reuse_contract(planning_source);
        planning_cancellation_contract(root/"planning-cancellation",planning_source);
        preparation_cleanup_contract(root/"preparation-cleanup",planning_source);
        coordinator_construction_cleanup_contract(root/"coordinator-construction-cleanup");
        planning_read_rpc_cancellation_contract(root/"planning-read-rpc",planning_source);
        planning_read_rpc_capacity_contract(root/"planning-read-capacity",planning_source);
        // Two physical files retain the former 33-occurrence bag without
        // depending on the retired source-partition callback to pack it.
        std::vector<fs::path> scan_files;
        for(unsigned copies:{16u,17u}) {
            const auto file=root/("scan-"+std::to_string(copies)+".parquet");
            db.query("COPY (SELECT user_id,amount FROM read_parquet("+sql_string(source.string())+") CROSS JOIN range("+std::to_string(copies)+")) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
            scan_files.push_back(file);
        }
        // Real empty Parquet outputs before, between and after populated Tasks.
        // They still complete and are selected; only result delivery omits them.
        std::vector<fs::path> empty_scan_files;
        for (unsigned i=0;i<3;++i) {
            const auto file=root/("scan-empty-"+std::to_string(i)+".parquet");
            db.query("COPY (SELECT * FROM read_parquet("+sql_string(source.string())+") WHERE FALSE) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
            empty_scan_files.push_back(file);
        }
        scan_files={empty_scan_files[0],scan_files[0],empty_scan_files[1],scan_files[1],empty_scan_files[2]};
        auto plan=test::scan_query_fixture("orders",TableDefinition({source},raw_schema()));
        auto &block=plan.native_blocks[0];block.aggregation=true;
        block.aggregates={{"sum",{TypeKind::Decimal,38,0},{bind_column(1,"s",raw_schema(),"amount")}}};
        BoundExpression reference{ExpressionKind::Scalar,{TypeKind::Decimal,38,0},true};
        reference.name="__lemo_native_aggregate";reference.integer=1;
        const auto sum_expression=std::make_shared<const BoundExpression>(reference);
        const auto boundary=std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Cast,{TypeKind::Decimal,38,0},true,0,0,{},{},0,{sum_expression}});
        block.projections={{"total",boundary}};block.output_schema={{1,"total",{TypeKind::Decimal,38,0},true}};

        const auto wire=encode_native_query(plan);std::atomic<unsigned> resolutions{0};
        ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",root/"master",{},5000,
            [&](const NativeQuery &bound,uint32_t partitions,const std::string &principal,const lemo::PlanningCheck &) {
                ++resolutions;
                if(principal=="unsupported")throw std::invalid_argument("fixture unsupported planning expression");
                if(principal=="reject")throw std::runtime_error("fixture planning failure \"quoted\"\nsecond line");
                if(principal=="broken") {
                    const auto broken=test::scan_query_fixture("orders",TableDefinition({root/"broken.parquet"},raw_schema()));
                    return compile_native_query(broken,{{"orders",TableDefinition({root/"broken.parquet"},raw_schema())}},partitions);
                }
                check(principal=="reader","unrecognized frontend principal");
                const std::vector<fs::path> files=!bound.native_blocks.back().aggregation?scan_files:std::vector<fs::path>{source};
                return compile_native_query(bound,{{"orders",TableDefinition(files,raw_schema())}},partitions);
            },QueryConsumptionOptions{120000,250},[&](const std::vector<std::string> &names,const std::string &principal,const lemo::PlanningCheck &) {
                check(names==std::vector<std::string>{"orders"} && principal=="reader","invalid read authorization");
                return std::vector<SourceBinding>{source_binding("orders",TableDefinition({source},raw_schema()))};
            });
        WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();
        WorkerRegistration registration(service.endpoint(),worker,50);FixtureClient client(service.endpoint(),1000);
        auto call=[&](const std::string &request) { return client.service(cluster_request(request)); };
        const auto dispatch_diagnostics=call("diagnostics");
        check(dispatch_diagnostics.find("LEMO_DISPATCH 1")!=std::string::npos &&
            dispatch_diagnostics.find("LEMO_SCHEDULING 1")!=std::string::npos &&
            dispatch_diagnostics.find("LEMO_QUERIES 1")!=std::string::npos,
            "diagnostic RPC omitted pipeline state or replaced an existing section");
        const auto context=decode_read_context(call("read_context 1 \"reader\" 1 \"orders\""));
        const auto binding=decode_source_binding(context.at(0));
        check(binding.source_name=="orders" && binding.source_schema==raw_schema(),"read context source");
        rejects([&]{call("read_context 1 \"other\" 1 \"orders\"");});
        rejects([&]{call("read_context 1 \"reader\" 2 \"orders\" \"orders\"");});
        rejects([&]{decode_read_context(encode_read_context(context)+" trailing");});
        // A client from the old submission protocol must fail before admission.
        ClusterClient typed(service.endpoint(),1000);
        lemo::wire::SubmitPlanRequest obsolete;
        obsolete.set_partitions(3);obsolete.set_principal("reader");
        *obsolete.mutable_plan()=protobuf::to_wire(plan);
        rejects([&]{typed.call<lemo::wire::QuerySubmission>(obsolete,&lemo::wire::Cluster::Stub::SubmitPlan);});
        for(unsigned i=0;i<32;++i)rejects([&]{typed.cancel_query("unknown-"+std::to_string(i));});
        check(resolutions==0,"invalid control requests admitted a query");
        const auto request="submit_plan 1 \"query\" 3 \"reader\" "+quote(wire);
        check(call(request)=="accepted","plan submission");
        rejects([&]{call("submit \"query\" 3 \"SELECT 1\"");});
        rejects([&]{call("submit_plan 2 \"bad\" 3 \"reader\" "+quote(wire));});
        rejects([&]{call("submit_plan 1 \"bad\" 3 \"reader\" \"malformed\"");});
        std::string state,key,detail,sha;uint64_t bytes=0;
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
        do {
            std::istringstream status(call("status \"query\""));std::string magic,version;
            status>>magic>>version>>state>>std::quoted(detail)>>std::quoted(key)>>bytes>>std::quoted(sha);
            check(magic=="LEMO_QUERY" && version=="1","invalid status");
            check(state!="failed" && state!="cancelled",detail.c_str());
            if(state=="succeeded")break;
            check(std::chrono::steady_clock::now()<deadline,"plan service deadline");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        } while(true);
        check(resolutions==1,"one submission resolved more than once");
        const auto structured=test_rpc::query_status(call("query_status \"query\""));
        check(structured.id=="query" && structured.state=="succeeded" && structured.phase=="result" && structured.sqlstate.empty(),"structured success");
        const auto result=root/"result.parquet";client.download(key,bytes,result);bool correct=false;
        db.query("SELECT total=22 FROM read_parquet("+sql_string(result.string())+")",[&](duckdb_data_chunk chunk) {
            correct=*static_cast<bool *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)));return true;
        });
        check(correct,"submitted plan did not execute through Worker");
        const auto opened=call("open_result 1 \"query\" \"cursor\" 1 256");
        const auto descriptor=test_rpc::result_descriptor(opened);
        check(descriptor.schema.size()==1 && descriptor.schema[0].type==DataType{TypeKind::Decimal,38,0},"descriptor schema");
        check(opened==call("open_result 1 \"query\" \"cursor\" 1 256"),"open retry");
        rejects([&]{call("open_result 1 \"query\" \"other\" 1 256");});
        rejects([&]{call("release \"query\"");});
        rejects([&]{test_rpc::result_batch(call("fetch_batch 1 \"query\" \"cursor\" 1"),descriptor.limits);});
        const auto batch=call("fetch_batch 1 \"query\" \"cursor\" 0");
        check(batch==call("fetch_batch 1 \"query\" \"cursor\" 0"),"fetch response replay");
        const auto decoded=test_rpc::result_batch(batch,descriptor.limits);
        check(decoded.rows.size()==1 && decoded.rows[0][0]=="22","typed row value");
        const auto end=test_rpc::result_batch(call("fetch_batch 1 \"query\" \"cursor\" 1"),descriptor.limits);
        check(end.end && end.rows.empty(),"end of result");
        rejects([&]{call("fetch_batch 1 \"query\" \"cursor\" 0");});
        rejects([&]{call("fetch_batch 1 \"query\" \"cursor\" 2");});
        check(call("close_result 1 \"query\" \"cursor\"")=="closed" && call("close_result 1 \"query\" \"cursor\"")=="closed","idempotent close");
        rejects([&]{test_rpc::result_batch(call("fetch_batch 1 \"query\" \"cursor\" 1"),descriptor.limits);});
        const auto first_id=client.query_id("query");
        check(call("release \"query\"")=="released","query release");
        rejects([&]{call("release \"query\"");});
        rejects([&]{call("status \"query\"");});
        check(call(request)=="accepted" && client.query_id("query")!=first_id,"fresh submission reused a released query ID");
        const auto duplicate_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
        while(test_rpc::query_status(call("query_status \"query\"")).state!="succeeded") {
            check(std::chrono::steady_clock::now()<duplicate_deadline,"fresh submission completion deadline");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        call("release \"query\"");
        rejects([&]{call("status \"bad\"");});
        check(resolutions==2,"fresh submission did not resolve independently");
        auto scan_plan=test::scan_query_fixture("orders",TableDefinition({source},raw_schema()));
        const auto cursor_request="submit_cursor_plan 1 \"partitioned\" 3 \"reader\" "+quote(encode_native_query(scan_plan));
        check(call(cursor_request)=="accepted","partitioned submission");
        const auto partitioned_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
        for(;;) {
            const auto status=test_rpc::query_status(call("query_status \"partitioned\""));
            check(status.state!="failed" && status.state!="cancelled","partitioned query failed");
            if(status.state=="succeeded")break;
            check(std::chrono::steady_clock::now()<partitioned_deadline,"partitioned query deadline");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        fs::path session;
        for(const auto &entry:fs::directory_iterator(root/"master"))
            if(entry.is_directory() && entry.path().filename().string().rfind("session-",0)==0)session=entry.path();
        check(!session.empty(),"missing Coordinator session namespace");
        const auto remote_refs_for=[&](const std::string &id) {
            std::ifstream marker(test::remote_result_directory(client.query_id(id))/"result-remote.txt");std::string magic,query;unsigned version=0;
            check(bool(marker>>magic>>version>>std::quoted(query)) && magic=="LEMO_REMOTE_RESULT" && version==1,"remote result marker header");
            return read_remote_result(test::remote_result_directory(client.query_id(id)),query);
        };
        check(remote_refs_for("partitioned").size()==2,"partitioned fixture did not retain both remote outputs");
        check(resolutions==3 && fs::exists(test::remote_result_directory(client.query_id("partitioned"))/"result-remote.txt") &&
            !fs::exists(session/client.query_id("partitioned")/"result-fetch") && !fs::exists(session/client.query_id("partitioned")/"final-input") &&
            !fs::exists(session/client.query_id("partitioned")/"result.parquet") && !fs::exists(session/client.query_id("partitioned")/"spill"),"partitioned query merged output");
        check(!fs::exists(session/client.query_id("partitioned")/"result-data"),"remote result created local payloads before consumption");
        const auto partitioned_descriptor=test_rpc::result_descriptor(call("open_result 1 \"partitioned\" \"rows\" 3 512"));
        uint64_t rows=0,nulls=0;int64_t sum=0;
        for(uint64_t sequence=0;;++sequence) {
            const auto response=call("fetch_batch 1 \"partitioned\" \"rows\" "+std::to_string(sequence));
            check(response==call("fetch_batch 1 \"partitioned\" \"rows\" "+std::to_string(sequence)),"partitioned batch replay");
            const auto batch=test_rpc::result_batch(response,partitioned_descriptor.limits);
            check(batch.sequence==sequence,"partitioned batch did not use global cursor sequence");
            for(const auto &row:batch.rows){++rows;if(row[1])sum+=std::stoll(*row[1]);else ++nulls;}
            if(batch.end)break;
        }
        check(rows==132 && nulls==33 && sum==726,"partitioned cursor lost or duplicated rows");
        check(!fs::exists(session/client.query_id("partitioned")/"result-fetch"),"result fetch wrote a Master partition");
        auto await_terminal=[&](const std::string &id) {
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
            for(;;) {
                try {
                    const auto status=ClusterClient(client.endpoint(),1000).wait_query(client.query_id(id),500);
                    if(status.state=="succeeded" || status.state=="failed" || status.state=="cancelled")return status;
                } catch (const WorkerBusy &) {
                    // Registry contention is a retryable observation, not a Query failure.
                }
                check(std::chrono::steady_clock::now()<deadline,"budget query deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        };
        check(call("close_result 1 \"partitioned\" \"rows\"")=="closed","partitioned cursor close");
        check(call("release \"partitioned\"")=="released","partitioned release failed");

        auto empty_plan=scan_plan;
        empty_plan.native_blocks.front().filter=comparison_expression("<",
            test::query_column(empty_plan,1,"user_id"),integer_expression(-1));
        check(call("submit_cursor_plan 1 \"all-empty\" 3 \"reader\" "+quote(encode_native_query(empty_plan)))=="accepted","empty result submit");
        check(await_terminal("all-empty").state=="succeeded","empty result failed");
        check(remote_refs_for("all-empty").size()==1,"all-empty result must keep one schema/EOF representative");
        const auto empty_descriptor=test_rpc::result_descriptor(call("open_result 1 \"all-empty\" \"empty-rows\" 3 512"));
        check(empty_descriptor.schema.size()==raw_schema().size(),"empty result lost schema");
        for (size_t i=0;i<empty_descriptor.schema.size();++i) {
            const auto &actual=empty_descriptor.schema[i];const auto expected=raw_schema()[i];
            check(actual.name==expected.name && actual.type.kind==expected.type.kind && actual.nullable==expected.nullable,
                "empty result changed column name/type/nullability");
        }
        const auto empty_response=call("fetch_batch 1 \"all-empty\" \"empty-rows\" 0");
        const auto empty_batch=test_rpc::result_batch(empty_response,empty_descriptor.limits);
        check(empty_batch.rows.empty() && empty_batch.end,"all-empty result must return EOF without rows");
        check(empty_response==call("fetch_batch 1 \"all-empty\" \"empty-rows\" 0"),"empty EOF replay changed");
        check(call("close_result 1 \"all-empty\" \"empty-rows\"")=="closed","empty result close failed");
        check(call("release \"all-empty\"")=="released","empty result release failed");
        check(call("submit_cursor_plan 1 \"lost-result\" 3 \"reader\" "+quote(encode_native_query(scan_plan)))=="accepted","lost result submit");
        check(await_terminal("lost-result").state=="succeeded","lost result execution failed");
        const auto lost_refs=remote_refs_for("lost-result");check(lost_refs.size()==2,"lost result fixture partitions");
        NetworkClient remote(worker.endpoint(),1000);
        call("open_result 1 \"lost-result\" \"lost\" 3 512");
        auto last=call("fetch_batch 1 \"lost-result\" \"lost\" 0");uint64_t last_sequence=0;
        const auto executions=remote.stats().executions;
        check(remote.release_results(worker.incarnation(),lost_refs.front().identity.query_id),"cannot retire result lease fixture");
        bool failed=false;
        for(uint64_t sequence=1;sequence<100;++sequence) {
            try {
                const auto response=call("fetch_batch 1 \"lost-result\" \"lost\" "+std::to_string(sequence));
                check(!test_rpc::result_batch(response,{3,512}).end,"missing remote partition silently skipped");
                last=response;last_sequence=sequence;
            } catch(const ResultFetchError &e) {
                check(e.sqlstate=="08006" && std::string(e.what()).find("lease")!=std::string::npos,"wrong remote loss failure");failed=true;break;
            }
        }
        check(failed && remote.stats().executions==executions && test_rpc::query_status(call("query_status \"lost-result\"")).state=="succeeded",
            "remote consumer loss recomputed or changed execution outcome");
        check(call("fetch_batch 1 \"lost-result\" \"lost\" "+std::to_string(last_sequence))==last,"remote loss broke last batch replay");
        rejects([&]{test_rpc::result_batch(call("fetch_batch 1 \"lost-result\" \"lost\" "+std::to_string(last_sequence+1)),{3,512});});
        call("close_result 1 \"lost-result\" \"lost\"");call("release \"lost-result\"");
        call("submit_cursor_plan 1 \"async-result\" 3 \"reader\" "+quote(encode_native_query(scan_plan)));
        check(await_terminal("async-result").state=="succeeded","async result execution failed");
        call("open_result 1 \"async-result\" \"async\" 3 512");
        const auto poll_batch=[&](uint64_t sequence) {
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
            for(;;) {
                auto response=call("fetch_batch 2 \"async-result\" \"async\" "+std::to_string(sequence));
                if(!test_rpc::result_pending(response,sequence))return response;
                check(std::chrono::steady_clock::now()<deadline,"async fetch pending deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        };
        rejects([&]{poll_batch(1);}); // A bad async sequence must not poison the next valid request.
        const auto first=poll_batch(0);check(poll_batch(0)==first,"async response replay changed");
        rejects([&]{call("fetch_batch 2 \"async-result\" \"other-cursor\" 0");});
        uint64_t async_rows=test_rpc::result_batch(first,{3,512}).rows.size();
        for(uint64_t sequence=1;;++sequence) {
            const auto response=poll_batch(sequence);
            const auto batch=test_rpc::result_batch(response,{3,512});async_rows+=batch.rows.size();
            if(batch.end){check(poll_batch(sequence)==response,"EOF replay changed");break;}
        }
        check(async_rows==132,"async polling duplicated or skipped rows");
        call("close_result 1 \"async-result\" \"async\"");
        rejects([&]{test_rpc::result_batch(call("fetch_batch 2 \"async-result\" \"async\" 0"),{3,512});});
        call("release \"async-result\"");
        drain_logging();
        const auto history=[&] {
            std::ifstream in(root/"master"/"logs"/"query-history.log");
            return std::string(std::istreambuf_iterator<char>(in),{});
        }();
        const auto result_request="\"request_id\":"+quote(client.query_id("async-result"));
        const auto eof=history.find("\"event\":\"result_eof\","+result_request);
        check(eof!=std::string::npos && history.find("\"event\":\"result_eof\","+result_request,eof+1)==std::string::npos,
            "query history lost result EOF or counted replay twice");
        const auto failed_fetch="\"event\":\"result_fetch_failed\",\"request_id\":"+quote(client.query_id("lost-result"));
        const auto fetch_at=history.find(failed_fetch);
        check(fetch_at!=std::string::npos && history.substr(fetch_at,history.find('\n',fetch_at)-fetch_at)
            .find("\"sqlstate\":\"08006\"")!=std::string::npos,"query history lost the post-success result fetch failure");
        // A blocked logger must not block Query completion/release. Retained
        // spool files are archived only after the accepted Attempt records.
        {
            test::FileLogGate gate(root/"log-gate.log");
            call("submit_plan 1 \"logging-release\" 3 \"reader\" "+quote(wire));
            check(await_terminal("logging-release").state=="succeeded","logger blocked Query execution");
            check(call("release \"logging-release\"")=="released" && !fs::exists(session/client.query_id("logging-release")),"logger blocked payload release");
            gate.open();drain_logging();
        }
        // Fail a real Worker read, then release the QueryService payload. The
        // separate archive must retain its original error and advisory snapshot.
        call("submit_plan 1 \"unsupported-plan\" 3 \"unsupported\" "+quote(wire));
        const auto unsupported=await_terminal("unsupported-plan");
        check(unsupported.state=="failed" && unsupported.sqlstate=="0A000" &&
            unsupported.message=="fixture unsupported planning expression",
            "unsupported planner expression lost SQLSTATE");
        call("release \"unsupported-plan\"");
        {std::ofstream corrupt(root/"broken.parquet");corrupt<<"invalid parquet fixture";}
        call("submit_plan 1 \"worker-failure\" 3 \"broken\" "+quote(wire));
        const auto failure=await_terminal("worker-failure");
        check(failure.state=="failed" && failure.sqlstate=="XX000" && !failure.message.empty(),"corrupt Worker input did not fail SQL");
        const auto archive=root/"master"/"logs"/"failures";
        auto read_file=[](const fs::path &path){std::ifstream in(path,std::ios::binary);return std::string(std::istreambuf_iterator<char>(in),{});};
        check(call("release \"worker-failure\"")=="released" && !fs::exists(session/client.query_id("worker-failure")),"failed query payload not released");
        const auto record=read_file(archive/client.query_id("worker-failure")/"failure.txt");
        check(record.find("query "+quote(client.query_id("worker-failure")))!=std::string::npos && record.find(quote(failure.message))!=std::string::npos &&
            record.find("sqlstate "+quote(failure.sqlstate))!=std::string::npos,"failure archive lost original error");
        check(!fs::exists(archive/client.query_id("async-result")),"success archived as failure");
        // A planning failure has no AQE file; this is explicit rather than a
        // successful/empty adaptive execution claim. Old records are bounded.
        for(unsigned i=0;i<17;++i) {
            const auto id="planning-failure-"+std::to_string(i);
            call("submit_plan 1 "+quote(id)+" 3 \"reject\" "+quote(wire));
            check(await_terminal(id).state=="failed","planning fixture did not fail");
            if(i==0) {
                fs::create_directories(session/client.query_id(id));
                std::ofstream events(session/client.query_id(id)/"events.log");events<<std::string(40000,'e');events.close();
            }
            check(call("release "+quote(id))=="released","planning failure release");
            if(i==0)check(fs::file_size(archive/client.query_id(id)/"events-tail.log")==32768,"failure archive byte budget not enforced");
        }
        size_t records=0;for(const auto &entry:fs::directory_iterator(archive))if(entry.is_directory())++records;
        check(records==16 && !fs::exists(archive/client.query_id("worker-failure")),"failure archive retention exceeded 16 records");
        // Failure in advisory retention cannot stop release or change terminal status.
        const auto saved_archive=session/client.query_id("saved-failure-diagnostics");fs::rename(archive,saved_archive);
        {std::ofstream blocker(archive);blocker<<"blocked diagnostic directory";}
        call("submit_plan 1 \"archive-unavailable\" 3 \"reject\" "+quote(wire));
        const auto before=await_terminal("archive-unavailable");
        check(call("release \"archive-unavailable\"")=="released" && !fs::exists(session/client.query_id("archive-unavailable")),"diagnostic write failure blocked payload release");
        check(call("observe").find(quote(before.message))!=std::string::npos,"diagnostic failure replaced SQL error");
        fs::remove(archive);fs::rename(saved_archive,archive);
        // The lease sweeper uses the same release path without a client RPC.
        fs::path expired_record;
        {
            ClusterQueryService expiring({"127.0.0.1",0},"127.0.0.1",root/"expiring-master",{},5000,
                [](const NativeQuery &,uint32_t,const std::string &,const lemo::PlanningCheck &)->ExecutionPlan {throw std::runtime_error("expired failure fixture");},
                QueryConsumptionOptions{100,10});
            FixtureClient expiring_client(expiring.endpoint(),1000);
            expiring_client.service(cluster_request("submit_plan 1 \"expired-failure\" 3 \"reader\" "+quote(wire)));
            fs::path expired_session;for(const auto &entry:fs::directory_iterator(root/"expiring-master"))
                if(entry.is_directory() && entry.path().filename().string().rfind("session-",0)==0)expired_session=entry.path();
            expired_record=root/"expiring-master"/"logs"/"failures"/expiring_client.query_id("expired-failure")/"failure.txt";
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
            while(!fs::exists(expired_record) || fs::exists(expired_session/expiring_client.query_id("expired-failure"))) {
                check(std::chrono::steady_clock::now()<deadline,"expired failed query did not archive and clean up");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        }
        check(read_file(expired_record).find("expired failure fixture")!=std::string::npos,"failure diagnostics did not survive service shutdown");
        std::cout<<"PASS owned plan submission without SQL compiler, server query identity, fixed source execution and release\n";
    } catch(const std::exception &error) {trace.finish();std::cerr<<error.what()<<" artifacts="<<root<<'\n';return 1;}
    trace.finish();
    for (const auto *phase : {"stage.prepare","stage.task_factory","stage.submit_tasks","stage.collect_outputs",
                              "stage.commit_outputs","stage.scheduler_poll"}) {
        const auto text=trace.text.str();
        const auto begin=text.find(std::string("\"phase\":\"")+phase+"\"");
        const auto end=begin==std::string::npos?begin:text.find('\n',begin);
        const auto event=begin==std::string::npos?std::string{}:text.substr(begin,end-begin);
        if(event.find("\"query\":\"")==std::string::npos || event.find("\"duration_ns\":")==std::string::npos ||
            (std::string(phase)!="stage.scheduler_poll" && event.find("\"stage\":")==std::string::npos)) {
            std::cerr<<"missing stage timing identity/duration: "<<phase<<" artifacts="<<root<<'\n';return 1;
        }
    }
    fs::remove_all(root);return 0;
}
