#include "cspark/common/async_log.hpp"
#include <map>
#include <sstream>
#include "../schema_fixture.hpp"
#include "cspark/cli/query_planning.hpp"
#include "../rpc_fixture.hpp"
#include "cspark/frontend/pg_bridge.h"
#include "cspark/common/async_log.hpp"
#include "cspark/plan/statement.hpp"
#include "cspark/master/query_service.hpp"
#include "cspark/native_planning/query.hpp"
#include "../native_query_fixture.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/registration.hpp"
#include "cspark/transport/client.hpp"
#include "cspark/executor/executor.hpp"
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <chrono>
#include <cstring>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <memory>
#include <poll.h>
#include <fcntl.h>
#include <thread>
#include <unistd.h>
using namespace cspark;
namespace fs=std::filesystem;
void check(bool ok,const char *m){if(!ok)throw std::runtime_error(m);}
using Session=std::unique_ptr<void,decltype(&cspark_pg_session_free)>;
int wait(void *session,CsparkPgError &error){
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
    for(;;){auto n=cspark_pg_session_poll(session,&error);if(n)return n;check(std::chrono::steady_clock::now()<deadline,"gateway deadline");pollfd completion{cspark_pg_session_wait_fd(session),POLLIN,0};
        check(completion.fd>=0,"missing Session completion descriptor");
        check(::poll(&completion,1,10000)==1 && (completion.revents&POLLIN),"Session completion did not wake");}
}
#include "status_retry_contracts.hpp"
#include "result_event_contracts.hpp"
int main(int argc,char **argv){
    const auto root=fs::temp_directory_path()/("cspark-pg-gateway-"+std::to_string(getpid()));
    std::ostringstream trace;
    struct Capture {
        std::streambuf *previous;
        explicit Capture(std::streambuf *buffer):previous(std::clog.rdbuf(buffer)) {}
        ~Capture(){drain_logging();std::clog.rdbuf(previous);}
    } capture(trace.rdbuf());
    try {
        fs::create_directories(root);
        setenv("CSPARK_QUERY_TRACE","1",1);
        DuckDBExecutor db((root/"fixture").string());const auto file=root/"source.parquet";
        db.query("COPY (SELECT i::BIGINT AS user_id, CASE WHEN i%7=0 THEN NULL ELSE i END::BIGINT AS amount FROM range(1000) t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
        const auto plan=test::scan_query_fixture("orders",TableDefinition({file},raw_schema()));const auto wire=encode_native_query(plan);
        if(argc==2 && std::string(argv[1])=="--status-retry") {verify_status_retry(plan,file);fs::remove_all(root);return 0;}
        verify_result_events(plan,file);
        std::atomic<bool> changed{false},large_explain{false};std::atomic<unsigned> resolved{0};
        ClusterQueryService master({"127.0.0.1",0},"127.0.0.1",root/"master",{},5000,
            [&](const NativeQuery &p,uint32_t partitions,const std::string &role,const cspark::PlanningCheck &){
                if(role!="reader")throw ClusterQueryError("42501","frontend role not authorized");
                ++resolved;return compile_native_query(p,{{"orders",TableDefinition(large_explain?std::vector<fs::path>(4096,file):std::vector<fs::path>{file},raw_schema())}},partitions);
            },
            {2500,20},[&](const std::vector<std::string> &names,const std::string &role){
                check(names==std::vector<std::string>{"orders"} && role=="reader","context identity");auto binding=source_binding("orders",TableDefinition({file},raw_schema()));
                if(changed){auto schema=raw_schema();schema[0].type={TypeKind::Integer};binding=source_binding("orders",TableDefinition({file},schema));}
                return std::vector<SourceBinding>{binding};
            });
        // A real master with no registered Workers can explain without admitting
        // any execution. Errors preserve authorization SQLSTATE across the C ABI.
        {
            const auto address=master.endpoint().str();CsparkPgError failure{};
            const auto explain=[&](const std::string &payload,const char *role,std::string &text) {
                std::unique_ptr<void,decltype(&cspark_pg_rpc_free)> handle(
                    cspark_pg_explain_start(address.c_str(),payload.c_str(),role,2,&failure),cspark_pg_rpc_free);
                check(bool(handle),failure.message);pollfd ready{cspark_pg_rpc_wait_fd(handle.get()),POLLIN,0};
                check(::poll(&ready,1,10000)==1 && (ready.revents&POLLIN),"explanation did not wake");
                const char *value=nullptr;const auto status=cspark_pg_rpc_poll(handle.get(),&value,&failure);
                if(value)text=value;return status;
            };
            std::string description;
            check(explain(wire,"reader",description)==1,failure.message);
            check(resolved==1 && description.find("planning_path native\n") == 0 &&
                description.find("worker_capabilities not_checked")!=std::string::npos &&
                description.find("CSPARK_PLAN 1\n")!=std::string::npos &&
                description.find("stage ")!=std::string::npos,"explanation lost compiled plan");
            std::string rejected;
            check(explain(wire,"forbidden",rejected)==-1 && !strcmp(failure.sqlstate,"42501") && rejected.empty() &&
                resolved==1,"explanation lost authorization error or retried planning");
            auto target=source_binding("target",TableDefinition({},statement_query_schema(plan)));
            target.snapshot=SourceSnapshot{"table-target",1,"/target-metadata",1};
            const auto insert=encode_statement({plan,target});
            std::string input_description;
            check(explain(insert,"reader",input_description)==1 && resolved==2 && input_description==description,
                "INSERT explanation did not use its native input query");
            std::string denied_insert;
            check(explain(insert,"forbidden",denied_insert)==-1 && !strcmp(failure.sqlstate,"42501") &&
                denied_insert.empty() && resolved==2,"INSERT explanation bypassed source authorization");
            ClusterClient inspect(master.endpoint(),1000);
            check(inspect.diagnostics().find("CSPARK_QUERIES 1 0")!=std::string::npos,
                "explanation admitted a Query");
            // Async logs create their file on the first record. Fence pending
            // writes before checking that EXPLAIN produced no scheduling work.
            drain_logging();
            const auto scheduling_log=root/"master"/"logs"/"scheduling.log";
            check(!fs::exists(scheduling_log) || fs::file_size(scheduling_log)==0,
                  "explanation admitted scheduling work");
            std::unique_ptr<void,decltype(&cspark_pg_rpc_free)> malformed(
                cspark_pg_explain_start(address.c_str(),"malformed","reader",2,&failure),cspark_pg_rpc_free);
            check(!malformed && !strcmp(failure.sqlstate,"0A000") && resolved==2,"malformed explanation reached compiler");
            large_explain=true;
            std::string large;
            check(explain(wire,"reader",large)==1,failure.message);
            check(large.find("task_count 4096\n")!=std::string::npos && large.find("task_details shown 2 omitted 4094")!=std::string::npos &&
                large.size()<512*1024,"large plan failed bounded Stage summary over real PG ABI");
            check(inspect.diagnostics().find("CSPARK_QUERIES 1 0")!=std::string::npos,"large explanation admitted a Query");
            large_explain=false;resolved=0;
        }
        WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();WorkerRegistration registration(master.endpoint(),worker,50);
        const auto endpoint=master.endpoint().str();CsparkPgError error{};
        setenv("CSPARK_PG_RPC_TIMEOUT_MS","bad",1);
        Session invalid_timeout(cspark_pg_session_start(endpoint.c_str(),wire.c_str(),"reader",2,3,256,&error),cspark_pg_session_free);
        check(!invalid_timeout && !strcmp(error.sqlstate,"0A000"),"invalid RPC timeout accepted");
        unsetenv("CSPARK_PG_RPC_TIMEOUT_MS");
        const char *sources[]={"orders"};
        std::unique_ptr<void,decltype(&cspark_pg_rpc_free)> rpc(cspark_pg_read_context_start(endpoint.c_str(),"reader",sources,1,&error),cspark_pg_rpc_free);
        const char *response=nullptr;int state;
        const auto completion_fd=cspark_pg_rpc_wait_fd(rpc.get());
        check(completion_fd>=0 && cspark_pg_rpc_wait_fd(nullptr)==-1,"invalid completion descriptor");
        check((fcntl(completion_fd,F_GETFL)&O_NONBLOCK) && (fcntl(completion_fd,F_GETFD)&FD_CLOEXEC),"completion descriptor flags");
        pollfd completion{completion_fd,POLLIN,0};
        check(::poll(&completion,1,10000)==1 && (completion.revents&POLLIN),"RPC completion did not wake");
        state=cspark_pg_rpc_poll(rpc.get(),&response,&error);
        check(state==1,error.message);
        completion.revents=0;check(::poll(&completion,1,0)==1 && (completion.revents&POLLIN),"completion before wait was lost");
        {
            const char *missing[]={"not-orders"};
            std::unique_ptr<void,decltype(&cspark_pg_rpc_free)> failed_rpc(cspark_pg_read_context_start(endpoint.c_str(),"reader",missing,1,&error),cspark_pg_rpc_free);
            check(bool(failed_rpc),error.message);pollfd failed{cspark_pg_rpc_wait_fd(failed_rpc.get()),POLLIN,0};
            check(::poll(&failed,1,10000)==1 && (failed.revents&POLLIN),"failed RPC did not wake");
            const char *unexpected=nullptr;
            check(cspark_pg_rpc_poll(failed_rpc.get(),&unexpected,&error)==-1 && error.message[0] && !unexpected,
                  "failure notification replaced RPC error authority");
        }
        std::unique_ptr<void,decltype(&cspark_pg_context_free)> context(cspark_pg_context(response,&error),cspark_pg_context_free);
        check(context && cspark_pg_context_count(context.get())==1 && decode_source_binding(cspark_pg_context_binding(context.get(),0)).source_name=="orders","async context");
        Session session(cspark_pg_session_start(endpoint.c_str(),wire.c_str(),"reader",2,3,256,&error),cspark_pg_session_free);check(bool(session),error.message);
        const auto session_fd=cspark_pg_session_wait_fd(session.get());
        check(session_fd>=0 && cspark_pg_session_wait_fd(nullptr)==-1,"invalid Session completion descriptor");
        check((fcntl(session_fd,F_GETFL)&O_NONBLOCK) && (fcntl(session_fd,F_GETFD)&FD_CLOEXEC),"Session descriptor flags");
        check(wait(session.get(),error)==1,error.message);
        // An idle Portal still has a live backend heartbeat; no speculative fetch.
        std::this_thread::sleep_for(std::chrono::milliseconds(3000));check(cspark_pg_session_poll(session.get(),&error)==1,error.message);
        pollfd already_ready{session_fd,POLLIN,0};check(::poll(&already_ready,1,0)==1,"early Session completion lost");
        uint64_t rows=0;for(;;){check(wait(session.get(),error)==1,error.message);const auto count=cspark_pg_session_rows(session.get());
            for(uint32_t row=0;row<count;++row){const char *value;uint32_t bytes;check(cspark_pg_session_cell(session.get(),row,0,&value,&bytes)==1,"missing result key");
                check(bytes>0 && cspark_pg_session_cell(session.get(),row,1,&value,&bytes)>=0,"missing result payload");++rows;}
            if(cspark_pg_session_end(session.get()))break;cspark_pg_session_next(session.get());}
        check(rows==1000 && resolved==1,"gateway result count/duplicate submission");session.reset();
        changed=true;Session stale(cspark_pg_session_start(endpoint.c_str(),wire.c_str(),"reader",2,3,256,&error),cspark_pg_session_free);check(bool(stale),error.message);
        check(wait(stale.get(),error)==-1 && !strcmp(error.sqlstate,"0A000") && resolved==1,"changed schema submitted stale plan");stale.reset();
        FixtureClient client(master.endpoint(),1000);const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while(client.service(cluster_request("diagnostics")).find("CSPARK_QUERIES 1 0")==std::string::npos){check(std::chrono::steady_clock::now()<deadline,"session cleanup retained Query");std::this_thread::sleep_for(std::chrono::milliseconds(20));}
        {
            // Worker result batches remain streamed without Master staging.
            ClusterQueryService limited({"127.0.0.1",0},"127.0.0.1",root/"limited-master",{},5000,
                [&](const NativeQuery &p,uint32_t partitions,const std::string &,const cspark::PlanningCheck &){
                    return compile_native_query(p,{{"orders",TableDefinition({file},raw_schema())}},partitions);
                },QueryConsumptionOptions{2500,20},
                [&](const std::vector<std::string> &,const std::string &){return std::vector<SourceBinding>{source_binding("orders",TableDefinition({file},raw_schema()))};});
            WorkerServer limited_worker({"127.0.0.1",0},"127.0.0.1",root/"limited-worker");limited_worker.start();
            WorkerRegistration limited_registration(limited.endpoint(),limited_worker,50);
            const auto limited_endpoint=limited.endpoint().str();
            Session streamed(cspark_pg_session_start(limited_endpoint.c_str(),wire.c_str(),"reader",2,3,256,&error),cspark_pg_session_free);
            check(bool(streamed),error.message);
            check(wait(streamed.get(),error)==1,error.message);
            for(const auto &entry:fs::directory_iterator(root/"limited-master"))
                if(entry.path().filename().string().rfind("session-",0)==0)
                    for(const auto &query:fs::directory_iterator(entry.path()))
                        check(!fs::exists(query.path()/"result-fetch"),"frontend consumption staged a Master result partition");
            streamed.reset();
        }
        std::cout<<"PASS async frontend C ABI to real master/Worker, bounded batches, idle-Portal heartbeat, source refresh/schema fence and cleanup\n";
    }catch(const std::exception &e){std::cerr<<e.what()<<" artifacts="<<root<<'\n';return 1;}
    drain_logging();
    const auto field=[](const std::string &line,const std::string &name) {
        const auto key="\""+name+"\":\"";
        const auto begin=line.find(key);
        if(begin==std::string::npos)return std::string{};
        const auto first=begin+key.size(),end=line.find('"',first);
        return end==std::string::npos?std::string{}:line.substr(first,end-first);
    };
    std::map<std::string,std::string> spans;
    std::vector<std::string> links;
    std::istringstream lines(trace.str());std::string line;
    while(std::getline(lines,line)) {
        if(field(line,"event")=="rpc_span")spans[field(line,"span_id")]=field(line,"trace_id");
        if(field(line,"event")=="rpc_task_link" && field(line,"state")=="succeeded")links.push_back(line);
    }
    check(!links.empty(),"completed Task notification lost submission trace link");
    for(const auto &link:links) {
        check(spans.count(field(link,"span_id")) && spans.count(field(link,"linked_span_id")),"Task link references a missing RPC span");
        check(spans.at(field(link,"linked_span_id"))==field(link,"linked_trace_id"),"Task notification linked the wrong submission trace");
    }
    for(const auto &entry:fs::recursive_directory_iterator(root))
        check(entry.path().filename()!="execution-traces" && entry.path().filename()!="gateway-timings.json", "retired trace files reappeared");
    unsetenv("CSPARK_QUERY_TRACE");fs::remove_all(root);return 0;
}
