#include "cspark/master/query_service.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/registration.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/transport/client.hpp"
#include "cspark/protocol/result_batch.hpp"
#include "cspark/protocol/query_status.hpp"
#include "cspark/protocol/read_context.hpp"
#include <atomic>
#include <chrono>
#include <functional>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <thread>
#include <unistd.h>
using namespace cspark;
namespace fs=std::filesystem;
namespace {
void check(bool ok,const char *message) { if (!ok) throw std::runtime_error(message); }
std::string quote(const std::string &value) { std::ostringstream out;out<<std::quoted(value);return out.str(); }
void rejects(const std::function<void()> &action) {
    try { action(); } catch(const std::exception &) { return; }
    throw std::runtime_error("invalid plan request accepted");
}
}
int main() {
    const auto root=fs::temp_directory_path()/("cspark-plan-service-"+std::to_string(getpid()));
    try {
        fs::create_directories(root);DuckDBExecutor db((root/"fixture").string());const auto source=root/"source.parquet";
        db.query("COPY (SELECT a::BIGINT user_id,b::BIGINT amount FROM (VALUES (1,10),(1,NULL),(2,5),(NULL,7)) t(a,b)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
        BoundPlan plan;plan.source_name="orders";plan.source_schema=raw_schema();
        plan.nodes={{1,BoundNodeKind::Scan,0,{},{}},{2,BoundNodeKind::Aggregate,1,{},
            {{{7,"total",{TypeKind::Decimal,38,0},true},{BoundExprKind::Column,{},2,{},{}}}}}};
        const auto wire=encode_bound_plan(plan);std::atomic<unsigned> resolutions{0};
        ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",root/"master",{}, {},5000,
            [&](const BoundPlan &bound,uint32_t partitions,const std::string &principal) {
                ++resolutions;check(principal=="reader","unrecognized frontend principal");
                const std::vector<fs::path> files=bound.nodes.back().kind==BoundNodeKind::Project?std::vector<fs::path>(33,source):std::vector<fs::path>{source};
                return lower_bound_plan(bound,{{"orders",TableDefinition(files,raw_schema())}},partitions);
            },QueryConsumptionOptions{120000,250,4096},[&](const std::vector<std::string> &names,const std::string &principal) {
                check(names==std::vector<std::string>{"orders"} && principal=="reader","invalid read authorization");
                return std::vector<BoundPlan>{source_binding("orders",TableDefinition({source},raw_schema()))};
            });
        WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();
        WorkerRegistration registration(service.endpoint(),worker,50);RpcClient client(service.endpoint(),1000);
        auto call=[&](const std::string &request) { return client.service(cluster_request(request)); };
        const auto context=decode_read_context(call("read_context 1 \"reader\" 1 \"orders\""));
        const auto binding=decode_bound_plan(context.at(0));
        check(binding.source_name=="orders" && binding.source_schema==raw_schema(),"read context source");
        rejects([&]{call("read_context 1 \"other\" 1 \"orders\"");});
        rejects([&]{call("read_context 1 \"reader\" 2 \"orders\" \"orders\"");});
        rejects([&]{decode_read_context(encode_read_context(context)+" trailing");});
        const auto request="submit_plan 1 \"query\" 3 \"reader\" "+quote(wire);
        check(call(request)=="accepted" && call(request)=="accepted","plan retry not idempotent");
        rejects([&]{call("submit \"query\" 3 \"SELECT 1\"");});
        rejects([&]{call("submit_plan 1 \"query\" 3 \"other\" "+quote(wire));});
        rejects([&]{call("submit_plan 1 \"query\" 2 \"reader\" "+quote(wire));});
        rejects([&]{call("submit_plan 2 \"bad\" 3 \"reader\" "+quote(wire));});
        rejects([&]{call("submit_plan 1 \"bad\" 3 \"reader\" \"malformed\"");});
        auto changed=plan;changed.source_name="different";
        rejects([&]{call("submit_plan 1 \"query\" 3 \"reader\" "+quote(encode_bound_plan(changed)));});
        std::string state,key,detail,sha;uint64_t bytes=0;
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
        do {
            std::istringstream status(call("status \"query\""));std::string magic,version;
            status>>magic>>version>>state>>std::quoted(detail)>>std::quoted(key)>>bytes>>std::quoted(sha);
            check(magic=="CSPARK_QUERY" && version=="1","invalid status");
            check(state!="failed" && state!="cancelled",detail.c_str());
            if(state=="succeeded")break;
            check(std::chrono::steady_clock::now()<deadline,"plan service deadline");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        } while(true);
        check(resolutions==1,"duplicate submit re-resolved the plan");
        const auto structured=decode_query_status(call("query_status \"query\""));
        check(structured.id=="query" && structured.state=="succeeded" && structured.phase=="result" && structured.sqlstate.empty(),"structured success");
        const auto result=root/"result.parquet";client.download(key,bytes,result);bool correct=false;
        db.query("SELECT total=22 FROM read_parquet("+sql_string(result.string())+")",[&](duckdb_data_chunk chunk) {
            correct=*static_cast<bool *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)));return true;
        });
        check(correct,"submitted plan did not execute through Worker");
        const auto opened=call("open_result 1 \"query\" \"cursor\" 1 256");
        const auto descriptor=decode_result_descriptor(opened);
        check(descriptor.schema.size()==1 && descriptor.schema[0].type==DataType{TypeKind::Decimal,38,0},"descriptor schema");
        check(opened==call("open_result 1 \"query\" \"cursor\" 1 256"),"open retry");
        rejects([&]{call("open_result 1 \"query\" \"other\" 1 256");});
        rejects([&]{call("release \"query\"");});
        rejects([&]{call("fetch_batch 1 \"query\" \"cursor\" 1");});
        const auto batch=call("fetch_batch 1 \"query\" \"cursor\" 0");
        check(batch==call("fetch_batch 1 \"query\" \"cursor\" 0"),"fetch response replay");
        const auto decoded=decode_result_batch(batch,descriptor.limits);
        check(decoded.rows.size()==1 && decoded.rows[0][0]=="22","typed row value");
        const auto end=decode_result_batch(call("fetch_batch 1 \"query\" \"cursor\" 1"),descriptor.limits);
        check(end.end && end.rows.empty(),"end of result");
        rejects([&]{call("fetch_batch 1 \"query\" \"cursor\" 0");});
        rejects([&]{call("fetch_batch 1 \"query\" \"cursor\" 2");});
        check(call("close_result 1 \"query\" \"cursor\"")=="closed" && call("close_result 1 \"query\" \"cursor\"")=="closed","idempotent close");
        rejects([&]{call("fetch_batch 1 \"query\" \"cursor\" 1");});
        check(call(request)=="accepted" && resolutions==1,"terminal replay created another query");
        check(call("release \"query\"")=="released" && call("release \"query\"")=="released","query release not idempotent");
        rejects([&]{call(request);});
        rejects([&]{call("status \"bad\"");});
        check(resolutions==1,"invalid submissions reached plan resolver");
        auto scan_plan=source_binding("orders",TableDefinition({source},raw_schema()));
        const auto cursor_request="submit_cursor_plan 1 \"partitioned\" 3 \"reader\" "+quote(encode_bound_plan(scan_plan));
        check(call(cursor_request)=="accepted" && call(cursor_request)=="accepted","partitioned submission replay");
        rejects([&]{call("submit_plan 1 \"partitioned\" 3 \"reader\" "+quote(encode_bound_plan(scan_plan)));});
        const auto partitioned_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
        for(;;) {
            const auto status=decode_query_status(call("query_status \"partitioned\""));
            check(status.state!="failed" && status.state!="cancelled","partitioned query failed");
            if(status.state=="succeeded")break;
            check(std::chrono::steady_clock::now()<partitioned_deadline,"partitioned query deadline");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        fs::path session;
        for(const auto &entry:fs::directory_iterator(root/"master"))
            if(entry.is_directory() && entry.path().filename().string().rfind("session-",0)==0)session=entry.path();
        check(!session.empty(),"missing Coordinator session namespace");
        check(resolutions==2 && fs::exists(session/"partitioned/result-files.txt") &&
            !fs::exists(session/"partitioned/result.parquet") && !fs::exists(session/"partitioned/spill"),"partitioned query merged output");
        size_t partitions=0;
        for(const auto &entry:fs::directory_iterator(session/"partitioned/result-data"))if(entry.is_regular_file())++partitions;
        check(partitions==2,"partitioned fixture did not retain both outputs");
        const auto partitioned_descriptor=decode_result_descriptor(call("open_result 1 \"partitioned\" \"rows\" 3 512"));
        uint64_t rows=0,nulls=0;int64_t sum=0;
        for(uint64_t sequence=0;;++sequence) {
            const auto response=call("fetch_batch 1 \"partitioned\" \"rows\" "+std::to_string(sequence));
            check(response==call("fetch_batch 1 \"partitioned\" \"rows\" "+std::to_string(sequence)),"partitioned batch replay");
            const auto batch=decode_result_batch(response,partitioned_descriptor.limits);
            for(const auto &row:batch.rows){++rows;if(row[1])sum+=std::stoll(*row[1]);else ++nulls;}
            if(batch.end)break;
        }
        check(rows==132 && nulls==33 && sum==726,"partitioned cursor lost or duplicated rows");
        // Completed results retain capacity even after EOF while their consumer
        // still owns them. A rejected query must not start payload downloads.
        auto await_terminal=[&](const std::string &id) {
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
            for(;;) {
                const auto status=decode_query_status(call("query_status "+quote(id)));
                if(status.state=="succeeded" || status.state=="failed" || status.state=="cancelled")return status;
                check(std::chrono::steady_clock::now()<deadline,"budget query deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        };
        std::vector<std::string> retained;bool denied=false;
        for(unsigned i=0;i<32;++i) {
            const auto id="held-"+std::to_string(i);
            check(call("submit_cursor_plan 1 "+quote(id)+" 3 \"reader\" "+quote(encode_bound_plan(scan_plan)))=="accepted","budget submit failed");
            const auto status=await_terminal(id);
            if(status.state=="failed") {
                check(status.sqlstate=="54000" && !fs::exists(session/id/"final-input") &&
                    !fs::exists(session/id/"result-files.txt"),"budget rejection fetched or published payloads");
                check(call("release "+quote(id))=="released","denied result release failed");denied=true;break;
            }
            check(status.state=="succeeded","budget query cancelled unexpectedly");retained.push_back(id);
        }
        check(denied,"retained result payloads bypassed shared capacity");
        check(call("close_result 1 \"partitioned\" \"rows\"")=="closed","partitioned cursor close");
        check(call("release \"partitioned\"")=="released" && !fs::exists(session/"partitioned"),"partitioned release leaked payloads");
        check(call("submit_cursor_plan 1 \"after-release\" 3 \"reader\" "+quote(encode_bound_plan(scan_plan)))=="accepted","reuse submit failed");
        check(await_terminal("after-release").state=="succeeded","deleted result did not return capacity");
        check(call("release \"after-release\"")=="released","reused result release failed");
        for(const auto &id:retained)check(call("release "+quote(id))=="released","held result release failed");
        std::cout<<"PASS owned plan submission without SQL compiler, exact replay, fixed source execution, identity conflicts and release\n";
    } catch(const std::exception &error) {std::cerr<<error.what()<<" artifacts="<<root<<'\n';return 1;}
    fs::remove_all(root);return 0;
}
