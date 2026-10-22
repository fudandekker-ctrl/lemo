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
                return lower_bound_plan(bound,{{"orders",TableDefinition({source},raw_schema())}},partitions);
            },{},[&](const std::vector<std::string> &names,const std::string &principal) {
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
        std::cout<<"PASS owned plan submission without SQL compiler, exact replay, fixed source execution, identity conflicts and release\n";
    } catch(const std::exception &error) {std::cerr<<error.what()<<" artifacts="<<root<<'\n';return 1;}
    fs::remove_all(root);return 0;
}
