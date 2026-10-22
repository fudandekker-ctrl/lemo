#include "cspark/master/query_service.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/registration.hpp"
#include "cspark/transport/client.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/protocol/query_status.hpp"
#include <atomic>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <thread>
#include <unistd.h>
using namespace cspark;
namespace fs=std::filesystem;
void check(bool ok,const char *message){if(!ok)throw std::runtime_error(message);}
std::string quote(const std::string &s){std::ostringstream out;out<<std::quoted(s);return out.str();}
int main(){
    auto root=fs::temp_directory_path()/("cspark-consumption-"+std::to_string(getpid()));
    try {
        fs::create_directories(root);DuckDBExecutor db((root/"fixture").string());auto file=root/"source.parquet";
        db.query("COPY (SELECT i::BIGINT AS user_id, i::BIGINT AS amount FROM range(20) t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
        BoundPlan plan;plan.source_name="orders";plan.source_schema=raw_schema();
        BoundPlanNode scan;scan.id=1;scan.kind=BoundNodeKind::Scan;
        BoundPlanNode project;project.id=2;project.kind=BoundNodeKind::Project;project.input=1;
        for(const auto &field:raw_schema()){PlanExpression expr;expr.field_id=field.id;project.outputs.push_back({field,expr});}
        plan.nodes={scan,project};const auto wire=encode_bound_plan(plan);std::atomic<unsigned> resolved{0};
        ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",root/"master",{}, {},5000,
            [&](const BoundPlan &bound,uint32_t partitions,const std::string &principal){
                ++resolved;if(principal=="fail")throw std::runtime_error("fixture planning failure");
                if(principal=="gated")std::this_thread::sleep_for(std::chrono::milliseconds(1200));
                return lower_bound_plan(bound,{{"orders",TableDefinition({file},raw_schema())}},partitions);
            },{500,20});
        WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();
        WorkerRegistration registration(service.endpoint(),worker,50);RpcClient client(service.endpoint(),1000);
        auto call=[&](const std::string &s){return client.service(cluster_request(s));};
        auto submit=[&](const std::string &id,const std::string &principal="reader"){
            return call("submit_plan 1 "+quote(id)+" 2 "+quote(principal)+" "+quote(wire));};
        auto terminal=[&](const std::string &id){
            auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
            for(;;){auto s=call("status "+quote(id));if(s.find(" succeeded ")!=std::string::npos)return;
                check(s.find(" failed ")==std::string::npos,s.c_str());check(std::chrono::steady_clock::now()<deadline,"completion deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));}
        };
        check(call("cancel \"unknown\"")=="accepted","cancel before submit");
        check(submit("unknown")=="accepted","late submit");
        check(call("status \"unknown\"").find(" cancelled ")!=std::string::npos && resolved==0,"cancel tombstone did not fence submit");
        check(decode_query_status(call("query_status \"unknown\"")).sqlstate=="57014","cancel SQLSTATE");
        check(call("release \"unknown\"")=="released","release pre-cancelled");
        submit("alive");terminal("alive");
        call("open_result 1 \"alive\" \"cursor\" 2 512");call("fetch_batch 1 \"alive\" \"cursor\" 0");
        for(int i=0;i<15;++i){call("status \"alive\"");std::this_thread::sleep_for(std::chrono::milliseconds(50));}
        check(call("fetch_batch 1 \"alive\" \"cursor\" 1").find("CSPARK_RESULT_BATCH")==0,"renewed consumer lost cursor");
        // Drop every frontend operation as a killed backend would. Reaper must
        // close its stream, erase the result and fence the request ID.
        auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        while(call("diagnostics").find("\"alive\"")!=std::string::npos){check(std::chrono::steady_clock::now()<deadline,"abandoned result retained");std::this_thread::sleep_for(std::chrono::milliseconds(20));}
        check(call("release \"alive\"")=="released","expired result not marked released");
        bool rejected=false;try{submit("alive");}catch(const std::exception &){rejected=true;}check(rejected,"expired query re-executed");
        submit("gated-a","gated");submit("gated-b","gated");submit("queued");
        deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        for(;;){const auto d=call("diagnostics");if(d.find("CSPARK_QUERIES 1 0")!=std::string::npos)break;
            check(std::chrono::steady_clock::now()<deadline,"expired queued/running query retained");std::this_thread::sleep_for(std::chrono::milliseconds(20));}
        check(resolved==3,"expired queued query was planned/executed");
        submit("failure","fail");
        deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        for(;;){const auto s=decode_query_status(call("query_status \"failure\""));if(s.state=="failed"){
                check(s.phase=="planning" && s.sqlstate=="XX000" && s.message=="fixture planning failure","structured failure");break;}
            check(std::chrono::steady_clock::now()<deadline,"failure deadline");std::this_thread::sleep_for(std::chrono::milliseconds(5));}
        call("release \"failure\"");
        submit("healthy");terminal("healthy");call("release \"healthy\"");
        std::cout<<"PASS submit-unknown cancellation fence, consumer renewal, killed-consumer reclamation, queued/running expiry and healthy recovery\n";
    }catch(const std::exception &e){std::cerr<<e.what()<<" artifacts="<<root<<'\n';return 1;}
    fs::remove_all(root);return 0;
}
