#include "../log_gate_fixture.hpp"
#include "../remote_result_fixture.hpp"
#include "../schema_fixture.hpp"
#include "../rpc_fixture.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/master/query_service.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/master/planning.hpp"
#include "../native_query_fixture.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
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
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <thread>
#include <unistd.h>
using namespace cspark;
using cspark::test::read_remote_result;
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
        // Two physical files retain the former 33-occurrence bag without
        // depending on the retired source-partition callback to pack it.
        std::vector<fs::path> scan_files;
        for(unsigned copies:{16u,17u}) {
            const auto file=root/("scan-"+std::to_string(copies)+".parquet");
            db.query("COPY (SELECT user_id,amount FROM read_parquet("+sql_string(source.string())+") CROSS JOIN range("+std::to_string(copies)+")) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
            scan_files.push_back(file);
        }
        auto plan=test::scan_query_fixture("orders",TableDefinition({source},raw_schema()));
        auto &block=plan.native_blocks[0];block.aggregation=true;
        block.aggregates={{"sum",{TypeKind::Decimal,38,0},{bind_column(1,"s",raw_schema(),"amount")}}};
        BoundExpression reference{ExpressionKind::Scalar,{TypeKind::Decimal,38,0},true};
        reference.name="__cspark_native_aggregate";reference.integer=1;
        const auto sum_expression=std::make_shared<const BoundExpression>(reference);
        const auto boundary=std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Cast,{TypeKind::Decimal,38,0},true,0,0,{},{},0,{sum_expression}});
        block.projections={{"total",boundary}};block.output_schema={{1,"total",{TypeKind::Decimal,38,0},true}};

        const auto wire=encode_native_query(plan);std::atomic<unsigned> resolutions{0};
        ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",root/"master",{},5000,
            [&](const NativeQuery &bound,uint32_t partitions,const std::string &principal) {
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
            },QueryConsumptionOptions{120000,250,4096},[&](const std::vector<std::string> &names,const std::string &principal) {
                check(names==std::vector<std::string>{"orders"} && principal=="reader","invalid read authorization");
                return std::vector<SourceBinding>{source_binding("orders",TableDefinition({source},raw_schema()))};
            });
        WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();
        WorkerRegistration registration(service.endpoint(),worker,50);FixtureClient client(service.endpoint(),1000);
        auto call=[&](const std::string &request) { return client.service(cluster_request(request)); };
        const auto context=decode_read_context(call("read_context 1 \"reader\" 1 \"orders\""));
        const auto binding=decode_source_binding(context.at(0));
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
        auto changed=plan;changed.relational->relations[0].table="different";
        rejects([&]{call("submit_plan 1 \"query\" 3 \"reader\" "+quote(encode_native_query(changed)));});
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
        check(call(request)=="accepted" && resolutions==1,"terminal replay created another query");
        check(call("release \"query\"")=="released" && call("release \"query\"")=="released","query release not idempotent");
        rejects([&]{call(request);});
        rejects([&]{call("status \"bad\"");});
        check(resolutions==1,"invalid submissions reached plan resolver");
        auto scan_plan=test::scan_query_fixture("orders",TableDefinition({source},raw_schema()));
        const auto cursor_request="submit_cursor_plan 1 \"partitioned\" 3 \"reader\" "+quote(encode_native_query(scan_plan));
        check(call(cursor_request)=="accepted" && call(cursor_request)=="accepted","partitioned submission replay");
        rejects([&]{call("submit_plan 1 \"partitioned\" 3 \"reader\" "+quote(encode_native_query(scan_plan)));});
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
            std::ifstream marker(session/id/"result-remote.txt");std::string magic,query;unsigned version=0;
            check(bool(marker>>magic>>version>>std::quoted(query)) && magic=="CSPARK_REMOTE_RESULT" && version==1,"remote result marker header");
            return read_remote_result(session/id,query);
        };
        check(remote_refs_for("partitioned").size()==2,"partitioned fixture did not retain both remote outputs");
        check(resolutions==2 && fs::exists(session/"partitioned/result-remote.txt") &&
            !fs::exists(session/"partitioned/result-fetch") && !fs::exists(session/"partitioned/final-input") &&
            !fs::exists(session/"partitioned/result.parquet") && !fs::exists(session/"partitioned/spill"),"partitioned query merged output");
        check(!fs::exists(session/"partitioned/result-data"),"remote result created local payloads before consumption");
        const auto partitioned_descriptor=test_rpc::result_descriptor(call("open_result 1 \"partitioned\" \"rows\" 3 512"));
        uint64_t rows=0,nulls=0;int64_t sum=0;
        for(uint64_t sequence=0;;++sequence) {
            const auto response=call("fetch_batch 1 \"partitioned\" \"rows\" "+std::to_string(sequence));
            check(response==call("fetch_batch 1 \"partitioned\" \"rows\" "+std::to_string(sequence)),"partitioned batch replay");
            const auto batch=test_rpc::result_batch(response,partitioned_descriptor.limits);
            for(const auto &row:batch.rows){++rows;if(row[1])sum+=std::stoll(*row[1]);else ++nulls;}
            if(batch.end)break;
        }
        check(rows==132 && nulls==33 && sum==726,"partitioned cursor lost or duplicated rows");
        check(!fs::exists(session/"partitioned/result-fetch") &&
            call("diagnostics").find("CSPARK_RESULT_STAGING 1 4096 0")!=std::string::npos,"EOF retained local partition capacity");
        // Pause multiple cursors within their first partition to exercise the
        // shared on-demand capacity. Execution success is independent of fetch failure.
        auto await_terminal=[&](const std::string &id) {
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
            for(;;) {
                const auto status=test_rpc::query_status(call("query_status "+quote(id)));
                if(status.state=="succeeded" || status.state=="failed" || status.state=="cancelled")return status;
                check(std::chrono::steady_clock::now()<deadline,"budget query deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        };
        std::vector<std::string> retained;bool denied=false;
        for(unsigned i=0;i<32;++i) {
            const auto id="held-"+std::to_string(i);
            check(call("submit_cursor_plan 1 "+quote(id)+" 3 \"reader\" "+quote(encode_native_query(scan_plan)))=="accepted","budget submit failed");
            const auto status=await_terminal(id);
            check(status.state=="succeeded","budget query execution failed unexpectedly");
            call("open_result 1 "+quote(id)+" \"held\" 1 256");
            try {test_rpc::result_batch(call("fetch_batch 1 "+quote(id)+" \"held\" 0"),{1,256});}
            catch(const ResultFetchError &e) {
                check(e.sqlstate=="54000" && std::string(e.what()).find("capacity exhausted")!=std::string::npos &&
                    !fs::exists(session/id/"result-fetch"),"capacity rejection started a partition download");
                check(test_rpc::query_status(call("query_status "+quote(id))).state=="succeeded","consumer failure changed execution success");
                call("close_result 1 "+quote(id)+" \"held\"");
                check(call("release "+quote(id))=="released","denied result release failed");denied=true;break;
            }
            retained.push_back(id);
        }
        check(denied && !retained.empty(),"paused result partitions bypassed shared capacity");
        check(call("close_result 1 \"partitioned\" \"rows\"")=="closed","partitioned cursor close");
        check(call("release \"partitioned\"")=="released" && !fs::exists(session/"partitioned"),"partitioned release leaked payloads");
        const auto freed=retained.back();retained.pop_back();
        call("close_result 1 "+quote(freed)+" \"held\"");
        check(call("release "+quote(freed))=="released","paused result did not release capacity");
        check(call("submit_cursor_plan 1 \"after-release\" 3 \"reader\" "+quote(encode_native_query(scan_plan)))=="accepted","reuse submit failed");
        check(await_terminal("after-release").state=="succeeded","reused query execution failed");
        call("open_result 1 \"after-release\" \"held\" 1 256");
        check(test_rpc::result_batch(call("fetch_batch 1 \"after-release\" \"held\" 0"),{1,256}).columns>0,"deleted partition did not return capacity");
        call("close_result 1 \"after-release\" \"held\"");
        check(call("release \"after-release\"")=="released","reused result release failed");
        for(const auto &id:retained) {
            call("close_result 1 "+quote(id)+" \"held\"");
            check(call("release "+quote(id))=="released","held result release failed");
        }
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
            const auto batch=test_rpc::result_batch(poll_batch(sequence),{3,512});async_rows+=batch.rows.size();if(batch.end)break;
        }
        check(async_rows==132,"async polling duplicated or skipped rows");
        call("close_result 1 \"async-result\" \"async\"");
        rejects([&]{test_rpc::result_batch(call("fetch_batch 2 \"async-result\" \"async\" 0"),{3,512});});
        call("release \"async-result\"");
        // A blocked logger must not block Query completion/release. Retained
        // spool files are archived only after the accepted Attempt records.
        {
            const char *previous=std::getenv("CSPARK_AQE_TELEMETRY_DIR");
            const std::optional<std::string> saved=previous?std::optional<std::string>(previous):std::nullopt;
            const auto target=root/"log-archive";
            setenv("CSPARK_AQE_TELEMETRY_DIR",target.c_str(),1);
            struct Restore {std::optional<std::string> value;~Restore(){if(value)setenv("CSPARK_AQE_TELEMETRY_DIR",value->c_str(),1);else unsetenv("CSPARK_AQE_TELEMETRY_DIR");}} restore{saved};
            test::FileLogGate gate(root/"log-gate.log");
            call("submit_plan 1 \"logging-release\" 3 \"reader\" "+quote(wire));
            check(await_terminal("logging-release").state=="succeeded","logger blocked Query execution");
            check(call("release \"logging-release\"")=="released" && !fs::exists(session/"logging-release"),"logger blocked payload release");
            check(!fs::exists(target/"logging-release/events.log"),"archive ran before accepted records");
            gate.open();drain_logging();
            std::ifstream input(target/"logging-release/events.log");
            const std::string archived((std::istreambuf_iterator<char>(input)),{});
            check(archived.find("\"state\":\"pending\"")!=std::string::npos &&
                archived.find("\"state\":\"running\"")!=std::string::npos &&
                archived.find("\"state\":\"selected\"")!=std::string::npos,"release lost queued Attempt records");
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
        const auto archive=session/".failure-diagnostics";
        auto read_file=[](const fs::path &path){std::ifstream in(path,std::ios::binary);return std::string(std::istreambuf_iterator<char>(in),{});};
        const auto original_aqe=read_file(session/"worker-failure"/"aqe-diagnostics.json");
        check(!original_aqe.empty(),"controlled execution failure lacks AQE snapshot");
        check(call("release \"worker-failure\"")=="released" && !fs::exists(session/"worker-failure"),"failed query payload not released");
        const auto record=read_file(archive/"worker-failure"/"failure.txt");
        check(record.find("query \"worker-failure\"")!=std::string::npos && record.find(quote(failure.message))!=std::string::npos &&
            record.find("sqlstate "+quote(failure.sqlstate))!=std::string::npos && record.find("aqe_snapshot retained")!=std::string::npos,"failure archive lost original error or snapshot status");
        check(read_file(archive/"worker-failure"/"aqe-diagnostics.json")==original_aqe,"failure archive changed AQE snapshot");
        check(!fs::exists(archive/"async-result"),"success archived as failure");
        // A planning failure has no AQE file; this is explicit rather than a
        // successful/empty adaptive execution claim. Old records are bounded.
        for(unsigned i=0;i<17;++i) {
            const auto id="planning-failure-"+std::to_string(i);
            call("submit_plan 1 "+quote(id)+" 3 \"reject\" "+quote(wire));
            check(await_terminal(id).state=="failed","planning fixture did not fail");
            if(i==0) {
                fs::create_directories(session/id);
                std::ofstream oversized(session/id/"aqe-diagnostics.json");oversized<<std::string(256*1024+1,'x');oversized.close();
                std::ofstream events(session/id/"events.log");events<<std::string(40000,'e');events.close();
            }
            check(call("release "+quote(id))=="released","planning failure release");
            if(i==0)check(read_file(archive/id/"failure.txt").find("aqe_snapshot oversized")!=std::string::npos &&
                !fs::exists(archive/id/"aqe-diagnostics.json") && fs::file_size(archive/id/"events-tail.log")==32768,"failure archive byte budgets not enforced");
        }
        size_t records=0;for(const auto &entry:fs::directory_iterator(archive))if(entry.is_directory())++records;
        check(records==16 && !fs::exists(archive/"worker-failure"),"failure archive retention exceeded 16 records");
        check(read_file(archive/"planning-failure-16"/"failure.txt").find("aqe_snapshot missing")!=std::string::npos,"missing AQE snapshot not explicit");
        // Failure in advisory retention cannot stop release or change terminal status.
        const auto saved_archive=session/"saved-failure-diagnostics";fs::rename(archive,saved_archive);
        {std::ofstream blocker(archive);blocker<<"blocked diagnostic directory";}
        call("submit_plan 1 \"archive-unavailable\" 3 \"reject\" "+quote(wire));
        const auto before=await_terminal("archive-unavailable");
        check(call("release \"archive-unavailable\"")=="released" && !fs::exists(session/"archive-unavailable"),"diagnostic write failure blocked payload release");
        check(call("observe").find(quote(before.message))!=std::string::npos,"diagnostic failure replaced SQL error");
        fs::remove(archive);fs::rename(saved_archive,archive);
        // The lease sweeper uses the same release path without a client RPC.
        fs::path expired_record;
        {
            ClusterQueryService expiring({"127.0.0.1",0},"127.0.0.1",root/"expiring-master",{},5000,
                [](const NativeQuery &,uint32_t,const std::string &)->ExecutionPlan {throw std::runtime_error("expired failure fixture");},
                QueryConsumptionOptions{100,10,4096});
            FixtureClient expiring_client(expiring.endpoint(),1000);
            expiring_client.service(cluster_request("submit_plan 1 \"expired-failure\" 3 \"reader\" "+quote(wire)));
            fs::path expired_session;for(const auto &entry:fs::directory_iterator(root/"expiring-master"))
                if(entry.is_directory() && entry.path().filename().string().rfind("session-",0)==0)expired_session=entry.path();
            expired_record=expired_session/".failure-diagnostics"/"expired-failure"/"failure.txt";
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
            while(!fs::exists(expired_record) || fs::exists(expired_session/"expired-failure")) {
                check(std::chrono::steady_clock::now()<deadline,"expired failed query did not archive and clean up");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        }
        check(read_file(expired_record).find("expired failure fixture")!=std::string::npos,"failure diagnostics did not survive service shutdown");
        std::cout<<"PASS owned plan submission without SQL compiler, exact replay, fixed source execution, identity conflicts and release\n";
    } catch(const std::exception &error) {std::cerr<<error.what()<<" artifacts="<<root<<'\n';return 1;}
    fs::remove_all(root);return 0;
}
