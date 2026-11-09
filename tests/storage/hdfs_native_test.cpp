#include "../../src/storage/hdfs_read_backend.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/table/scan.hpp"
#include "cspark/table/table.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/worker/task_execution.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/client.hpp"
#include "../native_query_fixture.hpp"
#include "../schema_fixture.hpp"
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <iostream>
#include <thread>
int main(int argc, char **argv) {
    try {
        if (argc != 4) throw std::runtime_error("expected endpoint operation marker");
        setenv("CSPARK_HDFS_READ_BACKEND", "libhdfspp", 1);
        setenv("CSPARK_HDFS_RPC_ENDPOINT", argv[1], 1);
        setenv("CSPARK_HDFS_AUTHORITY", "contract", 1);
        if (std::string(argv[2]).rfind("worker-",0)==0) {
            const auto root=std::filesystem::path(argv[3]).parent_path();
            setenv("CSPARK_WORKER_RESOURCE_MODE","shared",1);
            setenv("CSPARK_WORKER_SLOTS","2",1);
            setenv("CSPARK_WORKER_THREADS","2",1);
            setenv("CSPARK_WORKER_MEMORY_BYTES","536870912",1);
            cspark::WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();
            cspark::NetworkClient client(worker.endpoint(),3000);
            const auto incarnation=worker.incarnation();
            cspark::TableDefinition source({},cspark::raw_schema());source.object_uris={"hdfs://contract/stall"};
            const auto query=cspark::test::scan_query_fixture("native_input",source);
            const auto plan=cspark::compile_native_query(query,{{"native_input",source}},1);
            if(plan.stages.size()!=1 || plan.stages.front().tasks.size()!=1)throw std::runtime_error("expected one native scan Task");
            cspark::RemoteTask task;
            task.spec=cspark::plan_task_spec(plan,plan.stages.front(),plan.stages.front().tasks.front(),
                {"native-cancel",0,0,0},root/"output");task.files.resize(1);
            client.submit(incarnation,task);
            struct CancelOnExit { cspark::NetworkClient &client; std::string incarnation; cspark::TaskIdentity identity;
                ~CancelOnExit() { try { client.cancel(incarnation,identity); } catch (...) {} }
            } stop{client,incarnation,task.spec.identity};
            auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
            while(!std::filesystem::exists(argv[3])) {
                if(std::chrono::steady_clock::now()>=deadline)throw std::runtime_error("Worker did not reach fault");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            const auto local_file=root/"local.parquet";
            cspark::DuckDBExecutor writer((root/"writer").string());
            writer.query("COPY (SELECT 1::BIGINT AS user_id,2::BIGINT AS amount) TO "+cspark::sql_string(local_file.string())+" (FORMAT PARQUET)");
            auto local=cspark::discover_shared_parquet_table({local_file});
            auto local_query=cspark::test::scan_query_fixture("local_input",local);
            const auto local_plan=cspark::compile_native_query(local_query,{{"local_input",local}},1);
            cspark::RemoteTask survivor;
            survivor.spec=cspark::plan_task_spec(local_plan,local_plan.stages.front(),local_plan.stages.front().tasks.front(),
                {"native-survivor",0,0,0},root/"survivor-output");survivor.files.resize(1);
            client.submit(incarnation,survivor);
            if(!client.cancel(incarnation,task.spec.identity) || !client.cancel(incarnation,task.spec.identity))
                throw std::runtime_error("Worker cancel was not idempotent");
            deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
            const auto folder=root/"worker"/("session-"+incarnation)/"tasks"/cspark::remote_task_key(task.spec.identity);
            while(client.status(incarnation,task.spec.identity).state!="cancelled" || client.capacity(incarnation).running || std::filesystem::exists(folder)) {
                if(std::chrono::steady_clock::now()>=deadline)throw std::runtime_error("Worker retained native Task/slot/directory");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            while(client.status(incarnation,survivor.spec.identity).state!="succeeded") {
                if(std::chrono::steady_clock::now()>=deadline)throw std::runtime_error("native cancellation affected another Task");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            const auto survivor_status=client.status(incarnation,survivor.spec.identity);
            if(!survivor_status.result || survivor_status.result->outputs.size()!=1 || survivor_status.result->outputs.front().rows!=1)
                throw std::runtime_error("surviving Task lost output");
            client.close_query(incarnation,survivor.spec.identity.query_id);
            client.submit(incarnation,task);
            auto status=client.status(incarnation,task.spec.identity);
            if(status.executions!=1 || status.result || status.state!="cancelled")throw std::runtime_error("cancelled attempt restarted/published");
            while(!client.close_query(incarnation,task.spec.identity.query_id)) {
                if(std::chrono::steady_clock::now()>=deadline)throw std::runtime_error("native query failed to drain");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            bool rejected=false;
            try { client.submit(incarnation,task); } catch (const std::exception &) { rejected=true; }
            if(!rejected)throw std::runtime_error("closed native query accepted delayed submit");
            return 0;
        }
        if (std::string(argv[2])=="held-read") {
            const auto root=std::filesystem::path(argv[3]).parent_path();
            cspark::DuckDBExecutor executor((root/"held").string());
            auto files=std::make_unique<cspark::StorageScanSession>(executor,root,std::vector<std::string>{"hdfs://contract/stall"});
            const auto path=files->location("hdfs://contract/stall");
            auto pending=std::async(std::launch::async,[&] {
                try { executor.query("SELECT * FROM read_parquet("+cspark::sql_string(path)+")");return false; }
                catch (const std::exception &) { return true; }
            });
            struct StopOnExit { std::unique_ptr<cspark::StorageScanSession> &files; ~StopOnExit() { files.reset(); } } stop{files};
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
            while(!std::filesystem::exists(argv[3])) {
                if(std::chrono::steady_clock::now()>=deadline)throw std::runtime_error("held native reader never reached DataNode");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            files.reset();
            if(pending.wait_for(std::chrono::seconds(3))!=std::future_status::ready || !pending.get())
                throw std::runtime_error("held native reader did not drain after session destruction");
            bool rejected=false;
            try { executor.query("SELECT * FROM read_parquet("+cspark::sql_string(path)+")"); }
            catch (const std::exception &) { rejected=true; }
            if(!rejected)throw std::runtime_error("expired native capability remained valid");
            return 0;
        }
        if (std::string(argv[2])=="success") {
            for (unsigned iteration=0;iteration<16;++iteration) {
                auto backend=cspark::configured_hdfs_backend();
                const std::string uri="hdfs://contract/healthy";
                const auto status=backend->stat(uri);
                if(status.bytes!=8192 || status.modified!=1234567890123ULL || status.file_id!="77")throw std::runtime_error("native identity mismatch");
                const auto data=backend->read_range(uri,997,6500);
                if(data.size()!=6500)throw std::runtime_error("native cross-block read was short");
                for(size_t i=0;i<data.size();++i)
                    if(static_cast<unsigned char>(data[i])!=(997+i)%251)throw std::runtime_error("native cross-block bytes differ");
                const auto stats=backend->stats();
                if(stats.range_requests!=1 || stats.range_bytes!=6500 || stats.failed_requests)throw std::runtime_error("native read statistics mismatch");
            }
            return 0;
        }
        auto backend = cspark::configured_hdfs_backend();
        const std::string uri = "hdfs://contract/stall";
        const std::string operation = argv[2];
        auto pending = std::async(std::launch::async, [&] {
            try {
                if (operation == "stat") backend->stat(uri);
                else backend->read_range(uri, 0, 16);
                return false;
            } catch (const cspark::Cancelled &) { return true; }
        });
        struct StopOnExit { cspark::HdfsReadBackend &backend; ~StopOnExit() { backend.request_stop(); } } stop{*backend};
        const auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(3);
        while (!std::filesystem::exists(argv[3]) && std::chrono::steady_clock::now()<deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        if (!std::filesystem::exists(argv[3])) throw std::runtime_error("fixture never reached fault boundary");
        auto other = cspark::configured_hdfs_backend();
        auto info = other->stat("hdfs://contract/healthy");
        if (info.bytes != 8192 || info.modified != 1234567890123ULL || info.file_id != "77")
            throw std::runtime_error("native status lost identity precision");
        backend->request_stop(); backend->request_stop();
        if (pending.wait_for(std::chrono::seconds(3))!=std::future_status::ready || !pending.get())
            throw std::runtime_error("native request did not cancel");
        if (!(other->stat("hdfs://contract/healthy") == info)) throw std::runtime_error("cancel crossed Task boundary");
        bool cancelled = false;
        try { backend->stat(uri); } catch (const cspark::Cancelled &) { cancelled=true; }
        if (!cancelled) throw std::runtime_error("stopped backend accepted new operation");
        return 0;
    } catch (const std::exception &error) { std::cerr<<error.what()<<'\n'; return 1; }
}
