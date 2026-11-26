#include "lemo/common/environment.hpp"
#pragma once
#include "native_query_fixture.hpp"
#include "registered_cluster_fixture.hpp"
#include "lemo/cli/query_planning.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/executor/executor.hpp"
#include "../modules/distributed/protocol/src/result_wire.hpp"
#include <thread>
#include <future>
#include <fstream>
#include <cstdlib>

namespace lemo::test {
// Production Worker retention and batch RPCs against the fixture's remote
// service. Input/output rows are independent of either storage implementation.
inline void remote_result_storage_contract(const std::filesystem::path &root,bool empty=false,bool cancel=false) {
    namespace fs=std::filesystem;
    fs::create_directories(root);
    const Schema schema{{1,"k",{TypeKind::BigInt},false},{2,"v",{TypeKind::BigInt},true}};
    const auto input=root/"input.parquet";
    DuckDBExecutor data((root/"data-spill").string());
    data.query("COPY (SELECT i::BIGINT k, CASE WHEN i%3=0 THEN NULL ELSE floor(i/2)::BIGINT END v FROM range("+
        std::string(empty?"0":"7")+") t(i)) TO "+
        sql_string(input.string())+" (FORMAT PARQUET)");
    const TableDefinition source({input},schema);
    auto query=scan_query_fixture("result_input",source);
    const auto plan=compile_native_query(query,{{"result_input",source}},1);
    if(plan.stages.size()!=1 || plan.stages.front().tasks.size()!=1)throw std::runtime_error("result fixture requires one Task");
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();
    NetworkClient client(worker.endpoint(),5000);
    const auto incarnation=client.health();
    RemoteTask task;
    task.spec=plan_task_spec(plan,plan.stages.front(),plan.stages.front().tasks.front(),
        {cancel?"remote-result-cancel":"remote-result-contract",0,0,0},root/"task");
    task.files.resize(task.spec.inputs.size());
    client.submit(incarnation,task);
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    RemoteStatus status;
    do {
        status=client.status(incarnation,task.spec.identity);
        if(status.state=="succeeded")break;
        if(status.state=="failed" || status.state=="cancelled" || std::chrono::steady_clock::now()>deadline)
            throw std::runtime_error("remote result task failed: "+status.state);
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    } while(true);
    const auto manifest=*status.result;
    const auto hashes=client.output_hashes(incarnation,manifest);
    if(cancel) {
        const fs::path marker=lemo::get_environment("LEMO_TEST_RESULT_MARKER"),release=lemo::get_environment("LEMO_TEST_RESULT_RELEASE");
        std::atomic<bool> stopped{false};
        CancellationSource cancellation;
        auto second=task;
        second.spec.identity.query_id += "-second";
        client.submit(incarnation,second);
        RemoteStatus second_status;
        do {
            second_status=client.status(incarnation,second.spec.identity);
            if(second_status.state=="succeeded")break;
            if(second_status.state=="failed" || std::chrono::steady_clock::now()>deadline)
                throw std::runtime_error("second remote result Task failed");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        } while(true);
        const auto second_manifest=*second_status.result;
        const auto second_hashes=client.output_hashes(incarnation,second_manifest);
        auto retaining=std::async(std::launch::async,[&] {
            try {client.retain_result(incarnation,manifest,0,hashes.at(0),60000,
                    CancellationContext([&] {if(stopped.load())throw Cancelled();}).with(cancellation.token()));return false;}
            catch(const Cancelled &) {return true;}
        });
        // Finish the first short local extraction before starting the second;
        // the scenario under test is two remote uploads, not cleanup-claim admission.
        while(!fs::exists(marker) && std::chrono::steady_clock::now()<deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        auto retaining_second=std::async(std::launch::async,[&] {
            try {client.retain_result(incarnation,second_manifest,0,second_hashes.at(0),60000,
                    CancellationContext([&] {if(stopped.load())throw Cancelled();}).with(cancellation.token()));return false;}
            catch(const Cancelled &) {return true;}
        });
        const auto gated=[&] {
            size_t count=0;
            for(const auto &entry:fs::directory_iterator(marker.parent_path()))
                if(entry.path().filename().string().rfind(marker.filename().string()+".",0)==0)++count;
            return count>=2;
        };
        while(!gated() && std::chrono::steady_clock::now()<deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        stopped=true;cancellation.cancel();
        if(!gated()) {
            {std::ofstream out(release);out<<"release";}
            retaining.get();retaining_second.get();throw std::runtime_error("two remote uploads did not reach gate");
        }
        const auto cancelled=retaining.wait_for(std::chrono::seconds(2))==std::future_status::ready && retaining.get();
        const auto second_cancelled=retaining_second.wait_for(std::chrono::seconds(2))==std::future_status::ready && retaining_second.get();
        // Both remote uploads are still gated. Even two stalled publications
        // must leave lifecycle dispatch available to cancel and close queries.
        NetworkClient lifecycle(worker.endpoint(),1500);
        lifecycle.close_query(incarnation,task.spec.identity.query_id);
        lifecycle.close_query(incarnation,second.spec.identity.query_id);
        const auto second_key=remote_task_key(second_manifest.identity)+"-result-0-held";
        const auto key=remote_task_key(manifest.identity)+"-result-0-held";
        // No object exists yet, but the backend still owns a delayed CREATE/PUT.
        // Keep its local owner and quota until that operation becomes observable.
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        const bool retained=!client.release_result(incarnation,key) &&
            fs::exists(root/"worker"/("session-"+incarnation)/"results"/(key+".parquet"));
        {std::ofstream out(release);out<<"release";}
        if(!cancelled || !second_cancelled || !retained)throw std::runtime_error("cancelled/unknown upload lost its owner or blocked cancellation");
        while(!client.release_result(incarnation,key) || !client.release_result(incarnation,second_key)) {
            if(std::chrono::steady_clock::now()>deadline+std::chrono::seconds(5))throw std::runtime_error("late remote result did not drain");
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        if(client.capacity(incarnation).running!=0)throw std::runtime_error("result cancellation retained a Task slot");
        return;
    }
    const auto key=client.retain_result(incarnation,manifest,0,hashes.at(0),60000);
    if(client.retain_result(incarnation,manifest,0,hashes.at(0),60000)!=key)
        throw std::runtime_error("remote hold was not idempotent");
    client.close_query(incarnation,task.spec.identity.query_id);
    // Remove the retained upload cache: consumption must really use the remote
    // object, and must remain independent of ordinary Task cleanup.
    fs::remove(root/"worker"/("session-"+incarnation)/"results"/(key+".parquet"));
    ResultDescriptor descriptor{key,schema,{2,1024}};
    std::vector<ResultRow> rows;
    for(uint64_t sequence=0;;++sequence) {
        const auto batch=client.read_result(incarnation,key,"reader",sequence,descriptor);
        if(sequence==0 && client.read_result(incarnation,key,"reader",sequence,descriptor)!=batch) {
            // RPC retries return equivalent wire payloads, not pointer identity.
            if(client.read_result(incarnation,key,"reader",sequence,descriptor)->SerializeAsString()!=batch->SerializeAsString())
                throw std::runtime_error("remote result replay changed");
        }
        const auto decoded=protobuf::from_wire(*batch,descriptor.limits);
        rows.insert(rows.end(),decoded.rows.begin(),decoded.rows.end());
        if(decoded.end)break;
    }
    const std::vector<ResultRow> expected=empty?std::vector<ResultRow>{}:std::vector<ResultRow>{
        {"0",{}},{"1","0"},{"2","1"},{"3",{}},{"4","2"},{"5","2"},{"6",{}}};
    if(rows!=expected)throw std::runtime_error("remote result rows/order/NULL changed");
    client.close_result(incarnation,key,"reader");
    while(!client.release_result(incarnation,key)) {
        if(std::chrono::steady_clock::now()>deadline+std::chrono::seconds(5))throw std::runtime_error("remote result did not drain");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    // Also cross the real master retention boundary, including a global sort.
    // Remote service fixtures delay its first upload beyond a control RPC budget.
    query.native_blocks.front().order.push_back({query_column(query,1,"k"),false,false});
    const auto ordered=compile_native_query(query,{{"result_input",source}},1);
    for(uint32_t concurrency:{1u,4u}) {
        NetworkOptions options;options.task_timeout_ms=10000;options.result_retention_concurrency=concurrency;
        const auto master_root=root/("master-"+std::to_string(concurrency));

        RegisteredCoordinator coordinator(master_root,{worker.endpoint()},options);
        const auto delivered=coordinator.execute_result(ordered,QueryResultDelivery::RemotePartitions);
        if(!delivered.artifact.empty() || delivered.remote_files.empty() || fs::exists(master_root/"final-input"))
            throw std::runtime_error("master materialized remote result payloads");
        rows.clear();
        for(const auto &file:delivered.remote_files) {
            NetworkClient owner(file.owner,10000);
            ResultDescriptor description{file.key,schema,{2,1024}};
            for(uint64_t sequence=0;;++sequence) {
                const auto batch=owner.read_result(file.incarnation,file.key,"master-reader",sequence,description,[] {});
                const auto decoded=protobuf::from_wire(*batch,description.limits);
                rows.insert(rows.end(),decoded.rows.begin(),decoded.rows.end());
                if(decoded.end)break;
            }
            owner.close_result(file.incarnation,file.key,"master-reader");
            const auto expiry=std::chrono::steady_clock::now()+std::chrono::seconds(3);
            while(!owner.release_result(file.incarnation,file.key)) {
                if(std::chrono::steady_clock::now()>expiry)throw std::runtime_error("master result did not release");
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
        }
        if(rows!=expected)throw std::runtime_error("master remote result changed global order or row values");
    }
}
}
