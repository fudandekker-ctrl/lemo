#include "../../src/storage/hdfs_read_backend.hpp"
#include <duckdb/common/file_system.hpp>
#include <array>
#include <fstream>
#include <vector>
#include "cspark/executor/executor.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/storage/hdfs_files.hpp"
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
        setenv("CSPARK_HDFS_RPC_ENDPOINT", argv[1], 1);
        setenv("CSPARK_HDFS_AUTHORITY", "contract", 1);
        if (std::string(argv[2]) == "session") {
            const auto root = std::filesystem::path(argv[3]).parent_path();
            auto session = std::make_unique<cspark::HdfsReadSession>();
            const auto metadata = session->read_metadata("hdfs://contract/file");
            if (metadata.size() != 8192) throw std::runtime_error("native metadata length differs");
            for (size_t i = 0; i < metadata.size(); ++i)
                if (static_cast<unsigned char>(metadata[i]) != i % 251) throw std::runtime_error("native metadata differs");
            const auto location = session->location("hdfs://contract/file", 8192);
            cspark::DuckDBExecutor first((root/"first").string()), second((root/"second").string());
            session->configure(first); session->configure(first); session->configure(second);
            auto &fs1 = first.register_file_system("cspark-hdfs-scan", nullptr);
            auto &fs2 = second.register_file_system("cspark-hdfs-scan", nullptr);
            auto held = fs1.OpenFile(location, duckdb::FileFlags::FILE_FLAGS_READ);
            auto another = fs2.OpenFile(location, duckdb::FileFlags::FILE_FLAGS_READ);
            std::array<char, 1024> a{}, b{};
            auto read = std::async(std::launch::async, [&] { fs1.Read(*held, a.data(), a.size(), 500); });
            fs2.Read(*another, b.data(), b.size(), 1000); read.get();
            for (size_t i=0;i<a.size();++i)
                if (static_cast<unsigned char>(a[i])!=(i+500)%251 || static_cast<unsigned char>(b[i])!=(i+1000)%251)
                    throw std::runtime_error("multi-instance native bytes differ");
            cspark::HdfsFileIO fileio("http://unused.invalid:1", "contract", "reader");
            if (fileio.read_metadata("hdfs://contract/file") != metadata)
                throw std::runtime_error("native FileIO metadata differs");
            const auto fileio_location=fileio.scan_location("hdfs://contract/file");
            fileio.configure(first);fileio.configure(second);
            auto fileio_handle=fs2.OpenFile(fileio_location,duckdb::FileFlags::FILE_FLAGS_READ);
            fs2.Read(*fileio_handle,b.data(),b.size(),1000);
            fileio.request_stop();
            bool fileio_stopped=false;
            try { fs2.Read(*fileio_handle,b.data(),1,0); } catch (const cspark::Cancelled &) { fileio_stopped=true; }
            if(!fileio_stopped)throw std::runtime_error("native FileIO held reader survived cancellation");
            const auto expected=cspark::fingerprint_bytes(metadata);
            if (session->fingerprint("hdfs://contract/file",8192,[]{}).sha256!=expected.sha256)
                throw std::runtime_error("native result receipt differs");
            bool rejected=false;
            try { session->location("hdfs://contract/file",8191); } catch (const std::runtime_error &) { rejected=true; }
            if (!rejected) throw std::runtime_error("wrong result length accepted");
            session.reset();
            rejected=false;
            try { fs1.Read(*held,a.data(),1,0); } catch (const cspark::Cancelled &) { rejected=true; }
            if (!rejected) throw std::runtime_error("held native reader survived session close");
            rejected=false;
            try { fs2.OpenFile(location,duckdb::FileFlags::FILE_FLAGS_READ); } catch (const std::runtime_error &) { rejected=true; }
            if (!rejected) throw std::runtime_error("stale native route survived session close");
            return 0;
        }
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
            auto files=std::make_unique<cspark::StorageScanSession>(executor,std::vector<std::string>{"hdfs://contract/stall"});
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
        if (std::string(argv[2])=="parallel" || std::string(argv[2])=="parallel-cancel") {
            const bool cancel=std::string(argv[2])=="parallel-cancel";
            auto backend=cspark::configured_hdfs_backend();
            const std::string uri="hdfs://contract/healthy";
            // Populate the exact-URI handle cache before starting both readers.
            // The fixture checks that only one getBlockLocations/Open occurred.
            if(backend->read_range(uri,0,1)!=std::string(1,'\0'))throw std::runtime_error("native warmup bytes differ");
            struct StopOnExit {cspark::HdfsReadBackend &value;~StopOnExit(){value.request_stop();}};
            auto read=[&](uint64_t offset,uint64_t length) {
                try {
                    const auto data=backend->read_range(uri,offset,length);
                    if(cancel)throw std::runtime_error("stalled concurrent read succeeded");
                    if(data.size()!=length)throw std::runtime_error("concurrent range length differs");
                    for(size_t i=0;i<data.size();++i)
                        if(static_cast<unsigned char>(data[i])!=(offset+i)%251)
                            throw std::runtime_error("concurrent ranges mixed offsets or buffers");
                } catch(const cspark::Cancelled &) { if(!cancel)throw; }
            };
            auto first=std::async(std::launch::async,[&]{read(997,cancel?16:3500);});
            std::future<void> second;
            try {second=std::async(std::launch::async,[&]{read(2047,cancel?16:4500);});}
            catch(...) {backend->request_stop();throw;}
            StopOnExit stop{*backend}; // Stop before pending futures join on failure.
            if(cancel) {
                const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
                while(!std::filesystem::exists(argv[3])) {
                    if(std::chrono::steady_clock::now()>=deadline) {
                        backend->request_stop();throw std::runtime_error("both same-file readers did not reach DataNode");
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
                backend->request_stop();backend->request_stop();
            }
            if(first.wait_for(std::chrono::seconds(3))!=std::future_status::ready ||
                second.wait_for(std::chrono::seconds(3))!=std::future_status::ready) {
                backend->request_stop();throw std::runtime_error("concurrent read/cancellation did not drain");
            }
            first.get();second.get();
            const auto stats=backend->stats();
            if(stats.range_requests!=3 || stats.failed_requests!=(cancel?2u:0u) ||
                stats.range_bytes!=(cancel?1u:8001u) || stats.range_lock_ns)
                throw std::runtime_error("concurrent read statistics differ");
            if(cancel) {
                bool rejected=false;
                try {backend->read_range(uri,0,1);}catch(const cspark::Cancelled &){rejected=true;}
                if(!rejected)throw std::runtime_error("cancelled backend accepted another range");
                auto other=cspark::configured_hdfs_backend();
                if(other->stat(uri).file_id!="77")throw std::runtime_error("cancellation crossed backend boundary");
            }
            return 0;
        }
        if (std::string(argv[2])=="success") {
            for (unsigned iteration=0;iteration<16;++iteration) {
                auto backend=cspark::configured_hdfs_backend();
                const std::string uri="hdfs://contract/healthy";
                const auto status=backend->stat(uri);
                if(status.bytes!=8192 || status.modified!=1234567890123ULL || status.file_id!="77")throw std::runtime_error("native identity mismatch");
                std::array<unsigned char,6504> data{};data.fill(0xa5);
                backend->read_range(uri,997,data.data()+2,6500);
                if(data[0]!=0xa5 || data[1]!=0xa5 || data[6502]!=0xa5 || data[6503]!=0xa5)
                    throw std::runtime_error("native read exceeded caller buffer");
                for(size_t i=0;i<6500;++i)
                    if(data[i+2]!=(997+i)%251)throw std::runtime_error("native cross-block bytes differ");
                const auto stats=backend->stats();
                if(stats.range_requests!=1 || stats.range_bytes!=6500 || stats.failed_requests)throw std::runtime_error("native read statistics mismatch");
                if(!stats.range_connect_ns || !stats.range_open_ns || stats.range_lock_ns || !stats.range_read_ns ||
                    stats.range_connect_ns+stats.range_open_ns+stats.range_lock_ns+stats.range_read_ns>stats.range_ns)
                    throw std::runtime_error("native range subintervals missing or outside total");
            }
            return 0;
        }
        const std::string mode=argv[2];
        if(mode=="parallel" || mode=="parallel-cancel" || mode=="held-parallel" || mode=="short-read" || mode=="changed-read") {
            const bool held=mode=="held-parallel" || mode=="changed-read", success=mode=="parallel";
            const bool cancel=!success && mode!="short-read" && mode!="changed-read";
            const auto root=std::filesystem::path(argv[3]).parent_path();
            auto backend=cspark::configured_hdfs_backend();
            std::unique_ptr<cspark::DuckDBExecutor> executor;
            std::unique_ptr<cspark::StorageScanSession> files;
            duckdb::FileSystem *filesystem=nullptr;
            std::vector<duckdb::unique_ptr<duckdb::FileHandle>> handles;
            std::string path;
            const std::string uri="hdfs://contract/healthy";
            if(held) {
                executor=std::make_unique<cspark::DuckDBExecutor>((root/"spill").string());
                files=std::make_unique<cspark::StorageScanSession>(*executor,std::vector<std::string>{uri});
                path=files->location(uri);
                filesystem=&executor->register_file_system("cspark-hdfs-scan",nullptr);
                for(unsigned i=0;i<8;++i)handles.push_back(filesystem->OpenFile(path,duckdb::FileFlags::FILE_FLAGS_READ));
            }
            unsigned char prime=255;
            if(held)filesystem->Read(*handles.front(),&prime,1,0);
            else backend->read_range(uri,0,&prime,1);
            if(prime!=0)throw std::runtime_error("native direct buffer prime differs");
            const size_t count=mode=="short-read" || mode=="changed-read"?1:8;
            std::vector<std::array<unsigned char,1028>> buffers(count);
            for(auto &buffer:buffers)buffer.fill(0xa5);
            std::vector<std::future<bool>> pending;
            struct StopReads {
                cspark::HdfsReadBackend &backend;
                std::unique_ptr<cspark::StorageScanSession> &files;
                ~StopReads() {backend.request_stop();files.reset();}
            } stop{*backend,files};
            for(size_t i=0;i<count;++i)pending.push_back(std::async(std::launch::async,[&,i] {
                try {
                    if(held)filesystem->Read(*handles[i],buffers[i].data()+2,1024,997+i*700);
                    else backend->read_range(uri,997+i*700,buffers[i].data()+2,1024);
                    return true;
                } catch(const cspark::Cancelled &) {
                    if(success || mode=="short-read")throw;
                    return false;
                } catch(const std::runtime_error &error) {
                    if(mode=="changed-read") {
                        if(std::string(error.what()).find("registered HDFS file changed")==std::string::npos)throw;
                    } else if(mode!="short-read")throw;
                    return false;
                }
            }));
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
            if(cancel) {
                while(!std::filesystem::exists(argv[3])) {
                    if(std::chrono::steady_clock::now()>=deadline)throw std::runtime_error("concurrent native reads never overlapped");
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
            }
            auto other=cspark::configured_hdfs_backend();
            if(cancel) {
                if(held)files.reset();
                else {backend->request_stop();backend->request_stop();}
            }
            for(size_t i=0;i<count;++i) {
                if(pending[i].wait_for(std::chrono::seconds(3))!=std::future_status::ready || pending[i].get()!=success)
                    throw std::runtime_error("native concurrent completion/cancellation differs");
                const auto &buffer=buffers[i];
                if(buffer[0]!=0xa5 || buffer[1]!=0xa5 || buffer[1026]!=0xa5 || buffer[1027]!=0xa5)
                    throw std::runtime_error("native concurrent read exceeded caller buffer");
                if(success)for(size_t j=0;j<1024;++j)
                    if(buffer[j+2]!=(997+i*700+j)%251)throw std::runtime_error("native concurrent ranges crossed");
            }
            if(cancel) {
                const auto drained=std::filesystem::path(std::string(argv[3])+".drained");
                while(!std::filesystem::exists(drained)) {
                    if(std::chrono::steady_clock::now()>deadline+std::chrono::seconds(3))throw std::runtime_error("native cancelled sockets retained");
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
                for(auto &buffer:buffers)buffer.fill(0x5a);
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
                for(const auto &buffer:buffers)for(auto byte:buffer)
                    if(byte!=0x5a)throw std::runtime_error("native callback wrote after completion");
                bool rejected=false;
                try {
                    if(held)filesystem->Read(*handles.front(),buffers.front().data()+2,16,0);
                    else backend->read_range(uri,0,buffers.front().data()+2,16);
                } catch(const cspark::Cancelled &) {rejected=true;}
                if(!rejected)throw std::runtime_error("cancelled native reader accepted work");
                if(held) {
                    rejected=false;
                    try {filesystem->OpenFile(path,duckdb::FileFlags::FILE_FLAGS_READ);}
                    catch(const std::exception &) {rejected=true;}
                    if(!rejected)throw std::runtime_error("cancelled native route remained valid");
                }
            }
            // The second Task owns a separate cancel domain, even on the same URI.
            other->read_range(uri,0,&prime,1);
            if(prime!=0)throw std::runtime_error("concurrent cancellation affected another Task");
            if(!held) {
                const auto stats=backend->stats();
                if(success && (stats.range_requests!=9 || stats.range_bytes!=8193 || stats.failed_requests))
                    throw std::runtime_error("concurrent native counters differ");
            }
            return 0;
        }
        auto backend = cspark::configured_hdfs_backend();
        const std::string uri = "hdfs://contract/stall";
        const std::string operation = argv[2];
        auto pending = std::async(std::launch::async, [&] {
            try {
                if (operation == "stat") backend->stat(uri);
                else { std::array<char,16> data{}; backend->read_range(uri, 0, data.data(), data.size()); }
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
