#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include <spawn.h>
#include "lemo/worker/hdfs_results.hpp"
#include "lemo/executor/output_writer.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/common/async_log.hpp"
#include "lemo/worker/worker.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "../../../../tests/native_task_fragment_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "../../../../tests/native_resource_fixture.hpp"
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "lemo/cli/query_planning.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/registration.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/client/cluster.hpp"
#include "../../../foundation/common/src/durable_metadata.hpp"
#include "../../../distributed/protocol/src/result_wire.hpp"
#include "../../../distributed/protocol/src/worker_wire.hpp"
#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <mutex>
#include <thread>
#include <unistd.h>
#include <dlfcn.h>
#include <fcntl.h>
#include <cerrno>
#include <poll.h>
#include <sys/wait.h>
#include <signal.h>

// Test worker implementation of the native bridge. Production uses the pinned
// Rust library. All faults live here, never in the engine or SDK configuration.
namespace fs=std::filesystem;
namespace {
std::atomic<bool> fail_commit_sync{false},commit_sync_failed{false};
std::string commit_sync_directory;
}
// Fault interposition exists only in this contract executable. The real fsync
// still executes everywhere except one committed Master-directory sync.
extern "C" int fsync(int fd) {
    static const auto real_sync=reinterpret_cast<int (*)(int)>(dlsym(RTLD_NEXT,"fsync"));
    if(fail_commit_sync.load()) {
        char path[4096]{};
#ifdef __APPLE__
        const bool named=fcntl(fd,F_GETPATH,path)==0;
#else
        const auto link=std::string("/proc/self/fd/")+std::to_string(fd);
        const bool named=readlink(link.c_str(),path,sizeof(path)-1)>0;
#endif
        if(named && commit_sync_directory==path) {
            for(const auto &entry:fs::directory_iterator(commit_sync_directory)) {
                if(entry.path().extension()!=".pb")continue;
                lemo::wire::StoredQueryResult record;
                if(record.ParseFromString(lemo::durable_metadata::read(entry.path())) && record.committed() && fail_commit_sync.exchange(false)) {
                    commit_sync_failed=true;errno=EIO;return -1;
                }
            }
        }
    }
    return real_sync(fd);
}
struct LemoWriter {
    std::mutex mutex;
    std::condition_variable changed;
    fs::path file;
    std::ofstream output;
    std::atomic<bool> owned{false},drained{false},uncertain{false};
    bool cancelled=false,stall=false,write_stall=false,close_stall=false,close_failure=false;
    std::atomic<bool> close_entered{false};
    std::string error;
};
std::mutex registry_mutex;
std::vector<LemoWriter *> writers;
extern "C" {
LemoWriter *lemo_hdfs_new(const char *,const char *,const char *,const char *path) {
    auto *result=new LemoWriter;
    result->file=fs::path(lemo::get_environment("LEMO_TEST_HDFS_ROOT"))/fs::path(path).relative_path();
    result->stall=result->file.string().find("stall")!=std::string::npos;
    result->write_stall=result->file.string().find("writepause")!=std::string::npos;
    result->close_stall=result->file.string().find("closepause")!=std::string::npos;
    result->close_failure=result->file.string().find("closefail")!=std::string::npos;
    fs::create_directories(result->file.parent_path());
    if(fs::exists(result->file)){result->error="already exists";result->drained=true;}
    else {result->owned=true;result->output.open(result->file,std::ios::binary);}
    if(result->file.string().find("unknown-create")!=std::string::npos) {
        result->owned=false;result->uncertain=true;result->drained=true;result->error="CREATE reply lost after remote creation";
    }
    std::lock_guard<std::mutex> lock(registry_mutex);writers.push_back(result);return result;
}
int lemo_hdfs_ready(LemoWriter *writer) {
    std::unique_lock<std::mutex> lock(writer->mutex);
    while(writer->stall && !writer->cancelled)writer->changed.wait(lock);
    if(writer->cancelled){writer->error="cancelled";return -1;}
    return writer->error.empty()?0:-1;
}
int lemo_hdfs_write(LemoWriter *writer,const unsigned char *data,size_t bytes) {
    std::unique_lock<std::mutex> lock(writer->mutex);
    while(writer->write_stall && !writer->cancelled)writer->changed.wait(lock);
    if(writer->cancelled){writer->error="cancelled write";return -1;}
    writer->output.write(reinterpret_cast<const char *>(data),bytes);return writer->output?0:-1;
}
int lemo_hdfs_close(LemoWriter *writer) {
    std::unique_lock<std::mutex> lock(writer->mutex);writer->close_entered=true;
    while(writer->close_stall && !writer->cancelled)writer->changed.wait(lock);
    if(writer->cancelled){writer->error="cancelled close; native completion pending";return -1;}
    writer->output.close();writer->drained=true;
    if(writer->close_failure){writer->error="Failed to complete file in time";return -1;}
    return 0;
}
void lemo_hdfs_cancel(LemoWriter *writer) {
    std::lock_guard<std::mutex> lock(writer->mutex);writer->cancelled=true;writer->changed.notify_all();
    if(!writer->stall && !writer->write_stall && !writer->close_stall){writer->output.close();writer->drained=true;}
}
const char *lemo_hdfs_error(const LemoWriter *writer){return writer->error.c_str();}
bool lemo_hdfs_drained(const LemoWriter *writer){return writer->drained;}
uint64_t lemo_hdfs_file_id(const LemoWriter *writer){return writer->owned ? 16385 : 0;}
bool lemo_hdfs_owned(const LemoWriter *writer){return writer->owned;}
bool lemo_hdfs_uncertain(const LemoWriter *writer){return writer->uncertain;}
void lemo_hdfs_free(LemoWriter *writer){
    std::lock_guard<std::mutex> lock(registry_mutex);
    writers.erase(std::remove(writers.begin(),writers.end(),writer),writers.end());delete writer;
}
}
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
void drain_stalled() {
    std::lock_guard<std::mutex> lock(registry_mutex);
    for(auto *writer:writers)if(writer->stall || writer->write_stall || writer->close_stall) {std::lock_guard<std::mutex> guard(writer->mutex);writer->output.close();writer->drained=true;}
}
lemo::QueryStatus retained_status(const lemo::Endpoint &endpoint,const std::string &id) {
    // QueryStatus deliberately rejects registry contention as WorkerBusy.
    // Retry that idempotent observation within its original 3-second RPC budget.
    const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(3);
    for(;;) {
        try{return lemo::ClusterClient(endpoint,3000).query_status(id);}
        catch(const lemo::WorkerBusy &){if(std::chrono::steady_clock::now()>=until)throw;std::this_thread::sleep_for(std::chrono::milliseconds(1));}
    }
}
void retained_query_restart(const fs::path &root) {
    using namespace lemo;
    setenv("LEMO_QUERY_RESULT_ARCHIVE_RETENTION_MS","5000",1);
    auto worker=std::make_unique<WorkerServer>(Endpoint{"127.0.0.1",0},"127.0.0.1",root/"worker");worker->start();
    const auto query=test::resource_query_fixture(4,true);
    auto master_start=[&] {
        return std::make_unique<ClusterQueryService>(Endpoint{"127.0.0.1",0},"127.0.0.1",root/"master",NetworkOptions{},1000,
            [](const NativeQuery &value,uint32_t partitions,const std::string &,const PlanningCheck &) {
                return compile_native_query(value,{},partitions);
            },QueryConsumptionOptions{1000,20});
    };
    auto master=master_start();
    auto registration=std::make_unique<WorkerRegistration>(master->endpoint(),*worker,50);
    auto ready=[&] {
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while(ClusterClient(master->endpoint(),1000).call<wire::MembersResponse>(wire::Empty{},&wire::Cluster::Stub::Members).members_size()==0) {
            check(std::chrono::steady_clock::now()<deadline,"retention registration timed out");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    };
    ready();commit_sync_directory=(root/"master/result-history").string();fail_commit_sync=true;
    const auto id=ClusterClient(master->endpoint(),3000).submit_plan(1,"reader",query,true);
    const auto terminal=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    for(;;) {
        const auto status=retained_status(master->endpoint(),id);
        if(status.state=="failed") {
            check(commit_sync_failed && status.sqlstate=="08007","commit uncertainty did not retain an unknown outcome");break;
        }
        if(status.state=="succeeded")throw std::runtime_error("injected commit sync failure was not observed");
        check(std::chrono::steady_clock::now()<terminal,"retained SELECT did not finish");
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    registration.reset();master.reset();master=master_start();
    registration=std::make_unique<WorkerRegistration>(master->endpoint(),*worker,50);ready();
    const auto history=root/"master/result-history"/(id+".pb");
    wire::StoredQueryResult record;check(record.ParseFromString(durable_metadata::read(history)) && record.committed(),"success preceded durable history");
    check(record.files_size()==1,"retained SELECT changed partition count");
    const auto key=record.files(0).key();wire::ArchivedResultRecord held;
    check(held.ParseFromString(durable_metadata::read(root/"worker/retained-results"/(key+".pb"))),"missing durable Worker ownership");
    const auto file=fs::path(lemo::get_environment("LEMO_TEST_HDFS_ROOT"))/fs::path(held.uri().substr(held.uri().find('/',7))).relative_path();
    auto read=[&](const char *cursor) {
        ClusterClient client(master->endpoint(),3000);client.open_result(id,cursor,{2,1024});
        std::vector<ResultRow> rows;
        for(uint64_t sequence=0;;++sequence) {
            const auto reply=client.fetch_batch(id,cursor,sequence);
            check(reply.has_batch(),"recovered SELECT batch failed");
            const auto batch=protobuf::from_wire(reply.batch(),{2,1024});
            rows.insert(rows.end(),batch.rows.begin(),batch.rows.end());if(batch.end)break;
        }
        std::sort(rows.begin(),rows.end());
        check(rows==std::vector<ResultRow>{{"0"},{"1"},{"2"},{"3"}},"recovered SELECT rows changed");
        client.close_result(id,cursor);client.release_query(id);
    };
    read("first");check(fs::exists(file),"consumer release deleted retained SELECT");
    // Reopening is independent of release, and one-time diagnostic logging
    // cannot suppress the second or later Close's lifecycle transition.
    for(const auto &cursor:{"reopen-a","reopen-b","reopen-c"}) {
        ClusterClient client(master->endpoint(),3000);client.open_result(id,cursor,{2,1024});
        const auto reply=client.fetch_batch(id,cursor,0);
        check(reply.has_batch() && reply.batch().rows_size()==2,"archive reopen did not fetch a fresh batch");
        client.close_result(id,cursor);
        check(retained_status(master->endpoint(),id).state=="succeeded","closing a reopened cursor left its renewal fence installed");
    }
    drain_logging();
    {
        std::ifstream log(root/"master/logs/query-history.log");
        std::string line;
        unsigned closed=0, detached=0, eof=0;
        while(std::getline(log,line)) {
            if(line.find("\"request_id\":\""+id+"\"")==std::string::npos)continue;
            if(line.find("\"event\":\"result_cursor_closed\"")!=std::string::npos)++closed;
            if(line.find("\"event\":\"result_consumer_detached\"")!=std::string::npos)++detached;
            if(line.find("\"event\":\"result_eof\"")!=std::string::npos)++eof;
        }
        check(closed==4 && detached==1 && eof==1,"retained result history lost per-cursor EOF/close or consumer release");
    }

    registration.reset();master.reset();check(fs::exists(file),"Master shutdown deleted retained SELECT");
    master=master_start();registration=std::make_unique<WorkerRegistration>(master->endpoint(),*worker,50);ready();read("master-restart");
    const auto incarnation=worker->incarnation();registration.reset();worker.reset();check(fs::exists(file),"Worker shutdown deleted retained SELECT");
    worker=std::make_unique<WorkerServer>(Endpoint{"127.0.0.1",0},"127.0.0.1",root/"worker");worker->start();
    check(worker->incarnation()!=incarnation,"Worker restart reused incarnation");
    registration=std::make_unique<WorkerRegistration>(master->endpoint(),*worker,50);
    const auto new_owner_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
    for(;;) {
        const auto members=ClusterClient(master->endpoint(),1000).call<wire::MembersResponse>(wire::Empty{},&wire::Cluster::Stub::Members);
        if(std::any_of(members.members().begin(),members.members().end(),[&](const auto &m){return m.incarnation()==worker->incarnation() && m.state()=="alive";}))break;
        check(std::chrono::steady_clock::now()<new_owner_deadline,"restarted Worker did not register");
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    read("worker-restart");
    ClusterClient active(master->endpoint(),3000);active.open_result(id,"held-reader",{1,1024});
    check(active.fetch_batch(id,"held-reader",0).has_batch(),"active retained reader did not start");
    // Expiry failures retain both metadata and data. Rebooting the Master with
    // an expired record must continue the same cleanup rather than forget it.
    const auto fault=fs::path(lemo::get_environment("LEMO_TEST_HDFS_ROOT")).parent_path()/"delete-fail";
    std::ofstream(fault)<<"fail";
    const auto expire=std::chrono::steady_clock::now()+std::chrono::seconds(7);
    while(durable_metadata::now_ms()<record.expires_at_ms()+100) {
        retained_status(master->endpoint(),id);std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    check(active.fetch_batch(id,"held-reader",1).has_batch(),"expiry revoked an active reader");
    bool new_reader_rejected=false;try {active.open_result(id,"late-reader",{1,1024});}catch(const std::exception &){new_reader_rejected=true;}
    check(new_reader_rejected,"expiry admitted a new reader");active.close_result(id,"held-reader");
    check(fs::exists(file) && fs::exists(history),"failed expiry delete lost data ownership");
    registration.reset();master.reset();master=master_start();
    registration=std::make_unique<WorkerRegistration>(master->endpoint(),*worker,50);ready();
    fs::remove(fault);
    while(fs::exists(file) || fs::exists(history)) {
        check(std::chrono::steady_clock::now()<expire,"recovered expiry cleanup did not finish");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    check(!fs::exists(root/"worker/retained-results"/(key+".pb")),"deleted payload retained a durable quota owner");
    registration.reset();master.reset();worker.reset();unsetenv("LEMO_QUERY_RESULT_ARCHIVE_RETENTION_MS");
}
void candidate_recovery_quota(const fs::path &root) {
    using namespace lemo;
    const auto journal=root/"hdfs-candidates";
    {
        HdfsResultStore store("hdfs://contract/results","crashed",3,journal);
        auto factory=store.scoped("unsealed","unsealed",0,[]{});
        auto sink=factory->create("port-0-part-0.parquet");sink->append("abc",3);
        // Destruction without a reaper models a stopped process after append;
        // no sealed receipt has persisted these bytes.
    }
    HdfsResultStore recovered("hdfs://contract/results","restarted",3,journal);
    check(recovered.charged_bytes()==3,"unsealed recovery refunded its unknown byte charge");
    const auto fault=fs::path(lemo::get_environment("LEMO_TEST_HDFS_ROOT")).parent_path()/"delete-fail";
    std::ofstream(fault)<<"fail";try{recovered.reap();}catch(const std::exception &){}
    check(recovered.charged_bytes()==3 && recovered.pending_candidates()==1,"failed recovered deletion refunded capacity");
    bool rejected=false;try {auto f=recovered.scoped("peer","peer",0,[]{});auto sink=f->create("port-0-part-0.parquet");}catch(const std::exception &){rejected=true;}
    check(rejected,"recovery admitted a new output before old files drained");
    fs::remove(fault);recovered.reap();check(recovered.charged_bytes()==0,"recovered candidate deletion did not return capacity");
}
void archived_candidate_quota(const fs::path &root) {
    using namespace lemo;const auto journal=root/"hdfs-candidates",record_path=root/"retained-results/held.pb";
    std::string uri;
    {
        HdfsResultStore store("hdfs://contract/results","archive-before-restart",3,journal);
        auto factory=store.scoped("archived-budget","archive-budget",0,[]{});
        auto sink=factory->create("port-0-part-0.parquet");sink->append("abc",3);auto buffer=sink->seal();sink.reset();
        uri=hdfs_result_uri(*std::dynamic_pointer_cast<const HdfsResultBuffer>(buffer)->entry());
        wire::ArchivedResultRecord record;record.set_key("held");record.set_uri(uri);record.set_bytes(3);record.set_confirmed(true);
        durable_metadata::write(record_path,record.SerializeAsString());
    }
    HdfsResultStore recovered("hdfs://contract/results","archive-after-restart",3,journal);
    recovered.reap();check(recovered.charged_bytes()==3 && recovered.pending_candidates()==1,"restart refunded an archived candidate's byte charge");
    const auto file=fs::path(lemo::get_environment("LEMO_TEST_HDFS_ROOT"))/fs::path(uri.substr(uri.find('/',7))).relative_path();
    check(fs::exists(file),"candidate recovery deleted a live archive");
    fs::remove(file);durable_metadata::erase(record_path);recovered.reap();
    check(recovered.charged_bytes()==0 && recovered.pending_candidates()==0,"archived candidate charge outlived confirmed physical deletion");
}
void pending_archive_recovery(const fs::path &root) {
    using namespace lemo;
    auto worker=std::make_unique<WorkerServer>(Endpoint{"127.0.0.1",0},"127.0.0.1",root/"worker");worker->start();
    unsigned compilations=0;
    auto start=[&] {return std::make_unique<ClusterQueryService>(Endpoint{"127.0.0.1",0},"127.0.0.1",root/"master",NetworkOptions{},1000,
        [&](const NativeQuery &query,uint32_t n,const std::string &,const PlanningCheck &){++compilations;return compile_native_query(query,{},n);});};
    auto master=start();auto registration=std::make_unique<WorkerRegistration>(master->endpoint(),*worker,50);
    const auto id=ClusterClient(master->endpoint(),3000).submit_plan(1,"reader",test::resource_query_fixture(),true);
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    for(;;) {
        const auto status=retained_status(master->endpoint(),id);
        check(status.state!="failed",status.message.c_str());if(status.state=="succeeded")break;
        check(std::chrono::steady_clock::now()<deadline,"default retention query did not finish");std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    const auto history=root/"master/result-history"/(id+".pb");wire::StoredQueryResult record;
    check(record.ParseFromString(durable_metadata::read(history)) && record.expires_at_ms()-record.finished_ms()==28800000,
        "default retention is not eight hours");
    wire::ArchivedResultRecord held;const auto key=record.files(0).key();
    check(held.ParseFromString(durable_metadata::read(root/"worker/retained-results"/(key+".pb"))),"pending fixture has no Worker receipt");
    const auto file=fs::path(lemo::get_environment("LEMO_TEST_HDFS_ROOT"))/fs::path(held.uri().substr(held.uri().find('/',7))).relative_path();
    registration.reset();master.reset();
    // This is the valid on-disk state after all Worker acknowledgements but
    // before the Master's final commit. The fixture changes metadata only while
    // the owner is stopped; it does not add a production fault hook.
    record.set_committed(false);durable_metadata::write(history,record.SerializeAsString());
    master=start();registration=std::make_unique<WorkerRegistration>(master->endpoint(),*worker,50);
    const auto cleaned=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(fs::exists(history) || fs::exists(file)) {
        check(std::chrono::steady_clock::now()<cleaned,"pending publication did not resume rollback cleanup");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    check(compilations==1,"restart reran a SQL instead of recovering result metadata");
    registration.reset();master.reset();worker.reset();
    // Metadata-only boundary: normal remote delivery permits 10,000 selected
    // files across Workers. Recovery must preserve that existing legal domain.
    const auto first=record.files(0);record.clear_files();record.set_committed(true);
    for(uint32_t i=0;i<10000;++i) {
        auto *entry=record.add_files();*entry=first;entry->mutable_identity()->set_task_id(i);
        entry->set_key(remote_task_key(protobuf::from_wire(entry->identity()))+"-result-0-held");
    }
    durable_metadata::write(history,record.SerializeAsString());master=start();
    check(retained_status(master->endpoint(),id).state=="succeeded","recovery narrowed the 10,000-file delivery limit");
    master.reset();durable_metadata::erase(history);
    const auto bad=root/"checksum/record.pb";durable_metadata::write(bad,"metadata");
    {std::fstream out(bad,std::ios::in|std::ios::out|std::ios::binary);out.seekp(-1,std::ios::end);out.put('X');}
    bool rejected=false;try{durable_metadata::read(bad);}catch(const std::exception &){rejected=true;}
    check(rejected,"corrupted recovery metadata was accepted");
}
extern char **environ;
namespace {
std::string test_executable;
class OwnedResultProcess {
public:
    pid_t pid=-1;int output=-1;lemo::Endpoint endpoint;
    OwnedResultProcess(std::string role,const fs::path &root,const lemo::Endpoint &address) {
        int pipefd[2];check(pipe(pipefd)==0,"cannot create test child pipe");
        posix_spawn_file_actions_t actions;posix_spawn_file_actions_init(&actions);
        posix_spawn_file_actions_adddup2(&actions,pipefd[1],STDOUT_FILENO);
        posix_spawn_file_actions_addclose(&actions,pipefd[0]);posix_spawn_file_actions_addclose(&actions,pipefd[1]);
        std::vector<std::string> args{test_executable,std::move(role),root.string(),address.str()};
        std::vector<char *> pointers;for(auto &arg:args)pointers.push_back(arg.data());pointers.push_back(nullptr);
        const auto result=posix_spawn(&pid,test_executable.c_str(),&actions,nullptr,pointers.data(),environ);
        posix_spawn_file_actions_destroy(&actions);close(pipefd[1]);output=pipefd[0];
        if(result){close(output);output=-1;throw std::runtime_error("cannot launch owned result process");}
        try {
            std::string line;const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(5);
            for(;;) {
                check(std::chrono::steady_clock::now()<until,"owned result process startup timed out");
                pollfd ready{output,POLLIN,0};if(poll(&ready,1,100)<=0)continue;
                char ch;check(read(output,&ch,1)==1,"owned result process exited before ready");
                if(ch=='\n') {if(line.rfind("ENDPOINT ",0)==0){endpoint=lemo::Endpoint::parse(line.substr(9));break;}line.clear();}
                else {check(line.size()<4096,"invalid owned process startup output");line+=ch;}
            }
        } catch(...) {stop();throw;}
    }
    ~OwnedResultProcess(){stop();}
    void stop() {
        if(pid>0){kill(pid,SIGKILL);int status=0;while(waitpid(pid,&status,0)<0 && errno==EINTR){}pid=-1;}
        if(output>=0){close(output);output=-1;}
    }
};
}
void process_restart_retention(const fs::path &root) {
    using namespace lemo;setenv("LEMO_QUERY_RESULT_ARCHIVE_RETENTION_MS","5000",1);
    auto master=std::make_unique<OwnedResultProcess>("--retention-master",root/"master",Endpoint{"127.0.0.1",0});
    const auto address=master->endpoint;
    auto worker=std::make_unique<OwnedResultProcess>("--retention-worker",root/"worker",address);
    const auto wait_ready=[&] {
        const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        for(;;) {
            const auto members=ClusterClient(address,1000).call<wire::MembersResponse>(wire::Empty{},&wire::Cluster::Stub::Members);
            if(std::any_of(members.members().begin(),members.members().end(),[&](const auto &m){return m.endpoint().port()==worker->endpoint.port && m.state()=="alive";}))return;
            check(std::chrono::steady_clock::now()<until,"owned result Worker did not register");std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    };
    wait_ready();const auto id=ClusterClient(address,3000).submit_plan(1,"reader",test::resource_query_fixture(),true);
    const auto complete=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    for(;;) {
        const auto status=retained_status(address,id);check(status.state!="failed",status.message.c_str());
        if(status.state=="succeeded")break;check(std::chrono::steady_clock::now()<complete,"owned process SELECT timed out");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    const auto history=root/"master/result-history"/(id+".pb");wire::StoredQueryResult record;
    check(record.ParseFromString(durable_metadata::read(history)),"process query has no durable history");
    wire::ArchivedResultRecord held;check(held.ParseFromString(durable_metadata::read(root/"worker/retained-results"/(record.files(0).key()+".pb"))),"process result has no Worker receipt");
    const auto file=fs::path(lemo::get_environment("LEMO_TEST_HDFS_ROOT"))/fs::path(held.uri().substr(held.uri().find('/',7))).relative_path();
    const auto read_back=[&](const char *cursor) {
        ClusterClient client(address,3000);client.open_result(id,cursor,{2,1024});const auto reply=client.fetch_batch(id,cursor,0);
        check(reply.has_batch() && protobuf::from_wire(reply.batch(),{2,1024}).rows==std::vector<ResultRow>{{"42"}},"process restart changed SELECT result");
        client.close_result(id,cursor);client.release_query(id);
    };
    read_back("process-first");master.reset();
    check(fs::exists(file),"Master SIGKILL lost result data");
    master=std::make_unique<OwnedResultProcess>("--retention-master",root/"master",address);wait_ready();read_back("process-master-restart");
    worker.reset();check(fs::exists(file),"Worker SIGKILL lost result data");
    worker=std::make_unique<OwnedResultProcess>("--retention-worker",root/"worker",address);wait_ready();read_back("process-worker-restart");
    worker.reset();
    while(durable_metadata::now_ms()<record.expires_at_ms()+50)std::this_thread::sleep_for(std::chrono::milliseconds(10));
    worker=std::make_unique<OwnedResultProcess>("--retention-worker",root/"worker",address);
    const auto cleaned=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(fs::exists(file) || fs::exists(history)) {
        check(std::chrono::steady_clock::now()<cleaned,"process restart did not resume expired result cleanup");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    worker.reset();master.reset();unsetenv("LEMO_QUERY_RESULT_ARCHIVE_RETENTION_MS");
}
int main(int argc,char **argv) {
    try {
        if(argc==4 && std::string(argv[1])=="--retention-master") {
            lemo::ClusterQueryService master(std::string(argv[3])=="127.0.0.1:0"?lemo::Endpoint{"127.0.0.1",0}:lemo::Endpoint::parse(argv[3]),"127.0.0.1",argv[2],{},1000,
                [](const lemo::NativeQuery &query,uint32_t n,const std::string &,const lemo::PlanningCheck &){return lemo::compile_native_query(query,{},n);});
            std::cout<<"ENDPOINT "<<master.endpoint().str()<<std::endl;for(;;)pause();
        }
        if(argc==4 && std::string(argv[1])=="--retention-worker") {
            lemo::WorkerServer worker({"127.0.0.1",0},"127.0.0.1",argv[2]);worker.start();
            lemo::WorkerRegistration registration(lemo::Endpoint::parse(argv[3]),worker,50);
            std::cout<<"ENDPOINT "<<worker.endpoint().str()<<std::endl;worker.wait();return 0;
        }
        test_executable=fs::absolute(argv[0]).string();
        check(argc==3,"expected root and endpoint");const fs::path root=argv[1];
        setenv("LEMO_TEST_HDFS_ROOT",(root/"remote").c_str(),1);
        setenv("LEMO_STORAGE_HDFS_WEB_ENDPOINT",argv[2],1);setenv("LEMO_STORAGE_HDFS_AUTHORITY","contract",1);
        lemo::HdfsResultStore store("hdfs://contract/results","session",1024*1024);
        auto factory=store.scoped("q","healthy",7,[]{});
        auto sink=factory->create("port-7-part-0.parquet");sink->append("abc",3);
        auto payload=sink->seal();sink.reset();store.reap();
        check(store.charged_bytes()==3 && !store.query_drained("q"),"held candidate lost charge or query drain fence");
        char data[3]{};payload->read(0,data,3);check(std::string(data,3)=="abc","candidate positional read changed bytes");
        auto native=std::dynamic_pointer_cast<const lemo::HdfsResultBuffer>(payload);
        auto entry=native->entry();lemo::promote_hdfs_result(*entry);
        check(store.query_drained("q"),"delivered independent lease blocked Query close");
        auto reader=payload;payload.reset();native.reset();store.reap();
        check(store.charged_bytes()==3 && !lemo::hdfs_result_deleted(*entry),"reader did not pin candidate");
        std::ofstream(root/"delete-fail")<<"fail";
        reader.reset();bool delete_failed=false;try{store.reap();}catch(const std::exception &){delete_failed=true;}
        check(delete_failed && store.charged_bytes()==3,"failed delete returned quota or lost failure");
        fs::remove(root/"delete-fail");store.reap();
        check(store.charged_bytes()==0 && lemo::hdfs_result_deleted(*entry),"delete retry did not return quota");
        // Task query identities are arbitrary 1..80 bytes, not URI components.
        for(const auto &query:std::vector<std::string>{"a?b","..","a/b","中文"}) {
            auto special=store.scoped(query,"encoded-identity",0,[]{});
            auto output=special->create("port-0-part-0.parquet");output->append("ok",2);
            auto buffer=output->seal();output.reset();
            check(buffer->size()==2,"encoded Query identity changed output bytes");buffer.reset();store.reap();
            check(store.query_drained(query),"encoded Query identity leaked its candidate");
        }
        // Cancellation must return while its native operation is still pending.
        auto stalled=store.scoped("cancel","stall",0,[]{});
        auto pending=std::async(std::launch::async,[&]{try{auto output=stalled->create("port-0-part-0.parquet");return false;}catch(const std::exception &){return true;}});
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(2);
        for(;;){
            bool entered=false;{std::lock_guard<std::mutex> lock(registry_mutex);for(auto *writer:writers)entered=entered || writer->stall;}
            if(entered)break;
            check(std::chrono::steady_clock::now()<deadline,"stalled CREATE did not enter");std::this_thread::yield();
        }
        stalled->request_stop();
        check(pending.wait_for(std::chrono::seconds(2))==std::future_status::ready && pending.get(),"cancel waited for native drain");
        store.reap();check(!store.query_drained("cancel"),"unknown CREATE lost its owner");
        auto healthy=store.scoped("other","other",0,[]{});auto healthy_sink=healthy->create("port-0-part-0.parquet");
        healthy_sink->append("ok",2);auto healthy_payload=healthy_sink->seal();healthy_sink.reset();
        check(healthy_payload->size()==2,"cancelling one Task stopped its peer");
        drain_stalled();store.reap();check(store.query_drained("cancel"),"late CREATE did not drain");
        healthy_payload.reset();store.reap();check(store.charged_bytes()==0,"peer leaked charge");
        auto writing=store.scoped("write-cancel","writepause",0,[]{});
        auto write_sink=writing->create("port-0-part-0.parquet");
        auto pending_write=std::async(std::launch::async,[sink=std::move(write_sink)]() mutable {
            try{sink->append("abc",3);return false;}catch(const std::exception &){sink.reset();return true;}
        });
        const auto write_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(2);
        while(store.charged_bytes()!=3) {
            check(std::chrono::steady_clock::now()<write_deadline,"stalled write did not enter");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        writing->request_stop();
        check(pending_write.wait_for(std::chrono::seconds(2))==std::future_status::ready && pending_write.get(),"write cancellation waited for remote drain");
        store.reap();check(store.charged_bytes()==3 && !store.query_drained("write-cancel"),"pending write returned its charge");
        drain_stalled();store.reap();check(store.charged_bytes()==0,"drained cancelled write retained charge");
        auto closing=store.scoped("close-cancel","closepause",0,[]{});
        auto close_sink=closing->create("port-0-part-0.parquet");close_sink->append("abc",3);
        auto pending_close=std::async(std::launch::async,[sink=std::move(close_sink)]() mutable {
            try{auto output=sink->seal();return false;}catch(const std::exception &){sink.reset();return true;}
        });
        const auto close_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(2);
        for(;;) {
            bool entered=false;{std::lock_guard<std::mutex> lock(registry_mutex);for(auto *writer:writers)entered=entered || (writer->close_stall && writer->close_entered);}
            if(entered)break;
            check(std::chrono::steady_clock::now()<close_deadline,"stalled completion did not enter");std::this_thread::yield();
        }
        check(pending_close.wait_for(std::chrono::milliseconds(0))!=std::future_status::ready,"unconfirmed output became publishable");
        closing->request_stop();
        check(pending_close.wait_for(std::chrono::seconds(2))==std::future_status::ready && pending_close.get(),"close cancellation waited for native completion");
        store.reap();check(store.charged_bytes()==3 && !store.query_drained("close-cancel"),"pending completion returned its charge or owner");
        auto close_peer=store.scoped("close-peer","close-peer",0,[]{});auto peer_sink=close_peer->create("port-0-part-0.parquet");
        peer_sink->append("ok",2);auto peer_output=peer_sink->seal();peer_sink.reset();check(peer_output->size()==2,"cancelled completion stopped a peer");
        peer_output.reset();store.reap();check(store.charged_bytes()==3,"completion peer retained charge");
        drain_stalled();store.reap();check(store.charged_bytes()==0 && store.query_drained("close-cancel"),"drained completion failed to clean up");
        auto failing_close=store.scoped("close-failure","closefail",0,[]{});
        auto failed_sink=failing_close->create("port-0-part-0.parquet");failed_sink->append("abc",3);
        bool failed_completion=false;try{auto output=failed_sink->seal();}catch(const std::exception &){failed_completion=true;}
        check(failed_completion,"failed completion produced a publishable buffer");failed_sink.reset();
        std::ofstream(root/"delete-fail")<<"fail";
        try{store.reap();}catch(const std::exception &){}
        check(store.charged_bytes()==3 && !store.query_drained("close-failure"),"failed completion lost charge before deletion");
        fs::remove(root/"delete-fail");store.reap();
        check(store.charged_bytes()==0 && store.query_drained("close-failure"),"failed completion cleanup did not return charge");
        const auto preexisting=root/("remote/results/query-"+lemo::fingerprint_bytes("conflict").sha256+"/session/candidate-conflict-port-0-part-0.parquet");
        {fs::create_directories(preexisting.parent_path());std::ofstream out(preexisting);out<<"keep";}
        auto conflict=store.scoped("conflict","conflict",0,[]{});bool rejected=false;
        try{auto output=conflict->create("port-0-part-0.parquet");}catch(const std::exception &){rejected=true;}
        store.reap();check(rejected && fs::file_size(preexisting)==4,"preexisting result was overwritten or deleted");
        lemo::HdfsResultStore quota("hdfs://contract/results","quota",3);
        auto limited=quota.scoped("quota","quota",0,[]{});auto limited_sink=limited->create("port-0-part-0.parquet");
        limited_sink->append("abc",3);rejected=false;
        try{limited_sink->append("d",1);}catch(const std::exception &){rejected=true;}
        limited_sink.reset();check(rejected && quota.charged_bytes()==3,"candidate quota was bypassed or returned before deletion");
        quota.reap();check(quota.charged_bytes()==0,"deleted quota candidate retained charge");
        lemo::HdfsResultStore unknown("hdfs://contract/results","unknown",3);
        auto uncertain=unknown.scoped("unknown","unknown-create",0,[]{});rejected=false;
        try{auto output=uncertain->create("port-0-part-0.parquet");}catch(const std::exception &){rejected=true;}
        bool cleanup_unknown=false;try{unknown.reap();}catch(const std::exception &){cleanup_unknown=true;}
        check(rejected && cleanup_unknown && unknown.pending_candidates()==1 && !unknown.query_drained("unknown"),"unknown CREATE lost its ownership record");
        // Drive the real DuckDB Parquet callbacks into the candidate sink.
        lemo::DuckDBExecutor executor((root/"spill").string());
        auto output_store=store.scoped("sql","sql",0,[&]{executor.check_stopped();});
        setenv("LEMO_STORAGE_RESULT_MODE","cluster",1);setenv("LEMO_STORAGE_RESULT_ROOT_URI","hdfs://contract/results",1);
        setenv("LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND","native",1);
        setenv("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES","0",1);
        lemo::WorkerNode node(root/"node",lemo::ExecutorResources{1,128ULL*1024*1024});
        lemo::TaskSpec spec;spec.identity={"select-result",1,0,0};spec.output_directory=root/"output";
        spec.output_ports={{0,lemo::OutputLayout::Single,1,0,0}};spec.result_port=0;
        spec.native_fragment=lemo::test::fixed_task_fragment(lemo::test::resource_query_fixture(),{});
        auto task_executor=node.open_task();std::vector<std::string> hashes;std::vector<lemo::MaterializedShuffleBlock> blocks;
        node.execute(spec,*task_executor,lemo::PartitionWriteMode::Immediate,&hashes,{}, {},false,&blocks);
        check(blocks.size()==1 && blocks[0].buffer && blocks[0].file.empty(),"SELECT result was materialized locally");
        check(!fs::exists(spec.output_directory/lemo::output_file_name(0,0)),"SELECT result has a local Parquet copy");
        auto result=std::dynamic_pointer_cast<const lemo::HdfsResultBuffer>(blocks[0].buffer);
        check(bool(result),"SELECT result did not use HDFS candidate writer");
        const auto uri=lemo::hdfs_result_uri(*result->entry());
        const auto remote=root/"remote"/fs::path(uri.substr(uri.find('/',7))).relative_path();
        const auto fingerprint=lemo::fingerprint_local_file(remote);
        check(fingerprint.bytes==blocks[0].bytes && fingerprint.sha256==hashes[0],"streamed SELECT receipt differs");
        int64_t value=0;
        executor.query("SELECT value::BIGINT FROM read_parquet("+lemo::sql_string(remote.string())+")",[&](duckdb_data_chunk chunk){
            value=*static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)));return true;
        });
        check(value==42,"DuckDB SELECT Parquet result changed");
        result.reset();blocks.clear();node.reap_remote_results();
        check(!fs::exists(remote),"unselected SELECT candidate was not reclaimed");
        auto intermediate=spec;intermediate.result_port.reset();intermediate.identity.query_id="shuffle-local";intermediate.output_directory=root/"shuffle-local";
        node.execute(intermediate,*task_executor,lemo::PartitionWriteMode::Immediate,&hashes,{}, {},false,&blocks);
        check(blocks.size()==1 && !blocks[0].buffer && fs::is_regular_file(blocks[0].file),"ordinary Shuffle was routed to HDFS or requires the optional memory store");
        blocks.clear();
        // Cross the real Master selection -> Worker independent lease boundary.
        lemo::WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"rpc-worker");worker.start();
        const auto query=lemo::test::resource_query_fixture();
        const auto plan=lemo::compile_native_query(query,{},1);
        lemo::NetworkOptions options;options.task_timeout_ms=10000;
        lemo::test::RegisteredCoordinator coordinator(root/"master",{worker.endpoint()},options);
        const auto delivered=coordinator.execute_result(plan,lemo::QueryResultDelivery::RemotePartitions);
        check(delivered.artifact.empty() && delivered.remote_files.size()==1,"Master materialized the SELECT result locally");
        const auto &file=delivered.remote_files.front();lemo::NetworkClient client(file.owner,5000);
        lemo::ResultDescriptor descriptor{file.key,query.native_blocks.front().output_schema,{2,1024}};
        const auto batch=lemo::protobuf::from_wire(*client.read_result(file.incarnation,file.key,"reader",0,descriptor),descriptor.limits);
        check(batch.rows==std::vector<lemo::ResultRow>{{"42"}},"selected HDFS SELECT result changed");
        client.close_result(file.incarnation,file.key,"reader");
        const auto release_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while(!client.release_result(file.incarnation,file.key)) {
            check(std::chrono::steady_clock::now()<release_deadline,"selected HDFS result did not release");
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        for(const auto &path:fs::recursive_directory_iterator(root/"rpc-worker"))
            check(path.path().extension()!=".parquet","RPC Worker retained a local SELECT Parquet copy");
        candidate_recovery_quota(root/"candidate-recovery");
        archived_candidate_quota(root/"archived-budget");
        retained_query_restart(root/"retention");
        pending_archive_recovery(root/"pending-retention");
        process_restart_retention(root/"process-retention");
        std::cout<<"HDFS result lifecycle contracts passed\n";
        return 0;
    } catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
