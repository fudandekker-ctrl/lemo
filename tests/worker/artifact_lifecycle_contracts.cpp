#include "../../src/worker/artifact_lifecycle.hpp"
#include "../../src/worker/task_runtime.hpp"
#include "../../src/worker/result_store.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <atomic>
#include <fstream>
#include <future>

namespace cspark::test {
namespace fs=std::filesystem;
namespace {
void check(bool value,const char *message) {if(!value)throw std::runtime_error(message);}
template<class Action> void rejects(Action action) {
    try {action();}catch(const std::exception &) {return;}
    throw std::runtime_error("ordinary artifact ownership was discarded before cleanup");
}
struct Source final : worker_detail::ResultSource {
    worker_detail::ArtifactLifecycle::Record record;
    std::unique_ptr<worker_detail::ArtifactLifecycle::MetadataRead> reader;
    Source(worker_detail::ArtifactLifecycle &owner,worker_detail::ArtifactLifecycle::Record value,uint32_t index)
        : record(std::move(value)) {
        block=owner.output_block_locked(record,index);
        log_context=std::make_shared<LogContext>();
        reader=owner.read_metadata_locked(record,record->result_locked()->identity.query_id);
    }
    void check_cancelled() const override {}
    bool valid_locked() const override {return bool(record->result_locked());}
};
}
void artifact_lifecycle_contracts(const fs::path &root) {
    using worker_detail::ArtifactLifecycle;
    fs::create_directories(root/"tasks");fs::create_directories(root/"results");
    std::mutex state,serial;
    std::atomic<bool> stopping{false};
    NetworkServer transport({"127.0.0.1",0},"127.0.0.1",root);
    unsigned released=0,failed=0,recovered=0;
    ArtifactLifecycle artifacts(root/"tasks",state,transport,
        [&](const std::string &,const std::string &phase,const std::string &,const LogContext &) {
            // Diagnostics run with the cleanup claim but outside state locking.
            std::lock_guard<std::mutex> lock(state);
            if(phase=="cleanup_failed")++failed;else if(phase=="cleanup_completed")++recovered;
        },[&](const std::string &query,std::unique_lock<std::mutex> &lock) {
            check(query=="artifact" && lock.owns_lock(),"reader release lost query or shared lock");++released;
        });
    auto context=std::make_shared<const LogContext>();
    auto record=std::make_shared<worker_detail::AttemptArtifacts>();
    const TaskIdentity identity{"artifact",0,0,0};const auto key=remote_task_key(identity);
    const auto job=root/"tasks"/key;
    fs::create_directories(job/"inputs");
    const auto file=job/"output.parquet";
    {std::ofstream output(file);output<<"payload";}
    {std::ofstream input(job/"inputs"/"input");input<<"input";}
    const auto hash=fingerprint_local_file(file);
    ResultManifest manifest{identity,{{0,file,1,hash.bytes,0}}};
    std::weak_ptr<void> input_quota;
    {
        auto quota=std::make_shared<int>(1);input_quota=quota;
        auto guard=artifacts.stage_inputs(key,record,std::move(quota),context);
        check(!input_quota.expired(),"input staging reservation was not retained");
    }
    check(input_quota.expired() && !fs::exists(job/"inputs") && fs::exists(file),
        "input unwind did not release exactly the deleted input charge");
    std::unique_ptr<ArtifactLifecycle::MetadataRead> reader,second;
    {
        std::lock_guard<std::mutex> lock(state);
        artifacts.publish_locked(key,record,TaskSpec{},manifest,{{file,0,hash.bytes,false,hash.sha256}},context);
        reader=artifacts.read_metadata_locked(record,"artifact");
        second=artifacts.read_metadata_locked(record,"artifact");
    }
    worker_detail::TaskRuntime reader_runtime;
    RemoteTask reader_task;reader_task.spec.identity=identity;
    auto reader_receipt=reader_runtime.admit_locked(reader_task,"reader-close",{false,false,false,true,{},1,1},
        [&](auto &receipt,const auto &) {receipt.log_context=context;}).entry;
    reader_receipt->artifacts=record;
    const auto close_reader_query=[&] {std::lock_guard<std::mutex> lock(state);return reader_runtime.close_query_locked("artifact");};
    auto closing_one=std::async(std::launch::async,close_reader_query);
    auto closing_two=std::async(std::launch::async,close_reader_query);
    check(!closing_one.get() && !closing_two.get() && record->has_readers_locked() && fs::exists(file),
        "concurrent closure discarded held metadata readers or acknowledged their files");
    check(artifacts.output_hashes(*reader,manifest,[] {})==std::vector<std::string>{hash.sha256},
        "metadata pin changed output fingerprints");
    {
        std::unique_lock<std::mutex> lock(state);worker_detail::CleanupClaim cleanup(lock,serial);
        check(bool(cleanup) && !artifacts.remove_locked(key,record,true,cleanup,*context) && record->result_locked(),
            "metadata readers allowed ordinary output reclamation");
    }
    reader.reset();
    {
        std::lock_guard<std::mutex> lock(state);
        check(record->has_readers_locked() && released==1,"one reader release discarded another pin");
    }
    auto release=std::async(std::launch::async,[pin=std::move(second)]() mutable {pin.reset();});release.get();
    {
        std::lock_guard<std::mutex> lock(state);
        check(!record->has_readers_locked() && released==2,"concurrent final reader did not release its pin");
    }
    worker_detail::ResultStore results(root/"results",state,serial,stopping,transport,
        [](const fs::path &,const ResultDescriptor &,uint64_t,const std::string &) -> std::shared_ptr<ResultCursor> {
            throw std::runtime_error("file retention test must not open a consuming cursor");
        },[](const auto &,const auto &,const auto &,const auto &) {});
    const auto object=key+output_suffix(0,0);
    // Hold an already-admitted ordinary reader across the retention handoff.
    auto transfer=transport.acquire_local_artifact(object,hash.bytes);
    auto held=results.hold(*record->result_locked(),0,hash.sha256,1000,
        [&](const ResultManifest &,uint32_t index) {return std::make_unique<Source>(artifacts,record,index);});
    auto after_link=transport.acquire_local_artifact(object,hash.bytes);
    check(bool(after_link),"result retention rejected a new ordinary local reader");
    after_link.reset();
    check(results.release(held),"retained link did not release independently of ordinary readers");
    auto after_unlink=transport.acquire_local_artifact(object,hash.bytes);
    check(bool(after_unlink),"result release rejected a new ordinary local reader");
    after_unlink.reset();
    held=results.hold(*record->result_locked(),0,hash.sha256,1000,
        [&](const ResultManifest &,uint32_t index) {return std::make_unique<Source>(artifacts,record,index);});
    {
        std::lock_guard<std::mutex> lock(state);
        check(transfer && !artifacts.revoke_locked(key) && fs::exists(file),"ordinary transfer was deleted before drain");
    }
    transfer.reset();
    {
        std::unique_lock<std::mutex> lock(state);worker_detail::CleanupClaim cleanup(lock,serial);
        check(artifacts.revoke_locked(key) && artifacts.remove_locked(key,record,true,cleanup,*context) && !record,
            "drained ordinary output did not finish reclamation");
    }
    reader_receipt->artifacts.reset();reader_runtime.forget_cleaned_locked(key);reader_runtime.query_cleaned_locked("artifact");
    check(reader_runtime.close_query_locked("artifact"),"drained/deleted reader query did not confirm closure");
    results.renew(held,1000);
    auto retained=transport.acquire_local_artifact(held,hash.bytes);
    check(retained && fingerprint_local_file(retained->file).sha256==hash.sha256 && !fs::exists(job),
        "ordinary reclamation revoked an independent delivered result");
    retained.reset();check(results.release(held),"independent result lease did not release");

    // A looping parent symlink deterministically fails deletion, even when run as
    // root. No production fault hook or weakened filesystem contract is needed.
    worker_detail::TaskRuntime runtime;
    RemoteTask request;request.spec.identity={"retry-artifact",0,0,0};
    const auto retry_key=remote_task_key(request.spec.identity);
    const auto retry_job=root/"tasks"/retry_key;fs::create_directories(retry_job/"inputs");
    {std::ofstream output(retry_job/"inputs"/"payload");output<<"payload";}
    auto entry=runtime.admit_locked(request,"retry",{false,false,false,true,{},1,1},
        [&](auto &receipt,const auto &) {receipt.log_context=context;}).entry;
    runtime.start_next_locked();
    std::weak_ptr<void> quota;
    {
        auto reservation=std::make_shared<int>(2);quota=reservation;
        auto guard=artifacts.stage_inputs(retry_key,entry->artifacts,std::move(reservation),context);
        fs::rename(root/"tasks",root/"saved-tasks");
        fs::create_directory_symlink("tasks",root/"tasks");
    }
    runtime.fail_locked(*entry,{TaskFailureCategory::Execution,"input failure",{}, {}});
    runtime.execution_exited_locked(*entry);
    check(!quota.expired() && runtime.active_locked().empty(),"failed input cleanup released quota or retained execution slot");
    check(!runtime.close_query_locked("retry-artifact"),"closure acknowledged a failed deletion");
    {
        std::unique_lock<std::mutex> lock(state);worker_detail::CleanupClaim cleanup(lock,serial);
        check(!artifacts.remove_locked(retry_key,entry->artifacts,true,cleanup,*context),"blocked deletion unexpectedly completed");
        check(!artifacts.remove_locked(retry_key,entry->artifacts,true,cleanup,*context) && failed==1 &&
            entry->artifacts->cleanup_pending_locked() && !quota.expired(),"retry lost ownership/quota or repeated its diagnostic");
        rejects([&] {runtime.forget_cleaned_locked(retry_key);});
    }
    fs::remove(root/"tasks");fs::rename(root/"saved-tasks",root/"tasks");
    {
        std::unique_lock<std::mutex> lock(state);worker_detail::CleanupClaim cleanup(lock,serial);
        check(artifacts.remove_locked(retry_key,entry->artifacts,true,cleanup,*context) && !entry->artifacts,
            "repaired deletion did not confirm artifact exit");
        runtime.forget_cleaned_locked(retry_key);runtime.query_cleaned_locked("retry-artifact");
        check(runtime.close_query_locked("retry-artifact"),"confirmed deletion did not complete closed replay");
        check(quota.expired() && recovered==1 && runtime.receipts_locked().empty(),
            "successful retry did not return quota and permit receipt reclamation");
    }
}
} // namespace cspark::test
