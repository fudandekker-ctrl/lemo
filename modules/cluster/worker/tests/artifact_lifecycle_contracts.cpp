#include "../src/artifact_lifecycle.hpp"
#include "../src/task_runtime.hpp"
#include "../src/result_store.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "log_capture.hpp"
#include <atomic>
#include <fstream>
#include <future>

namespace lemo::test {
namespace fs=std::filesystem;
namespace {
void check(bool value,const char *message) {if(!value)throw std::runtime_error(message);}
template<class Action> void rejects(Action action) {
    try {action();}catch(const std::runtime_error &error) {
        if(std::string(error.what())=="network protocol: Attempt still owns execution or artifacts")return;
        throw;
    }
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
    WorkerLogCapture logs;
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
        auto guard=artifacts.stage_inputs(key,record,{5,std::move(quota)},context);
        check(!input_quota.expired(),"input staging reservation was not retained");
    }
    check(input_quota.expired() && !fs::exists(job/"inputs") && fs::exists(file),
        "input unwind did not release exactly the deleted input charge");
    worker_detail::DiskCachePartitions cache(root/"disk-cache",1,hash.bytes);
    const auto ticket = cache.ticket(0,identity);
    std::unique_ptr<ArtifactLifecycle::CacheSource> cache_source;
    check(bool(ticket),"cache fixture could not register a selected attempt");
    std::unique_ptr<ArtifactLifecycle::MetadataRead> reader,second;
    {
        std::lock_guard<std::mutex> lock(state);
        artifacts.publish_locked(key,record,TaskSpec{},manifest,{{file,0,hash.bytes,false,hash.sha256}},context);
        reader=artifacts.read_metadata_locked(record,"artifact");
        second=artifacts.read_metadata_locked(record,"artifact");
        auto stale=identity;
        ++stale.attempt_id;
        check(!artifacts.pin_cache_source_locked(record,stale,0,0,hash) &&
            !artifacts.pin_cache_source_locked(record,identity,0,1,hash) &&
            !artifacts.pin_cache_source_locked(record,identity,0,0,{hash.bytes,std::string(64,'0')}),
            "unmatched selected receipts acquired an ordinary output pin");
        cache_source=artifacts.pin_cache_source_locked(record,identity,0,0,hash);
    }
    check(cache_source && cache_source->publish(cache,*ticket),"selected output did not transfer to cache storage");
    auto cache_read=cache.read(0);
    check(cache_read && cache_read->path()!=file,"cache must own an independent immutable file");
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
        check(record->has_readers_locked() && released==2,"normal reader release discarded the cache publication pin");
    }
    cache_source.reset();
    {
        std::lock_guard<std::mutex> lock(state);
        check(!record->has_readers_locked() && released==3,"cache publication did not release its ordinary output pin");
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
    check(cache_read && fingerprint_local_file(cache_read->path()).sha256==hash.sha256 && !cache.retire(),
        "ordinary attempt cleanup revoked a live cache lease or allowed premature cache removal");
    cache_read.reset();
    check(cache.retire(),"cache did not drain after the last independent reader released");
    results.renew(held,1000);
    auto retained=transport.acquire_local_artifact(held,hash.bytes);
    check(retained && fingerprint_local_file(retained->file).sha256==hash.sha256 && !fs::exists(job),
        "ordinary reclamation revoked an independent delivered result");
    retained.reset();check(results.release(held),"independent result lease did not release");

    // A looping parent symlink deterministically fails deletion, even when run as
    // root. No production fault hook or weakened filesystem contract is needed.
    worker_detail::TaskRuntime runtime;
    RemoteTask request;request.spec.identity={"retry-artifact",0,0,0};
    auto retry_context=std::make_shared<LogContext>();
    retry_context->query_id="retry-artifact";
    retry_context->task_id=0;
    const auto retry_key=remote_task_key(request.spec.identity);
    const auto retry_job=root/"tasks"/retry_key;fs::create_directories(retry_job/"inputs");
    {std::ofstream output(retry_job/"inputs"/"payload");output<<"payload";}
    auto entry=runtime.admit_locked(request,"retry",{false,false,false,true,{},1,1},
        [&](auto &receipt,const auto &) {receipt.log_context=context;}).entry;
    runtime.start_next_locked();
    std::weak_ptr<void> quota;
    {
        auto reservation=std::make_shared<int>(2);quota=reservation;
        auto guard=artifacts.stage_inputs(retry_key,entry->artifacts,{7,std::move(reservation)},retry_context);
        fs::rename(root/"tasks",root/"saved-tasks");
        fs::create_directory_symlink("tasks",root/"tasks");
    }
    runtime.fail_locked(*entry,{TaskFailureCategory::Execution,"input failure",{}, {}});
    runtime.execution_exited_locked(*entry);
    check(!quota.expired() && runtime.active_locked().empty(),"failed input cleanup released quota or retained execution slot");
    check(!runtime.close_query_locked("retry-artifact"),"closure acknowledged a failed deletion");
    {
        std::unique_lock<std::mutex> lock(state);worker_detail::CleanupClaim cleanup(lock,serial);
        check(!artifacts.remove_locked(retry_key,entry->artifacts,true,cleanup,*retry_context),"blocked deletion unexpectedly completed");
        check(!artifacts.remove_locked(retry_key,entry->artifacts,true,cleanup,*retry_context) && failed==1 &&
            entry->artifacts->cleanup_pending_locked() && !quota.expired(),"retry lost ownership/quota or repeated its diagnostic");
        rejects([&] {runtime.forget_cleaned_locked(retry_key);});
    }
    const auto blocked=logs.text();
    check(blocked.find("\"event\":\"artifact_cleanup\"")!=std::string::npos &&
        blocked.find("\"state\":\"failed\"")!=std::string::npos &&
        blocked.find("\"query_id\":\"retry-artifact\"")!=std::string::npos &&
        blocked.find("\"staging_reserved_bytes\":7")!=std::string::npos &&
        blocked.find("\"error_code\":0")==std::string::npos,
        "cleanup failure lost its retained quota, original error or Attempt context");
    {
        std::unique_lock<std::mutex> lock(state);worker_detail::CleanupClaim cleanup(lock,serial);
        check(!artifacts.remove_locked(retry_key,entry->artifacts,true,cleanup,*retry_context),"blocked cleanup retry succeeded");
    }
    check(logs.text()==blocked,"unchanged cleanup failure repeated its diagnostic");
    std::error_code loop_error;
    fs::remove_all(retry_job,loop_error);
    fs::remove(root/"tasks");
    {std::ofstream obstruction(root/"tasks");obstruction<<"blocked parent";}
    std::error_code changed_error;
    fs::remove_all(retry_job,changed_error);
    check(loop_error && changed_error && loop_error!=changed_error,"cleanup fixture did not change its filesystem error");
    {
        std::unique_lock<std::mutex> lock(state);worker_detail::CleanupClaim cleanup(lock,serial);
        check(!artifacts.remove_locked(retry_key,entry->artifacts,true,cleanup,*retry_context) && !quota.expired(),
            "changed cleanup error lost retained quota");
    }
    const auto changed=logs.text().substr(blocked.size());
    check(changed.find("\"event\":\"artifact_cleanup\"")!=std::string::npos &&
        changed.find("\"error_code\":"+std::to_string(changed_error.value()))!=std::string::npos &&
        changed.find("\"staging_reserved_bytes\":7")!=std::string::npos,
        "changed cleanup error was hidden by diagnostic deduplication");
    const auto before_recovery=logs.text().size();
    fs::remove(root/"tasks");fs::rename(root/"saved-tasks",root/"tasks");
    {
        std::unique_lock<std::mutex> lock(state);worker_detail::CleanupClaim cleanup(lock,serial);
        check(artifacts.remove_locked(retry_key,entry->artifacts,true,cleanup,*retry_context) && !entry->artifacts,
            "repaired deletion did not confirm artifact exit");
        runtime.forget_cleaned_locked(retry_key);runtime.query_cleaned_locked("retry-artifact");
        check(runtime.close_query_locked("retry-artifact"),"confirmed deletion did not complete closed replay");
        check(quota.expired() && recovered==1 && runtime.receipts_locked().empty(),
            "successful retry did not return quota and permit receipt reclamation");
    }
    const auto recovery=logs.text().substr(before_recovery);
    check(recovery.find("\"event\":\"artifact_cleanup\"")!=std::string::npos &&
        recovery.find("\"state\":\"recovered\"")!=std::string::npos &&
        recovery.find("\"staging_reserved_bytes\":7")!=std::string::npos &&
        recovery.find("\"cleanup_wait_ns\":")!=std::string::npos &&
        recovery.find("\"cleanup_wait_ns\":0")==std::string::npos &&
        recovery.find("\"error\":\"\"")!=std::string::npos,"cleanup recovery lost its quota or failure duration");
}
} // namespace lemo::test
