#include "lemo/common/wire_namespace.hpp"
#include "../src/result_store.hpp"
#include "lemo/protocol/result_journal.hpp"
#include "../src/result_fingerprint.hpp"
#include "lemo/common/durable_metadata.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <fstream>
#include <iostream>
#include <future>
#include <condition_variable>
#include <thread>

namespace lemo::test::worker_contracts {
namespace {
void check(bool ok,const char *message) {if(!ok)throw std::runtime_error(message);}
template<class Error,class Action> void rejects(Action action,const char *expected) {
    try {action();}
    catch(const Error &error) {
        check(std::string(error.what())==expected,"result store rejected for an unexpected reason");return;
    }
    throw std::runtime_error("result store accepted invalid transition");
}
struct Source final : worker_detail::ResultSource {
    std::mutex &state;
    unsigned &pins;
    bool &valid;
    bool still_current = true;
    bool pinned = false;
    unsigned *checks = nullptr;
    unsigned cancel_after = 0;
    Source(std::mutex &mutex,unsigned &count,bool &available) : state(mutex),pins(count),valid(available) {}
    ~Source() override {if(pinned) {std::lock_guard<std::mutex> lock(state);--pins;}}
    void check_cancelled() const override {
        std::lock_guard<std::mutex> lock(state);if(checks)++*checks;
        if(!valid || (checks && cancel_after && *checks>=cancel_after))throw Cancelled();
    }
    bool valid_locked() const override {return valid && still_current;}
};
}
void result_store_contract(const std::filesystem::path &root, bool release_only) {
    namespace fs=std::filesystem;
    fs::create_directories(root/"results");
    // Production retained-result verifier, with metadata changes injected at
    // the existing cancellation checkpoint after the initial fstat.
    const auto original=root/"fingerprint-original",held=root/"fingerprint-held";
    {std::ofstream out(original);out << std::string(150000,'a');}
    fs::create_hard_link(original,held);
    const auto sealed=fingerprint_local_file(held);
    unsigned verification_checks=0;
    worker_detail::verify_retained_result(held,sealed.bytes,sealed.sha256,[&] {
        if(++verification_checks==2)fs::remove(original);
    });
    check(verification_checks>5,"retained fingerprint did not retry the injected link change");
    fs::create_hard_link(held,original);verification_checks=0;
    rejects<ResultFetchError>([&] {
        worker_detail::verify_retained_result(held,sealed.bytes,sealed.sha256,[&] {
            if(++verification_checks==2) {
                fs::remove(original);
                std::fstream out(held,std::ios::in|std::ios::out|std::ios::binary);out << 'b';
            }
        });
    },"retained result fingerprint differs");
    verification_checks=0;
    rejects<Cancelled>([&] {
        worker_detail::verify_retained_result(held,sealed.bytes,sealed.sha256,[&] {
            if(++verification_checks==2)throw Cancelled();
        });
    },"query cancelled");
    check(verification_checks==2,"retained fingerprint swallowed cancellation");
    fs::create_hard_link(held,original);verification_checks=0;
    rejects<FileChangedDuringFingerprint>([&] {
        worker_detail::verify_retained_result(held,sealed.bytes,sealed.sha256,[&] {
            if(++verification_checks==2)fs::remove(original);
            if(verification_checks==7)fs::create_hard_link(held,original);
        });
    },"file changed during fingerprint");
    fs::remove(original);
    fs::remove(held);
    std::mutex state,cleanup;
    std::atomic<bool> stopping{false};
    NetworkServer transport({"127.0.0.1",0},"127.0.0.1",root);
    unsigned pins=0,acquisitions=0,diagnostics=0,opened=0,closed=0;
    bool valid=true;
    worker_detail::ResultStore store(root/"results",state,cleanup,stopping,transport,
        [&](const fs::path &,const ResultDescriptor &descriptor,uint64_t,const std::string &) {
            // An engine/configuration wait must never own Worker state locking.
            std::lock_guard<std::mutex> lock(state);++opened;
            return std::make_shared<ResultCursor>(descriptor,
                [](uint64_t,const CancellationContext &) {return std::shared_ptr<const wire::ResultBatch>{};},
                [&] {std::lock_guard<std::mutex> guard(state);++closed;});
        },
        [&](const std::string &,const std::string &,const std::string &,const LogContext &) {
            std::lock_guard<std::mutex> lock(state);++diagnostics;
        });
    const auto file=root/"source";
    {std::ofstream output(file);output<<"payload";}
    const auto fingerprint=fingerprint_local_file(file);
    ResultManifest manifest{{"resultstore",0,0,0},{{0,file,1,fingerprint.bytes,0}}};
    const auto acquire=[&](const ResultManifest &,uint32_t) -> std::unique_ptr<worker_detail::ResultSource> {
        ++acquisitions;
        if(!valid)throw NetworkError("ordinary source retired");
        auto source=std::make_unique<Source>(state,pins,valid);
        source->block={file,0,fingerprint.bytes,false,fingerprint.sha256};
        source->log_context=std::make_shared<LogContext>();++pins;source->pinned=true;
        return source;
    };
    rejects<NetworkError>([&] {store.hold(manifest,0,std::string(64,'0'),1000,acquire);},"retained result fingerprint differs");
    check(pins==0,"fingerprint failure leaked source pin");
    rejects<NetworkError>([&] {
        store.hold(manifest,0,fingerprint.sha256,1000,
            [&](const ResultManifest &value,uint32_t index) {
                auto source=acquire(value,index);static_cast<Source &>(*source).still_current=false;return source;
            });
    },"result attempt retired during retention");
    check(pins==0 && fs::is_empty(root/"results"),"retired source published a result or leaked its pin");
    const auto key=store.hold(manifest,0,fingerprint.sha256,1000,acquire);
    check(pins==0 && fs::exists(root/"results"/(key+".parquet")),"hold did not transfer file ownership");
    valid=false;fs::remove(file);
    const auto before=acquisitions;
    check(store.hold(manifest,0,fingerprint.sha256,1000,acquire)==key && acquisitions==before,
        "duplicate hold depended on retired ordinary output");
    auto conflict=manifest;++conflict.outputs[0].rows;
    rejects<std::runtime_error>([&] {store.hold(conflict,0,fingerprint.sha256,1000,acquire);},"network protocol: result lease identity conflict");
    ResultDescriptor descriptor{key,{{1,"value",{LogicalTypeId::BigInt},false}},{10,1024}};
    auto cursor=store.reader(key,"reader",descriptor,"canonical",0);
    check(cursor && store.reader(key,"reader",descriptor,"canonical",0)==cursor && opened==1,
        "reader retry did not preserve cursor");
    rejects<std::runtime_error>([&] {store.reader(key,"other",descriptor,"canonical",0);},"network protocol: result cursor identity conflict");
    rejects<std::runtime_error>([&] {store.reader(key,"reader",descriptor,"changed",0);},"network protocol: result cursor identity conflict");
    store.close_reader(key,"reader");
    check(closed==1,"reader close did not drain outside state locking");
    rejects<std::runtime_error>([&] {store.reader(key,"reader",descriptor,"canonical",0);},"network protocol: result cursor already closed or sequence gap");
    store.renew_query(manifest.identity.query_id,1000);
    auto read=transport.acquire_local_artifact(key,fingerprint.bytes);
    check(read.has_value() && !store.release(key),"active artifact reader did not defer deletion");
    rejects<NetworkError>([&] {store.renew(key,1000);},"result lease expired or unavailable");
    check(fs::exists(read->file),"release removed an actively read payload");
    const auto retained_file = read->file;
    read.reset();
    check(store.release(key) && store.release(key),"drained release was not idempotent");
    check(!fs::exists(retained_file),"drained release retained the result file");
    check(!transport.acquire_local_artifact(key,fingerprint.bytes).has_value(),
        "released result remained available to a new artifact reader");
    bool unavailable=false;
    try { (void)store.reader(key,"after-release",descriptor,"canonical",0); }
    catch(const worker_detail::ResultLeaseUnavailable &) { unavailable=true; }
    check(unavailable && opened==1,"released lease did not reject a new reader before opening a cursor");
    if (release_only) return;

    // A segment is retained as its own file, independent of the source container.
    valid=true;{std::ofstream output(file);output<<"prefixpayloadsuffix";}
    manifest.identity.query_id="segmentstore";
    const auto segmented=[&](const ResultManifest &value,uint32_t index) {
        auto source=acquire(value,index);source->block.offset=6;source->block.segmented=true;return source;
    };
    const auto segment_object=remote_task_key(manifest.identity)+output_suffix(0,0);
    transport.publish_segments({{segment_object,file,6,fingerprint.bytes,{},fingerprint.sha256}});
    const auto segment=store.hold(manifest,0,fingerprint.sha256,1000,segmented);
    check(pins==0 && fingerprint_local_file(root/"results"/(segment+".parquet")).sha256==fingerprint.sha256,
        "segment retention copied beyond the logical block");
    // Deterministic filesystem failure: a nonempty directory cannot be removed
    // as a result file. The failed entry remains retiring until retry succeeds.
    const auto retained=root/"results"/(segment+".parquet");
    fs::remove(retained);fs::create_directory(retained);
    {std::ofstream child(retained/"busy");child<<"busy";}
    check(!store.release(segment) && !store.release_query("segmentstore") && diagnostics==1,
        "failed deletion lost its owner or repeated its diagnostic");
    rejects<NetworkError>([&] {store.hold(manifest,0,fingerprint.sha256,1000,segmented);},"result lease expired or retiring");
    fs::remove(retained/"busy");
    {std::unique_lock<std::mutex> lock(state);store.reap_locked(lock);}
    check(!fs::exists(retained) && diagnostics==2,"maintenance did not finish retained deletion");
    {std::ofstream output(file);output<<"prefixpayGAPloadsuffix";}
    manifest.identity.query_id="scatterstore";
    const auto scattered=[&](const ResultManifest &value,uint32_t index) {
        auto source=acquire(value,index);source->block.segmented=true;
        source->block.segments=std::make_shared<const std::vector<FileSegment>>(std::vector<FileSegment>{{0,6,3},{3,12,4}});
        return source;
    };
    const auto scatter_object=remote_task_key(manifest.identity)+output_suffix(0,0);
    transport.publish_segments({{scatter_object,file,0,fingerprint.bytes,{},fingerprint.sha256,
        std::make_shared<const std::vector<FileSegment>>(std::vector<FileSegment>{{0,6,3},{3,12,4}})}});
    const auto scatter=store.hold(manifest,0,fingerprint.sha256,1000,scattered);
    check(fingerprint_local_file(root/"results"/(scatter+".parquet")).sha256==fingerprint.sha256,
        "scattered retention included container gaps");
    check(store.release(scatter),"scattered retained result did not release");

    // Count the existing hash cancellation checkpoints on a multi-read payload.
    // Both registered file receipts and unregistered sources must scan the
    // actual logical bytes; unchanged file stamps cannot prove integrity.
    const auto large=root/"receipt-source";
    {std::ofstream output(large);output<<std::string(1024*1024,'x');}
    const auto large_hash=fingerprint_local_file(large);
    ResultManifest receipt_manifest{{"receiptstore",0,0,0},{{0,large,1,large_hash.bytes,0}}};
    const auto object=remote_task_key(receipt_manifest.identity)+output_suffix(0,0);
    transport.publish_segments({{object,large,0,std::nullopt,{},large_hash.sha256}});
    unsigned checks=0,cancel_after=0;
    bool wrong_layout=false;
    const auto receipt_source=[&](const ResultManifest &,uint32_t) -> std::unique_ptr<worker_detail::ResultSource> {
        auto source=std::make_unique<Source>(state,pins,valid);
        source->block={large,0,large_hash.bytes,false,large_hash.sha256};
        if(wrong_layout)source->block.offset=1;
        source->log_context=std::make_shared<LogContext>();source->checks=&checks;
        source->cancel_after=cancel_after;
        ++pins;source->pinned=true;return source;
    };
    rejects<NetworkError>([&] {store.hold(receipt_manifest,0,std::string(64,'0'),1000,receipt_source);},"retained result fingerprint differs");
    wrong_layout=true;
    rejects<NetworkError>([&] {store.hold(receipt_manifest,0,large_hash.sha256,1000,receipt_source);},"network protocol: retained result receipt layout differs");
    wrong_layout=false;
    checks=0;
    const auto receipt_key=store.hold(receipt_manifest,0,large_hash.sha256,1000,receipt_source);
    const auto receipt_checks=checks;
    check(pins==0 && fingerprint_local_file(root/"results"/(receipt_key+".parquet")).sha256==large_hash.sha256,
        "receipt retention changed payload or leaked source pin");
    check(store.release(receipt_key),"receipt retention did not release");
    // Verification must remain cancellable inside the transport hash loop,
    // even without a metadata change, and release its reader when interrupted.
    cancel_after=4;checks=0;
    rejects<NetworkError>([&] {store.hold(receipt_manifest,0,large_hash.sha256,1000,receipt_source);},"query cancelled");
    check(checks==cancel_after && pins==0 && fs::is_empty(root/"results"),
        "file receipt verification ignored cancellation or leaked publication");
    cancel_after=0;
    receipt_manifest.identity.query_id="legacyreceiptstore";checks=0;
    const auto legacy_key=store.hold(receipt_manifest,0,large_hash.sha256,1000,receipt_source);
    std::cout<<"result retention hash checkpoints: receipt="<<receipt_checks<<", legacy="<<checks<<'\n';
    check(receipt_checks>2 && checks>2,"result hold skipped registered or legacy file content validation");
    check(store.release(legacy_key),"legacy result retention did not release");
    receipt_manifest.identity.query_id="receiptstore";
    // Preserve size and restore mtime: a file receipt must still reject changed bytes.
    const auto modified=fs::last_write_time(large);
    {std::fstream output(large,std::ios::in|std::ios::out|std::ios::binary);output.put('y');}
    fs::last_write_time(large,modified);
    rejects<NetworkError>([&] {store.hold(receipt_manifest,0,large_hash.sha256,1000,receipt_source);},"network protocol: immutable local artifact changed after publication");
    check(pins==0 && fs::is_empty(root/"results"),"changed receipt published a result or leaked source pin");
    check(transport.erase_artifacts(object),"receipt retention leaked transport read lease");

    // Compatibility HDFS uploads must retain responsibility before ArchiveResult,
    // including a Worker restart between pending Master publication and archive.
    {
        manifest.identity.query_id="durableupload";
        {std::ofstream output(file);output<<"payload";}
        bool exists=false,delete_ok=false;unsigned removals=0;
        const auto journal=root/"durable-journal";std::string key;
        worker_detail::ResultStore::Storage storage{
            [](const std::string &value){return "hdfs://contract/results/"+value;},
            [&](const fs::path &,const std::string &,const FileFingerprint &,const std::atomic<bool> &,bool &dispatched){
                dispatched=true;exists=true;
            },
            [&](const std::string &,const FileFingerprint &,bool confirmed){
                std::lock_guard<std::mutex> guard(state);++removals;
                check(confirmed,"recovered confirmed HDFS upload lost its receipt");
                if(!delete_ok)return false;exists=false;return true;
            }};
        const auto no_cursor=[](const std::string &,const ResultDescriptor &,uint64_t,const std::string &){return std::shared_ptr<ResultCursor>{};};
        const auto no_log=[](const std::string &,const std::string &,const std::string &,const LogContext &){};
        {
            fs::create_directory(root/"pre-dispatch");
            worker_detail::ResultStore before(root/"pre-dispatch",state,cleanup,stopping,transport,no_cursor,no_log,storage);
            auto remote = std::make_shared<ResultJournal>();
            int saves = 0, erases = 0;
            remote->update = [&](const wire::ResultJournalUpdate &call) {
                if (!call.erase()) {
                    ++saves;
                    throw std::runtime_error("intent response lost");
                }
                if (++erases < 3) throw std::runtime_error("Catalog unavailable");
            };
            before.restore_archives(root/"intent", "durable-worker", "hdfs://contract/results", remote);
            rejects<std::runtime_error>([&] { before.hold(manifest,0,fingerprint.sha256,1000,acquire); }, "intent response lost");
            std::unique_lock<std::mutex> guard(state);
            for (int i = 0; i < 3; ++i) before.reap_locked(guard);
            check(!exists && !removals && saves == 1 && erases == 3,
                  "undispatched upload leaked its intent or attempted remote deletion");
        }
        {
            fs::create_directory(root/"durable-old");
            worker_detail::ResultStore old(root/"durable-old",state,cleanup,stopping,transport,no_cursor,no_log,storage);
            old.restore_archives(journal,"durable-worker","hdfs://contract/results");
            key=old.hold(manifest,0,fingerprint.sha256,1000,acquire);
            wire::ArchivedResultRecord intent;
            check(intent.ParseFromString(durable_metadata::read(journal/(key+".pb"))) && intent.pending_publication() && intent.confirmed(),
                "compatibility upload returned before durable pending receipt");
        }
        worker_detail::ResultStore restarted(root/"durable-new",state,cleanup,stopping,transport,no_cursor,no_log,storage);
        restarted.restore_archives(journal,"durable-worker","hdfs://contract/results");
        restarted.archive(key,durable_metadata::now_ms()+1000,true);
        {std::unique_lock<std::mutex> guard(state);restarted.reap_locked(guard);}
        check(exists && removals==1 && fs::exists(journal/(key+".pb")),"failed pending recovery forgot its HDFS object");
        delete_ok=true;{std::unique_lock<std::mutex> guard(state);restarted.reap_locked(guard);}
        check(!exists && !fs::exists(journal/(key+".pb")),"pending compatibility result did not resume cleanup");
        manifest.identity.query_id="archive-repeat";fs::create_directory(root/"durable-live");
        const auto open=[](const std::string &,const ResultDescriptor &description,uint64_t,const std::string &){
            return std::make_shared<ResultCursor>(description,
                [](uint64_t,const CancellationContext &){return std::shared_ptr<const wire::ResultBatch>{};},[]{});
        };
        worker_detail::ResultStore live(root/"durable-live",state,cleanup,stopping,transport,open,no_log,storage);
        live.restore_archives(journal,"durable-worker","hdfs://contract/results");
        const auto live_key=live.hold(manifest,0,fingerprint.sha256,1000,acquire),cursor_id=std::string("archive-reader");
        const auto expires=durable_metadata::now_ms()+350;
        live.archive(live_key,expires,false);
        ResultDescriptor live_descriptor{live_key,descriptor.schema,descriptor.limits};
        auto abandoned=live.reader(live_key,"lost-master",live_descriptor,"archive-descriptor",0);
        live.renew(live_key,100);
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
        {std::unique_lock<std::mutex> guard(state);live.reap_locked(guard);}
        check(abandoned->closed() && exists,"expired reader blocked reopening or removed archive");
        auto reader=live.reader(live_key,cursor_id,live_descriptor,"archive-descriptor",0);
        live.archive(live_key,expires,false);const auto prior_removals=removals;
        check(fs::is_empty(root/"durable-live") && !transport.acquire_local_artifact(live_key, fingerprint.bytes),
              "archived remote result still exposed a local file");
        std::this_thread::sleep_for(std::chrono::milliseconds(250));
        {std::unique_lock<std::mutex> guard(state);live.reap_locked(guard);}
        check(!transport.acquire_local_artifact(live_key, fingerprint.bytes),
            "expired archive admitted another download while an earlier reader was active");
        check(exists && removals==prior_removals && !reader->closed(),"duplicate archive revoked the active reader lease");
        live.close_reader(live_key,cursor_id);live.close_reader(live_key,cursor_id);
        {std::unique_lock<std::mutex> guard(state);live.reap_locked(guard);}
        check(!exists && !fs::exists(journal/(live_key+".pb")),"closed expired archive retained its bytes");
    }
    // Remote publication and deletion use the original lease owner. Network
    // callbacks must run without Worker state locking; deletion is reaper-only.
    fs::create_directory(root/"remote");
    {std::ofstream output(file);output<<"payload";}
    manifest.identity.query_id="remotestore";
    bool uploaded=false,allow_delete=false;
    unsigned uploads=0,deletes=0;
    worker_detail::ResultStore remote(root/"remote",state,cleanup,stopping,transport,
        [&](const fs::path &path,const ResultDescriptor &description,uint64_t,const std::string &) {
            check(path.string().rfind("s3://results/",0)==0,"remote reader used local cache");
            return std::make_shared<ResultCursor>(description,
                [](uint64_t,const CancellationContext &) {return std::shared_ptr<const wire::ResultBatch>{};},[] {});
        },[](const std::string &,const std::string &,const std::string &,const LogContext &) {},
        {[&](const std::string &value) {return "s3://results/"+value;},
         [&](const fs::path &,const std::string &,const FileFingerprint &receipt,const std::atomic<bool> &stop,bool &dispatched) {
             std::lock_guard<std::mutex> guard(state);
             check(!stop && receipt.sha256==fingerprint.sha256,"invalid remote publication");dispatched=true;++uploads;uploaded=true;
         },
         [&](const std::string &,const FileFingerprint &,bool confirmed) {
             std::lock_guard<std::mutex> guard(state);++deletes;
             check(confirmed,"acknowledged upload lost its confirmation");
             if(!allow_delete)throw NetworkError("injected delete failure");
             uploaded=false;return true;
         }});
    const auto remote_key=remote.hold(manifest,0,fingerprint.sha256,1000,acquire);
    check(uploaded && uploads==1 && remote.hold(manifest,0,fingerprint.sha256,1000,acquire)==remote_key && uploads==1,
        "duplicate hold repeated remote upload");
    check(fs::is_empty(root/"remote") && !transport.acquire_local_artifact(remote_key, fingerprint.bytes),
          "S3 result still exposed a local file");
    ResultDescriptor remote_descriptor{remote_key,descriptor.schema,descriptor.limits};
    auto remote_cursor=remote.reader(remote_key,"remote-reader",remote_descriptor,"remote",0);
    check(remote_cursor && !remote.release(remote_key) && deletes==0,"release performed remote I/O inline");
    {std::unique_lock<std::mutex> guard(state);remote.reap_locked(guard);}
    check(uploaded && deletes==1 && remote_cursor->closed() && fs::is_empty(root/"remote"),
        "failed remote deletion lost ownership or left its reader active");
    rejects<NetworkError>([&] {remote.renew(remote_key,1000);},"result lease expired or unavailable");
    allow_delete=true;
    {std::unique_lock<std::mutex> guard(state);remote.reap_locked(guard);}
    check(!uploaded && fs::is_empty(root/"remote") && remote.release(remote_key),"remote reaper did not finish deletion");

    std::mutex gate_mutex;std::condition_variable gate;
    bool entered=false,proceed=false;
    unsigned unexpected_deletes=0;
    worker_detail::ResultStore cancelling(root/"remote",state,cleanup,stopping,transport,
        {},[](const std::string &,const std::string &,const std::string &,const LogContext &) {},
        {[](const std::string &value) {return "s3://results/"+value;},
         [&](const fs::path &,const std::string &,const FileFingerprint &,const std::atomic<bool> &stop,bool &) {
             std::unique_lock<std::mutex> guard(gate_mutex);entered=true;gate.notify_all();
             gate.wait(guard,[&] {return proceed;});
             check(stop.load(),"release did not cancel remote publication");throw Cancelled();
         },[&unexpected_deletes](const std::string &,const FileFingerprint &,bool) -> bool {
             ++unexpected_deletes;
             throw std::runtime_error("a request never dispatched must not attempt remote cleanup");
         }});
    manifest.identity.query_id="cancelremotestore";
    const auto cancel_key=remote_task_key(manifest.identity)+"-result-0-held";
    std::future<void> pending;
    struct ResumeUpload {
        std::mutex &mutex;std::condition_variable &gate;bool &proceed;
        ~ResumeUpload() {
            {std::lock_guard<std::mutex> lock(mutex);proceed=true;}
            gate.notify_all();
        }
    } resume_upload{gate_mutex,gate,proceed};
    pending=std::async(std::launch::async,[&] {
        rejects<Cancelled>([&] {cancelling.hold(manifest,0,fingerprint.sha256,1000,acquire);},"query cancelled");
    });
    {std::unique_lock<std::mutex> guard(gate_mutex);check(gate.wait_for(guard,std::chrono::seconds(3),[&] {return entered;}),"upload did not start");}
    check(!cancelling.release(cancel_key),"publication released before exiting");
    rejects<NetworkError>([&] {cancelling.hold(manifest,0,fingerprint.sha256,1000,acquire);},"result lease expired or retiring");
    {std::lock_guard<std::mutex> guard(gate_mutex);proceed=true;}gate.notify_all();pending.get();
    {std::unique_lock<std::mutex> guard(state);cancelling.reap_locked(guard);}
    check(pins==0 && unexpected_deletes==0 && fs::is_empty(root/"remote"),
        "cancelled undispatched upload leaked resources or attempted remote deletion");
}
} // namespace lemo::test::worker_contracts
