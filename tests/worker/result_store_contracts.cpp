#include "../../src/worker/result_store.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <fstream>
#include <iostream>

namespace cspark::test::worker_contracts {
namespace {
void check(bool ok,const char *message) {if(!ok)throw std::runtime_error(message);}
template<class Action> void rejects(Action action) {
    try {action();}catch(const std::exception &) {return;}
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
void result_store_contract(const std::filesystem::path &root) {
    namespace fs=std::filesystem;
    fs::create_directories(root/"results");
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
                [](uint64_t) {return std::shared_ptr<const wire::ResultBatch>{};},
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
    rejects([&] {store.hold(manifest,0,std::string(64,'0'),1000,acquire);});
    check(pins==0,"fingerprint failure leaked source pin");
    rejects([&] {
        store.hold(manifest,0,fingerprint.sha256,1000,
            [&](const ResultManifest &value,uint32_t index) {
                auto source=acquire(value,index);static_cast<Source &>(*source).still_current=false;return source;
            });
    });
    check(pins==0 && fs::is_empty(root/"results"),"retired source published a result or leaked its pin");
    const auto key=store.hold(manifest,0,fingerprint.sha256,1000,acquire);
    check(pins==0 && fs::exists(root/"results"/(key+".parquet")),"hold did not transfer file ownership");
    valid=false;fs::remove(file);
    const auto before=acquisitions;
    check(store.hold(manifest,0,fingerprint.sha256,1000,acquire)==key && acquisitions==before,
        "duplicate hold depended on retired ordinary output");
    auto conflict=manifest;++conflict.outputs[0].rows;
    rejects([&] {store.hold(conflict,0,fingerprint.sha256,1000,acquire);});
    ResultDescriptor descriptor{key,{{1,"value",{TypeKind::BigInt},false}},{10,1024}};
    auto cursor=store.reader(key,"reader",descriptor,"canonical",0);
    check(cursor && store.reader(key,"reader",descriptor,"canonical",0)==cursor && opened==1,
        "reader retry did not preserve cursor");
    rejects([&] {store.reader(key,"other",descriptor,"canonical",0);});
    rejects([&] {store.reader(key,"reader",descriptor,"changed",0);});
    store.close_reader(key,"reader");
    check(closed==1,"reader close did not drain outside state locking");
    rejects([&] {store.reader(key,"reader",descriptor,"canonical",0);});
    store.renew_query(manifest.identity.query_id,1000);
    auto read=transport.acquire_local_artifact(key,fingerprint.bytes);
    check(read.has_value() && !store.release(key),"active artifact reader did not defer deletion");
    rejects([&] {store.renew(key,1000);});
    check(fs::exists(read->file),"release removed an actively read payload");
    read.reset();
    check(store.release(key) && store.release(key),"drained release was not idempotent");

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
    rejects([&] {store.hold(manifest,0,fingerprint.sha256,1000,segmented);});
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
    rejects([&] {store.hold(receipt_manifest,0,std::string(64,'0'),1000,receipt_source);});
    wrong_layout=true;
    rejects([&] {store.hold(receipt_manifest,0,large_hash.sha256,1000,receipt_source);});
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
    rejects([&] {store.hold(receipt_manifest,0,large_hash.sha256,1000,receipt_source);});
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
    rejects([&] {store.hold(receipt_manifest,0,large_hash.sha256,1000,receipt_source);});
    check(pins==0 && fs::is_empty(root/"results"),"changed receipt published a result or leaked source pin");
    check(transport.erase_artifacts(object),"receipt retention leaked transport read lease");
}
} // namespace cspark::test::worker_contracts
