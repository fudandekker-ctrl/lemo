#include "lemo/common/environment.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/common/query_trace.h"
#include <chrono>
#include <iostream>
#include "lemo/common/wire_namespace.hpp"
#include "lemo/worker/hdfs_results.hpp"
#include "lemo/storage/hdfs_writer.hpp"
#include "lemo/storage/hdfs.hpp"
#include "lemo/storage/uri.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/common/cancellation.hpp"
#include <atomic>
#include <cstdlib>
#include <mutex>
#include <map>
#include <stdexcept>
#include "lemo/common/durable_metadata.hpp"
#include "lemo/protocol/result_journal.hpp"
#include <transport.pb.h>
#include <set>
#include <algorithm>

namespace lemo {
namespace {
std::string environment(const char *name) {const auto value=lemo::get_environment(name);return value?value:"";}
}
class HdfsResultEntry {
public:
    std::string uri,query;
    std::atomic<uint64_t> bytes{0};
    std::atomic<bool> pinned{false},active{true},deleted{false},sealed{false},promoted{false};
    std::unique_ptr<NativeHdfsWriter> writer;
    std::mutex io;
    bool stop_requested=false;
    uint32_t recovered_ownership=0;
    bool recovered_inflight=false;
    std::filesystem::path archived_record;
    void cancel() {std::lock_guard<std::mutex> lock(io);stop_requested=true;if(writer)writer->request_stop();}
    void install(std::unique_ptr<NativeHdfsWriter> value) {
        std::lock_guard<std::mutex> lock(io);writer=std::move(value);if(stop_requested)writer->request_stop();
    }

};
HdfsResultBuffer::HdfsResultBuffer(std::shared_ptr<HdfsResultEntry> entry):entry_(std::move(entry)) {entry_->pinned=true;}
HdfsResultBuffer::~HdfsResultBuffer() {entry_->pinned=false;}
uint64_t HdfsResultBuffer::size() const {return entry_->bytes;}
void HdfsResultBuffer::read(uint64_t offset,void *data,uint64_t bytes) const {
    if(offset>size() || bytes>size()-offset || entry_->deleted)throw std::out_of_range("HDFS candidate read outside immutable output");
    if(!bytes)return;
    if(!data)throw std::invalid_argument("HDFS candidate read has no destination");
    read_hdfs_output(entry_->uri,size(),offset,data,bytes);
}
void promote_hdfs_result(HdfsResultEntry &entry) {entry.promoted=true;}
std::string hdfs_result_uri(const HdfsResultEntry &entry) {return entry.uri;}
bool hdfs_result_deleted(const HdfsResultEntry &entry) {return entry.deleted;}
struct HdfsResultStore::Impl {
    std::string root,session;
    uint64_t limit,charged=0,recovery_reserved=0;
    bool stopping=false,recovery_pending=false;
    std::filesystem::path journal;
    ResultJournalPtr catalog;
    std::mutex mutex,reaping;
    std::map<std::string,std::shared_ptr<HdfsResultEntry>> entries;
    WebHdfsReader cleanup;
    Impl(std::string r,std::string s,uint64_t l):root(std::move(r)),session(std::move(s)),limit(l),
        cleanup(environment("LEMO_STORAGE_HDFS_WEB_ENDPOINT"),environment("LEMO_STORAGE_HDFS_AUTHORITY"),environment("LEMO_STORAGE_HDFS_USER")) {}
    void persist(const std::shared_ptr<HdfsResultEntry> &entry,uint32_t ownership) {
        if(journal.empty())return;
        wire::HdfsCandidateRecord record;record.set_version(1);record.set_uri(entry->uri);
        record.set_query_id(entry->query);record.set_bytes(entry->bytes);record.set_ownership(ownership);
        const auto id = fingerprint_bytes(entry->uri).sha256;
        if (catalog) catalog->save(id, record);
        else durable_metadata::write(journal/(id+".pb"),record.SerializeAsString());
    }
    void recover() {
        if(journal.empty())return;
        namespace fs=std::filesystem;fs::create_directories(journal);durable_metadata::sync_directory(journal.parent_path());
        std::map<std::string,std::pair<std::filesystem::path,uint64_t>> archived;
        const auto archives=journal.parent_path()/"retained-results";
        if(fs::exists(archives))for(const auto &file:fs::directory_iterator(archives)) {
            if(file.path().extension()!=".pb")continue;
            wire::ArchivedResultRecord record;
            if(!record.ParseFromString(durable_metadata::read(file.path())))throw std::runtime_error("invalid archived candidate ownership");
            if(record.confirmed())archived.emplace(record.uri(),std::make_pair(file.path(),record.bytes()));
        }
        for(const auto &file:fs::directory_iterator(journal)) {
            if(file.path().extension()!=".pb")continue;
            wire::HdfsCandidateRecord record;
            if(!record.ParseFromString(durable_metadata::read(file.path())) || record.version()!=1 || record.ownership()>2 ||
                record.uri().rfind(root+"/",0)!=0 || file.path().filename()!=fingerprint_bytes(record.uri()).sha256+".pb")
                throw std::runtime_error("invalid recovered HDFS candidate identity");
            validate_hdfs_uri(record.uri());
            auto entry=std::make_shared<HdfsResultEntry>();entry->uri=record.uri();entry->query=record.query_id();
            entry->active=false;entry->bytes=record.bytes();entry->recovered_ownership=record.ownership();
            const auto retained=archived.find(record.uri());
            if(retained!=archived.end()) {
                if(record.ownership()!=2 || record.bytes()!=retained->second.second)throw std::runtime_error("archived candidate receipt differs");
                entry->archived_record=retained->second.first;entry->promoted=true;entry->pinned=true;
            } else {entry->recovered_inflight=true;recovery_pending=true;}
            if(entries.size()>=4096 || entry->bytes>limit-charged)throw std::runtime_error("recovered HDFS candidate capacity exhausted");
            charged+=entry->bytes;entries.emplace(entry->uri,std::move(entry));
        }
        // Append can precede the next sealed receipt. Keep the entire remaining
        // budget reserved until every recovered candidate has been reclaimed;
        // an absent exact byte count is never a refund or a zero-byte claim.
        if(recovery_pending){recovery_reserved=limit-charged;charged=limit;}
    }
    void charge(const std::shared_ptr<HdfsResultEntry> &entry,uint64_t bytes) {
        std::lock_guard<std::mutex> lock(mutex);
        if(stopping)throw Cancelled();
        if(bytes>limit-charged)throw std::runtime_error("HDFS candidate byte capacity exhausted");
        charged+=bytes;entry->bytes+=bytes;
    }
};
namespace {
class HdfsSink final : public BlockSink {
public:
    HdfsSink(std::shared_ptr<HdfsResultEntry> entry,std::function<void(uint64_t)> charge,std::function<void()> check,
        std::function<void()> persist)
        : entry_(std::move(entry)),charge_(std::move(charge)),check_(std::move(check)),persist_(std::move(persist)) {
        check_();
        measure(ready_ns_, [&] { entry_->writer->ready(); });
        persist_();check_();
    }
    ~HdfsSink() override {if(!entry_->sealed)entry_->cancel();entry_->active=false;}
    void append(const void *data,uint64_t bytes) override {
        if(entry_->sealed)throw std::logic_error("HDFS candidate is already sealed");
        if (failed_) throw std::runtime_error("HDFS candidate append failed");
        failed_ = true;
        check_();charge_(bytes);
        measure(append_ns_, [&] { entry_->writer->append(data,bytes); });
        check_();
        failed_ = false;
    }
    std::shared_ptr<const ManagedBuffer> seal() override {
        if(entry_->sealed)throw std::logic_error("HDFS candidate is already sealed");
        if (failed_) throw std::runtime_error("HDFS candidate cannot seal after failure");
        failed_ = true;
        check_();
        uint64_t close_ns = 0;
        measure(close_ns, [&] { entry_->writer->close(); });
        check_();
        auto payload=std::make_shared<HdfsResultBuffer>(entry_);persist_();entry_->sealed=true;
        if (trace_) capture_log([&] {
            LogRecord record("worker", "result_store", "DEBUG", "native_hdfs_result_sealed");
            record.field("query_id", entry_->query).field("bytes", payload->size())
                .field("candidate_id", fingerprint_bytes(entry_->uri).sha256)
                .field("ready_ns", ready_ns_).field("append_ns", append_ns_).field("close_ns", close_ns);
            emit_log(std::clog, std::move(record));
        });
        return payload;
    }
private:
    template<class Action> void measure(uint64_t &elapsed, Action action) {
        if (!trace_) return action();
        const auto start = std::chrono::steady_clock::now();
        action();
        elapsed += std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - start).count();
    }
    const bool trace_ = lemo_query_trace_enabled();
    uint64_t ready_ns_ = 0, append_ns_ = 0;
    std::shared_ptr<HdfsResultEntry> entry_;
    bool failed_ = false;
    std::function<void(uint64_t)> charge_;
    std::function<void()> check_,persist_;
};
}
HdfsResultStore::HdfsResultStore(std::string root,std::string session,uint64_t limit,std::filesystem::path journal)
    : impl_(std::make_shared<Impl>(std::move(root),std::move(session),limit)) {
    if(!native_hdfs_writer_available())throw std::runtime_error("native HDFS result writer is not built");
    impl_->journal=std::move(journal);
    validate_hdfs_uri(impl_->root+"/candidate.parquet");
    const auto slash=impl_->root.find('/',7);
    if(impl_->root.substr(7,slash-7)!=environment("LEMO_STORAGE_HDFS_AUTHORITY"))
        throw std::invalid_argument("HDFS result root differs from configured namespace");
    impl_->recover();
}
void HdfsResultStore::restore_result_journal(ResultJournalPtr catalog) {
    if (!impl_->entries.empty()) throw std::runtime_error("HDFS result recovery already active");
    impl_->catalog = std::move(catalog);
    impl_->recover();
}
HdfsResultStore::~HdfsResultStore() {request_stop();}
std::shared_ptr<BlockSinkFactory> HdfsResultStore::scoped(std::string query,std::string task,uint32_t port,
    std::function<void()> check) {
    struct Factory final : BlockSinkFactory {
        std::shared_ptr<Impl> owner;
        std::string query,task;
        uint32_t port;
        std::function<void()> check;
        std::vector<std::shared_ptr<HdfsResultEntry>> owned;
        std::mutex mutex;
        std::unique_ptr<BlockSink> create(const std::string &hint) override {
            const auto name=std::filesystem::path(hint).filename().string();
            const auto prefix="port-"+std::to_string(port)+"-";
            if(name.rfind(prefix,0)!=0)throw std::invalid_argument("HDFS writer received a non-result output");
            check();
            auto entry=std::make_shared<HdfsResultEntry>();
            entry->query=query;
            entry->uri=owner->root+"/query-"+fingerprint_bytes(query).sha256+"/"+owner->session+"/candidate-"+task+"-"+name;
            validate_hdfs_uri(entry->uri);
            const auto slash=entry->uri.find('/',7);
            const auto rpc=environment("LEMO_STORAGE_HDFS_RPC_ENDPOINT");
            const auto url=rpc.empty()?entry->uri.substr(0,slash):"hdfs://"+rpc;
            const auto path=entry->uri.substr(slash);
            const auto config=environment("HADOOP_CONF_DIR"),user=environment("LEMO_STORAGE_HDFS_USER");
            {
                std::lock_guard<std::mutex> lock(owner->mutex);
                if(owner->stopping)throw Cancelled();
                if(owner->recovery_pending)throw std::runtime_error("recovered HDFS candidates still draining or quarantined");
                if(owner->entries.size()>=4096 || owner->entries.count(entry->uri))throw std::runtime_error("HDFS candidate already exists or capacity exhausted");
                owner->entries.emplace(entry->uri,entry);
            }
            try {
                {std::lock_guard<std::mutex> lock(mutex);owned.push_back(entry);}
                owner->persist(entry,1); // Intent precedes the first CREATE.
                entry->install(std::make_unique<NativeHdfsWriter>(url,config,user,path));
                return std::make_unique<HdfsSink>(entry,[owner=owner,entry](uint64_t bytes){owner->charge(entry,bytes);},check,
                    [owner=owner,entry]{owner->persist(entry,2);});
            }
            catch(...) {
                entry->cancel();entry->active=false;
                if(entry->writer)owner->persist(entry,entry->writer->creation_uncertain()?1:entry->writer->owns_file()?2:0);
                throw;
            }
        }
        void request_stop() override {
            std::lock_guard<std::mutex> lock(mutex);for(const auto &entry:owned)entry->cancel();
        }
    };
    auto result=std::make_shared<Factory>();result->owner=impl_;result->query=std::move(query);result->task=std::move(task);result->port=port;
    result->check=std::move(check);return result;
}
bool HdfsResultStore::is_live_result(const std::string &uri, uint64_t bytes) const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    const auto found = impl_->entries.find(uri);
    if (found == impl_->entries.end()) return false;
    const auto &entry = *found->second;
    // Only this process's successful writer close sets sealed. Recovered
    // archives can be promoted and pinned but still need full verification.
    return entry.sealed && entry.promoted && entry.pinned && !entry.deleted && entry.bytes == bytes;
}
void HdfsResultStore::request_stop() {
    std::lock_guard<std::mutex> lock(impl_->mutex);impl_->stopping=true;
    for(const auto &entry:impl_->entries)entry.second->cancel();
}
void HdfsResultStore::reap() {
    std::unique_lock<std::mutex> reaping(impl_->reaping,std::try_to_lock);if(!reaping)return;
    std::vector<std::shared_ptr<HdfsResultEntry>> restored_archives;
    {std::lock_guard<std::mutex> lock(impl_->mutex);for(const auto &item:impl_->entries)
        if(!item.second->archived_record.empty())restored_archives.push_back(item.second);}
    // ResultStore removes its persistent receipt only after readers drain and
    // remote deletion succeeds. Keep the native candidate charge until then,
    // just as before restart; no duplicate budget is silently refunded.
    for(const auto &entry:restored_archives)
        if(!std::filesystem::exists(entry->archived_record))entry->pinned=false;
    std::vector<std::shared_ptr<HdfsResultEntry>> pending;
    {std::lock_guard<std::mutex> lock(impl_->mutex);for(const auto &item:impl_->entries)if(!item.second->active && !item.second->pinned && (!item.second->writer || item.second->writer->drained()))pending.push_back(item.second);}
    std::exception_ptr failure;
    for(const auto &entry:pending) {
        try {
            if((!entry->writer && entry->recovered_ownership==1) || (entry->writer && entry->writer->creation_uncertain()))throw std::runtime_error("HDFS candidate CREATE outcome remains unknown; ownership and quota retained; uri_sha256=" + fingerprint_bytes(entry->uri).sha256);
            if((entry->writer && entry->writer->owns_file()) || (!entry->writer && entry->recovered_ownership==2))impl_->cleanup.delete_result(entry->uri);
            if (impl_->catalog) impl_->catalog->erase("c-" + fingerprint_bytes(entry->uri).sha256);
            if(!impl_->journal.empty())durable_metadata::erase(impl_->journal/(fingerprint_bytes(entry->uri).sha256+".pb"));
            std::lock_guard<std::mutex> lock(impl_->mutex);
            if(entry->pinned)continue;
            impl_->charged-=entry->bytes;entry->deleted=true;impl_->entries.erase(entry->uri);
        } catch(...) {if(!failure)failure=std::current_exception(); /* Keep owner and charge for retry. */ }
    }
    {std::lock_guard<std::mutex> lock(impl_->mutex);if(impl_->recovery_pending && std::none_of(impl_->entries.begin(),impl_->entries.end(),[](const auto &item){return item.second->recovered_inflight;})) {
        impl_->charged-=impl_->recovery_reserved;impl_->recovery_reserved=0;impl_->recovery_pending=false;
    }}
    if(failure)std::rethrow_exception(failure);
}
bool HdfsResultStore::query_drained(const std::string &query) const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    for(const auto &entry:impl_->entries)if(entry.second->query==query && !entry.second->promoted)return false;
    return true;
}
size_t HdfsResultStore::pending_candidates(bool include_promoted) const {
    std::lock_guard<std::mutex> lock(impl_->mutex);size_t count=0;
    for(const auto &item:impl_->entries)if(include_promoted || !item.second->promoted)++count;
    return count;
}
uint64_t HdfsResultStore::charged_bytes() const {std::lock_guard<std::mutex> lock(impl_->mutex);return impl_->charged;}
}
