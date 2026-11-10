#include "cspark/worker/hdfs_results.hpp"
#include "cspark/storage/hdfs_writer.hpp"
#include "cspark/storage/hdfs.hpp"
#include "cspark/storage/uri.hpp"
#include "cspark/common/fingerprint.hpp"
#include "cspark/common/cancellation.hpp"
#include <atomic>
#include <cstdlib>
#include <mutex>
#include <map>
#include <stdexcept>

namespace cspark {
namespace {
std::string environment(const char *name) {const auto value=std::getenv(name);return value?value:"";}
}
class HdfsResultEntry {
public:
    std::string uri,query;
    std::atomic<uint64_t> bytes{0};
    std::atomic<bool> pinned{false},active{true},deleted{false},sealed{false},promoted{false};
    std::unique_ptr<NativeHdfsWriter> writer;
    std::mutex io;
    bool stop_requested=false;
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
    uint64_t limit,charged=0;
    bool stopping=false;
    std::mutex mutex,reaping;
    std::map<std::string,std::shared_ptr<HdfsResultEntry>> entries;
    WebHdfsReader cleanup;
    Impl(std::string r,std::string s,uint64_t l):root(std::move(r)),session(std::move(s)),limit(l),
        cleanup(environment("CSPARK_HDFS_ENDPOINT"),environment("CSPARK_HDFS_AUTHORITY"),environment("CSPARK_HDFS_USER")) {}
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
    HdfsSink(std::shared_ptr<HdfsResultEntry> entry,std::function<void(uint64_t)> charge,std::function<void()> check)
        : entry_(std::move(entry)),charge_(std::move(charge)),check_(std::move(check)) {
        check_();entry_->writer->ready();check_();
    }
    ~HdfsSink() override {if(!entry_->sealed)entry_->cancel();entry_->active=false;}
    void append(const void *data,uint64_t bytes) override {
        if(entry_->sealed)throw std::logic_error("HDFS candidate is already sealed");
        check_();charge_(bytes);
        entry_->writer->append(data,bytes);check_();
    }
    std::shared_ptr<const ManagedBuffer> seal() override {
        if(entry_->sealed)throw std::logic_error("HDFS candidate is already sealed");
        check_();entry_->writer->close();check_();
        auto payload=std::make_shared<HdfsResultBuffer>(entry_);entry_->sealed=true;return payload;
    }
private:
    std::shared_ptr<HdfsResultEntry> entry_;
    std::function<void(uint64_t)> charge_;
    std::function<void()> check_;
};
}
HdfsResultStore::HdfsResultStore(std::string root,std::string session,uint64_t limit)
    : impl_(std::make_shared<Impl>(std::move(root),std::move(session),limit)) {
    if(!native_hdfs_writer_available())throw std::runtime_error("native HDFS result writer is not built");
    validate_hdfs_uri(impl_->root+"/candidate.parquet");
    const auto slash=impl_->root.find('/',7);
    if(impl_->root.substr(7,slash-7)!=environment("CSPARK_HDFS_AUTHORITY"))
        throw std::invalid_argument("HDFS result root differs from configured namespace");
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
            entry->uri=owner->root+"/"+owner->session+"/candidate-"+task+"-"+name;
            validate_hdfs_uri(entry->uri);
            const auto slash=entry->uri.find('/',7);
            const auto rpc=environment("CSPARK_HDFS_RPC_ENDPOINT");
            const auto url=rpc.empty()?entry->uri.substr(0,slash):"hdfs://"+rpc;
            const auto path=entry->uri.substr(slash);
            const auto config=environment("HADOOP_CONF_DIR"),user=environment("CSPARK_HDFS_USER");
            {
                std::lock_guard<std::mutex> lock(owner->mutex);
                if(owner->stopping)throw Cancelled();
                if(owner->entries.size()>=4096 || owner->entries.count(entry->uri))throw std::runtime_error("HDFS candidate already exists or capacity exhausted");
                owner->entries.emplace(entry->uri,entry);
            }
            try {
                {std::lock_guard<std::mutex> lock(mutex);owned.push_back(entry);}
                entry->install(std::make_unique<NativeHdfsWriter>(url,config,user,path));
                return std::make_unique<HdfsSink>(entry,[owner=owner,entry](uint64_t bytes){owner->charge(entry,bytes);},check);
            }
            catch(...) {entry->cancel();entry->active=false;throw;}
        }
        void request_stop() override {
            std::lock_guard<std::mutex> lock(mutex);for(const auto &entry:owned)entry->cancel();
        }
    };
    auto result=std::make_shared<Factory>();result->owner=impl_;result->query=std::move(query);result->task=std::move(task);result->port=port;
    result->check=std::move(check);return result;
}
void HdfsResultStore::request_stop() {
    std::lock_guard<std::mutex> lock(impl_->mutex);impl_->stopping=true;
    for(const auto &entry:impl_->entries)entry.second->cancel();
}
void HdfsResultStore::reap() {
    std::unique_lock<std::mutex> reaping(impl_->reaping,std::try_to_lock);if(!reaping)return;
    std::vector<std::shared_ptr<HdfsResultEntry>> pending;
    {std::lock_guard<std::mutex> lock(impl_->mutex);for(const auto &item:impl_->entries)if(!item.second->active && !item.second->pinned && (!item.second->writer || item.second->writer->drained()))pending.push_back(item.second);}
    std::exception_ptr failure;
    for(const auto &entry:pending) {
        try {
            if(entry->writer && entry->writer->creation_uncertain())throw std::runtime_error("HDFS candidate CREATE outcome remains unknown; ownership and quota retained");
            if(entry->writer && entry->writer->owns_file())impl_->cleanup.delete_result(entry->uri);
            std::lock_guard<std::mutex> lock(impl_->mutex);
            if(entry->pinned)continue;
            impl_->charged-=entry->bytes;entry->deleted=true;impl_->entries.erase(entry->uri);
        } catch(...) {if(!failure)failure=std::current_exception(); /* Keep owner and charge for retry. */ }
    }
    if(failure)std::rethrow_exception(failure);
}
bool HdfsResultStore::query_drained(const std::string &query) const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    for(const auto &entry:impl_->entries)if(entry.second->query==query && !entry.second->promoted)return false;
    return true;
}
size_t HdfsResultStore::pending_candidates() const {std::lock_guard<std::mutex> lock(impl_->mutex);return impl_->entries.size();}
uint64_t HdfsResultStore::charged_bytes() const {std::lock_guard<std::mutex> lock(impl_->mutex);return impl_->charged;}
}
