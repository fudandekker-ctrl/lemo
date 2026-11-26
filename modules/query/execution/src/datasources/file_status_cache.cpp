// Spark 4.0.1 FileStatusCache.scala. Apache License 2.0.
#include "lemo/execution/datasources/file_status_cache.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <chrono>
#include <limits>
#include <list>
#include <mutex>
namespace lemo::execution::datasources {
// Guava's weighted/expire-after-write cache translated to native metadata.
// Weight uses the actual C++ owned metadata footprint instead of JVM heap
// SizeEstimator; source 32-byte scaling and Int.MaxValue cap are retained.
class FileStatusCacheStorage final {
    using Key = std::pair<uint64_t,std::string>;
    struct Entry { std::vector<FileStatusWithMetadata> files; int64_t weight; std::chrono::steady_clock::time_point written; std::list<Key>::iterator lru,written_order; };
public:
    FileStatusCacheStorage(int64_t bytes,int64_t ttl) : max_weight_(bytes / 32),ttl_(ttl) {}
    uint64_t client() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (next_client_ == std::numeric_limits<uint64_t>::max()) throw std::overflow_error("file status cache client space exhausted");
        return ++next_client_;
    }
    std::optional<std::vector<FileStatusWithMetadata>> get(uint64_t client,const std::string &path) {
        std::lock_guard<std::mutex> lock(mutex_); expire();
        auto found = entries_.find({client,path}); if (found == entries_.end()) return {};
        lru_.splice(lru_.end(),lru_,found->second.lru); return found->second.files;
    }
    void put(uint64_t client,const std::string &path,const std::vector<FileStatusWithMetadata> &files) {
        std::vector<FileStatusWithMetadata> owned; owned.reserve(files.size());
        uint64_t bytes = sizeof(Key) + path.size() + sizeof(Entry);
        for (const auto &file : files) {
            owned.push_back(catalyst::NativeQualification<FileStatusWithMetadata>::prepare(file));
            bytes += sizeof(FileStatusWithMetadata) + file.path.size();
            for (const auto &metadata : file.metadata) bytes += sizeof(metadata) + metadata.first.size() + metadata.second.ToString().size();
        }
        const auto weight = static_cast<int64_t>(std::min<uint64_t>(bytes / 32,std::numeric_limits<int32_t>::max()));
        std::lock_guard<std::mutex> lock(mutex_); expire(); const Key key{client,path};
        auto found = entries_.find(key); if (found != entries_.end()) erase(found);
        if (weight > max_weight_) return; // source immediate size eviction
        while (!lru_.empty() && weight_ > max_weight_ - weight) erase(entries_.find(lru_.front()));
        lru_.push_back(key); writes_.push_back(key);
        entries_.emplace(key,Entry{std::move(owned),weight,std::chrono::steady_clock::now(),std::prev(lru_.end()),std::prev(writes_.end())}); weight_ += weight;
    }
    void invalidate(uint64_t client) {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto it = entries_.begin(); it != entries_.end();) { auto current = it++; if (current->first.first == client) erase(current); }
    }
private:
    using Entries = std::map<Key,Entry>;
    void erase(Entries::iterator it) { weight_ -= it->second.weight; lru_.erase(it->second.lru); writes_.erase(it->second.written_order); entries_.erase(it); }
    void expire() {
        if (ttl_ <= 0) return;
        const auto now = std::chrono::steady_clock::now();
        while (!writes_.empty()) {
            auto first = entries_.find(writes_.front());
            if (std::chrono::duration_cast<std::chrono::seconds>(now-first->second.written).count() < ttl_) break;
            erase(first);
        }
    }
    std::mutex mutex_;
    Entries entries_;
    std::list<Key> lru_,writes_;
    int64_t max_weight_,ttl_,weight_ = 0;
    uint64_t next_client_ = 0;
};
NativeFileStatusCacheClient::NativeFileStatusCacheClient(std::shared_ptr<FileStatusCacheStorage> storage,uint64_t client)
    : storage_(std::move(storage)),client_(client) {}
std::optional<std::vector<FileStatusWithMetadata>> NativeFileStatusCacheClient::get(const std::string &path) const {
    return storage_ ? storage_->get(client_,path) : std::nullopt;
}
void NativeFileStatusCacheClient::put(const std::string &path,const std::vector<FileStatusWithMetadata> &files) const { if (storage_) storage_->put(client_,path,files); }
void NativeFileStatusCacheClient::invalidate_all() const { if (storage_) storage_->invalidate(client_); }
NativeFileStatusCacheService NativeFileStatusCacheService::create(int64_t bytes,int64_t ttl) {
    if (bytes <= 0) throw std::invalid_argument("enabled file status cache requires positive quota");
    return NativeFileStatusCacheService(std::make_shared<FileStatusCacheStorage>(bytes,ttl));
}
NativeFileStatusCacheClient NativeFileStatusCacheService::create_for_new_client() const { return NativeFileStatusCacheClient(storage_,storage_->client()); }
NativeFileStatusCacheClient FileStatusCacheService::new_client(int64_t bytes,int64_t ttl) const {
    if (!backing_) backing_.emplace(catalyst::qualify_native(NativeFileStatusCacheService::create(bytes,ttl)));
    return backing_->get().create_for_new_client();
}
FileStatusCache::GCArgs FileStatusCache::prepare(PlanningOwnerAccess &,NativeFileStatusCacheClient client) { return {catalyst::qualify_native(std::move(client))}; }
FileStatusCache::Ptr FileStatusCache::noop(PlanningOwnerAccess &access) { return catalyst::NodeFactory<FileStatusCache>::make(access,NativeFileStatusCacheClient{}); }
FileStatusCache::Ptr FileStatusCache::get_or_create(PlanningOwnerAccess &access,QueryExecutionSession::Ptr session,FileStatusCacheService::Ptr service) {
    if (!session) throw std::invalid_argument("file status cache requires Session");
    auto conf = session->sql_conf();
    if (!conf->manage_filesource_partitions() || conf->filesource_partition_file_cache_size() <= 0) return noop(access);
    if (!service) throw std::logic_error("application shared file status cache service unavailable");
    return catalyst::NodeFactory<FileStatusCache>::make(access,service->new_client(conf->filesource_partition_file_cache_size(),conf->metadata_cache_ttl()));
}
}
