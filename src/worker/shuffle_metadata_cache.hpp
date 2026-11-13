#pragma once
#include "cspark/worker/client.hpp"
#include <list>
#include <mutex>
#include <sstream>

namespace cspark::worker_detail {
// Derived, bounded Worker cache. A key includes the immutable selection token
// and the complete requested slice; entries are never output-selection facts.
class ShuffleMetadataCache {
public:
    explicit ShuffleMetadataCache(size_t capacity = 1024*1024) : capacity_(capacity) {}
    std::shared_ptr<const ShuffleMetadataPage> get(const ShuffleMetadataRequest &request,
        const std::function<void()> &check) {
        check();
        std::ostringstream key;
        const auto &read = request.read;
        key << read.tracker.str() << ' ' << request.query << ' ' << read.snapshot << ' '
            << read.stage << ' ' << read.port << ' ' << read.exchange << ' '
            << read.map_begin << ' ' << read.map_end << ' ' << read.bucket_begin << ' ' << read.bucket_end
            << ' ' << request.offset << ' ' << request.count;
        const auto identity = key.str();
        {
            std::lock_guard<std::mutex> guard(mutex_);
            const auto found = entries_.find(identity);
            if (found != entries_.end()) {
                order_.splice(order_.begin(),order_,found->second.position);
                return found->second.page;
            }
        }
        // Never hold the cache lock across RPC/backpressure or cancellation.
        auto page = std::make_shared<const ShuffleMetadataPage>(
            NetworkClient(read.tracker,1000).shuffle_metadata(request,check));
        size_t bytes = identity.size()+sizeof(Entry);
        for (const auto &block : page->blocks)
            bytes += sizeof(ShuffleBlockMetadata)+block.identity.producer.query_id.size()+block.identity.incarnation.size()+
                block.identity.snapshot.size()+block.file.owner.host.size()+block.file.key.size()+block.file.fallback.host.size()+
                block.file.fallback_key.size()+block.sha256.size()+block.file.parquet_parts.size()*sizeof(uint64_t);
        check();
        if (bytes > capacity_) return page;
        std::lock_guard<std::mutex> guard(mutex_);
        if (const auto found = entries_.find(identity); found != entries_.end()) return found->second.page;
        while (bytes > capacity_-used_ && !order_.empty()) {
            const auto found = entries_.find(order_.back());
            used_ -= found->second.bytes; entries_.erase(found); order_.pop_back();
        }
        order_.push_front(identity);
        try { entries_.emplace(identity,Entry{page,bytes,order_.begin()}); }
        catch (...) { order_.pop_front(); throw; }
        used_ += bytes;
        return page;
    }
private:
    struct Entry {
        std::shared_ptr<const ShuffleMetadataPage> page;
        size_t bytes;
        std::list<std::string>::iterator position;
    };
    const size_t capacity_;
    size_t used_ = 0;
    std::mutex mutex_;
    std::list<std::string> order_;
    std::map<std::string,Entry> entries_;
};
} // namespace cspark::worker_detail
