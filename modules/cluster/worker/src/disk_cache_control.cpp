#include "disk_cache_control.hpp"
#include <limits>
#include <stdexcept>

namespace lemo::worker_detail {
DiskCacheControl::DiskCacheControl(std::filesystem::path directory,NetworkServer &transport,uint64_t budget)
    : directory_(std::move(directory)),transport_(transport),budget_(budget) {
    if (!std::filesystem::create_directory(directory_))
        throw std::invalid_argument("cache control requires a new Worker cache directory");
}

bool DiskCacheControl::drain(Cache &cache,Partition &slot) {
    if (slot.ticket) cache.storage->invalidate(*slot.ticket,slot.attempt);
    slot.ticket.reset();
    if (!slot.artifact.empty() && !transport_.erase_artifacts(slot.artifact + "-")) return false;
    slot.lease.reset();
    slot.artifact.clear();
    return !slot.filling;
}

bool DiskCacheControl::drain(Cache &cache) {
    bool done = true;
    for (auto &slot : cache.partitions) {
        slot.revoked = true;
        if (!drain(cache,slot)) done = false;
    }
    return done && cache.storage->retire();
}

CacheControlReply DiskCacheControl::apply(const CacheControlRequest &request,const Registration &registration,
        const Pin &pin,const Expose &expose) {
    if (!request.cache_id) throw std::invalid_argument("cache id must be positive");
    std::unique_lock<std::mutex> lock(mutex_);
    const auto active=registration();
    if (!active || active->first != request.registration ||
        (request.action != CacheControlAction::Register && active->second != request.registration_epoch))
        return {"missing",{}};
    if (registration_epoch_ != active->second) {
        registration_epoch_ = active->second;
        high_id_ = 0;
    }
    const auto key = std::make_pair(registration_epoch_,request.cache_id);
    auto found = caches_.find(key);
    if (request.action == CacheControlAction::Register) {
        if (found != caches_.end()) {
            const auto &cache = found->second;
            if (!cache.retiring &&
                cache.partitions.size() == request.partition_count && cache.bytes == request.bytes)
                return {"registered",{},registration_epoch_};
            return {"missing",{}};
        }
        const auto rejected = request.terminal_rejection ? "rejected" : "missing";
        if (request.cache_id <= high_id_ || !request.partition_count || request.partition_count > 4096 ||
            !request.bytes) return {rejected,{}};
        // A registration may have timed out on another control thread. A
        // refusal for this valid ID must also fence that delayed request.
        if (request.bytes > budget_-reserved_ || caches_.size() >= 64) {
            high_id_ = request.cache_id;
            return {rejected,{}};
        }
        if (next_local_id_ == std::numeric_limits<uint64_t>::max()) throw std::overflow_error("Worker cache identity exhausted");
        Cache cache{nullptr,std::vector<Partition>(request.partition_count),registration_epoch_,request.bytes,++next_local_id_};
        cache.storage = std::make_unique<DiskCachePartitions>(directory_/std::to_string(cache.local_id),
            request.partition_count,request.bytes);
        caches_.emplace(key,std::move(cache));
        reserved_ += request.bytes;
        high_id_ = request.cache_id;
        return {"registered",{},registration_epoch_};
    }
    if (found == caches_.end()) {
        if (request.action == CacheControlAction::Release) {
            if (request.cache_id > high_id_) high_id_ = request.cache_id;
            return {"closed",{}};
        }
        return {"missing",{}};
    }
    auto &cache = found->second;
    if (request.action == CacheControlAction::Release) {
        cache.retiring = true;
        if (!drain(cache)) return {"draining",{}};
        reserved_ -= cache.bytes;
        caches_.erase(found);
        return {"closed",{}};
    }
    if (cache.retiring || request.partition >= cache.partitions.size() || !request.partition_version ||
        request.attempt.query_id.empty()) return {"missing",{}};
    auto &slot = cache.partitions[request.partition];
    if (request.partition_version < slot.version) return {"missing",{}};
    std::unique_ptr<ArtifactLifecycle::CacheSource> source;
    if (request.partition_version > slot.version) {
        if ((slot.filling || slot.ticket || !slot.artifact.empty()) && (!slot.revoked || !drain(cache,slot)))
            return {"draining",{}};
        if (request.action == CacheControlAction::Publish) {
            source = pin();
            if (!source) return {"missing",{}};
        }
        slot.attempt = request.attempt;
        slot.version = request.partition_version;
        slot.output_port = request.output_port;
        slot.output_partition = request.output_partition;
        slot.revoked = false;
    }
    if (!(slot.attempt == request.attempt) || slot.output_port != request.output_port ||
        slot.output_partition != request.output_partition) return {"missing",{}};
    if (request.action == CacheControlAction::Invalidate) {
        slot.revoked = true;
        return {drain(cache,slot)?"closed":"draining",{}};
    }
    if (slot.revoked) return {"missing",{}};
    if (slot.filling) return {"draining",{}};
    if (slot.lease) {
        const auto &receipt = slot.lease->fingerprint();
        if (receipt.bytes != request.bytes || receipt.sha256 != request.sha256) return {"missing",{}};
        return {"published",slot.artifact + "-data"};
    }
    if (request.action != CacheControlAction::Publish) throw std::invalid_argument("unknown cache control action");
    if (!source) source = pin();
    if (!source) return {"missing",{}};
    const auto ticket = cache.storage->ticket(request.partition,request.attempt);
    if (!ticket) return {"missing",{}};
    slot.ticket = ticket;
    slot.filling = true;
    // A pending fill keeps the entry charged and prevents erasure, even if
    // Release or a registration change arrives while the source is copied.
    lock.unlock();
    bool published;
    try {
        published = source->publish(*cache.storage,*ticket);
    } catch (...) {
        lock.lock();
        slot.filling = false;
        throw;
    }
    lock.lock();
    slot.filling = false;
    if (!published || slot.revoked || cache.retiring) return {"missing",{}};
    auto read = cache.storage->read(request.partition);
    if (!read) throw std::logic_error("cache publication lost its own partition");
    slot.artifact = "disk-cache-" + std::to_string(cache.local_id) + "-" + std::to_string(request.partition) +
        "-" + std::to_string(request.partition_version);
    if (!expose({slot.artifact + "-data",read->path(),0,read->fingerprint().bytes,
            {},read->fingerprint().sha256,{},{}})) {
        read.reset();
        slot.revoked = true;
        drain(cache,slot);
        return {"missing",{}};
    }
    slot.lease.emplace(std::move(*read));
    return {"published",slot.artifact + "-data"};
}

void DiskCacheControl::maintain(const Registration &registration) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto active = registration();
    for (auto it = caches_.begin(); it != caches_.end();) {
        auto &cache = it->second;
        if (!active || cache.registration_epoch != active->second) cache.retiring = true;
        if (cache.retiring && drain(cache)) {
            reserved_ -= cache.bytes;
            it = caches_.erase(it);
            continue;
        }
        if (!cache.retiring) for (auto &slot : cache.partitions) if (slot.revoked) drain(cache,slot);
        cache.storage->reap();
        ++it;
    }
}
} // namespace lemo::worker_detail
