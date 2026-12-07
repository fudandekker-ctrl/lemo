#pragma once
#include "artifact_lifecycle.hpp"
#include "lemo/protocol/cache_control.hpp"
#include <functional>
#include <map>
#include <vector>

namespace lemo::worker_detail {
// Serializes control updates independently of the Worker task-state lock.
// The ordinary artifact callback pins a completed attempt only for the copy.
class DiskCacheControl {
public:
    using Pin = std::function<std::unique_ptr<ArtifactLifecycle::CacheSource>()>;
    DiskCacheControl(std::filesystem::path directory, NetworkServer &, uint64_t budget);
    using Registration = std::function<std::optional<std::pair<std::string,uint64_t>>()>;
    using Expose = std::function<bool(const ArtifactPublication &)>;
    CacheControlReply apply(const CacheControlRequest &, const Registration &, const Pin &, const Expose &);
    void maintain(const Registration &);
private:
    struct Partition {
        uint64_t version = 0;
        bool revoked = false, filling = false;
        TaskIdentity attempt;
        uint32_t output_port = 0, output_partition = 0;
        std::optional<DiskCachePartitions::Ticket> ticket;
        std::optional<DiskCachePartitions::ReadLease> lease;
        std::string artifact;
    };
    struct Cache {
        std::unique_ptr<DiskCachePartitions> storage;
        std::vector<Partition> partitions;
        uint64_t registration_epoch;
        uint64_t bytes, local_id;
        bool retiring = false;
    };

    bool drain(Cache &, Partition &);
    bool drain(Cache &);
    const std::filesystem::path directory_;
    NetworkServer &transport_;
    const uint64_t budget_;
    uint64_t reserved_ = 0, high_id_ = 0, next_local_id_ = 0;
    uint64_t registration_epoch_ = 0;
    std::map<std::pair<uint64_t,uint64_t>,Cache> caches_;
    std::mutex mutex_;
};
} // namespace lemo::worker_detail
