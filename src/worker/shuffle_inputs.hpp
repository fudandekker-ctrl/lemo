#pragma once
#include "cspark/worker/scan_preparation.hpp"
#include "cspark/protocol/remote_task.hpp"
#include "cspark/transport/server.hpp"
#include <cstdint>
#include <optional>
#include <string>
#include <map>
#include <set>
#include <mutex>
#include <functional>
#include <atomic>
#include <vector>
#include <stdexcept>
#include "cspark/common/cancellation.hpp"

namespace cspark {class ShuffleReadBudget;struct ShuffleReadRequest;}
namespace cspark::worker_detail {
class ShuffleStagingError : public std::runtime_error {public:using std::runtime_error::runtime_error;};
// A Task-private bounded disk cache. Logical handles may outlive cache entries;
// every physical read pins its selected verified block only for that read.
class ShuffleReadWindow {
public:
    ShuffleReadWindow(std::vector<ShuffleReadRequest> requests,ShuffleReadBudget &budget,
        uint64_t capacity,CancellationContext check_cancelled,size_t descriptor_limit=64);
    ~ShuffleReadWindow();
    void wait(uint32_t input);
    void read(uint32_t input,void *buffer,int64_t bytes,uint64_t offset);
    void finish();
    uint64_t resident_bytes() const;
    uint64_t descriptor_opens() const;
private:
    struct Impl;std::unique_ptr<Impl> impl_;
};

struct ShuffleInputBlock {
    // Copies are logical routes to the same verified physical payload.
    std::shared_ptr<const void> physical_identity=std::make_shared<const char>(0);
    uint64_t bytes=0;
    uint64_t payload_offset=0;
    LocalArtifact local;
    std::shared_ptr<void> memory_lease;
    std::shared_ptr<char[]> memory;
    CancellationContext check_cancelled;
    std::function<void(void *,int64_t,uint64_t)> read_at; // Window-backed logical handle; no persistent physical FD.
    std::function<void()> await_ready; // Complete selected-block validation before opening.
    std::function<void(const std::string &)> read_failed;
};
// One per Worker. Payload reservations cover in-flight and resident buffers;
// registrations are weak so routing never extends an input's lifetime.
class ShuffleInputStore {
public:
    ShuffleInputStore(uint64_t capacity,std::string identity);
    std::shared_ptr<ShuffleInputBlock> allocate(uint64_t bytes);
    std::string register_block(const std::shared_ptr<ShuffleInputBlock> &block);
    void erase(const std::string &path);
    std::shared_ptr<ShuffleInputBlock> find(const std::string &path);
    uint64_t used() const;
    const std::string &prefix() const {return prefix_;}
private:
    struct Budget {mutable std::mutex mutex;uint64_t capacity=0,used=0;};
    std::shared_ptr<Budget> budget_;
    std::string prefix_;
    std::mutex mutex_;
    uint64_t next_=0;
    std::map<std::string,std::weak_ptr<ShuffleInputBlock>> blocks_;
};
class ShuffleTaskInputs {
public:
    std::vector<PreparedScanKeyDomain> scan_keys;
    std::set<uint32_t> native_files;
    explicit ShuffleTaskInputs(std::shared_ptr<ShuffleInputStore> store):store(std::move(store)) {}
    ~ShuffleTaskInputs();
    void add(uint32_t input,const std::shared_ptr<ShuffleInputBlock> &block);
    void register_parquet_parts(uint32_t input, const std::vector<uint64_t> &parts);
    const std::vector<std::pair<std::string,std::shared_ptr<ShuffleInputBlock>>> *parquet_parts(uint32_t input) const {
        const auto found=parts_.find(input);return found==parts_.end()?nullptr:&found->second;
    }
    const std::shared_ptr<ShuffleInputBlock> &block(uint32_t input) const {return inputs.at(input).second;}
    bool contains(uint32_t input) const {return inputs.count(input);}
    const std::string &location(uint32_t input) const {return inputs.at(input).first;}
    void collection(uint32_t input,std::vector<uint32_t> blocks) { collections_.emplace(input,std::move(blocks)); }
    const std::vector<uint32_t> *collection(uint32_t input) const {
        const auto found=collections_.find(input);return found==collections_.end()?nullptr:&found->second;
    }
    void record_failure(uint32_t input,const std::string &message, std::optional<ShuffleBlockIdentity> identity = {});
    std::optional<ShuffleBlockIdentity> shuffle_failure() const;
    std::optional<std::pair<uint32_t,std::string>> failure() const;
    void request_stop() {stopped_=true;}
    void check_stopped() const {if(stopped_)throw Cancelled();}
    std::shared_ptr<ShuffleInputStore> store;
private:
    std::atomic<bool> stopped_{false};
    mutable std::mutex failure_mutex_;
    std::optional<std::pair<uint32_t,std::string>> failure_;
    std::optional<ShuffleBlockIdentity> shuffle_failure_;
    std::map<uint32_t,std::pair<std::string,std::shared_ptr<ShuffleInputBlock>>> inputs;
    std::map<uint32_t,std::vector<uint32_t>> collections_;
    std::map<uint32_t,std::vector<std::pair<std::string,std::shared_ptr<ShuffleInputBlock>>>> parts_;
};
}
