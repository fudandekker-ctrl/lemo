#pragma once
#include "cspark/transport/server.hpp"
#include <duckdb/common/file_system.hpp>
#include <cstdint>
#include <optional>
#include <string>
#include <map>
#include <mutex>
#include <functional>
#include <atomic>
#include "cspark/common/cancellation.hpp"

namespace cspark::worker_detail {
struct ShuffleInputBlock {
    uint64_t bytes=0;
    LocalArtifact local;
    std::shared_ptr<void> memory_lease;
    std::unique_ptr<char[]> memory;
    std::function<void()> check_cancelled;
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
    explicit ShuffleTaskInputs(std::shared_ptr<ShuffleInputStore> store):store(std::move(store)) {}
    ~ShuffleTaskInputs();
    void add(uint32_t input,const std::shared_ptr<ShuffleInputBlock> &block);
    bool contains(uint32_t input) const {return inputs.count(input);}
    const std::string &location(uint32_t input) const {return inputs.at(input).first;}
    void record_failure(uint32_t input,const std::string &message);
    std::optional<std::pair<uint32_t,std::string>> failure() const;
    void request_stop() {stopped_=true;}
    void check_stopped() const {if(stopped_)throw Cancelled();}
    std::shared_ptr<ShuffleInputStore> store;
private:
    std::atomic<bool> stopped_{false};
    mutable std::mutex failure_mutex_;
    std::optional<std::pair<uint32_t,std::string>> failure_;
    std::map<uint32_t,std::pair<std::string,std::shared_ptr<ShuffleInputBlock>>> inputs;
};
duckdb::unique_ptr<duckdb::FileSystem> shuffle_input_file_system(std::shared_ptr<ShuffleInputStore> store);
}
