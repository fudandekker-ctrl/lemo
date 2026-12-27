#pragma once
#include "lemo/common/block_sink.hpp"
#include <filesystem>

namespace lemo {
// Worker-owned encoded payload storage with separate memory and disk limits.
// Read handles retain exact content across memory -> disk residency changes.
class ShuffleBlockStore final : public BlockSinkFactory {
public:
    ShuffleBlockStore(std::filesystem::path root,uint64_t memory_bytes,uint64_t disk_bytes);
    ~ShuffleBlockStore();
    ShuffleBlockStore(const ShuffleBlockStore &) = delete;
    ShuffleBlockStore &operator=(const ShuffleBlockStore &) = delete;
    std::unique_ptr<BlockSink> create(const std::string &hint) override;
    // Production spills live under the Attempt's existing cleanup directory;
    // byte budgets and maintenance remain shared across the Worker.
    std::shared_ptr<BlockSinkFactory> scoped(const std::filesystem::path &directory);
    uint64_t memory_used() const;
    uint64_t disk_used() const;
    // Cumulative bytes returned by spill pread, including page alignment.
    uint64_t disk_read_bytes() const;
    // Maintenance never changes output identity or validity.
    void request_spill();
    void wait_idle();
private:
    struct Impl;
    std::shared_ptr<Impl> impl_;
};
} // namespace lemo
