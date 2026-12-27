#pragma once
#include "lemo/common/block_sink.hpp"
#include <filesystem>
#include <functional>
#include <vector>

namespace lemo {
struct ResultJournal;
class HdfsResultEntry;
// An immutable HDFS candidate. Copies pin the remote object until consumers,
// ordinary Attempt artifacts and result leases have all drained.
class HdfsResultBuffer final : public ManagedBuffer {
public:
    explicit HdfsResultBuffer(std::shared_ptr<HdfsResultEntry>);
    ~HdfsResultBuffer() override;
    uint64_t size() const override;
    void read(uint64_t, void *, uint64_t) const override;
    const std::shared_ptr<HdfsResultEntry> &entry() const { return entry_; }
private:
    std::shared_ptr<HdfsResultEntry> entry_;
};
std::string hdfs_result_uri(const HdfsResultEntry &);
void promote_hdfs_result(HdfsResultEntry &);
bool hdfs_result_deleted(const HdfsResultEntry &);

// Owns candidate creation, bounded byte charges and background deletion retry.
// Reaping is called by the existing Worker maintenance thread, outside its lock.
class HdfsResultStore {
public:
    HdfsResultStore(std::string root, std::string session, uint64_t limit = 8ULL*1024*1024*1024, std::filesystem::path journal = {});
    ~HdfsResultStore();
    std::shared_ptr<BlockSinkFactory> scoped(std::string query, std::string task, uint32_t port,
        std::function<void()> check);
    void restore_result_journal(std::shared_ptr<ResultJournal>);
    void reap();
    void request_stop();
    bool is_live_result(const std::string &uri, uint64_t bytes) const;
    uint64_t charged_bytes() const;
    size_t pending_candidates(bool include_promoted = true) const;
    bool query_drained(const std::string &) const;
private:
    struct Impl;
    std::shared_ptr<Impl> impl_;
};
}
