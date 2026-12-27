#include "lemo/common/wire_namespace.hpp"
#pragma once
#include "lemo/executor/result_stream.hpp"
#include "lemo/protocol/result_batch.hpp"
#include "lemo/common/cancellation.hpp"
#include <mutex>
#include <functional>
#include <vector>

namespace lemo {
// One consuming cursor per immutable result. Last response is retained for a
// lost-response retry; a later sequence acknowledges and replaces it.
class ResultCursor {
public:
    using AcquireFile = std::function<std::string(size_t, const std::function<void()> &)>;
    using ReleaseFile = std::function<void(size_t)>;
    ResultCursor(std::shared_ptr<DuckDBInstance> instance, std::string file, ResultDescriptor descriptor);
    ResultCursor(std::shared_ptr<DuckDBInstance> instance, std::vector<std::string> files, ResultDescriptor descriptor,
        AcquireFile acquire = {}, ReleaseFile release = {}, std::function<void()> cancel = {});
    using FetchBatch = std::function<std::shared_ptr<const wire::ResultBatch>(uint64_t, const CancellationContext &)>;
    ResultCursor(ResultDescriptor descriptor, FetchBatch fetch, std::function<void()> close,
        std::function<void()> cancel = {});
    ~ResultCursor();
    const ResultDescriptor &descriptor() const { return descriptor_; }
    // Async transport shares the immutable typed batch with replay state.
    std::shared_ptr<const wire::ResultBatch> fetch_batch_shared(uint64_t sequence);
    void close();
    bool closed() const { return closed_.load(); }
private:
    std::shared_ptr<DuckDBInstance> instance_;
    std::vector<std::string> files_;
    size_t file_index_ = 0;
    std::optional<size_t> active_file_;
    AcquireFile acquire_;
    ReleaseFile release_;
    void release_file();
    FetchBatch fetch_;
    std::function<void()> close_;
    std::function<void()> cancel_;
    ResultDescriptor descriptor_;
    std::mutex mutex_;
    std::shared_ptr<ParquetResultStream> stream_;
    std::unique_ptr<wire::ResultRow> pending_;
    size_t pending_bytes_ = 0;
    std::string fragment_row_;
    size_t fragment_offset_ = 0;
    std::shared_ptr<const wire::ResultBatch> last_;
    std::string failure_;
    std::string failure_state_;
    uint64_t next_ = 0;
    bool ended_ = false;
    std::atomic<bool> stopping_{false}, closed_{false};
    CancellationSource cancellation_;
};
} // namespace lemo
