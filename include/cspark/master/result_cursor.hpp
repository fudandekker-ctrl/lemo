#pragma once
#include "cspark/executor/result_stream.hpp"
#include "cspark/protocol/result_batch.hpp"
#include <mutex>
#include <vector>

namespace cspark {
// One consuming cursor per immutable result. Last response is retained for a
// lost-response retry; a later sequence acknowledges and replaces it.
class ResultCursor {
public:
    ResultCursor(std::shared_ptr<DuckDBInstance> instance, std::string file, ResultDescriptor descriptor);
    ResultCursor(std::shared_ptr<DuckDBInstance> instance, std::vector<std::string> files, ResultDescriptor descriptor);
    const ResultDescriptor &descriptor() const { return descriptor_; }
    std::string fetch(uint64_t sequence);
    void close();
    bool closed() const { return closed_.load(); }
private:
    std::shared_ptr<DuckDBInstance> instance_;
    std::vector<std::string> files_;
    size_t file_index_ = 0;
    ResultDescriptor descriptor_;
    std::mutex mutex_;
    std::shared_ptr<ParquetResultStream> stream_;
    std::optional<ResultRow> pending_;
    std::string last_, failure_;
    uint64_t next_ = 0;
    bool ended_ = false;
    std::atomic<bool> stopping_{false}, closed_{false};
};
} // namespace cspark
