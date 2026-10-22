#pragma once

#include <duckdb.h>

#include <atomic>
#include <functional>
#include <mutex>
#include <stdexcept>
#include <string>

namespace cspark {

class Cancelled : public std::runtime_error {
public:
    Cancelled() : std::runtime_error("query cancelled") {}
};

struct ExecutorResources {
    uint64_t threads = 2;
    uint64_t memory_bytes = 256000000; // DuckDB decimal MB, preserving the original 256MB.
    void validate() const;
};

struct QueryStats {
    uint64_t rows = 0;
    uint64_t batches = 0;
};

// One active query per executor. request_cancel()/request_stop() may be called concurrently.
class DuckDBExecutor {
public:
    explicit DuckDBExecutor(const std::string &temp_directory);
    DuckDBExecutor(const std::string &temp_directory, const ExecutorResources &resources);
    ~DuckDBExecutor();
    DuckDBExecutor(const DuckDBExecutor &) = delete;
    DuckDBExecutor &operator=(const DuckDBExecutor &) = delete;

    // The chunk is borrowed and valid only during the callback. Returning false cancels.
    QueryStats query(const std::string &sql,
                     const std::function<bool(duckdb_data_chunk)> &consume = {});
    void request_cancel();
    // Permanently stop this executor, including subsequent statements.
    void request_stop();
    // One task-owned handler; must not throw or re-enter this executor. Clearing waits
    // for a concurrent stop callback. Installing after stop invokes it immediately.
    void set_stop_handler(std::function<void()> handler);
    static std::string version();

private:
    std::mutex stop_mutex_;
    std::function<void()> stop_handler_;
    duckdb_database database_ = nullptr;
    duckdb_connection connection_ = nullptr;
    std::atomic<bool> cancelled_{false};
    std::atomic<bool> stopped_{false};
    std::atomic<bool> active_{false};
};

std::string sql_string(const std::string &value);

} // namespace cspark
