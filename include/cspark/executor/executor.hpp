#pragma once

#include "cspark/common/cancellation.hpp"
#include "cspark/duckdb/types.hpp"
#include <duckdb.h>

#include <atomic>
#include <functional>
#include <mutex>
#include <memory>
#include <optional>
#include <set>
#include <map>
#include <stdexcept>
#include <string>

namespace duckdb { class FileSystem; class BufferManager; }

namespace cspark {
namespace executor_detail { struct OutputFingerprintRegistry; class NativeQueryState; }
struct DuckDBPlan;

struct ExecutorResources {
    uint64_t threads = 2;
    uint64_t memory_bytes = 256000000; // DuckDB decimal MB, preserving the original 256MB.
    // Unset preserves DuckDB's default; zero disables disk spill. Shared by all connections.
    std::optional<uint64_t> max_temp_bytes = std::nullopt;
    bool process_partial = false;
    void validate() const;
};

enum class DuckDBQueryPhase { Prepare, Pending, Execute, Fetch };

// Preserve the original diagnostic and any engine-provided type. The SQL C API's
// prepare/pending interfaces and non-engine adapter errors may leave type unset.
class DuckDBQueryError : public std::runtime_error {
public:
    DuckDBQueryError(const std::string &message, DuckDBQueryPhase phase,
                     std::optional<duckdb_error_type> type = std::nullopt)
        : std::runtime_error(message), phase_(phase), type_(type) {}
    DuckDBQueryPhase phase() const { return phase_; }
    std::optional<duckdb_error_type> type() const { return type_; }
private:
    DuckDBQueryPhase phase_;
    std::optional<duckdb_error_type> type_;
};

struct QueryStats {
    uint64_t rows = 0;
    uint64_t batches = 0;
};

// Database lifetime is independent of task connections. Global settings belong here.
class DuckDBInstance {
public:
    DuckDBInstance(const std::string &temp_directory, const ExecutorResources &resources);
    ~DuckDBInstance();
    DuckDBInstance(const DuckDBInstance &) = delete;
    DuckDBInstance &operator=(const DuckDBInstance &) = delete;
    ExecutorResources resources() const;
    // Current usage reported by the database-owned Buffer Manager.
    uint64_t memory_used() const;
    // Instance-wide SET. Serializes management updates, never holds a task connection lock.
    void configure(const ExecutorResources &);
private:
    friend class DuckDBExecutor;
    friend class ParquetResultStream;
    friend class S3ResultWriter;
    friend class ParquetOutputWriter;
    duckdb_database database_ = nullptr;
    duckdb::BufferManager *buffer_manager_ = nullptr;
    ExecutorResources resources_;
    // A failed SET/RESET may mutate engine configuration before throwing.
    bool spill_configuration_uncertain_ = false;
    mutable std::mutex configuration_mutex_;
    std::set<std::string> initialized_;
    std::map<std::string, duckdb::FileSystem *> file_systems_;
    std::shared_ptr<executor_detail::OutputFingerprintRegistry> output_fingerprints_;
};

// One active query per executor. request_cancel()/request_stop() may be called concurrently.
class DuckDBExecutor {
    friend class executor_detail::NativeQueryState;
    friend class ParquetOutputWriter;
    friend class S3ResultWriter;
public:
    explicit DuckDBExecutor(const std::string &temp_directory);
    DuckDBExecutor(const std::string &temp_directory, const ExecutorResources &resources);
    explicit DuckDBExecutor(std::shared_ptr<DuckDBInstance> instance);
    ~DuckDBExecutor();
    DuckDBExecutor(const DuckDBExecutor &) = delete;
    DuckDBExecutor &operator=(const DuckDBExecutor &) = delete;

    // The chunk is borrowed and valid only during the callback. Returning false cancels.
    QueryStats query(const std::string &sql,
                     const std::function<bool(duckdb_data_chunk)> &consume = {});
    QueryStats query(const DuckDBPlan &plan,
                     const std::function<bool(duckdb_data_chunk)> &consume = {});
    void request_cancel();
    // Permanently stop this executor, including subsequent statements.
    void request_stop();
    // Task-level checks between statements and before handing off candidate outputs.
    void check_stopped() const;
    // One task-owned handler; must not throw or re-enter this executor. Clearing waits
    // for a concurrent stop callback. Installing after stop invokes it immediately.
    void set_stop_handler(std::function<void()> handler);
    // Callback must not re-enter initialize_shared. Failure remains retryable.
    void initialize_shared(const std::string &key, const std::function<void()> &initialize);
    // Register an instance-owned native filesystem once; return the existing
    // filesystem for the same key. Storage owns its implementation and key.
    duckdb::FileSystem &register_file_system(const std::string &key, std::unique_ptr<duckdb::FileSystem> filesystem);
    void detach_task_database(const std::string &alias);
    const DuckDBInstance *instance() const { return instance_.get(); }
    ExecutorResources resources() const { return instance_->resources(); }
    static std::string version();

private:
    std::mutex stop_mutex_;
    std::function<void()> stop_handler_;
    std::shared_ptr<DuckDBInstance> instance_;
    duckdb_connection connection_ = nullptr;
    std::atomic<bool> cancelled_{false};
    std::shared_ptr<std::atomic<bool>> stopped_ = std::make_shared<std::atomic<bool>>(false);
    std::atomic<bool> active_{false};
};

std::string sql_string(const std::string &value);
void validate_chunk(duckdb_data_chunk chunk, const Schema &schema);
void validate_chunk(duckdb_data_chunk chunk, const DuckDBSchema &schema);

} // namespace cspark
