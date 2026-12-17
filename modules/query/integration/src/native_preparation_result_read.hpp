#pragma once
#include "lemo/common/cancellation.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/query/query_result.hpp"
#include <duckdb.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/main/config.hpp>
#include <atomic>
#include <exception>
#include <filesystem>
#include <memory>
#include <mutex>
#include <stdexcept>

namespace lemo::native_preparation_detail {
// One idle instance per application. Concurrent readers take exclusive
// ownership and never wait for another query to finish reading its file.
class ResultReaderPool final {
    friend class ResultReader;
    using Database = std::unique_ptr<duckdb::DuckDB>;
    std::mutex mutex_;
    Database idle_;

    Database acquire() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (idle_) return std::move(idle_);
        }
        duckdb::DBConfig config;
        config.SetOptionByName("enable_external_access", duckdb::Value::BOOLEAN(false));
        config.SetOptionByName("autoload_known_extensions", duckdb::Value::BOOLEAN(false));
        config.SetOptionByName("autoinstall_known_extensions", duckdb::Value::BOOLEAN(false));
        config.SetOptionByName("enable_external_file_cache", duckdb::Value::BOOLEAN(false));
        config.SetOptionByName("lock_configuration", duckdb::Value::BOOLEAN(true));
        StartupTrace timing("master", "preparation_reader.database");
        return std::make_unique<duckdb::DuckDB>(nullptr, &config);
    }
    void put(Database database) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!idle_) idle_ = std::move(database);
    }
};

// PlanningJobExecutor retains the immutable local artifact. This lease owns
// its only file permission, distinct from the planning runtime's database.
class ResultReader final {
public:
    ResultReader(ResultReaderPool &pool, const DeliveredQueryResult &result,
                 const CancellationContext &cancellation = {}) : pool_(pool) {
        if (!result.remote_files.empty() || result.sealed_empty != result.artifact.empty())
            throw std::invalid_argument("preparation requires its actual local delivered result");
        if (!result.sealed_empty)
            path_ = std::filesystem::absolute(result.artifact).lexically_normal();
        {
            StartupTrace timing("master", "preparation_reader.acquire");
            database_ = pool_.acquire();
        }
        if (!path_.empty())
            duckdb::DBConfig::GetConfig(*database_->instance).AddAllowedPath(path_.string());
        {
            StartupTrace timing("master", "preparation_reader.connect");
            connection_ = std::make_unique<duckdb::Connection>(*database_);
        }
        subscription_ = cancellation.subscribe([this] {
            interrupted_ = true;
            connection_->Interrupt();
        });
        check_interrupt();
    }
    ~ResultReader() noexcept {
        StartupTrace timing("master", "preparation_reader.close");
        // Subscription destruction drains a racing interrupt before close.
        subscription_.reset();
        duckdb::weak_ptr<duckdb::ClientContext> context(connection_->context);
        connection_.reset();
        try {
            auto &config = duckdb::DBConfig::GetConfig(*database_->instance);
            if (!path_.empty() && !config.RemoveAllowedPath(path_.string())) return;
            if (!context.expired() || interrupted_ || failed_ || std::uncaught_exceptions() ||
                !config.GetAllowedPaths().empty() || !config.GetAllowedDirectories().empty()) return;
            pool_.put(std::move(database_));
        } catch (...) {
            // Cleanup cannot replace the original error. Never reissue this instance.
        }
    }
    duckdb::Connection &connection() { return *connection_; }
    const std::filesystem::path &path() const { return path_; }
    duckdb::unique_ptr<duckdb::QueryResult> read() {
        if (path_.empty()) throw std::logic_error("sealed empty preparation has no result file");
        check_interrupt();
        StartupTrace timing("master", "preparation_reader.parquet_query");
        try {
            auto rows = connection_->Query("SELECT * FROM read_parquet(" + sql_string(path_.string()) + ")");
            check_interrupt();
            if (rows->HasError()) rows->ThrowError();
            return rows;
        } catch (...) {
            failed_ = true;
            throw;
        }
    }
private:
    void check_interrupt() const {
        if (interrupted_) throw Cancelled();
    }
    ResultReaderPool &pool_;
    std::filesystem::path path_;
    std::unique_ptr<duckdb::DuckDB> database_;
    std::unique_ptr<duckdb::Connection> connection_;
    bool failed_ = false;
    std::atomic<bool> interrupted_{false};
    std::shared_ptr<void> subscription_;
};
} // namespace lemo::native_preparation_detail
