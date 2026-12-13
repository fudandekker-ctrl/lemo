#pragma once
#include "lemo/executor/executor.hpp"
#include "lemo/query/query_result.hpp"
#include <duckdb.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/main/config.hpp>
#include <filesystem>
#include <memory>
#include <stdexcept>

namespace lemo::native_preparation_detail {
// PlanningJobExecutor owns the immutable local artifact until its resolver
// returns. This instance grants access to that exact delivered path only;
// it never changes the service-owned planning database or allows a directory.
class ResultReader final {
public:
    explicit ResultReader(const DeliveredQueryResult &result) {
        if(!result.remote_files.empty() || (result.sealed_empty && !result.artifact.empty()) ||
            (!result.sealed_empty && result.artifact.empty()))
            throw std::invalid_argument("preparation requires its actual local delivered result");
        duckdb::DBConfig config;
        if(!result.sealed_empty) {
            path_=std::filesystem::absolute(result.artifact).lexically_normal();
        }
        config.SetOptionByName("enable_external_access",duckdb::Value::BOOLEAN(false));
        config.SetOptionByName("autoload_known_extensions",duckdb::Value::BOOLEAN(false));
        config.SetOptionByName("autoinstall_known_extensions",duckdb::Value::BOOLEAN(false));
        config.SetOptionByName("lock_configuration",duckdb::Value::BOOLEAN(true));
        duckdb::DuckDB database(nullptr,&config);
        // Use DuckDB's initialized default filesystem, just as its internal
        // allowed database paths do. No connection is exposed before sealing
        // this exact path; external access is disabled throughout.
        if(!path_.empty())duckdb::DBConfig::GetConfig(*database.instance).AddAllowedPath(path_.string());
        // ClientContext retains DatabaseInstance after this wrapper is gone.
        // Reading a delivered artifact only needs the locked file-reader connection.
        connection_=std::make_unique<duckdb::Connection>(database);
    }
    duckdb::Connection &connection() {return *connection_;}
    const std::filesystem::path &path() const {return path_;}
    duckdb::unique_ptr<duckdb::QueryResult> read() const {
        if(path_.empty())throw std::logic_error("sealed empty preparation has no result file");
        auto rows=connection_->Query("SELECT * FROM read_parquet("+sql_string(path_.string())+")");
        if(rows->HasError())rows->ThrowError();
        return rows;
    }
private:
    std::unique_ptr<duckdb::Connection> connection_;
    std::filesystem::path path_;
};
} // namespace lemo::native_preparation_detail
