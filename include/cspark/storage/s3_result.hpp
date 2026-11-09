#pragma once
#include "cspark/storage/s3_write.hpp"
namespace cspark {
class DuckDBExecutor;
// Upload an already selected immutable Parquet file without re-encoding it.
// DuckDB/httpfs owns byte I/O and upload lifecycle; ResultStore retains ownership
// and quota until publication/cleanup is confirmed. Executor is private to this call.
S3FileReceipt publish_s3_result(DuckDBExecutor &executor, const std::filesystem::path &source,
    const std::string &uri, const FileFingerprint &expected, const std::atomic<bool> &stop, bool &dispatched);
}
