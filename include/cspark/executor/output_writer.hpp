#pragma once
#include "cspark/executor/executor.hpp"
#include <filesystem>
#include <vector>

namespace cspark {
struct WrittenPartition {
    uint64_t rows = 0;
    uint64_t bytes = 0;
};
// Task-local, single-threaded writer. Chunks are borrowed only during append.
// Uses the pinned DuckDB Parquet copy callbacks and DuckDB hash semantics.
// Writes candidate files only; the caller owns publication and failure cleanup.
class ParquetOutputWriter {
public:
    ParquetOutputWriter(DuckDBExecutor &executor, Schema schema,
        std::vector<std::filesystem::path> files, std::optional<size_t> hash_column = {}, bool field_ids = false);
    ~ParquetOutputWriter();
    void append(duckdb_data_chunk chunk);
    std::vector<WrittenPartition> finish();
    void request_stop();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace cspark
