#pragma once
#include "lemo/common/file_segments.hpp"
#include "lemo/common/result_batch.hpp"
#include "lemo/common/block_sink.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/common/partition_rows.hpp"
#include <filesystem>
#include <vector>
#include <map>
namespace duckdb { class Vector; }

namespace lemo {
struct WrittenPartition {
    uint64_t rows = 0;
    uint64_t bytes = 0;
    std::string sha256;
    std::filesystem::path file;
    uint64_t offset = 0;
    bool segmented = false;
    FileSegmentList segments;
    std::shared_ptr<const ManagedBuffer> buffer;
};
// Task-local, single-threaded writer. Chunks are borrowed only during append.
// Uses pinned DuckDB Parquet callbacks and Hash or validated direct Range buckets.
// Writes candidate files only; the caller owns publication and failure cleanup.
class ParquetOutputWriter {
public:
    ParquetOutputWriter(DuckDBExecutor &executor, StorageSchema schema,
        std::vector<std::filesystem::path> files, std::optional<size_t> hash_column = {}, bool field_ids = false,
        bool direct_buckets = false, PartitionWriteMode mode = PartitionWriteMode::Immediate,
        std::vector<size_t> hash_columns = {},
        std::optional<std::filesystem::path> container = {}, bool omit_empty = false,
        std::shared_ptr<BlockSinkFactory> output_store = {}, bool shuffle_output = false,
        std::vector<size_t> exact_partition_statistics_columns = {});
    ~ParquetOutputWriter();
    // Set once before any rows/files are written, including empty partitions.
    void set_file_metadata(const std::map<std::string, std::string> &metadata);
    // Encode top-level NOT NULL fields as required Parquet fields. Call before
    // any output is opened; batches still obey the declared schema contract.
    void encode_required_fields();
    void append(duckdb_data_chunk chunk);
    // Explicit client-side final result export only.
    void append_result(const ResultBatch &batch);
    // Shuffle-owned routing IDs are a sidecar vector, not a stored business
    // column. Consumes borrowed native batches synchronously, as append does.
    void append_partitioned(duckdb_data_chunk chunk, duckdb::Vector &partitions);
    std::vector<WrittenPartition> finish();
    void request_stop();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace lemo
