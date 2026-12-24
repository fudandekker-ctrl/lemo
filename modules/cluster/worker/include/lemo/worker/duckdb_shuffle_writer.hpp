#pragma once
#include "lemo/executor/output_writer.hpp"
#include "lemo/protocol/task.hpp"

namespace lemo {
struct MaterializedShuffleBlock;
// Worker adapter: bridges the engine-neutral Task output contract and the
// DuckDB batch/Parquet implementation. Not a Shuffle core interface.
// One output port of one Attempt. Single includes broadcast/gather/local output;
// Hash uses the exact declared key/bucket layout. No selection or publication.
class DuckDBShuffleWriter {
public:
    DuckDBShuffleWriter(DuckDBExecutor &executor, const StorageSchema &schema, TaskOutputPort port,
        const std::filesystem::path &temporary, const std::filesystem::path &committed, bool field_ids = false,
        PartitionWriteMode mode = PartitionWriteMode::Immediate, bool consolidated = false, bool sparse = false, std::shared_ptr<BlockSinkFactory> output_store = {});
    ~DuckDBShuffleWriter();
    void set_file_metadata(const std::map<std::string, std::string> &metadata);
    void append(duckdb_data_chunk chunk);
    void append_round_robin(duckdb_data_chunk chunk, uint32_t &next_bucket);
    void append_range(duckdb_data_chunk chunk, const NativeRangeContract &range);
    void append_range_map(duckdb_data_chunk chunk, const NativeRangeMapSpec &range);
    std::vector<OutputFile> finish(std::vector<std::string> *hashes = nullptr, std::vector<MaterializedShuffleBlock> *blocks = nullptr);
    void request_stop();
private:
    struct RangeBatch;
    std::unique_ptr<RangeBatch> range_batch_;
    TaskOutputPort port_;
    std::filesystem::path committed_;
    std::vector<std::filesystem::path> files_;
    std::unique_ptr<ParquetOutputWriter> writer_;
};
} // namespace lemo
