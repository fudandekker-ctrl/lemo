#pragma once
#include "cspark/executor/output_writer.hpp"
#include "cspark/protocol/remote_task.hpp"

namespace cspark {
class ShuffleFetchFailure : public std::runtime_error {
public:
    ShuffleFetchFailure(uint32_t index, const std::string &message) : std::runtime_error(message), input(index) {}
    uint32_t input;
};
// The existing file backend: primary then mirror, full immutable files. The same
// adapter serves downloaded Source inputs; URI/empty bindings bypass it.
class ShuffleReader {
public:
    void fetch(uint32_t input, const RemoteFile &source, const std::filesystem::path &destination,
        const std::function<void()> &check_cancelled) const;
};
// One output port of one Attempt. Single includes broadcast/gather/local output;
// Hash uses the exact declared key/bucket layout. No selection or publication.
class ShuffleWriter {
public:
    ShuffleWriter(DuckDBExecutor &executor, const Schema &schema, TaskOutputPort port,
        const std::filesystem::path &temporary, const std::filesystem::path &committed);
    void append(duckdb_data_chunk chunk);
    std::vector<OutputFile> finish();
    void request_stop();
private:
    TaskOutputPort port_;
    std::filesystem::path committed_;
    std::vector<std::filesystem::path> files_;
    std::unique_ptr<ParquetOutputWriter> writer_;
};
} // namespace cspark
