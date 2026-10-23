#include "cspark/worker/shuffle_io.hpp"
#include "cspark/transport/client.hpp"
#include <algorithm>

namespace cspark {
void ShuffleReader::fetch(uint32_t input, const RemoteFile &source, const std::filesystem::path &destination,
    const std::function<void()> &check_cancelled) const {
    check_cancelled();
    try {
        try { RpcClient(source.owner,3000).download(source.key,source.bytes,destination); }
        catch (const NetworkError &) {
            check_cancelled();
            if (source.fallback_key.empty()) throw;
            RpcClient(source.fallback,3000).download(source.fallback_key,source.bytes,destination);
        }
    } catch (const NetworkError &error) {
        check_cancelled();
        throw ShuffleFetchFailure(input,error.what());
    }
    // The caller accounts a completed fetch before its next task cancellation
    // fence, preserving the existing completed-logical-bytes metric.
}
ShuffleWriter::ShuffleWriter(DuckDBExecutor &executor, const Schema &schema, TaskOutputPort port,
    const std::filesystem::path &temporary, const std::filesystem::path &committed)
    : port_(port), committed_(committed) {
    if ((port.layout != OutputLayout::Single && port.layout != OutputLayout::Hash) || !port.buckets ||
        port.buckets > 10000 || port.partition >= port.buckets ||
        (port.layout == OutputLayout::Single && port.key_field != 0) ||
        (port.layout == OutputLayout::Hash && port.partition != 0))
        throw std::invalid_argument("shuffle writer: invalid output layout");
    const auto count = port.layout == OutputLayout::Hash ? port.buckets : 1;
    std::optional<size_t> key;
    if (port.layout == OutputLayout::Hash) {
        const auto field = std::find_if(schema.begin(),schema.end(),[&](const auto &f){return f.id == port.key_field;});
        if (field == schema.end()) throw std::invalid_argument("shuffle writer: unknown key field");
        key = static_cast<size_t>(field-schema.begin());
    }
    for (uint32_t bucket = 0; bucket < count; ++bucket) {
        const auto partition = port.layout == OutputLayout::Hash ? bucket : port.partition;
        files_.push_back(temporary / output_file_name(TaskOperation::LocalPlan,port.port,partition));
    }
    writer_ = std::make_unique<ParquetOutputWriter>(executor,schema,files_,key);
}
void ShuffleWriter::append(duckdb_data_chunk chunk) { writer_->append(chunk); }
std::vector<OutputFile> ShuffleWriter::finish() {
    const auto written = writer_->finish();
    std::vector<OutputFile> result;
    for (size_t i = 0; i < written.size(); ++i) {
        const auto partition = port_.layout == OutputLayout::Hash ? static_cast<uint32_t>(i) : port_.partition;
        result.push_back({partition,committed_ / files_[i].filename(),written[i].rows,written[i].bytes,port_.port});
    }
    return result;
}
void ShuffleWriter::request_stop() { writer_->request_stop(); }
} // namespace cspark
