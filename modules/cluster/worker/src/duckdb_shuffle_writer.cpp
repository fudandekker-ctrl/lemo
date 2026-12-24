#include "lemo/worker/duckdb_shuffle_writer.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/native_planning/range.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include <duckdb/common/vector/flat_vector.hpp>
#include <algorithm>
#include <stdexcept>

namespace lemo {
struct DuckDBShuffleWriter::RangeBatch {
    duckdb::DataChunk routed;
    NativeBoundaryEncoder encoder;
};
DuckDBShuffleWriter::~DuckDBShuffleWriter()=default;
DuckDBShuffleWriter::DuckDBShuffleWriter(DuckDBExecutor &executor, const StorageSchema &schema, TaskOutputPort port,
    const std::filesystem::path &temporary, const std::filesystem::path &committed, bool field_ids, PartitionWriteMode mode, bool consolidated, bool sparse, std::shared_ptr<BlockSinkFactory> output_store)
    : port_(port), committed_(committed) {
    if ((port.layout != OutputLayout::Single && !partitioned_output(port.layout)) || !port.buckets ||
        port.buckets > 10000 || port.partition >= port.buckets ||
        (port.layout == OutputLayout::Single && !port.key_fields.empty()) ||
        (port.layout == OutputLayout::Hash && port.key_fields.empty()) ||
        (port.layout == OutputLayout::Range && port.key_fields.size()!=1) ||
        (port.layout == OutputLayout::RoundRobin && (!port.key_fields.empty() || port.buckets < 2)) ||
        (partitioned_output(port.layout) && port.partition != 0))
        throw std::invalid_argument("shuffle writer: invalid output layout");
    const auto count = partitioned_output(port.layout) ? port.buckets : 1;
    std::vector<size_t> keys;
    if (partitioned_output(port.layout)) {
        for (auto id : port.hash_fields()) {
            const auto field = std::find_if(schema.begin(),schema.end(),[&](const auto &f){return f.id == id;});
            if (field == schema.end()) throw std::invalid_argument("shuffle writer: unknown key field");
            const auto key = static_cast<size_t>(field-schema.begin());
            keys.push_back(key);
        }
    }
    for (uint32_t bucket = 0; bucket < count; ++bucket) {
        const auto partition = partitioned_output(port.layout) ? bucket : port.partition;
        files_.push_back(temporary / output_file_name(port.port,partition));
    }
    writer_ = std::make_unique<ParquetOutputWriter>(executor,schema,files_,std::nullopt,field_ids,port.layout==OutputLayout::Range || port.layout==OutputLayout::RoundRobin,mode,std::move(keys),
        !output_store && consolidated && partitioned_output(port.layout) && count>1 ?
            std::optional<std::filesystem::path>(temporary/("port-"+std::to_string(port.port)+".data")):std::nullopt,sparse && partitioned_output(port.layout) && count>1,std::move(output_store),!field_ids && partitioned_output(port.layout));
}
void DuckDBShuffleWriter::set_file_metadata(const std::map<std::string, std::string> &metadata) { writer_->set_file_metadata(metadata); }
void DuckDBShuffleWriter::append(duckdb_data_chunk chunk) { writer_->append(chunk); }
void DuckDBShuffleWriter::append_round_robin(duckdb_data_chunk handle, uint32_t &next_bucket) {
    if (port_.layout != OutputLayout::RoundRobin || next_bucket >= port_.buckets)
        throw std::invalid_argument("invalid RoundRobin writer domain");
    const auto &input = *reinterpret_cast<const duckdb::DataChunk *>(handle);
    duckdb::Vector partitions(duckdb::LogicalType::BIGINT, input.size());
    duckdb::FlatVector::SetSize(partitions, input.size());
    auto *values = duckdb::FlatVector::GetDataMutable<int64_t>(partitions);
    for (duckdb::idx_t row = 0; row < input.size(); ++row) {
        values[row] = next_bucket;
        next_bucket = (next_bucket + 1) % port_.buckets;
    }
    writer_->append_partitioned(handle, partitions);
}
void DuckDBShuffleWriter::append_range(duckdb_data_chunk handle,const NativeRangeContract &range) {
    auto &input=*reinterpret_cast<duckdb::DataChunk *>(handle);
    const auto width=range.bucket_column;
    if(range.role!=NativeRangeRole::Route || port_.layout!=OutputLayout::Range ||
        range.buckets!=port_.buckets || (range.sampled?range.keys.empty():range.keys.size()!=1) || input.ColumnCount()!=width+2 ||
        range.keys[0].column_index>=width)
        throw std::invalid_argument("shuffle writer: invalid Range batch contract");
    if(!range_batch_) {
        range_batch_=std::make_unique<RangeBatch>();
        duckdb::vector<duckdb::LogicalType> types;
        for(size_t i=0;i<width;++i)types.push_back(input.data[i].GetType());
        types.push_back(duckdb::LogicalType::BIGINT);
        range_batch_->routed.InitializeEmpty(types);
    }
    auto &routed=range_batch_->routed;
    for(auto &column:routed.data){duckdb::Vector empty(column.GetType(),nullptr);column.ReferenceAndSetType(empty);}
    routed.SetChildCardinality(input.size());
    for(size_t i=0;i<width;++i) {
        if(!routed.data[i].GetType().EqualsIncludingCollation(input.data[i].GetType()))
            throw std::invalid_argument("Range batch type changed");
        routed.data[i].Reference(input.data[i]);
    }
    duckdb::Vector buckets(duckdb::LogicalType::BIGINT,input.size());
    duckdb::FlatVector::SetSize(buckets,input.size());
    routed.data[width].Reference(buckets);
    const auto &key=range.keys[0];
    if(range.sampled)route_native_sampled_range_batch(input,width,range.buckets,routed.data[width]);
    else route_native_range_batch(input,key.column_index,width,range.buckets,key.descending,key.nulls_first,routed.data[width]);
    if (std::any_of(routed.data.begin(),routed.data.end(),[](const auto &value) { return native_value_codec_type(value.GetType()); })) {
        auto &storage=range_batch_->encoder.encode(routed);
        writer_->append(reinterpret_cast<duckdb_data_chunk>(&storage));
    } else writer_->append(reinterpret_cast<duckdb_data_chunk>(&routed));
}
void DuckDBShuffleWriter::append_range_map(duckdb_data_chunk handle,const NativeRangeMapSpec &map) {
    auto &input=*reinterpret_cast<duckdb::DataChunk *>(handle);
    if(input.ColumnCount()<2 || port_.layout!=OutputLayout::Range || port_.buckets!=map.buckets)
        throw std::invalid_argument("shuffle writer: invalid fixed Range map batch");
    const auto width=input.ColumnCount()-1;
    if(!range_batch_) {
        range_batch_=std::make_unique<RangeBatch>();
        auto types=input.GetTypes();types.pop_back();range_batch_->routed.InitializeEmpty(types);
    }
    auto &routed=range_batch_->routed;
    if(routed.ColumnCount()!=width)throw std::invalid_argument("Range map storage width changed");
    for(size_t i=0;i<width;++i) {
        if(!routed.data[i].GetType().EqualsIncludingCollation(input.data[i].GetType()))
            throw std::invalid_argument("Range map storage type changed");
        routed.data[i].Reference(input.data[i]);
    }
    routed.SetChildCardinality(input.size());
    duckdb::Vector partitions(duckdb::LogicalType::BIGINT,input.size());
    duckdb::FlatVector::SetSize(partitions,input.size());
    route_native_range_map_batch(input,width,map,partitions);
    if(std::any_of(routed.data.begin(),routed.data.end(),[](const auto &value){return native_value_codec_type(value.GetType());})) {
        auto &storage=range_batch_->encoder.encode(routed);
        writer_->append_partitioned(reinterpret_cast<duckdb_data_chunk>(&storage),partitions);
    } else writer_->append_partitioned(reinterpret_cast<duckdb_data_chunk>(&routed),partitions);
}
std::vector<OutputFile> DuckDBShuffleWriter::finish(std::vector<std::string> *hashes,std::vector<MaterializedShuffleBlock> *blocks) {
    const auto written = writer_->finish();
    std::vector<OutputFile> result;
    for (size_t i = 0; i < written.size(); ++i) {
        const auto partition = partitioned_output(port_.layout) ? static_cast<uint32_t>(i) : port_.partition;
        if (hashes) hashes->push_back(written[i].sha256);
        if (blocks) blocks->push_back({written[i].buffer || written[i].file.empty()?std::filesystem::path{}:committed_/written[i].file.filename(),written[i].offset,written[i].bytes,written[i].segmented,written[i].sha256,written[i].segments,written[i].buffer});
        result.push_back({partition,committed_ / files_[i].filename(),written[i].rows,written[i].bytes,port_.port});
    }
    return result;
}
void DuckDBShuffleWriter::request_stop() { writer_->request_stop(); }
} // namespace lemo
