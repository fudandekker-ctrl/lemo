#pragma once
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/common/schema.hpp"
#include <duckdb/common/types/data_chunk.hpp>

namespace duckdb { class Connection; }
namespace lemo {
// Private Shuffle storage views of native columns; no per-value serde.
bool native_value_codec_type(const duckdb::LogicalType &type);
// Conservative private keys whose storage hashes preserve native equality.
// Payload-only nested collections do not enter this domain.
bool native_routing_value_type(const duckdb::LogicalType &type);
// Proven scalar states use their underlying type; HUGEINT/UHUGEINT use UUID
// as a lossless 16-byte I/O carrier (reference/batch copy respectively).
// Supported STRUCTs recursively use native nested columns; unsupported layouts throw.
StorageType native_boundary_storage_type(const duckdb::LogicalType &type);
// Native column view used only when binding or exchanging DuckDB vectors.
duckdb::LogicalType native_boundary_vector_type(const duckdb::LogicalType &type);
inline constexpr const char *native_boundary_metadata_key = "lemo.native_io.v1";
std::string native_boundary_metadata(const std::vector<duckdb::LogicalType> &types);
// Reuses wrapper/type descriptors only. Each owned conversion buffer is fresh;
// previously referenced batches keep their original buffers.
class NativeBoundaryEncoder {
public:
    duckdb::DataChunk &encode(duckdb::DataChunk &input);
private:
    bool prepared_=false;
    duckdb::vector<duckdb::LogicalType> native_types_,storage_types_;
    duckdb::DataChunk output_;
};
// Verifies full types (function/arguments included) and build once per file.
class NativeBoundaryDecoder {
public:
    NativeBoundaryDecoder(const std::vector<duckdb::LogicalType> &types,
        const std::vector<uint64_t> &columns, const std::vector<std::string> &file_metadata);
    // Projection shares the already verified identity; no file metadata serde.
    NativeBoundaryDecoder project(const std::vector<uint64_t> &columns) const;
    duckdb::unique_ptr<duckdb::DataChunk> decode(duckdb::DataChunk &input) const;
    void decode_into(duckdb::DataChunk &input,duckdb::DataChunk &output) const;
private:
    std::vector<duckdb::LogicalType> types_,storage_types_;
    bool verified_ = false;
};
NativeBoundaryDecoder verify_native_parquet_boundary(duckdb::Connection &, const std::string &path,
    const std::vector<duckdb::LogicalType> &types, const std::vector<uint64_t> &columns);
std::string native_value_type_identity(const duckdb::LogicalType &type);
// Full serialized type identity; display names omit aggregate function/type parameters.
std::string native_state_type_identity(const duckdb::LogicalType &type);
// Shuffle column adapters; never registered as DuckDB computation functions.
duckdb::unique_ptr<duckdb::DataChunk> encode_native_boundary(duckdb::DataChunk &input);
// Unverified input helper; private columns require verified metadata.
duckdb::unique_ptr<duckdb::DataChunk> decode_native_boundary(duckdb::DataChunk &input,
    const std::vector<duckdb::LogicalType> &types);
bool native_partial_aggregate(duckdb::LogicalOperator &op);
bool native_state_fragment(duckdb::LogicalOperator &op);
}
