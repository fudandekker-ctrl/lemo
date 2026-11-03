#pragma once
#include "cspark/native_planning/fragment.hpp"

namespace cspark {
// Private native boundaries: scalar state columns or lossless envelopes for
// unsupported complex states; supported STRUCTs use native nested columns.
bool native_value_codec_type(const duckdb::LogicalType &type);
// Proven scalar states use their underlying type; HUGEINT/UHUGEINT use UUID
// as a lossless 16-byte I/O carrier (reference/batch copy respectively).
// Supported STRUCTs recursively use native nested columns; others stay enveloped.
duckdb::LogicalType native_boundary_storage_type(const duckdb::LogicalType &type);
inline constexpr const char *native_boundary_metadata_key = "cspark.native_io.v1";
std::string native_boundary_metadata(const std::vector<duckdb::LogicalType> &types);
// Verifies full types (function/arguments included) and build once per file.
class NativeBoundaryDecoder {
public:
    NativeBoundaryDecoder(const std::vector<duckdb::LogicalType> &types,
        const std::vector<uint64_t> &columns, const std::vector<std::string> &file_metadata);
    duckdb::unique_ptr<duckdb::DataChunk> decode(duckdb::DataChunk &input) const;
private:
    std::vector<duckdb::LogicalType> types_;
    bool verified_ = false;
};
std::string native_value_type_identity(const duckdb::LogicalType &type);
// Full serialized type identity; display names omit aggregate function/type parameters.
std::string native_state_type_identity(const duckdb::LogicalType &type);
// Task I/O adapters; never registered as DuckDB computation functions.
duckdb::unique_ptr<duckdb::DataChunk> encode_native_boundary(duckdb::DataChunk &input);
// Envelope-only helper; direct scalar/128-bit/STRUCT columns require verified metadata.
duckdb::unique_ptr<duckdb::DataChunk> decode_native_boundary(duckdb::DataChunk &input,
    const std::vector<duckdb::LogicalType> &types);
bool native_partial_aggregate(duckdb::LogicalOperator &op);
bool native_state_fragment(duckdb::LogicalOperator &op);
}
