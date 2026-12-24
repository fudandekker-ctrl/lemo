#pragma once
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/protocol/native_fragment.hpp"
#include "lemo/protocol/task.hpp"

namespace lemo {
NativeFragmentSource native_source_definition(const NativeTaskSource &source);
// Intermediate fragment fields use fresh, positional IDs and names; nullable is conservative.
StorageSchema native_intermediate_schema(const duckdb::vector<duckdb::LogicalType> &types);
NativeTaskFragment native_task_fragment(const NativeFragment &fragment,
    std::vector<NativeTaskSource> sources, StorageSchema output_schema);
// Compiler finalization: all capability revisions precede the one protocol
// validation that publishes this immutable computation. No unchecked value escapes.
std::shared_ptr<const TaskComputationBase> finalize_native_task_fragment(const NativeFragment &fragment,
    std::vector<NativeTaskSource> sources, StorageSchema output_schema);
NativeLogicalPlan restore_native_task_plan(duckdb::Connection &connection, const NativeTaskFragment &fragment);
class NativeBoundaryDecoder;
// Task-local preparation counters and immutable physical-file facts. No bound
// plan, scan state or failure is shared between logical inputs.
struct NativeFilePreparation {
    struct File {
        duckdb::vector<duckdb::Identifier> names;
        duckdb::vector<duckdb::LogicalType> types;
        std::vector<int32_t> field_ids;
        std::optional<std::string> metadata;
        std::vector<duckdb::LogicalType> decoder_types;
        std::shared_ptr<const NativeBoundaryDecoder> decoder;
    };
    uint64_t binds=0, schema_reads=0, metadata_reads=0, metadata_queries=0;
    std::map<std::shared_ptr<const void>,File,std::owner_less<std::shared_ptr<const void>>> files;
};
struct NativeFileInput {
    uint32_t port = 0;
    std::vector<std::string> locations;
    bool empty = false;
    std::vector<std::optional<ParquetReadRange>> ranges = {}; // Empty means whole files.
    uint32_t native_port = 0; // Task-local external input identity; never serialized.
    std::shared_ptr<NativeFilePreparation> preparation = {};
    std::vector<std::shared_ptr<const void>> physical_files = {}; // Verified immutable blocks only.
    struct KeyDomain {
        uint32_t target_column = 0, key_column = 0;
        StorageSchema schema;
        std::vector<std::string> locations;
        bool empty = false;
    };
    std::vector<KeyDomain> key_domains;
    StorageSchema parquet_read_schema; // Explicit Iceberg IDs, independent of intermediate field identities.
    std::map<std::string, std::string> native_catalogs;
};
struct NativeTaskOutputSink {
    std::function<void(duckdb::DataChunk &)> append;
};
using NativeTaskOutputFactory = std::function<NativeTaskOutputSink(uint32_t,
    const duckdb::vector<duckdb::LogicalType> &)>;
// Direct RDD execution selects one partition of an already checked, single
// source-recipe Region. This local selection is never serialized or inferred
// from the enclosing TaskContext by the Worker protocol.
struct NativeRegionRecipeSelection {
    uint32_t computation_identity, partition, partitions;
};
NativeRegionRecipeSelection qualify_native_region_recipe(const TaskComputationBase &,
    uint32_t partitions, uint32_t partition);
// Checked computations and staged inputs; never reparse user SQL or resolve latest sources.
duckdb::unique_ptr<duckdb::LogicalOperator> restore_native_task(duckdb::Connection &connection,
    const NativeTaskFragment &fragment, const std::vector<NativeFileInput> &inputs,
    const NativeTaskOutputFactory &outputs = {}, std::shared_ptr<const TaskComputationBase> computation = {},
    std::optional<uint32_t> collection_partition = {}, std::optional<uint32_t> range_partition = {},
    std::optional<uint32_t> input_partition = {},
    std::optional<NativeRegionRecipeSelection> region_recipe = {}, std::optional<uint32_t> sample_partition = {});
} // namespace lemo
