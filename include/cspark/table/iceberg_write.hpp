#pragma once
#include "cspark/executor/executor.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/common/schema.hpp"
#include <optional>
#include <vector>

namespace cspark {
// v2 data manifests for an unpartitioned spec. Preserve original sequence and
// snapshot identity when carrying an existing manifest into a new snapshot.
struct IcebergManifest {
    std::string path;
    int64_t length;
    int32_t partition_spec_id;
    int64_t sequence_number;
    int64_t min_sequence_number;
    int64_t added_snapshot_id;
    int32_t added_files;
    int32_t existing_files;
    int32_t deleted_files;
    int64_t added_rows;
    int64_t existing_rows;
    int64_t deleted_rows;
};
// Executor must have pinned Avro loaded. Staging must be a private fresh path;
// reserve destination before publication. Does not commit or validate referenced manifests.
LocalFileReceipt write_iceberg_manifest_list(DuckDBExecutor &executor,
    const std::vector<IcebergManifest> &manifests, int64_t snapshot_id,
    std::optional<int64_t> parent_snapshot_id, int64_t sequence_number,
    const std::filesystem::path &staging, const std::filesystem::path &destination);
struct IcebergDataFile {
    std::string path;
    int64_t rows;
    int64_t bytes;
};
struct IcebergDeletedDataFile {
    IcebergDataFile file;
    int64_t sequence_number;
    int64_t file_sequence_number;
};
// SELECT is an internally generated query fragment. It executes once; staged
// Parquet is checked against the exact schema and required fields before publish.
IcebergDataFile write_iceberg_parquet(DuckDBExecutor &executor, const std::string &select_sql,
    const Schema &schema, const std::filesystem::path &staging, const std::filesystem::path &destination);
// Validate and publish a selected Worker file without re-encoding. Checks actual
// schema/field IDs/required values/row count and the selection's fingerprint.
// Caller reserves destination first and records its receipt before table commit.
// Trusted stable directories required; uncertain publication must be retained.
IcebergDataFile import_iceberg_parquet(DuckDBExecutor &executor, const Schema &schema,
    const std::filesystem::path &source, const std::filesystem::path &destination,
    int64_t expected_rows, const FileFingerprint &expected);
// Validate an already published exact S3 object without a local data copy.
// Caller checks Catalog ownership/receipt first; executor must have S3 configured.
// Two complete checksum GETs surround schema/field-ID/required-value/row checks.
// Assumes immutable keys; does not fence external writers or commit a table.
IcebergDataFile inspect_published_iceberg_parquet(DuckDBExecutor &, const Schema &,
    const std::string &uri, int64_t expected_rows, const FileFingerprint &expected);
// New and optionally deleted Parquet data files under one unpartitioned spec. The
// caller supplies validated descriptors; references are not re-read here.
IcebergManifest write_iceberg_data_manifest(DuckDBExecutor &executor, const Schema &schema,
    int32_t schema_id, int32_t spec_id, int64_t snapshot_id, int64_t sequence_number,
    const std::vector<IcebergDataFile> &files, const std::filesystem::path &staging,
    const std::filesystem::path &destination,
    const std::vector<IcebergDeletedDataFile> &deleted = {});
struct IcebergAppendMetadata {
    std::string table_id;
    std::string previous_metadata_uri;
    int64_t expected_snapshot_id = 0; // Zero denotes an empty table.
    int64_t expected_sequence_number = 0;
    int64_t snapshot_id = 0;
    int64_t timestamp_ms = 0;
    std::string manifest_list_uri;
    int64_t added_files = 0;
    int64_t added_rows = 0;
    bool overwrite = false;
    int64_t deleted_files = 0;
    int64_t deleted_rows = 0;
};
// Pure metadata transformation for v2, one unchanged schema and one unpartitioned
// spec. Preserves historical metadata and unrelated fields. Caller validates files,
// publishes the returned JSON immutably and performs Catalog revision CAS.
std::string build_iceberg_append_metadata(DuckDBExecutor &executor,
    const std::string &previous_json, const IcebergAppendMetadata &request);
} // namespace cspark
