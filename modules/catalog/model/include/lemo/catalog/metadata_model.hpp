#pragma once
#include "lemo/common/table_types.hpp"
#include "lemo/catalog/metadata_seal_limits.hpp"
#include <filesystem>
#include <iosfwd>
#include <map>
#include <optional>
#include <stdexcept>
namespace lemo {
enum class MetadataErrorCode { Validation = 1, Conflict = 2, NotFound = 3, IO = 4, Unknown = 5, Unsupported = 6, PermissionDenied = 7 };
class MetadataError : public std::runtime_error {
  public:
    MetadataErrorCode code;
    MetadataError(MetadataErrorCode value, const std::string &message)
        : std::runtime_error(message), code(value) {}
};
struct MetadataIntegerEquality { uint32_t field_id; int64_t value; };
struct MetadataTable {
    std::string catalog = "local", ns = "default", name;
};
// External identities are scoped by the mount's 16-byte hex ID. This
// distinguishes stateless reads, but never substitutes for a full ID match.
inline bool is_external_table_id(const std::string &id) {
    return id.size() > 33 && id[32] == ':' && id.find_first_not_of("0123456789abcdef") == 32;
}
using MetadataProperties = std::map<std::string, std::string>;
enum class IcebergRowWriteCommand { Delete = 1, Update = 2, Merge = 3 };
enum class IcebergRowWriteMode { CopyOnWrite, MergeOnRead };
enum class IcebergRowWriteIsolation { Serializable, Snapshot };
struct IcebergRowWriteSettings {
    IcebergRowWriteMode mode;
    IcebergRowWriteIsolation isolation;
};
// Use the properties of the immutable snapshot metadata selected for writing.
IcebergRowWriteSettings iceberg_row_write_settings(IcebergRowWriteCommand, const MetadataProperties &);
enum class MetadataViewPropertyUpdate { Merge, Replace, RefreshDefinition };
struct MetadataViewDefinition {
    std::string sql, dialect;
    std::optional<std::string> default_catalog;
    std::vector<std::string> default_namespace;
    LogicalSchema schema;
    MetadataProperties properties;
    MetadataViewPropertyUpdate property_update = MetadataViewPropertyUpdate::Merge;
};
struct MetadataViewHead {
    std::string view_id, metadata;
};
struct MetadataViewCurrentVersion {
    int32_t version_id = 0;
    int64_t timestamp_ms = 0;
    LogicalSchema schema;
    MetadataProperties properties;
    std::optional<std::string> default_catalog;
    std::vector<std::string> default_namespace;
    struct SqlRepresentation { std::string dialect, sql; };
    std::vector<SqlRepresentation> representations;
};
struct MetadataViewSnapshot {
    MetadataViewHead head;
    std::string document;
    std::optional<MetadataViewCurrentVersion> current;
};
struct MetadataCatalog {
    std::string id, name, type, warehouse;
    int64_t configuration_version = 1;
    bool managed = true;
};
struct MetadataNamespace {
    std::string catalog, name;
    MetadataProperties properties;
};
struct MetadataTableInfo {
    MetadataTable table;
    std::string table_id, format, ownership, metadata, location;
    int64_t revision = 0, snapshot = 0;
    int32_t schema_id = 0;
    LogicalSchema schema;
    StorageSchema storage_schema = {};
};
// V2 descriptions are additive. V1 encodings and transaction requests stay unchanged.
struct MetadataPartitionField {
    int32_t source_id = 0, field_id = 0;
    std::string name, transform; // Canonical source transform, including parameters (bucket[32]).
};
struct MetadataPartitionSpec {
    int32_t spec_id = 0;
    std::vector<MetadataPartitionField> fields;
};
struct MetadataLayout {
    int32_t default_spec_id = 0;
    std::vector<MetadataPartitionSpec> specs;
};
using MetadataCapabilities = std::vector<std::string>;
struct MetadataCatalogDescription {
    MetadataCatalog catalog;
    std::string kind; // internal; existing local catalogs remain independently managed.
    MetadataCapabilities capabilities;
};
struct MetadataTableDescription {
    MetadataTableInfo table;
    std::string source_identity; // Native identity, scoped by Catalog; never inferred from a name.
    std::string definition_version; // Immutable metadata URI for the internal Iceberg provider.
    MetadataLayout layout;
    MetadataCapabilities capabilities;
};
void metadata_catalog_description(std::ostream &, const MetadataCatalogDescription &);
MetadataCatalogDescription metadata_catalog_description(std::istream &);
void metadata_table_description(std::ostream &, const MetadataTableDescription &);
MetadataTableDescription metadata_table_description(std::istream &);
// Case-sensitive ASCII identifiers; no SQL quoting or multi-level namespaces.
MetadataTable resolve_metadata_table(const std::string &, const std::string &catalog = "local",
                                     const std::string &ns = "default");
void metadata_properties(std::ostream &, const MetadataProperties &);
MetadataProperties metadata_properties(std::istream &);
void metadata_catalog(std::ostream &, const MetadataCatalog &);
MetadataCatalog metadata_catalog(std::istream &);
void metadata_namespace(std::ostream &, const MetadataNamespace &);
MetadataNamespace metadata_namespace(std::istream &);
void metadata_table_info(std::ostream &, const MetadataTableInfo &);
MetadataTableInfo metadata_table_info(std::istream &);
// Optional planning metrics for exactly the returned file occurrences.
struct MetadataColumnSummary {
    uint32_t field_id;
    std::optional<uint64_t> null_count = {};
    std::optional<int64_t> minimum = {}, maximum = {};
};
inline constexpr size_t max_manifest_columns = 64;
struct MetadataRead {
    MetadataTable table;
    std::string transaction_id, table_id, metadata;
    int64_t snapshot = 0, revision = 0;
    int32_t schema_id = 0;
    LogicalSchema schema;
    std::vector<std::string> files;
    std::optional<uint64_t> deleted_rows;
    std::string pinned_iceberg_uuid = {};
    StorageSchema storage_schema = {}; // Actual versioned native Schema before logical annotations.
    // Only for an enumerated read. Counts file occurrences before residual predicates.
    std::optional<uint64_t> selected_file_rows = {};
    // Empty when unavailable, otherwise one manifest size per file occurrence.
    std::vector<uint64_t> file_bytes = {};
    // Acquisition-time hint for planning only. False includes unknown.
    bool whole_table_ndv_absent = false;
    std::vector<MetadataColumnSummary> manifest_columns = {};
};
namespace metadata {
// Per attempt, at most one full column. The caller supplies observed demand.
struct NdvPolicy {
    bool enabled = false;
    uint64_t max_rows = 0;
    uint64_t max_files = 0;
    std::vector<uint32_t> key_fields;
    std::vector<uint32_t> other_fields;
};
enum class NdvReason {
    Disabled = 1, Cancelled = 2, InvalidInput = 3, Empty = 4, RowBudget = 5, FileBudget = 6,
    NoEligibleField = 7, Cached = 8, UnusableCache = 9, Collect = 10
};
struct NdvDecision {
    NdvReason reason;
    uint32_t field_id = 0;
};
struct NdvSample {
    uint64_t rows, non_null, estimate;
    std::string hll_p10 = {};
};
} // namespace metadata
struct MetadataDataRewriteCheck {
    MetadataTable table;
    std::string table_id;
    std::string metadata;
};
struct MetadataPositionDeleteFile {
    // The list is verified against the Parquet positions during Seal.
    std::vector<std::string> referenced_data_files;
};
struct MetadataFile {
    std::string query;
    uint32_t stage = 0, task = 0, attempt = 0;
    std::string path;
    uint64_t rows = 0, bytes = 0;
    std::string sha256;
    std::optional<uint64_t> matched_rows;
    std::optional<MetadataPositionDeleteFile> position_delete = {};
};
// Iceberg binary single-value encoding; absence denotes the NULL partition.
// The fixed write Schema and partition specification determine the value type.
// Identity uses the source field type; day uses DATE.
struct MetadataPartitionValues {
    uint32_t source_id = 0;
    std::vector<std::optional<std::string>> values;
};
struct MetadataRowDelta {
    IcebergRowWriteCommand command;
    int64_t base_snapshot = 0; // Zero means the fixed table has no snapshot.
};
struct MetadataWrite {
    MetadataTable table;
    std::string operation, query, table_id, base_metadata;
    bool overwrite = false;
    int32_t schema_id = 0;
    LogicalSchema schema;
    std::optional<int64_t> overwrite_partition = {}; // Legacy single-value envelope.
    std::optional<std::vector<int64_t>> overwrite_partitions = {};
    bool pg_receipt = false;
    std::optional<MetadataIntegerEquality> cow_delete;
    bool cow_update = false;
    std::vector<std::string> rewrite_files = {};
    std::optional<int64_t> rewrite_partition = {};
    std::optional<MetadataPartitionValues> overwrite_values = {};
    std::optional<MetadataRowDelta> row_delta = {};
    bool is_partition_overwrite() const { return overwrite_partition || overwrite_partitions || overwrite_values; }
};
inline constexpr size_t metadata_overwrite_partition_limit = 10000;
void validate_metadata_row_delta(const MetadataWrite &);
void normalize_position_delete_references(MetadataPositionDeleteFile &);
void normalize_overwrite_partitions(std::vector<int64_t> &);
void normalize_overwrite_values(MetadataPartitionValues &);
void metadata_schema(std::ostream &, const LogicalSchema &);
LogicalSchema metadata_schema(std::istream &);
void metadata_table(std::ostream &, const MetadataTable &);
MetadataTable metadata_table(std::istream &);
void metadata_write(std::ostream &, const MetadataWrite &);
MetadataWrite metadata_write(std::istream &);
void metadata_files(std::ostream &, const std::vector<MetadataFile> &);
std::string encode_metadata_seal_selection(const std::vector<MetadataFile> &);
std::vector<MetadataFile> metadata_files(std::istream &);
void metadata_read(std::ostream &, const MetadataRead &);
MetadataRead metadata_read(std::istream &);
// Trusted cluster protocol v1; each mutating call has an immutable operation ID.
inline constexpr uint64_t metadata_rewrite_byte_limit = 64ULL * 1024 * 1024;
inline constexpr size_t metadata_rewrite_file_limit = 32;
struct MetadataRewriteOperation {
    std::string state, conflict, table_id, metadata;
    uint64_t rows = 0;
    int64_t revision = 0;
};
struct MetadataRewriteCandidate {
    std::string path;
    uint64_t bytes = 0, rows = 0;
};
struct MetadataRewritePreview {
    MetadataRead base;
    std::optional<int64_t> partition;
    std::vector<MetadataRewriteCandidate> files;
};
void metadata_rewrite_preview(std::ostream &, const MetadataRewritePreview &);
MetadataRewritePreview metadata_rewrite_preview(std::istream &);
struct MetadataExpirationPreview { std::string metadata; std::vector<int64_t> expired_snapshots; };
struct MetadataMaintenance { std::string state, metadata, error; };
struct MetadataAddColumn {
    MetadataTable table; std::string operation, table_id, metadata;
    int32_t schema_id=0; std::string name; LogicalType type;
};
struct MetadataDropResult { std::string operation, table_id, metadata, mode, state, error; };
} // namespace lemo
