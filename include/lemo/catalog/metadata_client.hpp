#pragma once
#include "lemo/common/schema.hpp"
#include "lemo/transport/client.hpp"
#include "lemo/catalog/metadata_seal_limits.hpp"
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
using MetadataProperties = std::map<std::string, std::string>;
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
    Schema schema;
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
struct MetadataRead {
    MetadataTable table;
    std::string transaction_id, table_id, metadata;
    int64_t snapshot = 0, revision = 0;
    int32_t schema_id = 0;
    Schema schema;
    std::vector<std::string> files;
    std::optional<uint64_t> deleted_rows;
    std::string pinned_iceberg_uuid = {};
};
struct MetadataFile {
    std::string query;
    uint32_t stage = 0, task = 0, attempt = 0;
    std::string path;
    uint64_t rows = 0, bytes = 0;
    std::string sha256;
    std::optional<uint64_t> matched_rows;
};
// Iceberg binary single-value encoding; absence denotes the NULL partition.
// The fixed write Schema and source_id provide the logical type.
struct MetadataPartitionValues {
    uint32_t source_id = 0;
    std::vector<std::optional<std::string>> values;
};
struct MetadataWrite {
    MetadataTable table;
    std::string operation, query, table_id, base_metadata;
    bool overwrite = false;
    int32_t schema_id = 0;
    Schema schema;
    std::optional<int64_t> overwrite_partition = {}; // Legacy single-value envelope.
    std::optional<std::vector<int64_t>> overwrite_partitions = {};
    bool pg_receipt = false;
    std::optional<MetadataIntegerEquality> cow_delete;
    bool cow_update = false;
    std::vector<std::string> rewrite_files = {};
    std::optional<int64_t> rewrite_partition = {};
    std::optional<MetadataPartitionValues> overwrite_values = {};
    bool is_partition_overwrite() const { return overwrite_partition || overwrite_partitions || overwrite_values; }
};
inline constexpr size_t metadata_overwrite_partition_limit = 10000;
void normalize_overwrite_partitions(std::vector<int64_t> &);
void normalize_overwrite_values(MetadataPartitionValues &);
void metadata_schema(std::ostream &, const Schema &);
Schema metadata_schema(std::istream &);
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
    int32_t schema_id=0; std::string name; DataType type;
};
struct MetadataDropResult { std::string operation, table_id, metadata, mode, state, error; };
class MetadataClient {
  public:
    std::string lookup_write_receipt(const std::string &operation);
    std::string schema_control(const std::string &request);
    MetadataRead add_nullable_column(const MetadataAddColumn &);
    std::string schema_change_status(const MetadataAddColumn &);
    void abort_schema_change(const MetadataAddColumn &);
    MetadataDropResult drop_table(const MetadataTable &, const std::string &operation,
        const std::string &expected_table_id, const std::string &expected_metadata, const std::string &mode);
    MetadataDropResult drop_table_status(const std::string &operation);
    MetadataRewriteOperation rewrite_operation(const MetadataTable &, const std::string &operation, bool resume = false,
        int timeout_ms = 300000);
    std::string abort_unsealed_rewrite(const MetadataWrite &, int timeout_ms);
    MetadataRewritePreview preview_rewrite(const MetadataTable &, std::optional<int64_t> partition, int timeout_ms = 300000,
        uint32_t minimum_files = 0, uint64_t target_bytes = 0);
    MetadataExpirationPreview preview_expiration(const MetadataTable &, int64_t older_than_ms, int32_t retain_last);
    MetadataMaintenance expire_snapshots(const MetadataTable &, const std::string &operation,
        const std::string &expected_metadata, int64_t older_than_ms, int32_t retain_last, int32_t retain_metadata = 2);
    MetadataMaintenance maintenance_status(const MetadataTable &, const std::string &operation);
    explicit MetadataClient(Endpoint endpoint) : endpoint_(std::move(endpoint)) {}
    MetadataCatalogDescription describe_catalog_v2(const std::string &);
    MetadataTableDescription describe_table_v2(const MetadataTable &, const CancellationContext & = {});
    MetadataTableDescription describe_table_version(const MetadataTable &, const std::string &metadata_uri);
    MetadataTableDescription describe_layout(const MetadataTable &,const std::string &metadata_uri);
    void attach_catalog(const std::string &name, const std::string &connector,
                        const std::string &warehouse, const std::string &operation);
    void detach_catalog(const std::string &name, const std::string &operation);
    void refresh_catalog(const std::string &name);
    std::vector<MetadataCatalog> list_catalogs();
    MetadataCatalog describe_catalog(const std::string &name);
    void create_catalog(const std::string &name, const std::string &operation);
    void rename_catalog(const std::string &name, const std::string &replacement, const std::string &operation);
    void drop_catalog(const std::string &name, const std::string &operation);
    std::vector<MetadataNamespace> list_namespaces(const std::string &catalog);
    MetadataNamespace describe_namespace(const std::string &catalog, const std::string &ns);
    void create_namespace(const std::string &catalog, const std::string &ns, const std::string &operation,
                          const MetadataProperties &properties = {});
    void replace_namespace_properties(const std::string &catalog, const std::string &ns,
                                      const std::string &operation, const MetadataProperties &properties);
    void drop_namespace(const std::string &catalog, const std::string &ns, const std::string &operation);
    std::vector<MetadataTable> list_tables(const std::string &catalog, const std::string &ns, int timeout_ms = 300000);
    MetadataTableInfo describe_table(const MetadataTable &, const CancellationContext & = {});
    bool table_exists(const MetadataTable &);
    MetadataRead create(const MetadataTable &, const std::string &operation, const Schema &);
    MetadataRead begin_read_transaction(const MetadataTable &, const std::string &transaction_id, int64_t revision = 0, const std::string &expected_table_id = {},
                                         std::optional<MetadataIntegerEquality> equality = {}, bool snapshot_only = false,
                                         const CancellationContext & = {});
    void commit_read_transaction(const MetadataTable &, const std::string &transaction_id);
    void abort_read_transaction(const MetadataTable &, const std::string &transaction_id);
    void cancel_read_acquisition(const MetadataTable &, const std::string &transaction_id);
    void begin(const MetadataWrite &);
    void record_write_attempt(const MetadataWrite &, const MetadataFile &, const std::string &worker, bool closed,
                              const std::string &previous_worker, int timeout_ms,
                              const CancellationContext &);
    void bind_attempt_upload_inode(const std::string &root, const std::string &worker,
                                   const std::string &path, uint64_t file_id);
    void register_attempt_uploads(const std::string &root,const std::string &worker,const std::vector<MetadataFile> &);
    void record_partition_attempt(const MetadataWrite &, const MetadataFile &root, const std::string &worker,
                                  const std::string &previous_worker, const std::vector<MetadataFile> &,
                                  int timeout_ms,const CancellationContext &);
    void seal(const MetadataWrite &, const std::vector<MetadataFile> &);
    // Write confirmation describes the committed version; files stay empty.
    // Only begin_read_transaction plans a fixed data-file set.
    MetadataRead commit(const MetadataWrite &);
    std::string status(const MetadataWrite &);
    void abort(const MetadataWrite &, int timeout_ms = 300000);
    void reclaim(const MetadataWrite &);

  private:
    Endpoint endpoint_;
};
} // namespace lemo
