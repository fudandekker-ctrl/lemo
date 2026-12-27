#pragma once
#include "lemo/catalog/metadata_model.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/transport/endpoint.hpp"
#include <utility>
namespace lemo {
namespace metadata_client_detail {
// HDFS registration may wait for the metastore's 5 s SQLite busy handler
// and for the inode check. Keep the shorter control deadline for other stores.
inline int write_registration_timeout_ms(const std::string &root, int rpc_ms) {
    constexpr int hdfs_ms = 10000;
    return rpc_ms < hdfs_ms && root.rfind("hdfs://", 0) == 0 ? hdfs_ms : rpc_ms;
}
}
struct ReadScopeOwner {
    std::string master, generation;
};
struct ReadScopeSnapshot {
    struct Source {
        MetadataTable table;
        std::string transaction_id;
        int64_t revision;
        std::string table_id;
    };
    struct Participant {
        std::string endpoint, incarnation, registration;
        bool closed;
        std::string worker_id, root_lock_identity, boot_sequence_id;
        uint64_t boot_generation;
    };
    std::string id, catalog_endpoint, query;
    int desired = -1;
    bool local_drained = false;
    std::vector<Source> sources;
    std::vector<Participant> participants;
};

struct WriteHandoff {
    MetadataWrite write;
    std::vector<MetadataFile> files;
};
struct PendingRewrite {
    std::string operation, source, principal;
    MetadataRewritePreview preview;
};
class MetadataClient {
  public:
    MetadataViewSnapshot load_view(const MetadataTable &);
    MetadataViewSnapshot load_current_view(const MetadataTable &);
    MetadataViewSnapshot commit_view(const MetadataTable &, const MetadataViewDefinition &,
        const std::optional<MetadataViewHead> &expected = {});
    std::string lookup_write_receipt(const std::string &operation, const CancellationContext & = {});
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
    std::vector<MetadataDataRewriteCheck> list_data_rewrite_checks(const std::string &catalog,
        const std::string &ns, const std::string &after, uint32_t limit, int timeout_ms = 5000);
    uint64_t count_data_rewrite_checks(const std::vector<MetadataTable> &, int timeout_ms = 5000);
    void finish_data_rewrite_check(const MetadataDataRewriteCheck &, int timeout_ms = 5000);
    MetadataExpirationPreview preview_expiration(const MetadataTable &, int64_t older_than_ms, int32_t retain_last);
    MetadataMaintenance expire_snapshots(const MetadataTable &, const std::string &operation,
        const std::string &expected_metadata, int64_t older_than_ms, int32_t retain_last, int32_t retain_metadata = 2);
    MetadataMaintenance maintenance_status(const MetadataTable &, const std::string &operation);
    void save_write_handoff(const MetadataWrite &, const std::vector<MetadataFile> & = {});
    std::optional<WriteHandoff> load_write_handoff(const std::string &operation);
    std::optional<PendingRewrite> load_pending_rewrite(const ReadScopeOwner &);
    void save_pending_rewrite(const ReadScopeOwner &, const PendingRewrite &);
    void forget_pending_rewrite(const ReadScopeOwner &, const std::string &operation);
    std::vector<std::string> claim_read_scopes(const ReadScopeOwner &);
    ReadScopeSnapshot load_read_scope(const ReadScopeOwner &, const std::string &id);
    void save_read_scope(const ReadScopeOwner &, const ReadScopeSnapshot &, uint64_t sequence);
    void forget_read_scope(const ReadScopeOwner &, const std::string &id, uint64_t sequence);
    explicit MetadataClient(Endpoint endpoint) : endpoint_(std::move(endpoint)) {}
    MetadataCatalogDescription describe_catalog_v2(const std::string &, const CancellationContext & = {});
    MetadataTableDescription describe_table_v2(const MetadataTable &, const CancellationContext & = {},
        int timeout_ms = 300000);
    MetadataTableDescription describe_table_version(const MetadataTable &, const std::string &metadata_uri,
        const CancellationContext & = {});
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
    MetadataRead create(const MetadataTable &, const std::string &operation, const LogicalSchema &);
    // nullopt means the complete current input could not be established.
    // Only hits appear in the map, including a valid all-null estimate of zero.
    struct FileNdv {
        uint64_t rows;
        std::optional<metadata::NdvSample> sample;
        bool unusable = false;
        bool refill_hll_p10 = false;
    };
    struct FileNdvBatch {
        uint32_t field;
        std::vector<FileNdv> files = {};
    };
    using NdvBatch = std::map<uint32_t, metadata::NdvSample>;
    std::optional<NdvBatch> lookup_ndv(const MetadataRead &, const std::string &version,
        const std::vector<uint32_t> &fields, int timeout_ms, const CancellationContext & = {},
        FileNdvBatch *files = nullptr);
    void publish_file_ndv(const MetadataRead &, const std::string &version, uint32_t field_id,
                          uint32_t file_index, const metadata::NdvSample &, const CancellationContext & = {});
    metadata::NdvDecision plan_ndv(const MetadataRead &, const std::string &version,
                                   const metadata::NdvPolicy &, const CancellationContext & = {});
    void publish_ndv(const MetadataRead &, const std::string &version, uint32_t field_id,
                     const metadata::NdvSample &, const CancellationContext & = {});
    MetadataRead begin_read_transaction(const MetadataTable &, const std::string &transaction_id, int64_t revision = 0, const std::string &expected_table_id = {},
                                         std::optional<MetadataIntegerEquality> equality = {}, bool snapshot_only = false,
                                         const CancellationContext & = {});
    void commit_read_transaction(const MetadataTable &, const std::string &transaction_id,
                                 const CancellationContext & = {});
    void abort_read_transaction(const MetadataTable &, const std::string &transaction_id);
    void cancel_read_acquisition(const MetadataTable &, const std::string &transaction_id,
                                 const CancellationContext & = {});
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
