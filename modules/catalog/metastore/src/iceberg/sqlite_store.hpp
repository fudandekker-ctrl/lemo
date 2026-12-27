#pragma once
#include <iceberg/catalog/sql/catalog_store.h>
#include <filesystem>
#include <mutex>
#include <sqlite3.h>

namespace lemo::metadata {
// An operation owns its store and SqlCatalog instance. No thread-local/global
// commit identity: all upstream retries use this explicit immutable context.
struct CommitContext {
    std::string operation_id;
    std::string payload;
    std::string table_id;
    std::string ns;
    std::string table;
    std::string schema_base; // Nonempty only for a typed metadata-only Schema operation.
    std::string overwrite_base; // The original requested head for a full overwrite.
    std::vector<std::string> unused_write_files = {};
    std::optional<uint64_t> deleted_rows;
};
inline constexpr std::string_view kManifestRewritePayload = "LEMO_REWRITE_MANIFESTS";

struct CommitReceipt {
    std::string metadata_location;
    std::string table_id;
};
class SqliteStore final : public iceberg::sql::CatalogStore {
  public:
    SqliteStore(const std::filesystem::path &database, std::string catalog,
                std::optional<CommitContext> context = {});
    ~SqliteStore() override;
    std::function<void(bool)> publication_observer; // false: before CAS, true: durable publication
    // The service owner bootstraps/migrates once before admitting requests.
    iceberg::Status InitializeSchema();
    // Upstream SqlCatalog::Make also calls this: connection setup/readiness
    // checks only, without a write transaction or legacy-data migration.
    iceberg::Status Initialize() override;
    iceberg::Result<std::vector<std::string>> ListNamespaceNames() override;
    iceberg::Result<std::vector<iceberg::sql::NamespaceProperty>>
        GetNamespaceProperties(std::string_view) override;
    iceberg::Status InsertNamespaceProperty(std::string_view, std::string_view,
                                            std::optional<std::string_view>) override;
    iceberg::Status DeleteNamespaceProperty(std::string_view, std::string_view) override;
    iceberg::Result<int64_t> DeleteNamespace(std::string_view) override;
    iceberg::Result<std::vector<std::string>> ListTableNames(std::string_view) override;
    iceberg::Result<bool> TableExists(std::string_view, std::string_view) override;
    iceberg::Result<std::optional<std::string>> GetTableMetadataLocation(std::string_view,
                                                                         std::string_view) override;
    iceberg::Status InsertTable(std::string_view, std::string_view, std::string_view) override;
    iceberg::Result<int64_t> UpdateTableMetadataLocation(std::string_view, std::string_view, std::string_view,
                                                         std::string_view, std::string_view) override;
    iceberg::Result<int64_t> DeleteTable(std::string_view, std::string_view) override;
    iceberg::Result<int64_t> RenameTable(std::string_view, std::string_view, std::string_view,
                                         std::string_view) override;
    iceberg::Status RunInTransaction(const std::function<iceberg::Status()> &) override;
    struct ViewHead { std::string view_id, metadata_location; };
    iceberg::Result<std::optional<ViewHead>> LoadViewHead(std::string_view ns, std::string_view name);
    // Publishes an already-written immutable metadata file. A missing base
    // creates the name; replacement requires the same view ID and exact base.
    iceberg::Status PublishViewHead(std::string_view ns, std::string_view name,
        const ViewHead &, std::optional<std::string_view> expected_metadata = {});
    iceberg::Status validate_new_write(const CommitContext &, std::string_view base_metadata);
    iceberg::Status begin_write(const CommitContext &, std::string_view base_metadata = {});
    iceberg::Status seal_write(const CommitContext &, std::string_view selected_files,
                               const std::vector<std::string> &winner_paths = {});
    iceberg::Status mark_committing(const CommitContext &);
    iceberg::Result<bool> has_registered_write_attempt(const CommitContext &);
    iceberg::Status record_unchanged_write(std::string_view head, std::string_view result);
    iceberg::Status abort_write(const CommitContext &, bool reclaim_objects = false, std::string_view conflict = {},
        std::string_view begin_base = {});
    struct RewriteOperation { std::string state, payload, conflict; };
    iceberg::Result<std::optional<RewriteOperation>> lookup_rewrite(std::string_view ns, std::string_view table,
        std::string_view operation);
    iceberg::Status enable_query_only();
    iceberg::Result<std::optional<uint64_t>> deleted_rows(const CommitContext &);
    struct WriteReceiptRow { std::string state, table_id, metadata, selected; int64_t revision = 0; std::optional<uint64_t> deleted_rows; };
    iceberg::Result<std::optional<WriteReceiptRow>> lookup_write_receipt(std::string_view operation);
    iceberg::Result<std::string> write_state(const CommitContext &);
    struct HandoffReceipt { std::string payload, digest; };
    iceberg::Result<std::optional<HandoffReceipt>> handoff_receipt(std::string_view operation);
    iceberg::Result<bool> compact_handoff(const CommitContext &, std::string_view digest);
    iceberg::Result<std::string> fence_unregistered_rewrite(const CommitContext &);
    iceberg::Result<std::optional<std::string>> seal_record(const CommitContext &);
    iceberg::Status compact_terminal_seal(const CommitContext &, std::string_view previous,
                                         std::string_view summary);
    iceberg::Status reconcile_unpublished(const CommitContext &);
    iceberg::Result<std::string> table_identity(std::string_view ns, std::string_view table);
    iceberg::Result<int64_t> revision_of(std::string_view ns, std::string_view table,
                                         std::string_view location);
    iceberg::Status reserve_object(const CommitContext &, std::string_view path);
    iceberg::Status acknowledge_object(const CommitContext &, std::string_view path, int64_t bytes,
                                       std::string_view sha256, std::string_view gc_identity = "");
    struct Object {
        std::string path;
        int64_t bytes;
        std::string sha256;
        std::string gc_identity = {};
    };
    iceberg::Result<std::vector<Object>> objects(const CommitContext &);
    iceberg::Status record_attempt(const CommitContext &, std::string_view path,
                                   std::string_view worker, int64_t bytes, std::string_view sha,
                                   std::string_view previous_worker = {},std::string_view parent = {});

    iceberg::Status close_partition_attempt(const CommitContext &,std::string_view root,std::string_view worker,
                                             const std::vector<Object> &);
    iceberg::Status close_single_file_attempt(const CommitContext &, const Object &, std::string_view worker);
    iceberg::Status validate_partition_attempt(const CommitContext &,std::string_view root,size_t files);
    struct UploadCandidate {
        std::string ns, table;
        Object object;
        std::string verified_identity, inode;
    };
    iceberg::Result<bool> reserve_partition_uploads(std::string_view root,std::string_view worker,
                                                    const std::vector<Object> &);
    iceberg::Result<bool> bind_partition_upload_inode(std::string_view root,std::string_view worker,
                                                       std::string_view path,std::string_view inode);
    iceberg::Result<std::vector<UploadCandidate>> pending_partition_uploads();
    iceberg::Status progress_partition_upload(std::string_view path,std::string_view verified_identity,bool done);
    struct AbortedObject {
        std::string ns, table;
        Object object;
    };
    iceberg::Result<std::vector<AbortedObject>> pending_aborted_objects();
    iceberg::Status record_aborted_object_cleanup(std::string_view path, bool done);

    // Single-table read transactions own private durable pins. No automatic expiry.
    iceberg::Result<std::string> begin_read_transaction(std::string_view transaction_id,
        std::string_view ns, std::string_view table, int64_t revision = 0, std::string_view expected_id = {});
    iceberg::Status finish_read_transaction(std::string_view transaction_id,
        std::string_view ns, std::string_view table, bool commit, bool cancel_missing = false);
    iceberg::Result<bool> is_pinned(std::string_view metadata_location);
    // Compact only terminal transaction pins; transaction identities remain fenced.
    iceberg::Status compact_finished_read_pins();
    // Private, derived whole-table BIGINT estimates. The transaction proves
    // liveness, not ownership of the cache entry. A new pin may reuse it.
    struct NdvKey {
        std::string transaction_id, table_id, metadata, version;
        int64_t snapshot, rows;
        int32_t schema_id, field_id;
        std::string file = {}; // Empty only for whole-table evidence.
    };
    struct NdvCounts { int64_t nulls, value; std::string hll_p10 = {}; };
    struct NdvProbe {
        bool current = false;
        bool occupied = false;
        std::optional<NdvCounts> counts;
    };
    iceberg::Result<NdvProbe> probe_ndv(const NdvKey &);
    bool whole_table_ndv_absent(std::string_view table_id);
    iceberg::Status publish_ndv(const NdvKey &, NdvCounts);
    iceberg::Result<std::optional<NdvCounts>> lookup_ndv(const NdvKey &);

    struct ReadIdentity { std::string table_id, metadata; int64_t revision; };
    iceberg::Result<ReadIdentity> read_identity(std::string_view transaction);
    iceberg::Result<std::string> metadata_identity(std::string_view ns, std::string_view table, std::string_view metadata);
    iceberg::Result<int64_t> revision_by_id(std::string_view table_id, std::string_view metadata);
    struct Drop { std::string operation, catalog, ns, table, table_id, metadata, payload, mode, state, error; };
    std::optional<Drop> drop_context;
    bool sql_drop_context = false;
    iceberg::Result<std::optional<Drop>> drop_job(std::string_view operation);
    iceberg::Result<std::vector<Drop>> pending_drops();
    iceberg::Status stage_drop_paths(const Drop &, const std::vector<std::string> &paths);
    iceberg::Status seal_drop_plan(const Drop &, const std::vector<std::string> &paths);
    iceberg::Result<std::vector<Object>> drop_objects(const Drop &);
    iceberg::Status retry_drop_object(const Drop &, std::string_view path, std::string_view message);
    iceberg::Status finish_drop_object(const Drop &, std::string_view path);
    iceberg::Status drop_error(const Drop &, std::string_view error);
    iceberg::Status complete_drop(const Drop &);
    iceberg::Result<bool> drop_readers(const Drop &);
    struct SavedCommit { CommitContext context; std::string metadata; };
    iceberg::Result<std::vector<SavedCommit>> saved_commits(std::string_view ns, std::string_view table);
    iceberg::Result<std::vector<SavedCommit>> saved_commits_by_id(std::string_view table_id);
    struct Maintenance { std::string operation, ns, table, payload, base, after, state, error; };
    iceberg::Status enqueue_maintenance(const CommitContext &, std::string_view base);
    struct RewriteProbe { std::string table_id, ns, table, base; };
    iceberg::Result<std::vector<RewriteProbe>> rewrite_probes();
    iceberg::Result<std::vector<RewriteProbe>> data_rewrite_checks(std::string_view ns,
        std::string_view after, int limit);
    iceberg::Status finish_data_rewrite_check(const RewriteProbe &);
    iceberg::Result<uint64_t> count_data_rewrite_checks(std::string_view ns, std::string_view table);
    iceberg::Status retry_rewrite_probe(const RewriteProbe &);
    iceberg::Status finish_rewrite_probe(const RewriteProbe &, bool qualified);
    iceberg::Result<std::optional<Object>> committed_object(std::string_view table_id, std::string_view path);
    iceberg::Status discard_rewrite_outputs(const CommitContext &);
    iceberg::Result<std::vector<Maintenance>> maintenance_jobs(bool pending_only = true);
    iceberg::Status maintenance_error(std::string_view operation, std::string_view error, bool terminal = false);
    iceberg::Status seal_gc_generation(const CommitContext &, std::string_view metadata,
        const std::vector<std::string> &paths, const std::vector<std::string> &retired);
    iceberg::Result<std::vector<Object>> gc_objects(std::string_view operation);
    iceberg::Status fence_gc(std::string_view operation, std::string_view path);
    iceberg::Status finish_gc_object(std::string_view operation, std::string_view path);
    iceberg::Status checkpoint_gc(std::string_view operation, std::string_view last_path);
    iceberg::Result<std::vector<std::string>> read_roots(std::string_view ns, std::string_view table);
    iceberg::Result<std::vector<std::string>> pending_write_payloads(std::string_view ns, std::string_view table);
    struct SchemaClient {std::string operation,origin,mapping,source,request,base,payload;};
    iceberg::Status prepare_schema_client(const CommitContext *, const SchemaClient &);
    iceberg::Result<bool> sql_drop_aborted(std::string_view operation, bool abort = false);
    iceberg::Result<std::vector<SchemaClient>> schema_clients(std::string_view origin,std::string_view operation = {});
    iceberg::Status acknowledge_schema_client(std::string_view origin,std::string_view operation);
    iceberg::Result<std::vector<std::string>> schema_roots(std::string_view ns, std::string_view table);
    iceberg::Result<std::vector<std::string>> table_versions(std::string_view ns, std::string_view table);
    iceberg::Result<bool> version_readable(std::string_view metadata);
    iceberg::Status save_commit_result(const CommitContext &, std::string_view result);
    iceberg::Result<std::optional<std::string>> commit_result(const CommitContext &);

    iceberg::Status visit_terminal_writes(const std::function<void(std::string, std::string)> &);
    // Writes without operation identity are rejected. Receipt remains available
    // after subsequent head movement and process restart.
    iceberg::Result<std::optional<CommitReceipt>> receipt(const CommitContext &);

  private:
    iceberg::Status advance_drop_progress(const Drop &, std::string_view path);
    iceberg::Status begin_write_locked(const CommitContext &,std::string_view);
    sqlite3 *db_ = nullptr;
    std::string catalog_;
    std::optional<CommitContext> context_;
    std::recursive_mutex mutex_;
    bool initialized_ = false;
    bool transaction_ = false;
    iceberg::Status exec(const char *);
    iceberg::Status mutate(const std::function<iceberg::Status()> &);
    iceberg::Status record(std::string_view ns, std::string_view table, std::string_view location);
    iceberg::Status finish_write();
    iceberg::Status validate_context(std::string_view ns, std::string_view table);
};
} // namespace lemo::metadata
