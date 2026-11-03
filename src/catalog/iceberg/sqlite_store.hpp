#pragma once
#include <iceberg/catalog/sql/catalog_store.h>
#include <filesystem>
#include <mutex>
#include <sqlite3.h>

namespace cspark::metadata {
// An operation owns its store and SqlCatalog instance. No thread-local/global
// commit identity: all upstream retries use this explicit immutable context.
struct CommitContext {
    std::string operation_id;
    std::string payload;
    std::string table_id;
    std::string ns;
    std::string table;
};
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
    iceberg::Status begin_write(const CommitContext &);
    iceberg::Status seal_write(const CommitContext &, std::string_view selected_files);
    iceberg::Status mark_committing(const CommitContext &);
    iceberg::Status abort_write(const CommitContext &);
    iceberg::Result<std::string> write_state(const CommitContext &);
    iceberg::Result<std::string> selected_files(const CommitContext &);
    iceberg::Status reconcile_unpublished(const CommitContext &);
    iceberg::Result<std::string> table_identity(std::string_view ns, std::string_view table);
    iceberg::Result<int64_t> revision_of(std::string_view ns, std::string_view table,
                                         std::string_view location);
    iceberg::Status reserve_object(const CommitContext &, std::string_view path);
    iceberg::Status acknowledge_object(const CommitContext &, std::string_view path, int64_t bytes,
                                       std::string_view sha256);
    struct Object {
        std::string path;
        int64_t bytes;
        std::string sha256;
    };
    iceberg::Result<std::vector<Object>> objects(const CommitContext &);
    // Single-table read transactions own private durable pins. No automatic expiry.
    iceberg::Result<std::string> begin_read_transaction(std::string_view transaction_id,
        std::string_view ns, std::string_view table, int64_t revision = 0);
    iceberg::Status finish_read_transaction(std::string_view transaction_id,
        std::string_view ns, std::string_view table, bool commit);
    iceberg::Result<bool> is_pinned(std::string_view metadata_location);
    // Writes without operation identity are rejected. Receipt remains available
    // after subsequent head movement and process restart.
    iceberg::Result<std::optional<CommitReceipt>> receipt(const CommitContext &);

  private:
    sqlite3 *db_ = nullptr;
    std::string catalog_;
    std::optional<CommitContext> context_;
    std::recursive_mutex mutex_;
    bool transaction_ = false;
    iceberg::Status exec(const char *);
    iceberg::Status mutate(const std::function<iceberg::Status()> &);
    iceberg::Status record(std::string_view ns, std::string_view table, std::string_view location);
    iceberg::Status validate_context(std::string_view ns, std::string_view table);
};
} // namespace cspark::metadata
