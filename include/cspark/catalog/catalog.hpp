#pragma once
#include "cspark/common/schema.hpp"
#include <filesystem>
#include <optional>
#include <stdexcept>

namespace cspark {
class CatalogConflict : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};
// Only this definite head-CAS failure authorizes automatic append rebase.
class CatalogRevisionConflict : public CatalogConflict {
public:
    using CatalogConflict::CatalogConflict;
};
// Catalog revision is not an Iceberg snapshot ID. Metadata URI identifies an
// immutable table-format metadata object; interpreting it belongs to TableFormat.
struct CatalogSnapshot {
    std::string table_id;
    std::string name;
    int64_t revision = 0;
    std::string metadata_uri;
    Schema schema;
};
struct CatalogCommit {
    std::string request_id;
    std::string table_id;
    std::string name;
    int64_t expected_revision = 0; // Zero creates a previously absent table.
    std::string metadata_uri;
    Schema schema;
};
struct PublishedFile {
    std::string uri;
    int64_t bytes;
    std::string sha256{}; // Empty only when reading or replaying a historical acknowledgement.
};
struct ReferenceIndex {
    std::vector<std::string> roots;
    std::vector<PublishedFile> groups; // Immutable one-level object -> leaf sets.
};
enum class WriteState { Prepared, Committed, Aborted };

// Durable service backend. Each call owns a connection; concurrent callers use
// SQLite transactions. The database must reside on a local filesystem.
class CatalogStore {
public:
    explicit CatalogStore(std::filesystem::path database);
    // Reserve the exact immutable commit payload before writing its files.
    WriteState begin_write(const CatalogCommit &request) const;
    // Explicit CAS of a prepared candidate; preserves identity/ownership, clears its reference seal.
    WriteState rebase_write(const CatalogCommit &previous, const CatalogCommit &next) const;
    std::optional<CatalogCommit> write_request(const std::string &request_id) const;
    // Unknown IDs are rejected; Aborted fences later commit of this request ID.
    WriteState abort_write(const std::string &request_id) const;
    // Bind the full payload and fence even a request whose begin was never registered.
    WriteState abort_write(const CatalogCommit &request) const;
    std::optional<WriteState> write_state(const std::string &request_id) const;
    void reserve_files(const std::string &request_id, const std::vector<std::string> &uris) const;
    std::vector<std::string> owned_files(const std::string &request_id) const;
    // Trusted writer acknowledgement, not independent proof of content or GC authorization.
    void record_published_file(const std::string &request_id, const PublishedFile &file) const;
    std::vector<PublishedFile> published_files(const std::string &request_id) const;
    void seal_references(const std::string &request_id, const std::vector<std::string> &uris) const;
    void register_reference_group(const std::string &request_id, const PublishedFile &object,
                                  const std::vector<std::string> &leaves) const;
    bool reference_group_registered(const std::string &table_id, const PublishedFile &object) const;
    void seal_reference_groups(const std::string &request_id, const std::vector<std::string> &roots,
                               const std::vector<PublishedFile> &groups) const;
    std::optional<ReferenceIndex> reference_index(const std::string &request_id) const;
    std::optional<ReferenceIndex> snapshot_reference_index(const std::string &table_id, int64_t revision) const;
    std::optional<std::vector<std::string>> references(const std::string &request_id) const;
    void backfill_references(const std::string &table_id, int64_t revision, const std::string &metadata_uri,
        const std::vector<std::string> &uris) const;
    std::optional<std::vector<std::string>> snapshot_references(const std::string &table_id, int64_t revision) const;
    // Permanently fences eligible acknowledged objects of an Aborted write.
    // Enables mandatory indexed commits. Does not perform storage deletion.
    std::vector<PublishedFile> fence_orphan_files(const std::string &request_id) const;
    CatalogSnapshot commit(const CatalogCommit &request) const;
    CatalogSnapshot load(const std::string &name, std::optional<int64_t> revision = {}) const;
    std::optional<CatalogSnapshot> committed(const std::string &request_id) const;
private:
    std::filesystem::path database_;
};
} // namespace cspark
