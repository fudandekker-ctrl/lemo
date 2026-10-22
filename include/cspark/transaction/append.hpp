#pragma once
#include "cspark/catalog/catalog_service.hpp"
#include "cspark/storage/immutable_file.hpp"

namespace cspark {
struct LocalAppendRequest {
    std::string table;
    int64_t expected_revision;
    std::string request_id;
    int64_t snapshot_id;
    int64_t timestamp_ms;
    std::string select_sql;
    std::filesystem::path output_directory;
    std::filesystem::path extension_directory;
};
// Local durable storage, one generated SELECT fragment, existing unpartitioned v2 table.
// Replaying a fully generated write reconciles commit without rerunning SELECT.
// A sealed generation can restore its missing final metadata name. Earlier partial
// generation is retained and rejected, never implicitly restarted.
CatalogSnapshot append_local(CatalogClient &catalog, const LocalAppendRequest &request);
// Full-table replacement; retains historical snapshots and files. Same recovery contract.
CatalogSnapshot overwrite_local(CatalogClient &catalog, const LocalAppendRequest &request);
// S3 table writes with a durable local recovery directory in request.output_directory.
// Prefix is an exact fresh S3 object prefix without a trailing slash. Keep local
// generated files until committed; no remote deletion or automatic partial restart.
CatalogSnapshot append_s3(CatalogClient &catalog, const LocalAppendRequest &request, const std::string &prefix);
CatalogSnapshot overwrite_s3(CatalogClient &catalog, const LocalAppendRequest &request, const std::string &prefix);
struct TableInputFile {
    std::filesystem::path source;
    int64_t rows;
    FileFingerprint fingerprint;
};
// Files must come from the selected successful attempts. The complete ordered
// descriptors are bound into the journal. select_sql must be empty. Recovery of
// fully generated output needs the same descriptors, but not the source files.
CatalogSnapshot append_files_local(CatalogClient &, const LocalAppendRequest &, const std::vector<TableInputFile> &);
CatalogSnapshot overwrite_files_local(CatalogClient &, const LocalAppendRequest &, const std::vector<TableInputFile> &);
CatalogSnapshot append_files_s3(CatalogClient &, const LocalAppendRequest &, const std::vector<TableInputFile> &, const std::string &prefix);
CatalogSnapshot overwrite_files_s3(CatalogClient &, const LocalAppendRequest &, const std::vector<TableInputFile> &, const std::string &prefix);
struct PublishedTableInputFile {
    std::string uri;
    int64_t rows;
    FileFingerprint fingerprint;
};
// Existing S3 objects must be owned and acknowledged by this same write request.
// Preserves their exact URIs; only journals/manifests/metadata are uploaded here.
// Uses the same complete-generation recovery contract; explicit reclaim_s3 supports abort.
CatalogSnapshot append_published_s3(CatalogClient &, const LocalAppendRequest &,
    const std::vector<PublishedTableInputFile> &, const std::string &prefix);
CatalogSnapshot overwrite_published_s3(CatalogClient &, const LocalAppendRequest &,
    const std::vector<PublishedTableInputFile> &, const std::string &prefix);
// Restore an acknowledged operation journal. Never runs the original SELECT or
// reads Worker sources: requires completed generation or an already committed write.
CatalogSnapshot resume_table_write(CatalogClient &, const std::filesystem::path &recovery_directory,
    const std::filesystem::path &extension_directory);
struct LocalReclaimResult {
    uint64_t removed = 0;
    uint64_t already_absent = 0;
    uint64_t retained_reservations = 0;
};
// Cooperative directory lock + durable abort/fences + content verification.
// Retains operation journal, lock, staging and any unacknowledged objects.
LocalReclaimResult reclaim_local(CatalogClient &catalog, const std::string &request_id,
    const std::filesystem::path &output_directory);
// Requires confirmed content and Catalog fences. Legacy modes need retained local
// recovery copies; PUBLISHED mode verifies remote receipts without local data.
// Only unversioned remote objects; journal and local recovery files are retained.
LocalReclaimResult reclaim_s3(CatalogClient &catalog, const std::string &request_id,
    const std::filesystem::path &recovery_directory, const std::string &prefix);
// Explicitly abandon a request using only durable Catalog state. No journal is
// required or preserved remotely. Deletes only acknowledged fenced S3 objects;
// unacknowledged reservations remain. Committed/unknown requests are rejected.
LocalReclaimResult reclaim_s3_request(CatalogClient &, const std::string &request_id);
} // namespace cspark
