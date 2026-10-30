#pragma once
#include "cspark/catalog/catalog_service.hpp"
#include "cspark/storage/immutable_file.hpp"

namespace cspark {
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
