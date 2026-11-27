#pragma once
#include "lemo/catalog/catalog_model.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <atomic>

namespace lemo {
class CatalogClient;
// Publish a fresh reserved object and acknowledge its exact selected bytes.
// Does not reserve, adopt existing objects, recover a prior upload or commit a table.
// Caller retains source/reservation after PublicationUncertain, including cancellation.
PublishedFile publish_reserved_s3_file(CatalogClient &catalog, const std::string &request_id,
    const std::filesystem::path &source, const std::string &uri, const FileFingerprint &expected,
    const std::atomic<bool> *stop = nullptr, const std::filesystem::path &durable_receipt = {});
// Replay a successful PUT receipt or a pre-PUT intent with matching remote token,
// in a trusted directory.
// Checks exact identity, source bytes, reservation and remote content; no PUT.
// Prepared only. Does not resurrect failed/cancelled task success or commit a table.
PublishedFile reconcile_reserved_s3_file(CatalogClient &, const std::string &request_id,
    const std::filesystem::path &source, const std::string &uri,
    const std::filesystem::path &durable_receipt);
struct LocalReclaimResult {
    uint64_t removed = 0;
    uint64_t already_absent = 0;
    uint64_t retained_reservations = 0;
};
// Explicitly abandon a request using only durable Catalog state. No journal is
// required. Delete only acknowledged fenced S3 objects; unacknowledged
// reservations remain. Committed/unknown requests are rejected.
LocalReclaimResult reclaim_s3_request(CatalogClient &, const std::string &request_id);
} // namespace lemo
