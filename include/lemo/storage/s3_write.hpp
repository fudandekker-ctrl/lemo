#pragma once
#include "lemo/storage/immutable_file.hpp"
#include <stdexcept>
#include <atomic>
#include <string>

namespace lemo {
struct S3FileReceipt {
    std::string uri;
    uint64_t bytes;
    std::string sha256;
};
class S3ObjectExists : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};
// Closed, stable local source; reserve the exact URI in Catalog first.
// Single conditional PUT, no automatic retries or multipart uploads (max 5 GiB).
// A failed/unknown PUT never removes the destination. Does not commit a table.
// Optional stop flag must outlive this synchronous call. Before dispatch throws
// Cancelled; after dispatch cancellation is PublicationUncertain. Never deletes.
// Local fingerprint passes are not interruptible.
// Optional dispatched is reset before validation and set immediately before
// curl dispatch; false on failure proves this call could not create an object.
S3FileReceipt publish_s3_file(const std::filesystem::path &source, const std::string &uri,
    const std::atomic<bool> *stop = nullptr, const std::string &publication_token = {}, bool *dispatched = nullptr);
// Full GET byte comparison with a stable local source, for uncertain publication.
// False means absent or different; transport/permission failures throw.
// Content equality alone does not establish ownership; caller checks Catalog.
bool verify_s3_file(const std::filesystem::path &source, const std::string &uri);
// Full GET checked against a durable receipt, without a local data copy.
// Constant memory; does not establish ownership or prevent later object mutation.
bool verify_s3_receipt(const std::string &uri, const FileFingerprint &expected,
    const std::string &publication_token = {}, const std::atomic<bool> *stop = nullptr);
// True only for a completed HEAD 404 without version headers. Other HTTP or
// transport errors throw. This observes absence; it does not fence future writes.
bool s3_object_absent(const std::string &uri);
enum class S3Removal { Removed, AlreadyAbsent };
// Caller must durably abort/fence this URI before calling. Compare against the
// acknowledged source and use the ETag from that same GET for conditional DELETE.
// Refuses versioned objects; never falls back to unconditional deletion.
// Custom endpoints require LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED=true after qualification.
// false disables removal for any endpoint; refusal occurs before storage I/O.
S3Removal remove_s3_file(const std::filesystem::path &source, const std::string &uri,
    const FileFingerprint &expected);
// Same fence/ownership preconditions, using a durable receipt without a local copy.
// Full GET SHA-256 and the ETag from that response guard conditional deletion.
S3Removal remove_s3_receipt(const std::string &uri, const FileFingerprint &expected);
} // namespace lemo
