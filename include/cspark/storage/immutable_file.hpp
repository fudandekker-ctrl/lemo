#pragma once
#include "cspark/common/file_segments.hpp"
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string_view>

namespace cspark {
struct FileFingerprint {
    uint64_t bytes;
    std::string sha256;
};
// Incremental fingerprint of an ordered byte stream. Not copyable or thread safe.
// A receipt is usable only after the caller successfully closes its output.
class FingerprintStream {
public:
    FingerprintStream();
    ~FingerprintStream();
    FingerprintStream(const FingerprintStream &) = delete;
    FingerprintStream &operator=(const FingerprintStream &) = delete;
    void append(const void *data, size_t bytes);
    FileFingerprint finish();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
// Fingerprint deterministic metadata before reserving/publishing its immutable object.
FileFingerprint fingerprint_bytes(std::string_view bytes);
// Streams a stable regular file using bounded memory; rejects symlink/FIFO inputs.
FileFingerprint fingerprint_local_file(const std::filesystem::path &path);
// Checks before opening, before each at-most-64 KiB read (including EINTR
// retries), and before returning. Callback exceptions propagate unchanged.
// This does not interrupt a filesystem read already in progress.
FileFingerprint fingerprint_local_file(const std::filesystem::path &path,
                                      const std::function<void()> &check_cancelled);
// Hash one exact immutable segment, with the same stability/cancellation checks.
FileFingerprint fingerprint_local_segment(const std::filesystem::path &path, uint64_t offset, uint64_t bytes,
                                         const std::function<void()> &check_cancelled = {});
FileFingerprint fingerprint_local_segments(const std::filesystem::path &path,const std::vector<FileSegment> &segments,
    const std::function<void()> &check_cancelled = {});
struct LocalFileReceipt {
    std::filesystem::path path;
    uint64_t bytes;
};
// The destination may already be visible. Retain it and reconcile; never delete on error.
class PublicationUncertain : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};
// Source must be closed and stable; parent directories must be trusted and stable.
// Copies into the destination filesystem, syncs, and publishes without replacement.
// Reserve the destination in Catalog before calling. This API alone does not authorize GC.
struct PublicationTimings { uint64_t file_sync_ns = 0, directory_sync_ns = 0; };
LocalFileReceipt publish_local_file(const std::filesystem::path &source,
                                   const std::filesystem::path &destination, PublicationTimings *timings = nullptr);
// Publishes caller-owned immutable bytes through the same no-replace, protected
// inode, file-sync and directory-sync sequence; no intermediate source file.
LocalFileReceipt publish_local_bytes(std::string_view bytes,
                                    const std::filesystem::path &destination, PublicationTimings *timings = nullptr);
// Consume a caller-owned, closed, stable regular file with exactly one link.
// Both normalized absolute paths and their parent directories must be private
// and stable. Publishes on the SAME filesystem without copying or replacement,
// protects/syncs the inode, then removes/syncs the source name. No writable
// handles may remain. On pre-publication failure source can become read-only;
// PublicationUncertain means destination may be visible and must be reconciled.
// Unlike publish_local_file this transfers exclusive ownership of the inode.
LocalFileReceipt adopt_local_file(const std::filesystem::path &source,
                                 const std::filesystem::path &destination);
} // namespace cspark
