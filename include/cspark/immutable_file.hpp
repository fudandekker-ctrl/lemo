#pragma once
#include <cstdint>
#include <filesystem>
#include <stdexcept>

namespace cspark {
struct FileFingerprint {
    uint64_t bytes;
    std::string sha256;
};
// Streams a stable regular file using bounded memory; rejects symlink/FIFO inputs.
FileFingerprint fingerprint_local_file(const std::filesystem::path &path);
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
LocalFileReceipt publish_local_file(const std::filesystem::path &source,
                                   const std::filesystem::path &destination);
} // namespace cspark
