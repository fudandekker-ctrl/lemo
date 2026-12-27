#pragma once
#include "lemo/common/file_segments.hpp"
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>
#include <stdexcept>
#include <string_view>

namespace lemo {
// A stability check failed after reading; no receipt was produced.
class FileChangedDuringFingerprint : public std::runtime_error {
public:
    FileChangedDuringFingerprint() : std::runtime_error("file changed during fingerprint") {}
};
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
// Empty payloads have one content digest, independent of their partition or owner.
inline const std::string &empty_sha256() {
    static const auto digest = fingerprint_bytes("").sha256;
    return digest;
}
// Streams a stable regular file using bounded memory; rejects symlink/FIFO inputs.
FileFingerprint fingerprint_local_file(const std::filesystem::path &path);
// Checks before opening, before each at-most-64 KiB read (including EINTR
// retries), and before returning. Callback exceptions propagate unchanged.
// This does not interrupt a filesystem read already in progress.
FileFingerprint fingerprint_local_file(const std::filesystem::path &path,
                                      const std::function<void()> &check_cancelled);
// Hash one exact immutable segment, with the same stability/cancellation checks.
// An optional observer can stage the logical bytes in read order. The view
// expires on return and the staged data is untrusted until receipt validation.
FileFingerprint fingerprint_local_segment(const std::filesystem::path &path, uint64_t offset, uint64_t bytes,
                                         const std::function<void()> &check_cancelled = {},
                                         const std::function<void(std::string_view)> &observe = {});
FileFingerprint fingerprint_local_segments(const std::filesystem::path &path,const std::vector<FileSegment> &segments,
    const std::function<void()> &check_cancelled = {}, const std::function<void(std::string_view)> &observe = {});
} // namespace lemo
