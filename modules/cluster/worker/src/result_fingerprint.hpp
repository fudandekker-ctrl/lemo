#pragma once
#include "lemo/common/fingerprint.hpp"
#include "lemo/result/cursor.hpp"

namespace lemo::worker_detail {
inline void verify_retained_result(const std::filesystem::path &file, uint64_t bytes,
        const std::string &sha256, const std::function<void()> &check) {
    FileFingerprint actual;
    try {
        actual = fingerprint_local_file(file, check);
    } catch (const FileChangedDuringFingerprint &) {
        // Retention links pin bytes independently of Task cleanup. Unlinking
        // the original name changes ctime; retry once against the sealed receipt.
        actual = fingerprint_local_file(file, check);
    }
    if (actual.bytes != bytes || actual.sha256 != sha256)
        throw ResultFetchError("08006", "retained result fingerprint differs");
}
} // namespace lemo::worker_detail
