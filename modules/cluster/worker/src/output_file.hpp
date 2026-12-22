#pragma once
#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <sys/stat.h>

namespace lemo::worker_detail {
// Observe type and length together without following a replacement symlink.
inline std::optional<uint64_t> regular_output_file_size(const std::filesystem::path &path) {
    struct stat info{};
    if (::lstat(path.c_str(), &info) != 0) {
        const int error = errno;
        if (error == ENOENT || error == ENOTDIR) return {};
        throw std::filesystem::filesystem_error("cannot inspect output file", path,
            std::error_code(error, std::generic_category()));
    }
    if (!S_ISREG(info.st_mode) || info.st_size < 0) return {};
    return static_cast<uint64_t>(info.st_size);
}
} // namespace lemo::worker_detail
