#pragma once
#include <cerrno>
#include <cstdint>
#include <utility>
#include <filesystem>
#include <list>
#include <mutex>
#include <sys/stat.h>
#include <system_error>

namespace lemo {
// Only for private directories whose last owner has finished. Never discover
// candidates by age or by walking the live process's temporary directory.
class TemporaryCleanup {
    using Path = std::filesystem::path;
    struct Entry { Path path; dev_t device; ino_t inode; };
    using Erase = std::uintmax_t (*)(const Path &, std::error_code &);
    Erase erase_;
    std::mutex mutex_;
    std::list<Entry> pending_;

    void defer(Entry entry) {
        std::lock_guard<std::mutex> lock(mutex_);
        // Bound memory under a persistent filesystem failure. Session teardown
        // and the next startup also reap the enclosing private directory.
        if (pending_.size() < 4096) pending_.push_back(std::move(entry));
    }
public:
    explicit TemporaryCleanup(Erase erase = std::filesystem::remove_all) : erase_(erase) {}

    std::error_code remove(const Path &path) noexcept {
        try {
            struct stat info{};
            if (::lstat(path.c_str(), &info)) {
                if (errno == ENOENT) return {};
                return {errno, std::generic_category()};
            }
            if (!S_ISDIR(info.st_mode)) return std::make_error_code(std::errc::not_a_directory);
            std::error_code error;
            erase_(path, error);
            if (error) defer({path, info.st_dev, info.st_ino});
            return error;
        } catch (...) { return std::make_error_code(std::errc::io_error); }
    }

    void retry() noexcept {
        try {
            std::list<Entry> batch;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                for (int i = 0; i < 32 && !pending_.empty(); ++i)
                    batch.splice(batch.end(), pending_, pending_.begin());
            }
            for (auto &entry : batch) {
                struct stat info{};
                if (::lstat(entry.path.c_str(), &info)) {
                    if (errno != ENOENT) defer(std::move(entry));
                    continue;
                }
                if (!S_ISDIR(info.st_mode) || info.st_dev != entry.device || info.st_ino != entry.inode)
                    continue;
                std::error_code error;
                erase_(entry.path, error);
                if (error) defer(std::move(entry));
            }
        } catch (...) {} // Best effort, like the owning session's final sweep.
    }
};

inline TemporaryCleanup &temporary_cleanup() {
    static TemporaryCleanup cleanup;
    return cleanup;
}
} // namespace lemo
