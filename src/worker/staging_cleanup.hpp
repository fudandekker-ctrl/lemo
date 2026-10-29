#pragma once
#include <filesystem>
#include <memory>

namespace cspark::worker_detail {
// The deduplication record may outlive its files. Release its staging lease
// whenever deletion is confirmed, including a later whole-task cleanup retry.
inline bool remove_staged_files(const std::filesystem::path &path, std::shared_ptr<void> &lease) {
    std::error_code error;
    std::filesystem::remove_all(path, error);
    if (error) return false;
    lease.reset();
    return true;
}
} // namespace cspark::worker_detail
