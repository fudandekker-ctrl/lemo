#include "cspark/common/log_record.hpp"
#pragma once
#include <filesystem>
#include <memory>
#include <mutex>
#include <iostream>

namespace cspark::worker_detail {
// Claim cleanup without waiting under the Worker state lock. Keep the claim
// through I/O, but restore state locking before publishing deletion/quotas.
class CleanupClaim {
public:
    CleanupClaim(std::unique_lock<std::mutex> &state, std::mutex &serial)
        : state_(state), claim_(serial,std::try_to_lock) {}
    explicit operator bool() const { return claim_.owns_lock(); }
    template<class Action> auto run(Action action) -> decltype(action()) {
        state_.unlock();
        try {
            auto result=action();state_.lock();return result;
        } catch (...) {state_.lock();throw;}
    }
private:
    std::unique_lock<std::mutex> &state_;
    std::unique_lock<std::mutex> claim_;
};
// Destructors cannot propagate cleanup failures. Owners retry retained paths.
inline std::error_code remove_private_files(const std::filesystem::path &path) noexcept {
    std::error_code error;
    try { std::filesystem::remove_all(path, error); }
    catch (const std::filesystem::filesystem_error &e) { error=e.code(); }
    catch (...) { error=std::make_error_code(std::errc::io_error); }
    return error;
}
inline void log_cleanup_error(const std::filesystem::path &path, const std::error_code &error, const LogContext &context = {}) noexcept {
    try { log_stderr("worker", "staging_cleanup", "WARN", "private_files_cleanup_failed", error.message(), {{"path", path.string()}}, context); } catch (...) {}
}
// The deduplication record may outlive its files. Release its staging lease
// whenever deletion is confirmed, including a later whole-task cleanup retry.
inline bool remove_staged_files(const std::filesystem::path &path, std::shared_ptr<void> &lease, const LogContext &context = {}) {
    const auto error=remove_private_files(path);
    if (error) { log_cleanup_error(path,error,context); return false; }
    lease.reset();
    return true;
}
} // namespace cspark::worker_detail
