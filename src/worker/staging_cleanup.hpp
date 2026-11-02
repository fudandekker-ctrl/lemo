#pragma once
#include <filesystem>
#include <memory>
#include <mutex>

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
