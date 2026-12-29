#pragma once
#include "lemo/common/fingerprint.hpp"
#include "lemo/query/query_result.hpp"
#include <functional>
#include <memory>
#include <stdexcept>
#include <utility>

namespace lemo {
class NetworkCoordinator;
namespace master_detail {
// One synchronous QueryService read. Only the execution thread touches
// this object. The Coordinator borrows it during publication, never during
// cancellation or teardown by the registry.
class RemoteResultHandoff final : public std::enable_shared_from_this<RemoteResultHandoff> {
public:
    using Release = std::function<bool(const RemoteResultFile &)>;
    using Unconfirmed = std::function<void(const RemoteResultFile &, const char *)>;
    RemoteResultHandoff(Release release, Unconfirmed unconfirmed)
        : release_(std::move(release)), unconfirmed_(std::move(unconfirmed)) {}
    RemoteResultHandoff(const RemoteResultHandoff &) = delete;
    RemoteResultHandoff &operator=(const RemoteResultHandoff &) = delete;

    void attach(NetworkCoordinator &execution);

    // Copy only the final ordered descriptors, before taking the publication
    // lock. Until publish(), Coordinator cleanup still owns attempted holds.
    void prepare(const std::string &query, const FileFingerprint &receipt,
            const std::vector<RemoteResultFile> &files) {
        if (published()) throw std::logic_error("remote result already published");
        query_ = query;
        receipt_ = receipt;
        files_ = files;
    }
    void publish() noexcept { state_ = State::Published; }
    bool published() const noexcept { return state_ != State::Pending; }

    // An action can fail after consuming its receipt, or return a different
    // descriptor. Never use action-provided identities for failure cleanup.
    void verify(const std::string &query, const DeliveredQueryResult &result) {
        if (state_ != State::Published || query_ != query || !result.artifact.empty() ||
            result.sealed_empty != files_.empty() || result.bytes != receipt_.bytes ||
            result.sha256 != receipt_.sha256 || result.remote_files.size() != files_.size())
            throw std::runtime_error("remote delivery differs from Coordinator publication");
        for (size_t i = 0; i < files_.size(); ++i) {
            const auto &file = files_[i];
            const auto &actual = result.remote_files[i];
            if (file.identity.query_id != query || !(actual.identity == file.identity) ||
                actual.output != file.output || actual.owner.host != file.owner.host ||
                actual.owner.port != file.owner.port || actual.incarnation != file.incarnation ||
                actual.key != file.key || actual.archive_worker != file.archive_worker ||
                actual.bytes != file.bytes || actual.sha256 != file.sha256)
                throw std::runtime_error("remote file differs from Coordinator publication");
        }
        state_ = State::Verified;
    }
    // Under the registry lock, immediately before service publication or
    // archival. Neither ownership transfer nor disarming requires allocation.
    void adopt(const std::string &query, std::vector<RemoteResultFile> &destination) {
        if (state_ != State::Verified || query != query_ || !destination.empty())
            throw std::logic_error("invalid remote result handoff");
        destination.swap(files_);
        state_ = State::Adopted;
    }
    ~RemoteResultHandoff() {
        if (state_ != State::Published && state_ != State::Verified) return;
        for (const auto &file : files_) {
            try {
                if (!release_(file)) report(file, "result still draining");
            } catch (const std::exception &error) {
                report(file, error.what());
            } catch (...) {
                report(file, "result release failed");
            }
        }
    }

private:
    enum class State { Pending, Published, Verified, Adopted };
    State state_ = State::Pending;
    Release release_;
    Unconfirmed unconfirmed_;
    void report(const RemoteResultFile &file, const char *message) noexcept {
        try { unconfirmed_(file, message); }
        catch (...) { /* Preserve the action error and try the remaining keys. */ }
    }
    std::string query_;
    FileFingerprint receipt_{};
    std::vector<RemoteResultFile> files_;
};
} // namespace master_detail
} // namespace lemo
