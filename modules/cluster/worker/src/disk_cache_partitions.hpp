#pragma once

#include "lemo/common/fingerprint.hpp"
#include "lemo/common/managed_buffer.hpp"
#include "lemo/protocol/task.hpp"
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>

namespace lemo::worker_detail {
// Worker-local storage for one registered DISK_ONLY cache generation. The
// caller supplies the selected Attempt and pins its source bytes
// until publication returns. The caller must forward exact selection
// invalidations, including while publication is pending. This store has no
// scheduler or selection API.
class DiskCachePartitions final {
    struct State;
    struct Block;
public:
    class Ticket {
        friend class DiskCachePartitions;
        Ticket(std::shared_ptr<State>, uint32_t, uint64_t);
        std::weak_ptr<State> owner_;
        uint32_t partition_;
        uint64_t epoch_;
    };
    class ReadLease {
        friend class DiskCachePartitions;
        ReadLease(std::shared_ptr<State>, uint32_t, std::shared_ptr<const Block>);
    public:
        ReadLease(ReadLease &&) noexcept = default;
        ReadLease &operator=(ReadLease &&) = delete;
        ~ReadLease();
        const std::filesystem::path &path() const;
        const FileFingerprint &fingerprint() const;
    private:
        std::shared_ptr<State> state_;
        uint32_t partition_;
        std::shared_ptr<const Block> block_;
    };

    // directory must be a fresh, private child of the Worker cache area.
    DiskCachePartitions(std::filesystem::path directory, uint32_t partitions, uint64_t bytes);
    ~DiskCachePartitions();
    DiskCachePartitions(const DiskCachePartitions &) = delete;
    DiskCachePartitions &operator=(const DiskCachePartitions &) = delete;

    // The selected receipt is registered before any file work. Loss can
    // revoke it even if the publisher has not started or must retry.
    std::optional<Ticket> ticket(uint32_t partition, const TaskIdentity &selected) const;
    bool publish_selected(const Ticket &, const TaskIdentity &, const std::filesystem::path &closed_file,
        const FileFingerprint &);
    bool publish_selected(const Ticket &, const TaskIdentity &, const ManagedBuffer &, const FileFingerprint &);
    std::optional<ReadLease> read(uint32_t partition) const;
    // Revokes exactly the old fill. A replacement uses the new ticket.
    bool invalidate(const Ticket &, const TaskIdentity &);
    // A reader which cannot open or verify its file can report the exact
    // publication it consumed. An older lease cannot revoke a replacement.
    bool invalidate(const ReadLease &);
    // Refuse new reads and publication immediately. Repeated calls retry
    // deletion and report success only after all leases and writes drain.
    bool retire();
    void reap();
    uint64_t charged_bytes() const;
private:
    bool publish_selected(const Ticket &, const TaskIdentity &, const FileFingerprint &,
        const std::function<void(const std::filesystem::path &)> &publish);
    std::shared_ptr<State> state_;
};
} // namespace lemo::worker_detail
