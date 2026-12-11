#include "disk_cache_partitions.hpp"
#include "staging_cleanup.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <limits>
#include <list>
#include <mutex>
#include <stdexcept>
#include <vector>

namespace lemo::worker_detail {
namespace fs = std::filesystem;

struct DiskCachePartitions::Block {
    fs::path path;
    FileFingerprint fingerprint;
    TaskIdentity attempt;
    // Protected by State::mutex. A pending file cannot be read or reaped.
    bool retired = false;
};

struct DiskCachePartitions::State {
    struct Slot {
        uint64_t epoch = 1;
        std::optional<TaskIdentity> selected;
        std::shared_ptr<Block> pending;
        std::shared_ptr<Block> current;
    };

    State(fs::path path, uint32_t partitions, uint64_t bytes)
        : directory(fs::absolute(path).lexically_normal()), capacity(bytes), slots(partitions) {
        if (!fs::create_directory(directory))
            throw std::invalid_argument("cache directory must be private and new");
    }

    static void revoke(Slot &slot) {
        if (slot.epoch == std::numeric_limits<uint64_t>::max())
            throw std::overflow_error("cache partition epoch exhausted");
        ++slot.epoch;
        slot.selected.reset();
        if (slot.current) {
            slot.current->retired = true;
            slot.current.reset();
        }
    }

    void reap() {
        // The last reader must not lose its cleanup turn to a concurrent
        // reaper that already took its snapshot. No state lock is held here.
        std::lock_guard<std::mutex> cleanup(reap_mutex);
        std::list<std::shared_ptr<Block>> ready;
        {
            std::lock_guard<std::mutex> lock(mutex);
            for (auto it = blocks.begin(); it != blocks.end();) {
                const auto candidate = it++;
                if ((*candidate)->retired && candidate->use_count() == 1)
                    ready.splice(ready.end(), blocks, candidate);
            }
        }
        while (!ready.empty()) {
            const auto &block = ready.front();
            // The immutable publisher stages in this same directory. A
            // partial copy or uncertain publication must retire together.
            const auto error = remove_private_files(block->path.parent_path());
            std::lock_guard<std::mutex> lock(mutex);
            if (error) {
                blocks.splice(blocks.end(), ready, ready.begin());
            } else {
                charged -= block->fingerprint.bytes;
                ready.pop_front();
            }
        }
    }

    ~State() {
        std::error_code error;
        // A failed deletion remains in the private cache directory for the
        // Worker cache-area owner. Never remove files from a caller's directory.
        fs::remove(directory, error);
    }

    const fs::path directory;
    const uint64_t capacity;
    mutable std::mutex mutex;
    std::mutex reap_mutex;
    uint64_t charged = 0;
    uint64_t next_file = 0;
    bool retired = false;
    std::vector<Slot> slots;
    std::list<std::shared_ptr<Block>> blocks;
};

DiskCachePartitions::Ticket::Ticket(std::shared_ptr<State> owner, uint32_t partition, uint64_t epoch)
    : owner_(std::move(owner)), partition_(partition), epoch_(epoch) {}

DiskCachePartitions::ReadLease::ReadLease(std::shared_ptr<State> state, uint32_t partition,
        std::shared_ptr<const Block> block)
    : state_(std::move(state)), partition_(partition), block_(std::move(block)) {}

DiskCachePartitions::ReadLease::~ReadLease() {
    if (!state_) return;
    block_.reset();
    state_->reap();
}

const fs::path &DiskCachePartitions::ReadLease::path() const { return block_->path; }
const FileFingerprint &DiskCachePartitions::ReadLease::fingerprint() const { return block_->fingerprint; }

DiskCachePartitions::DiskCachePartitions(fs::path directory, uint32_t partitions, uint64_t bytes)
    : state_(std::make_shared<State>(std::move(directory), partitions, bytes)) {}

DiskCachePartitions::~DiskCachePartitions() { retire(); }

std::optional<DiskCachePartitions::Ticket> DiskCachePartitions::ticket(uint32_t partition,
        const TaskIdentity &selected) const {
    if (selected.query_id.empty()) throw std::invalid_argument("cache ticket requires a selected attempt");
    std::lock_guard<std::mutex> lock(state_->mutex);
    if (state_->retired) return {};
    auto &slot = state_->slots.at(partition);
    if (slot.selected && !(*slot.selected == selected)) return {};
    if (!slot.selected) slot.selected = selected;
    return Ticket(state_, partition, slot.epoch);
}

bool DiskCachePartitions::publish_selected(const Ticket &ticket, const TaskIdentity &attempt,
        const fs::path &closed_file, const FileFingerprint &expected) {
    return publish_selected(ticket, attempt, expected, [&](const fs::path &destination) {
        const auto source = fingerprint_local_file(closed_file);
        if (source.bytes != expected.bytes || source.sha256 != expected.sha256)
            throw std::invalid_argument("selected cache file fingerprint differs");
        publish_local_file(closed_file, destination);
    });
}

bool DiskCachePartitions::publish_selected(const Ticket &ticket, const TaskIdentity &attempt,
        const ManagedBuffer &buffer, const FileFingerprint &expected) {
    return publish_selected(ticket, attempt, expected, [&](const fs::path &destination) {
        if (buffer.size() != expected.bytes)
            throw std::invalid_argument("selected cache buffer length differs");
        publish_local_buffer(buffer, destination);
    });
}

bool DiskCachePartitions::publish_selected(const Ticket &ticket, const TaskIdentity &attempt,
        const FileFingerprint &expected, const std::function<void(const fs::path &)> &publish) {
    if (ticket.owner_.lock() != state_) return false;
    if (attempt.query_id.empty() || expected.sha256.empty() || !expected.bytes)
        throw std::invalid_argument("cache publication requires a selected native file");
    state_->reap();
    std::shared_ptr<Block> block;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        auto &slot = state_->slots.at(ticket.partition_);
        if (state_->retired || slot.epoch != ticket.epoch_ ||
            !slot.selected || !(*slot.selected == attempt)) return false;
        if (slot.current) {
            const auto &existing = *slot.current;
            return existing.attempt == attempt && existing.fingerprint.bytes == expected.bytes &&
                existing.fingerprint.sha256 == expected.sha256;
        }
        if (slot.pending || expected.bytes > state_->capacity - state_->charged) return false;
        if (state_->next_file == std::numeric_limits<uint64_t>::max())
            throw std::overflow_error("cache publication identity exhausted");
        block = std::make_shared<Block>(Block{
            state_->directory / std::to_string(++state_->next_file) / "data.parquet", expected, attempt});
        state_->blocks.push_back(block);
        state_->charged += expected.bytes;
        slot.pending = block;
    }
    const auto complete = [&](bool success) {
        std::lock_guard<std::mutex> lock(state_->mutex);
        auto &slot = state_->slots.at(ticket.partition_);
        slot.pending.reset();
        if (success && !state_->retired && slot.epoch == ticket.epoch_) {
            slot.current = block;
            return true;
        }
        block->retired = true;
        return false;
    };
    try {
        if (!fs::create_directory(block->path.parent_path()))
            throw std::logic_error("cache publication directory already exists");
        publish(block->path);
        const auto stored = fingerprint_local_file(block->path);
        if (stored.bytes != expected.bytes || stored.sha256 != expected.sha256)
            throw std::runtime_error("published cache file fingerprint differs");
    } catch (...) {
        complete(false);
        block.reset();
        state_->reap();
        throw;
    }
    const bool installed = complete(true);
    block.reset();
    state_->reap();
    return installed;
}

std::optional<DiskCachePartitions::ReadLease> DiskCachePartitions::read(uint32_t partition) const {
    std::lock_guard<std::mutex> lock(state_->mutex);
    if (state_->retired) return {};
    const auto &block = state_->slots.at(partition).current;
    if (!block) return {};
    return ReadLease(state_, partition, block);
}

bool DiskCachePartitions::invalidate(const Ticket &ticket, const TaskIdentity &attempt) {
    if (ticket.owner_.lock() != state_) return false;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        auto &slot = state_->slots.at(ticket.partition_);
        if (state_->retired || slot.epoch != ticket.epoch_ ||
            !slot.selected || !(*slot.selected == attempt)) return false;
        State::revoke(slot);
    }
    state_->reap();
    return true;
}

bool DiskCachePartitions::invalidate(const ReadLease &reader) {
    if (reader.state_ != state_ || !reader.block_) return false;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        auto &slot = state_->slots.at(reader.partition_);
        if (state_->retired || slot.current != reader.block_) return false;
        State::revoke(slot);
    }
    state_->reap();
    return true;
}

bool DiskCachePartitions::retire() {
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->retired = true;
        for (auto &slot : state_->slots) if (slot.current) {
            slot.current->retired = true;
            slot.current.reset();
        }
    }
    state_->reap();
    std::lock_guard<std::mutex> lock(state_->mutex);
    return state_->charged == 0;
}

void DiskCachePartitions::reap() { state_->reap(); }
uint64_t DiskCachePartitions::charged_bytes() const {
    std::lock_guard<std::mutex> lock(state_->mutex);
    return state_->charged;
}
} // namespace lemo::worker_detail
