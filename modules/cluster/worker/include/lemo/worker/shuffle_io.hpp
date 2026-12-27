#pragma once
#include "lemo/common/cancellation.hpp"
#include "lemo/common/file_segments.hpp"
#include "lemo/common/managed_buffer.hpp"
#include "lemo/protocol/remote_task.hpp"
#include <condition_variable>
#include <functional>
#include <mutex>
#include <map>
#include <memory>

namespace lemo {
namespace worker_detail {struct ShuffleInputBlock; class ShuffleInputStore;}
class NetworkServer;
struct ShuffleReadRequest;
struct ShuffleReadExecutionStats {
    size_t threads=0, queued=0, running=0, capacity=0;
    size_t batches=0, batch_share=0, owner_share=0;
    size_t max_batch_admitted=0, max_owner_admitted=0;
    uint64_t busy_retries=0;
};
enum class MaterializedShuffleMode { Direct, Consolidated };
// Explicit Worker storage policy, independent of Exchange partition semantics.
MaterializedShuffleMode parse_materialized_shuffle_mode(const std::string &value);
// Worker-local location index for an accepted materialized output. One logical
// block is a complete Parquet payload, even when backed by a container segment.
// This is storage metadata, not a second selected-Attempt ledger.
struct MaterializedShuffleBlock {
    std::filesystem::path file;
    uint64_t offset = 0, bytes = 0;
    bool segmented = false;
    std::string sha256;
    FileSegmentList segments;
    std::shared_ptr<const ManagedBuffer> buffer;
};
// Called after local Task acceptance, before any remote artifact is published.
// Validates the Writer's block receipts and returns an index in manifest order.
// The Writer produces bucket files in Direct mode and writes multi-bucket
// Hash/Range streams into port containers in Consolidated mode.
// Every output, including table files, requires a Writer receipt; publication
// never reconstructs receipts by hashing ordinary closed files.
// Consumes rvalue receipts and returns that storage after validation; lvalues copy.
// Failure releases consumed receipt holds and leaves the Attempt unpublished;
// the caller still owns task-directory cleanup.
std::vector<MaterializedShuffleBlock> materialize_shuffle_outputs(const TaskSpec &spec,
    const ResultManifest &manifest, const CancellationContext &check_cancelled,
    MaterializedShuffleMode mode,
    const std::vector<std::string> &written_hashes,
    std::vector<MaterializedShuffleBlock> written_blocks);

class ShuffleFetchFailure : public std::runtime_error {
public:
    ShuffleFetchFailure(uint32_t index, const std::string &message) : std::runtime_error(message), input(index) {}
    uint32_t input;
};
// Worker-owned leases, independent of DuckDB spill and the master's slot ledger.
// Lifetimes must end before the owning Worker is destroyed.
struct ShuffleStagingReservation {
    uint64_t bytes = 0;
    std::shared_ptr<void> hold;
};
class ShuffleReadBudget {
public:
    explicit ShuffleReadBudget(uint64_t staging_bytes, uint32_t concurrent_reads = 4, uint32_t reads_per_owner = 2,
        size_t pending_reads = 256);
    ~ShuffleReadBudget();
    ShuffleReadExecutionStats execution_stats();
    std::shared_ptr<void> reserve_staging(uint64_t bytes, const CancellationContext &check_cancelled);
    // Prefer complete Task residency with one nonblocking admission. On miss,
    // wait only for the original bounded window; never hold a partial upgrade.
    ShuffleStagingReservation reserve_task_staging(uint64_t total, uint64_t largest, uint64_t disk_available,
        const CancellationContext &check_cancelled, const LogContext &context = {});
    std::shared_ptr<void> reserve_read(const CancellationContext &check_cancelled);
    std::shared_ptr<void> reserve_read(const Endpoint &owner, const CancellationContext &check_cancelled);
private:
    friend class ShuffleReader;
    struct Executor;
    Executor &executor();
    std::shared_ptr<void> execute_reads(const std::vector<ShuffleReadRequest> &requests,
        const CancellationContext &check_cancelled,
        const std::function<void(uint32_t,bool)> &finished,bool retain_read);
    std::shared_ptr<void> try_reserve_read_locked(const std::string &owner);
    std::shared_ptr<void> reserve_staging_for(uint64_t bytes, bool wait, const CancellationContext &check_cancelled,
        const LogContext &context = {});
    std::shared_ptr<void> reserve_read_for(std::string owner, const CancellationContext &check_cancelled);
    std::mutex mutex_;
    CancellationEvent changed_;
    uint64_t staging_limit_, staged_ = 0;
    uint32_t read_limit_, reading_ = 0;
    uint32_t owner_limit_;
    std::map<std::string,uint32_t> owner_reads_;
    size_t pending_reads_;
    std::mutex executor_init_;
    std::unique_ptr<Executor> executor_;
};
struct ShuffleReadRequest {
    uint32_t input;
    RemoteFile source;
    std::filesystem::path destination;
    std::string expected_sha256 = {};
    std::shared_ptr<worker_detail::ShuffleInputBlock> memory = {};
    std::optional<ShuffleOutputCheck> output_check = {};
};
// Borrow only this Worker's selected immutable artifact; validate its receipt
// (or compute one for legacy callers). Miss/fallback retains the fetch path.
std::shared_ptr<worker_detail::ShuffleInputBlock> borrow_local_shuffle_input(NetworkServer &server,
    const ShuffleReadRequest &request,const CancellationContext &check_cancelled,
    const std::shared_ptr<worker_detail::ShuffleInputStore> &memory = {});
using LocalShuffleInputResolver=std::function<std::shared_ptr<worker_detail::ShuffleInputBlock>(
    const ShuffleReadRequest &,const CancellationContext &)>;
struct BroadcastInputLease {
    std::filesystem::path path;
    std::shared_ptr<void> hold;
    bool downloaded = false;
    std::shared_ptr<worker_detail::ShuffleInputBlock> memory = {};
    std::shared_ptr<worker_detail::ShuffleInputBlock> local = {};
    std::shared_ptr<const void> physical_identity=std::make_shared<const char>(0);
};
struct BroadcastObjectLease {
    std::vector<BroadcastInputLease> blocks;
};
// Query-scoped immutable payload reuse. Caller fences a query before release;
// leases cover every local reader. No cross-query or persistent reuse.
class BroadcastInputCache {
public:
    BroadcastInputCache(std::filesystem::path root, uint64_t capacity_bytes, LogContext log_context = {});
    ~BroadcastInputCache();
    std::optional<BroadcastObjectLease> acquire(const RemoteTask &task, const BroadcastObject &object,
        ShuffleReadBudget &budget, std::shared_ptr<worker_detail::ShuffleInputStore> memory,
        const CancellationContext &check_cancelled, const LogContext &log_context = {},
        const LocalShuffleInputResolver &local = {});
    // Bounded object preparation; preserves each object's atomic ready/lease contract.
    std::vector<std::optional<BroadcastObjectLease>> acquire_many(const RemoteTask &task,
        ShuffleReadBudget &budget, std::shared_ptr<worker_detail::ShuffleInputStore> memory,
        const CancellationContext &check_cancelled, const LogContext &log_context = {},
        const LocalShuffleInputResolver &local = {});
    // Nonblocking: false means active readers/loading/deletion still drain.
    // Unpersist preserves validity; destroy fences this exact object version.
    bool unpersist(const std::string &query, const std::string &id, const std::string &version);
    bool destroy(const std::string &query, const std::string &id, const std::string &version);
    bool release_query(const std::string &query);
    // Retry failed loads and pending unpersist/destroy; active leases stay retained.
    bool reap_failed();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
// Bounded background fetch with per-block readiness. Readers may proceed after
// their selected block is verified; finish joins and checks all selected inputs
// before publishing any output. Destruction cancels and drains outstanding IO.
class ShufflePrefetch {
public:
    ShufflePrefetch(std::vector<ShuffleReadRequest> requests,ShuffleReadBudget &budget,
        CancellationContext check_cancelled);
    ~ShufflePrefetch();
    void wait(uint32_t input) const;
    void finish();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

// The existing file backend: primary then mirror, full immutable files. The same
// URI/empty storage bindings bypass this adapter.
class ShuffleReader {
public:
    // All fetches use the budget owner's bounded executor.
    // Verify an optional selected-output digest before accepting an owner.
    // Hold the successful owner's lease through validation. Failed primary
    // attempts release both quotas before reserving the actual fallback owner.
    std::shared_ptr<void> fetch(const ShuffleReadRequest &, const CancellationContext &, ShuffleReadBudget &) const;
    std::shared_ptr<void> fetch(uint32_t input, const RemoteFile &source, const std::filesystem::path &destination,
        const CancellationContext &check_cancelled, ShuffleReadBudget &budget,
        const std::string &expected_sha256 = {}) const;
    // Submit to the budget owner's shared bounded executor (Worker-wide in production).
    // Each batch runs at most four reads; quota waits stay queued, outside readers.
    // All admitted work drains before returning/throwing; first failure retains input ID.
    // finished(index, succeeded) can run concurrently; caller
    // synchronizes its metrics and accounts bytes only for successful files.
    // Completion is a notification: a batch may deliver several blocks on one
    // reader thread. Callbacks must not wait for another block notification.
    void fetch_many(const std::vector<ShuffleReadRequest> &requests, ShuffleReadBudget &budget,
        const CancellationContext &check_cancelled,
        const std::function<void(uint32_t, bool)> &finished) const;

};
} // namespace lemo
