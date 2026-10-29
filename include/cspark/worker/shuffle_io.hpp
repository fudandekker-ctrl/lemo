#pragma once
#include "cspark/executor/output_writer.hpp"
#include "cspark/protocol/remote_task.hpp"
#include <condition_variable>
#include <mutex>
#include <map>

namespace cspark {
enum class MaterializedShuffleMode { Direct, Consolidated };
// Explicit Worker storage policy, independent of Exchange partition semantics.
MaterializedShuffleMode parse_materialized_shuffle_mode(const std::string &value);
struct ShuffleMaterializationMetrics {
    // Payload bytes copied by consolidation, not physical filesystem IO.
    uint64_t copied_bytes = 0;
};
// Worker-local location index for an accepted materialized output. One logical
// block is a complete Parquet payload, even when backed by a container segment.
// This is storage metadata, not a second selected-Attempt ledger.
struct MaterializedShuffleBlock {
    std::filesystem::path file;
    uint64_t offset = 0, bytes = 0;
    bool segmented = false;
};
// Called after local Task acceptance, before any remote artifact is published.
// Direct preserves final bucket files without copying. Consolidated optionally
// packs multi-bucket LocalPlan Hash/Range ports without decoding payloads.
// The returned index follows manifest order. Single/table/legacy files stay whole.
// A failure leaves the Attempt unpublished; the caller owns task-directory cleanup.
std::vector<MaterializedShuffleBlock> materialize_shuffle_outputs(const TaskSpec &spec,
    const ResultManifest &manifest, const std::function<void()> &check_cancelled,
    MaterializedShuffleMode mode = MaterializedShuffleMode::Direct,
    ShuffleMaterializationMetrics *metrics = nullptr);

class ShuffleFetchFailure : public std::runtime_error {
public:
    ShuffleFetchFailure(uint32_t index, const std::string &message) : std::runtime_error(message), input(index) {}
    uint32_t input;
};
// Worker-owned leases, independent of DuckDB spill and the master's slot ledger.
// Lifetimes must end before the owning Worker is destroyed.
class ShuffleReadBudget {
public:
    explicit ShuffleReadBudget(uint64_t staging_bytes, uint32_t concurrent_reads = 4, uint32_t reads_per_owner = 2);
    std::shared_ptr<void> reserve_staging(uint64_t bytes, const std::function<void()> &check_cancelled);
    std::shared_ptr<void> reserve_read(const std::function<void()> &check_cancelled);
    std::shared_ptr<void> reserve_read(const Endpoint &owner, const std::function<void()> &check_cancelled);
private:
    std::shared_ptr<void> reserve_read_for(std::string owner, const std::function<void()> &check_cancelled);
    std::mutex mutex_;
    std::condition_variable changed_;
    uint64_t staging_limit_, staged_ = 0;
    uint32_t read_limit_, reading_ = 0;
    uint32_t owner_limit_;
    std::map<std::string,uint32_t> owner_reads_;
};
struct ShuffleReadRequest {
    uint32_t input;
    RemoteFile source;
    std::filesystem::path destination;
    std::string expected_sha256 = {};
};
struct BroadcastInputLease {
    std::filesystem::path path;
    std::shared_ptr<void> hold;
    bool downloaded = false;
};
// Query-scoped immutable payload reuse. Caller fences a query before release;
// leases cover every local reader. No cross-query or persistent reuse.
class BroadcastInputCache {
public:
    BroadcastInputCache(std::filesystem::path root, uint64_t capacity_bytes);
    ~BroadcastInputCache();
    std::optional<BroadcastInputLease> acquire(const std::string &query, const ShuffleReadRequest &request,
        ShuffleReadBudget &budget, const std::function<void()> &check_cancelled);
    // Fixed query-local coordinator source, shared by independent row ranges.
    // Source identity is the depot owner/key/size, not a selected Shuffle digest.
    std::optional<BroadcastInputLease> acquire_source(const std::string &query, const ShuffleReadRequest &request,
        ShuffleReadBudget &budget, const std::function<void()> &check_cancelled);
    bool release_query(const std::string &query);
private:
    std::optional<BroadcastInputLease> acquire_impl(const std::string &query, const ShuffleReadRequest &request,
        ShuffleReadBudget &budget, const std::function<void()> &check_cancelled, bool source);
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
// The existing file backend: primary then mirror, full immutable files. The same
// adapter serves downloaded Source inputs; URI/empty bindings bypass it.
class ShuffleReader {
public:
    // Verify an optional selected-output digest before accepting an owner.
    // Hold the successful owner's lease through validation. Failed primary
    // attempts release both quotas before reserving the actual fallback owner.
    std::shared_ptr<void> fetch(uint32_t input, const RemoteFile &source, const std::filesystem::path &destination,
        const std::function<void()> &check_cancelled, ShuffleReadBudget *budget = nullptr,
        const std::string &expected_sha256 = {}) const;
    // A bounded task-local prefetch batch, sharing a Worker-wide read budget.
    // All readers join before returning/throwing; first failure retains input ID.
    // finished(index, elapsed_ns, succeeded) can run concurrently; caller
    // synchronizes its metrics and accounts bytes only for successful files.
    void fetch_many(const std::vector<ShuffleReadRequest> &requests, ShuffleReadBudget &budget,
        const std::function<void()> &check_cancelled,
        const std::function<void(uint32_t, uint64_t, bool)> &finished) const;
    // Consume verified files on the caller thread as they complete. Four slots
    // include fetching, ready and consuming files; a slot is acknowledged only
    // after consumption and deletion. All producers join on every exit path.
    void fetch_pipeline(const std::vector<ShuffleReadRequest> &requests, ShuffleReadBudget &budget,
        const std::function<void()> &check_cancelled,
        const std::function<void(uint32_t, uint64_t, bool)> &finished,
        const std::function<void(uint32_t)> &consume) const;

};
// One output port of one Attempt. Single includes broadcast/gather/local output;
// Hash uses the exact declared key/bucket layout. No selection or publication.
class ShuffleWriter {
public:
    ShuffleWriter(DuckDBExecutor &executor, const Schema &schema, TaskOutputPort port,
        const std::filesystem::path &temporary, const std::filesystem::path &committed, bool field_ids = false);
    void append(duckdb_data_chunk chunk);
    std::vector<OutputFile> finish();
    void request_stop();
private:
    TaskOutputPort port_;
    std::filesystem::path committed_;
    std::vector<std::filesystem::path> files_;
    std::unique_ptr<ParquetOutputWriter> writer_;
};
} // namespace cspark
