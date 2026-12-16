#pragma once
#include "attempt_artifacts.hpp"
#include "disk_cache_partitions.hpp"
#include "staging_cleanup.hpp"
#include "lemo/transport/server.hpp"
#include <functional>

namespace lemo::worker_detail {
// Owns ordinary output metadata readers, staging holds and deletion/retry state.
// TaskRuntime owns admission and receipts; ResultStore owns delivered leases.
// All *_locked operations borrow the existing Worker state lock.
class ArtifactLifecycle {
public:
    using Record=std::shared_ptr<AttemptArtifacts>;
    using Diagnostic=std::function<void(const std::string &,const std::string &,const std::string &,const LogContext &)>;
    using ReaderReleased=std::function<void(const std::string &,std::unique_lock<std::mutex> &)>;
    ArtifactLifecycle(std::filesystem::path tasks,std::mutex &state,NetworkServer &,Diagnostic,ReaderReleased);
    ArtifactLifecycle(const ArtifactLifecycle &)=delete;
    ArtifactLifecycle &operator=(const ArtifactLifecycle &)=delete;
    class MetadataRead {
    public:
        ~MetadataRead();
        // Borrow outside state locking, only while this reader remains alive.
        // An unpublished pin has no Manifest and this accessor rejects it.
        const ResultManifest &manifest() const;
        MetadataRead(const MetadataRead &)=delete;
        MetadataRead &operator=(const MetadataRead &)=delete;
    private:
        friend class ArtifactLifecycle;
        MetadataRead(ArtifactLifecycle &,Record,const std::string &query);
        ArtifactLifecycle &owner_;
        Record record_;
        const ResultManifest *manifest_;
        std::string query_;
    };
    // Acquire under state locking; destroy outside it, before owner shutdown.
    std::unique_ptr<MetadataRead> read_metadata_locked(const Record &,const std::string &query);
    class CacheSource {
    public:
        // Invoke outside Worker state locking. The pin remains alive across
        // verification and the immutable copy into cache ownership.
        bool publish(DiskCachePartitions &, const DiskCachePartitions::Ticket &) const;
    private:
        friend class ArtifactLifecycle;
        CacheSource(TaskIdentity, std::filesystem::path, std::shared_ptr<const ManagedBuffer>, FileFingerprint);
        TaskIdentity identity_;
        std::filesystem::path path_;
        std::shared_ptr<const ManagedBuffer> buffer_;
        FileFingerprint fingerprint_;
        std::unique_ptr<MetadataRead> reading_;
    };
    // The caller supplies the selected output coordinates. Only a complete
    // local Parquet payload with the matching receipt can be retained.
    // The returned pin must be destroyed outside Worker state locking.
    std::unique_ptr<CacheSource> pin_cache_source_locked(const Record &, const TaskIdentity &,
        uint32_t port, uint32_t partition, const FileFingerprint &);
    MaterializedShuffleBlock output_block_locked(const Record &,uint32_t index) const;
    std::vector<std::string> output_hashes(const MetadataRead &,const ResultManifest &,
        const std::function<void()> &check_cancelled) const;
    void publish_locked(const std::string &key,const Record &,const TaskSpec &,ResultManifest,
        std::vector<MaterializedShuffleBlock>,std::shared_ptr<const LogContext>);
    bool revoke_locked(const std::string &key);
    // Caller keeps the original cleanup claim and has confirmed execution exit
    // and transport drain. False retains the record and staging charge for retry.
    bool remove_locked(const std::string &key,Record &,bool whole_task,CleanupClaim &,const LogContext &);
    class InputCleanup {
    public:
        ~InputCleanup();
        InputCleanup(const InputCleanup &)=delete;
        InputCleanup &operator=(const InputCleanup &)=delete;
    private:
        friend class ArtifactLifecycle;
        InputCleanup(std::filesystem::path,Record,std::shared_ptr<const LogContext>);
        std::filesystem::path path_;
        Record record_;
        std::shared_ptr<const LogContext> context_;
    };
    // Execution-owner-only: called outside state locking while the Attempt is
    // active. The execution scope retains the guard across service publication;
    // destruction follows downloader/native-reader unwind before slot release.
    // Failed deletion retains the record's staging hold.
    std::unique_ptr<InputCleanup> stage_inputs(const std::string &key,const Record &,ShuffleStagingReservation,
        std::shared_ptr<const LogContext>);
private:
    void release_reader(const Record &,const std::string &query) noexcept;
    static void release_inputs(const std::filesystem::path &,const Record &,const LogContext &);
    static void report_cleanup(const Record &,const std::filesystem::path &,const std::error_code &,const LogContext &) noexcept;
    std::filesystem::path tasks_;
    std::mutex &state_;
    NetworkServer &transport_;
    Diagnostic diagnostic_;
    ReaderReleased reader_released_;
};
} // namespace lemo::worker_detail
