#include "lemo/common/wire_namespace.hpp"
#pragma once
#include "query_lookup.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "lemo/result/cursor.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/transport/server.hpp"
#include <atomic>
#include <transport.pb.h>
#include <chrono>
#include <map>
#include <set>

namespace lemo {class HdfsResultEntry; struct ResultJournal;}
namespace lemo::worker_detail {
// Acquired under Worker state locking. Its lifetime pins ordinary task output;
// destroy outside that lock. The store never owns or inspects Attempt receipts.
struct ResultSource {
    MaterializedShuffleBlock block;
    std::shared_ptr<const LogContext> log_context;
    virtual ~ResultSource() = default;
    virtual void check_cancelled() const = 0; // Called without the state lock.
    virtual bool valid_locked() const = 0;
};

class ResultLeaseUnavailable : public NetworkError {
public:
    using NetworkError::NetworkError;
};

// Owns delivered payloads, leases, reader identity and reclamation accounting.
// Borrows Worker synchronization so extraction preserves existing lock ordering.
// No RPC request/context, Attempt state, executor or maintenance thread belongs here.
class ResultStore {
public:
    using SourceFactory = std::function<std::unique_ptr<ResultSource>(const ResultManifest &, uint32_t)>;
    using CursorFactory = std::function<std::shared_ptr<ResultCursor>(const std::string &,
        const ResultDescriptor &, uint64_t, const std::string &)>;
    using Diagnostic = std::function<void(const std::string &, const std::string &,
        const std::string &, const LogContext &)>;
    struct Storage {
        std::function<std::string(const std::string &)> location;
        std::function<void(const std::filesystem::path &, const std::string &, const FileFingerprint &,
            const std::atomic<bool> &, bool &)> publish;
        std::function<bool(const std::string &, const FileFingerprint &, bool)> erase;
    };
    ResultStore(std::filesystem::path directory, std::mutex &state, std::mutex &cleanup,
        const std::atomic<bool> &stopping, NetworkServer &transport,
        CursorFactory open_cursor, Diagnostic diagnostic, Storage storage = {});
    ResultStore(const ResultStore &) = delete;
    ResultStore &operator=(const ResultStore &) = delete;

    void restore_archives(std::filesystem::path directory, std::string worker, std::string storage_root, std::shared_ptr<ResultJournal> journal = {});
    wire::ArchivedResultRecord archive(const std::string &key, uint64_t expires_at_ms, bool discard);
    std::string hold(const ResultManifest &, uint32_t output, const std::string &digest,
        uint32_t lease_ms, const SourceFactory &source);
    void renew(const std::string &key, uint32_t lease_ms);
    void renew_query(const std::string &query, uint32_t lease_ms);
    bool release(const std::string &key);
    bool release_query(const std::string &query);
    // Returns the replay-capable cursor, or null at reader capacity. Opening
    // never holds state locking; capacity rejection does not install a cursor.
    std::shared_ptr<ResultCursor> reader(const std::string &key, const std::string &cursor_id,
        const ResultDescriptor &, const std::string &canonical, uint64_t sequence);
    void close_reader(const std::string &key, const std::string &cursor_id);

    // Composition-root callbacks already hold the shared state lock.
    void reap_locked(std::unique_lock<std::mutex> &);
    void artifact_drained_locked(const std::string &key, std::unique_lock<std::mutex> &);
    std::vector<std::shared_ptr<ResultCursor>> readers_locked() const;
    void stop_locked();
    void cancel_publications_locked(const QueryLookup &query);
private:
    struct RetainedResult {
        std::filesystem::path path;
        uint64_t bytes;
        // A whole-file hard link retains the inode; an extracted segment owns
        // its own file. Neither charge is returned before deletion succeeds.
        uint64_t storage_bytes;
        std::string sha256, manifest_sha256, query;
        std::chrono::steady_clock::time_point deadline;
        bool retiring = false, cleanup_reported = false, publishing = true;
        std::string cursor_id, cursor_descriptor;
        std::shared_ptr<ResultCursor> cursor;
        std::shared_ptr<const LogContext> log_context;
        std::string remote_uri;
        uint64_t archive_expiry = 0;
        bool archived = false, durable = false;
        std::set<std::string> closed_readers;
        std::shared_ptr<std::atomic<bool>> publication_stop = std::make_shared<std::atomic<bool>>(false);
        bool remote_confirmed = false;
        std::shared_ptr<HdfsResultEntry> hdfs_candidate;
        std::shared_ptr<const ManagedBuffer> candidate_pin;
    };
    bool release_locked(const std::string &, std::unique_lock<std::mutex> &, bool background = false);
    std::filesystem::path directory_, archive_directory_;
    std::string archive_worker_, archive_root_;
    std::shared_ptr<ResultJournal> journal_;
    void save_archive(const wire::ArchivedResultRecord &);
    void erase_archive(const std::string &);
    std::mutex &mutex_, &cleanup_mutex_;
    const std::atomic<bool> &stopping_;
    NetworkServer &transport_;
    CursorFactory open_cursor_;
    Diagnostic diagnostic_;
    Storage storage_;
    using Results = std::map<std::string, RetainedResult>;
    Results retained_results_;
    // Restored records may carry an opaque key unrelated to their query ID.
    bool grouped_by_query_ = true;
    std::pair<Results::iterator, Results::iterator> query_range_locked(std::string prefix);
    uint64_t retained_bytes_ = 0;
    static constexpr uint64_t retained_limit_ = 8ULL*1024*1024*1024;
};
} // namespace lemo::worker_detail
