#include "lemo/common/wire_namespace.hpp"
#pragma once
#include "lemo/transport/client.hpp"
#include "lemo/protocol/remote_task.hpp"
#include "lemo/protocol/cache_control.hpp"
#include "lemo/protocol/result_batch.hpp"
#include <future>
#include <memory>
#include <set>
#include <chrono>

namespace lemo {
struct TaskDefinitionState;
class WorkerCapabilityError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};
// Worker protocol client. Generic RPC and artifact transfer are inherited.
class NetworkClient : public RpcClient {
    // Only the registered Backend can supply this session's negotiated
    // capability. Standalone callers retain the Inventory probe.
    friend class NetworkSchedulerBackend;
    static std::shared_ptr<TaskDefinitionState> definition_state();
    static std::optional<std::chrono::steady_clock::time_point> definition_wait_deadline(const std::shared_ptr<TaskDefinitionState> &,const TaskIdentity &);
    static void expire_definition_waiter(const std::shared_ptr<TaskDefinitionState> &,const TaskIdentity &);
    static void cancel_definition_waiters(const std::shared_ptr<TaskDefinitionState> &,const std::set<uint32_t> &);
    std::future<int> submit_registered_async(const std::string &incarnation,
        const std::string &registration, uint32_t task_protocol, const RemoteTask &task,
        std::function<std::shared_ptr<void>()> acquire, std::function<void()> completed, uint32_t scan_preparation_protocol = 0, std::shared_ptr<TaskDefinitionState> definitions = {}, std::chrono::steady_clock::time_point until = std::chrono::steady_clock::time_point::max(), bool broadcast_metadata = false, uint32_t remote_protocol = 10, std::shared_ptr<const RemoteTask> owner = {});
    // Optional owner must identify this exact immutable task; absent owner
    // retains the reference API's independent asynchronous copy.
    std::future<int> start_submit_async(const std::string &incarnation, const RemoteTask &task,
        std::function<std::shared_ptr<void>()> acquire, std::function<void()> completed, bool probe, std::shared_ptr<const RemoteTask> owner, bool scan_preparation = true, std::shared_ptr<TaskDefinitionState> definitions = {}, std::chrono::steady_clock::time_point until = std::chrono::steady_clock::time_point::max(), bool broadcast_metadata = false);
public:
    explicit NetworkClient(Endpoint endpoint, int timeout_ms = 500);
    ShuffleOutputState check_shuffle_output(const ShuffleBlockIdentity &, const CancellationContext & = {});
    ShuffleMetadataPage shuffle_metadata(const ShuffleMetadataRequest &request,
        const std::function<void()> &check_cancelled = {});
    // A legacy Worker returns unsupported. Transport uncertainty is preserved
    // so the caller can reconcile using the same cache and partition versions.
    CacheControlReply control_cache(const std::string &incarnation, const CacheControlRequest &,
        const CancellationContext &cancelled = {});
    WorkerCapacity capacity(const std::string &incarnation);
    WorkerInventory inventory(const std::string &incarnation);
    WorkerResourceStatus resources(const std::string &incarnation);
    WorkerResourceStatus configure_resources(const std::string &incarnation, uint64_t expected_revision,
        const std::string &request_id, const WorkerResourceConfig &config);
    void submit(const std::string &incarnation, const RemoteTask &task);
    // 0: accepted; 1: definitely not admitted (no earlier unknown send);
    // 2: admission unknown. Later Busy/local fencing cannot erase uncertainty.
    std::future<int> submit_async(const std::string &incarnation, const RemoteTask &task,
        std::function<std::shared_ptr<void>()> acquire, std::function<void()> completed);
    std::future<RemoteStatus> status_async(const std::string &incarnation, const TaskIdentity &id,
        std::function<void()> completed);
    std::future<RemoteStatus> retire_async(const std::string &incarnation, const TaskIdentity &id,
        bool fetch_status, std::function<void()> completed);
    bool cancel(const std::string &incarnation, const TaskIdentity &id);
    // Stop query execution and retain a short-lived late-submission fence.
    // True means ephemeral attempts/files are reclaimed.
    // False means execution is still unwinding; repeat to confirm cleanup.
    bool close_query(const std::string &incarnation, const std::string &query_id);
    std::future<std::string> close_query_async(const std::string &incarnation,const std::string &query_id,
        const CancellationContext &,std::function<void()> completed);
    // Local-copy lifecycle, exact version only. Caller fences new bindings
    // before destroy; false requires later reconciliation, never a repair.
    bool broadcast_lifecycle(const std::string &incarnation, const std::string &query,
        const std::string &id, const std::string &version, bool destroy);
    // Worker hashes its local output; no artifact bytes cross this RPC.
    TaskResultMetadata fetch_task_result(const std::string &incarnation,const TaskIdentity &identity,
        const CancellationContext &cancelled = {});
    std::vector<std::string> output_hashes(const std::string &incarnation, const ResultManifest &result);
    // Incarnation-scoped, bounded result payload retention independent of query
    // task cleanup. Expiry/release revoke downloads and wait for active senders.
    std::string retain_result(const std::string &incarnation, const ResultManifest &result,
        uint32_t output, const std::string &sha256, uint32_t lease_ms,
        const CancellationContext &check_cancelled = {});
    std::future<std::string> retain_result_async(const std::string &incarnation,const ResultManifest &result,
        uint32_t output,const std::string &sha256,uint32_t lease_ms,const CancellationContext &cancelled,std::function<void()> completed);
    std::future<std::string> renew_result_async(const std::string &incarnation,const std::string &key,
        uint32_t lease_ms,const CancellationContext &cancelled,std::function<void()> completed);
    std::shared_ptr<const wire::ArchivedResultRecord> archive_result(const std::string &incarnation, const std::string &key, uint64_t expires_at_ms, bool discard = false,const CancellationContext &cancelled = {});
    void renew_result(const std::string &incarnation, const std::string &key, uint32_t lease_ms);
    void renew_results(const std::string &incarnation, const std::string &query, uint32_t lease_ms);
    bool release_result(const std::string &incarnation, const std::string &key);
    bool release_results(const std::string &incarnation, const std::string &query);
    std::unique_ptr<wire::ResultBatch> read_result(const std::string &incarnation, const std::string &key,
        const std::string &cursor, uint64_t sequence, const ResultDescriptor &descriptor, const CancellationContext &cancelled = {});
    void close_result(const std::string &incarnation, const std::string &key, const std::string &cursor);
    RemoteStatus status(const std::string &incarnation, const TaskIdentity &id);
};

} // namespace lemo
