#pragma once
#include "cspark/master/plan_comparison.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/master/attempt_checkpoint.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <map>

namespace cspark {
class AdaptiveDiagnostics;
struct CoalescedResultPlan;
struct Materialization;
// Original execution.plan is retained. The first immutable task revision keeps
// its historical format; later revisions form a bounded, replayed proof chain.
void save_coalesced_result_plan(const std::filesystem::path &directory, const ExecutionPlan &original,
    const Materialization &source, const CoalescedResultPlan &decision, const Materialization *secondary = nullptr, const NativeAdaptiveInspector &inspector = {});
// Append a fenced decision to the committed effective plan. False means the
// bounded revision budget is full; no changed tasks may be activated then.
bool save_adaptive_result_plan(const std::filesystem::path &directory, const ExecutionPlan &current,
    const Materialization &source, const CoalescedResultPlan &decision, const std::vector<AttemptCheckpoint> &attempts,
    const Materialization *secondary = nullptr, const NativeAdaptiveInspector &inspector = {});
std::optional<ExecutionPlan> load_coalesced_result_plan(const std::filesystem::path &directory,
    const ExecutionPlan &original, const std::string &query, const std::vector<AttemptCheckpoint> &attempts, const NativeAdaptiveInspector &inspector = {});
// Query-local append authority for a fresh, exclusively owned execution. Checks
// each new decision against the current plan without replaying prior decisions.
// Recovery continues to use load_coalesced_result_plan and its complete proofs.
class AdaptivePlanWriter {
public:
    AdaptivePlanWriter(std::filesystem::path directory, const ExecutionPlan &original, std::string query, NativeAdaptiveInspector inspector = {});
    AdaptivePlanWriter(const AdaptivePlanWriter &) = delete;
    AdaptivePlanWriter &operator=(const AdaptivePlanWriter &) = delete;
    ValidatedAdaptivePlan validated_plan() const { return {current_state_, query_}; }
    bool append(const ExecutionPlan &current, const Materialization &source,
        const CoalescedResultPlan &decision, const Materialization *secondary = nullptr,
        AqeTelemetry *telemetry = nullptr, AdaptiveDiagnostics *diagnostics = nullptr);
private:
    std::filesystem::path directory_;
    std::string query_, current_plan_, previous_sha256_;
    // Decoded committed bytes own an independent expression graph, so even a
    // caller retaining a mutable expression alias cannot change this snapshot.
    ExecutionPlan current_state_;
    NativeAdaptiveInspector native_inspector_;
    uint64_t bytes_ = 0;
    uint32_t records_ = 0;
};
// Live query authority: validates adaptive revisions without recovery records.
class AdaptivePlanState {
public:
    AdaptivePlanState(const ExecutionPlan &original, std::string query, NativeAdaptiveInspector inspector = {});
    ValidatedAdaptivePlan validated_plan() const { return {current_state_, query_}; }
    bool append(const ExecutionPlan &current, const Materialization &source,
        const CoalescedResultPlan &decision, const Materialization *secondary = nullptr,
        AqeTelemetry *telemetry = nullptr, AdaptiveDiagnostics *diagnostics = nullptr);
private:
    std::string query_, original_sha256_;
    ExecutionPlan current_state_;
    NativeAdaptiveInspector native_inspector_;
    uint64_t bytes_ = 0;
    uint32_t revisions_ = 0;
};
// Cooperative local-filesystem ownership. Never unlink/replace the lock file.
// create=true is only for a newly created query directory; recovery requires provenance.
class QueryDirectoryLease {
public:
    QueryDirectoryLease(const std::filesystem::path &directory, const std::string &query, bool create);
    ~QueryDirectoryLease();
    QueryDirectoryLease(const QueryDirectoryLease &) = delete;
    QueryDirectoryLease &operator=(const QueryDirectoryLease &) = delete;
private:
    int fd_ = -1;
};
enum class QueryFence { None, Cancelled, Failed, Publishing };
// Immutable terminal intent, serialized by the coordinator's terminal mutex/lease.
void write_query_fence(const std::filesystem::path &directory, const std::string &query, QueryFence fence);
QueryFence read_query_fence(const std::filesystem::path &directory, const std::string &query);
enum class QueryExecutionMode { Query, LocalTable, RemoteTable, PartitionedQuery, RemotePartitionedQuery };
struct QueryExecutionContext {
    QueryExecutionMode mode = QueryExecutionMode::Query;
    NetworkOptions options;
    Endpoint depot;
    std::map<std::filesystem::path, FileFingerprint> local_inputs;
};
void save_execution_context(const std::filesystem::path &directory, const std::string &query,
                            const ExecutionPlan &plan, const NetworkOptions &options,
                            QueryExecutionMode mode, const Endpoint &depot);
QueryExecutionContext read_execution_context(const std::filesystem::path &directory, const std::string &query,
                                           const ExecutionPlan &plan);
void verify_execution_inputs(const QueryExecutionContext &context);
struct CoordinatorCheckpoint {
    std::optional<QueryExecutionContext> context;
    QueryFence fence = QueryFence::None;
    std::string query_id;
    // Retain ownership while inspecting/reconciling. This does not submit tasks.
    std::unique_ptr<QueryDirectoryLease> lease;
    ExecutionPlan plan;
    std::vector<AttemptCheckpoint> attempts;
    std::map<std::pair<uint32_t, uint32_t>, uint32_t> next_attempt;
    // One entry per saved request, keyed by remote_task_key; null denotes an external source.
    // Historical lineage can refer to a subsequently invalidated producer.
    std::map<std::string, std::vector<std::optional<TaskIdentity>>> input_attempts;
};
CoordinatorCheckpoint load_coordinator_checkpoint(const std::filesystem::path &directory,
                                                  const std::string &expected_query);
struct LocalSelectionCheck {
    std::optional<ResultManifest> result;
    std::string reason;
};
// Requires a held recovery lease and trusted directories. No network, mutation or task dispatch.
// Success means byte-identical to the accepted mirror at selection, not a published query result.
LocalSelectionCheck check_local_selection(const std::filesystem::path &directory,
                                         const CoordinatorCheckpoint &checkpoint, const TaskIdentity &identity);
// Fetch a selected normal output from its original live Worker. Returns only after all
// hashes and the Worker incarnation match. Does not submit/retry tasks or publish a query.
LocalSelectionCheck fetch_remote_selection(const std::filesystem::path &directory,
                                          const CoordinatorCheckpoint &checkpoint, const TaskIdentity &identity,
                                          int timeout_ms = 3000);
// Records expected bytes before final publication. Only fixed query artifacts are allowed.
void save_query_publication(const std::filesystem::path &directory, const std::string &query,
                            const std::string &artifact, const std::filesystem::path &staged);
struct PublishedQueryArtifact {
    std::filesystem::path path;
    bool table_handoff = false; // Handoff publication does not prove a table commit.
    bool remote_result = false; // Selection proof only; consumers must check/renew Worker leases.
};
// Bounded marker parsing and complete payload fingerprint validation. The marker
// is covered separately by the ordinary query publication receipt.
std::vector<std::filesystem::path> read_partitioned_result(
    const std::filesystem::path &directory, const std::string &query);
// Parse a bounded remote selection; availability is separate from publication.
std::vector<RemoteResultFile> read_remote_result(const std::filesystem::path &directory, const std::string &query);
struct QueryPublicationCheck {
    std::optional<PublishedQueryArtifact> artifact;
    std::string reason;
};
QueryPublicationCheck check_query_publication(const std::filesystem::path &directory,
                                             const CoordinatorCheckpoint &checkpoint);
// Reconcile an existing artifact or publish its original hash-matching staging file.
// Never overwrites a destination; preserves staging and does not commit a table.
QueryPublicationCheck resume_query_publication(const std::filesystem::path &directory,
                                              const CoordinatorCheckpoint &checkpoint);
} // namespace cspark
