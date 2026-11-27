#pragma once
#include "lemo/query/native_job.hpp"
#include "lemo/query/query_result.hpp"
#include "lemo/query/compiled_query.hpp"
#include "lemo/execution/adaptive/materialization_future.hpp"

namespace lemo {
namespace native_result_detail { class Observer; }
// An owned native completion receipt, never the resultHandler's row/result
// value or an owner of Worker leases. Only the actual action bridge mints it.
class NativeResultActionReceipt final {
public:
    const std::string &query() const { return query_; }
    const std::string &plan_sha256() const { return plan_sha256_; }
    uint32_t execution_stage() const { return execution_stage_; }
    uint32_t output_port() const { return output_port_; }
    uint64_t stage_round() const { return stage_round_; }
    const FileFingerprint &publication() const { return publication_; }
    bool remote() const { return remote_; }
private:
    friend class native_result_detail::Observer;
    explicit NativeResultActionReceipt(const NativeResultActionPublication &);
    std::string query_, plan_sha256_;
    uint32_t execution_stage_, output_port_;
    uint64_t stage_round_;
    FileFingerprint publication_;
    bool remote_;
};
// Owner-local construction result. The Borrow must stay in its frame. Only
// the explicit handle and observer move to external execution/controller owners.
struct NativeResultActionObservation {
    execution::adaptive::MaterializationOutcome::Ptr outcome;
    execution::adaptive::MaterializationHandle handle;
    std::unique_ptr<NativeResultActionObserver> observer;
};
NativeResultActionObservation make_native_result_action_observation(
    execution::PlanningOwnerAccess &, std::shared_ptr<const ExecutionPlanSnapshot>);
// The actual native handler return, issued only after Coordinator execution
// returns and the original Result action has completed. Its standard backing
// owns native result descriptors, never callbacks or planning graph objects.
class NativeResultHandlerValue final {
public:
    const DeliveredQueryResult &result() const { return *result_; }
private:
    friend execution::adaptive::NativeMaterializationResult execute_native_result_handler(
        NetworkCoordinator &, QueryExecutionDefinition, QueryResultDelivery, execution::PlanningDispatcher);
    explicit NativeResultHandlerValue(DeliveredQueryResult value)
        : result_(std::make_shared<const DeliveredQueryResult>(std::move(value))) {}
    std::shared_ptr<const DeliveredQueryResult> result_;
};
// Blocking execution-owner entry, never a planning-owner callback. The caller
// supplies its existing execution thread; this creates no thread pool or Job.
execution::adaptive::NativeMaterializationResult execute_native_result_handler(
    NetworkCoordinator &, QueryExecutionDefinition, QueryResultDelivery, execution::PlanningDispatcher);
} // namespace lemo
namespace lemo::catalyst {
template<> struct NativeQualification<NativeResultActionReceipt> {
    static NativeResultActionReceipt prepare(NativeResultActionReceipt value) { return value; }
    // Private construction and copies contain only owned strings and numbers;
    // no snapshot shared block, plan facade, callback, Root or Control survives.
    static void validate(const NativeResultActionReceipt &) noexcept {}
};
}

namespace lemo::catalyst {
template<> struct NativeQualification<NativeResultHandlerValue> {
    static NativeResultHandlerValue prepare(NativeResultHandlerValue value) { return value; }
    // Private construction always uses the standard make_shared block; the
    // DeliveredQueryResult fields are owned paths, strings, numbers and vectors.
    static void validate(const NativeResultHandlerValue &) noexcept {}
};
}
