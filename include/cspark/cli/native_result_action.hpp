#pragma once
#include "cspark/master/native_job.hpp"
#include "cspark/execution/adaptive/materialization_future.hpp"

namespace cspark {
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
} // namespace cspark
namespace cspark::catalyst {
template<> struct NativeQualification<NativeResultActionReceipt> {
    static NativeResultActionReceipt prepare(NativeResultActionReceipt value) { return value; }
    // Private construction and copies contain only owned strings and numbers;
    // no snapshot shared block, plan facade, callback, Root or Control survives.
    static void validate(const NativeResultActionReceipt &) noexcept {}
};
}
