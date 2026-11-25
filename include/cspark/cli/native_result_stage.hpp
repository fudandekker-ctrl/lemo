#pragma once
#include "cspark/cli/native_result_action.hpp"
#include "cspark/cli/native_rdd_execution.hpp"
#include "cspark/cli/planning_request_context.hpp"
#include "cspark/execution/query_execution.hpp"

namespace cspark {
// External query/controller owner. Neither this object nor its implementation
// may enter a managed field, native RDD core or qualified native provider.
class NativeResultStageExecution final {
    struct Impl;
public:
    NativeResultStageExecution() = default;
    static NativeResultStageExecution create(execution::PlanningOwnerAccess &, int32_t stage_id,
        const NativeRDDExecution &, execution::PlanningRDD::Ptr,
        execution::PlanningBorrow<const execution::QueryExecutionSession>, PlanningRequestContext);
    execution::adaptive::NativeMaterializationResult execute(
        NetworkCoordinator &, QueryExecutionDefinition, QueryResultDelivery) const;
    bool is_materialized() const;
    bool has_failed() const;
    catalyst::PlanningFailureHandle failure() const;
    explicit operator bool() const noexcept { return bool(impl_); }
private:
    explicit NativeResultStageExecution(std::shared_ptr<Impl> value) : impl_(std::move(value)) {}
    std::shared_ptr<Impl> impl_;
};
} // namespace cspark
