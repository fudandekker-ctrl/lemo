#pragma once
#include "lemo/cli/native_result_action.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "lemo/cli/planning_request_context.hpp"
#include "lemo/execution/query_execution.hpp"

namespace lemo {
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
// Install only while the actual source/Session are live on their planning owner.
// Every create() produces a fresh action; the factory owns the shared controller.
std::shared_ptr<const ResultActionFactory> make_native_result_action_factory(
    execution::PlanningOwnerAccess &, const NativeRDDExecution &, execution::PlanningRDD::Ptr,
    execution::PlanningBorrow<const execution::QueryExecutionSession>, PlanningRequestContext);
} // namespace lemo
