#include "lemo/execution/adaptive/broadcast_query_stage_exec.hpp"
namespace lemo::execution::adaptive {
namespace {
BroadcastExchangeRuntime::BroadcastPtr actual_broadcast(SparkPlan::Ptr plan) {
    auto access = catalyst::CurrentAccess::get();
    if (auto broadcast = access.cast<const exchange::BroadcastExchangeLike>(plan)) return broadcast;
    if (auto reused = access.cast<const exchange::ReusedExchangeExec>(plan))
        if (auto broadcast = access.cast<const exchange::BroadcastExchangeLike>(reused->child())) return broadcast;
    throw std::invalid_argument("BroadcastQueryStage requires its actual BroadcastExchangeLike or ReusedExchangeExec");
}
void require_broadcast(bool valid, const char *message) {
    if (!valid) throw std::logic_error(message);
}
}
BroadcastQueryStageExec::Prepared BroadcastQueryStageExec::prepare(PlanningOwnerAccess &access, int32_t id,
        Ptr plan, Ptr canonicalized, NativeBroadcastRuntime runtime, MaterializationOutcome::Ptr outcome,
        MaterializationPublication::Ptr publication) {
    auto broadcast = access.member(actual_broadcast(plan));
    if (!runtime.get() || !outcome || !runtime.get()->signal().same_source(outcome->signal()))
        throw std::invalid_argument("BroadcastQueryStage requires its runtime source outcome");
    auto native_runtime = catalyst::qualify_native(std::move(runtime));
    return {{prepare_exchange(access, id, plan, canonicalized, "BroadcastQueryStageExec", outcome, publication),
        {broadcast, std::move(native_runtime)}}};
}
BroadcastQueryStageExec::BroadcastQueryStageExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : ExchangeQueryStageExec(access, std::move(args.base)), fields_(std::move(args.fields)) {}
QueryStageExec::MaterializationFuture BroadcastQueryStageExec::do_materialize() const {
    const auto submitted = runtime()->submit_broadcast_job(broadcast());
    if (!submitted.same_source(outcome()->signal()))
        throw std::logic_error("BroadcastQueryStage runtime returned a foreign submission signal");
    return MaterializationFuture(outcome());
}
void BroadcastQueryStageExec::do_cancel(const std::string &reason) const {
    runtime()->cancel_broadcast_job(broadcast(), reason);
}
catalyst::Statistics BroadcastQueryStageExec::get_runtime_statistics() const {
    return runtime()->runtime_statistics(broadcast());
}
PlanningBorrow<const ExchangeQueryStageExec> BroadcastQueryStageExec::new_reuse_instance(int32_t id, Attributes output) const {
    auto access = catalyst::CurrentAccess::get();
    if (!broadcast()->can_supply_output(output))
        throw std::invalid_argument("broadcast stage reuse changed positional output types or nullability");
    auto reused = catalyst::NodeFactory<exchange::ReusedExchangeExec>::make(access, std::move(output), broadcast());
    return catalyst::NodeFactory<BroadcastQueryStageExec>::make(access, id, reused, canonicalized_plan(), native_runtime(), outcome(), publication());
}
SparkPlan::Ptr BroadcastQueryStageExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("BroadcastQueryStage remains a physical leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<BroadcastQueryStageExec>::make(access, id(), plan(), canonicalized_plan(), native_runtime(), outcome());
}
void BroadcastQueryStageCompletion::success(const BroadcastQueryStageExec &stage, NativeMaterializationResult result) {
    require_broadcast(!stage.has_failed(), "failed BroadcastQueryStage cannot publish a late success");
    const auto future = stage.materialize();
    require_broadcast(future.ready(), "BroadcastQueryStage cannot publish a pending submission");
    const auto payload = future.get_ready();
    require_broadcast(payload.get_if<NativeBroadcastPayload>() && payload.same_instance(result),
        "BroadcastQueryStage success differs from its actual typed runtime submission");
    if (stage.is_materialized()) {
        require_broadcast(stage.publication()->result().same_instance(payload), "BroadcastQueryStage success conflicts with published materialization");
        return;
    }
    stage.publish_result(payload);
}
void BroadcastQueryStageCompletion::failure(const BroadcastQueryStageExec &stage, catalyst::PlanningFailure::Ptr error) {
    require_broadcast(bool(error), "BroadcastQueryStage failure requires its actual exception record");
    require_broadcast(!stage.is_materialized(), "materialized BroadcastQueryStage cannot accept a late failure");
    if (const auto previous = stage.error()) {
        require_broadcast(previous == error, "BroadcastQueryStage failure conflicts with its published exception");
        return;
    }
    stage.publish_error(error);
}
void BroadcastQueryStageCompletion::failure(const BroadcastQueryStageExec &stage, std::exception_ptr error) {
    require_broadcast(bool(error), "BroadcastQueryStage failure requires its actual exception");
    require_broadcast(!stage.is_materialized(), "materialized BroadcastQueryStage cannot accept a late failure");
    if (const auto previous = stage.error()) {
        require_broadcast(previous->matches_native_exception(error), "BroadcastQueryStage failure conflicts with its published exception");
        return;
    }
    if (const auto settled = stage.outcome()->failure()) {
        if (settled->matches_native_exception(error)) { failure(stage, settled); return; }
    }
    auto access = catalyst::CurrentAccess::get();
    failure(stage, catalyst::PlanningFailure::capture(access, std::move(error)));
}
} // namespace lemo::execution::adaptive
