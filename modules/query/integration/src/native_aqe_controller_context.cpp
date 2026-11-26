#include "lemo/cli/native_aqe_observer.hpp"

namespace lemo {
struct NativeAQEControllerContext::Impl {
    execution::PlanningRoot<const execution::adaptive::QueryStageIdGenerator> ids;
    std::shared_ptr<const ExecutionPlanValidation> definition;
};
std::shared_ptr<const NativeAQEControllerContext> NativeAQEControllerContext::create(
        execution::PlanningOwnerAccess &access, std::shared_ptr<const ExecutionPlanValidation> definition) {
    if (!definition) throw std::invalid_argument("native controller requires its original lowering proof");
    auto state = std::make_shared<Impl>();
    state->ids = access.export_root(catalyst::NodeFactory<execution::adaptive::QueryStageIdGenerator>::make(access));
    state->definition = std::move(definition);
    return std::shared_ptr<const NativeAQEControllerContext>(new NativeAQEControllerContext(std::move(state)));
}
int32_t NativeAQEControllerContext::next_id(execution::PlanningOwnerAccess &access) const {
    return access.borrow(impl_->ids)->next_id();
}
execution::adaptive::QueryStageIdGenerator::Ptr NativeAQEControllerContext::ids(
        execution::PlanningOwnerAccess &access, const ExecutionPlanSnapshot &definition) const {
    if (!execution_plan_matches_validation(definition.plan(), impl_->definition))
        throw std::invalid_argument("native controller belongs to a different lowered definition");
    return access.borrow(impl_->ids); // Also verifies the actual planning heap.
}
} // namespace lemo
