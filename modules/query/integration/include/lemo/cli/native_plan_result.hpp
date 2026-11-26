#pragma once
#include "lemo/execution/collected_plan_result.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
namespace lemo {
inline execution::CollectedPlanResult::Ptr collected_native_plan_result(std::shared_ptr<const NativeLocalRelationData> data) {
    auto access = execution::CurrentAccess::get();
    return catalyst::NodeFactory<execution::CollectedPlanResult>::make(access, catalyst_local_relation_data(std::move(data)));
}
inline std::shared_ptr<const NativeLocalRelationData> native_plan_result_data(const execution::CollectedPlanResult &result) {
    return native_local_relation_data(*result.data());
}
} // namespace lemo
