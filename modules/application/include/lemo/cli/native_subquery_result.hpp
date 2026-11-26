#pragma once
#include "lemo/execution/collected_subquery_result.hpp"
#include "lemo/cli/native_plan_result.hpp"
namespace lemo {
// Composition-only adapter. Reuse the exact immutable native collection and
// existing provenance admission; no scan, projection, execution or scheduler.
inline execution::CollectedSubqueryResult::Ptr collected_native_subquery_result(
        std::shared_ptr<const NativeLocalRelationData> data) {
    return collected_native_plan_result(std::move(data));
}
inline std::shared_ptr<const NativeLocalRelationData> native_subquery_result_data(
        const execution::CollectedSubqueryResult &result) {
    return native_plan_result_data(result);
}
} // namespace lemo
