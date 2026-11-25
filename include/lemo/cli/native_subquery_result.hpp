#pragma once
#include "lemo/execution/collected_subquery_result.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
namespace lemo {
// Composition-only adapter. Reuse the exact immutable native collection and
// existing provenance admission; no scan, projection, execution or scheduler.
inline execution::CollectedSubqueryResult::Ptr collected_native_subquery_result(
        std::shared_ptr<const NativeLocalRelationData> data) {
    auto access = execution::CurrentAccess::get();
    return catalyst::NodeFactory<execution::CollectedSubqueryResult>::make(access,
        catalyst_local_relation_data(std::move(data)));
}
inline std::shared_ptr<const NativeLocalRelationData> native_subquery_result_data(
        const execution::CollectedSubqueryResult &result) {
    return native_local_relation_data(*result.data());
}
} // namespace lemo
