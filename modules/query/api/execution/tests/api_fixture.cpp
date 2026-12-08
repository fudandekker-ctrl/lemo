#include "lemo/query/compiled_query.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/query/query_result.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/query/write_execution.hpp"
#include <type_traits>
namespace lemo { class OptionalPreparation; class NativeJobExecution; class ClusterQueryService; class OutputTracker; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NetworkCoordinator>::value && !Complete<lemo::NativeJobExecution>::value &&
    !Complete<lemo::ClusterQueryService>::value && !Complete<lemo::OutputTracker>::value &&
    !Complete<lemo::OptionalPreparation>::value, "handoff contracts must not expose runtime owners");
static_assert(!std::is_constructible_v<lemo::NativeSubqueryPreparation,
    std::shared_ptr<const lemo::ExecutionPlanValidation>, uint32_t>, "subquery proof issuance stays private");
static_assert(!std::is_constructible_v<lemo::NativeCachePreparation,
    std::shared_ptr<const lemo::ExecutionPlanValidation>, uint32_t>, "cache proof issuance stays private");
static_assert(std::is_same_v<lemo::PreparationTime, std::chrono::steady_clock::time_point>);
int main() {
    lemo::CompiledQuery compiled{lemo::ExecutionPlan{}};
    lemo::NativeJobCompilation job;
    lemo::DeliveredQueryResult result;
    auto volatile bind = &lemo::CompiledQuery::bind_execution;
    lemo::ClusterQueryError error("08007", "handoff fixture");
    return bind && !compiled.native_job && job.stages.empty() && result.remote_files.empty() &&
        error.sqlstate == "08007" ? 0 : 1;
}
