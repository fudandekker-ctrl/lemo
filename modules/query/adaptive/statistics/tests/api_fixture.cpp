#include "lemo/adaptive/stage_statistics.hpp"
#include <type_traits>
namespace lemo { class OutputTracker; class MaterializationState; class AdaptivePlanState; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::OutputTracker>::value && !Complete<lemo::MaterializationState>::value &&
    !Complete<lemo::AdaptivePlanState>::value, "statistics cannot expose live owners");
static_assert(!std::is_default_constructible_v<lemo::ValidatedAdaptivePlan>, "proof issuance remains private");
int main() {
    auto volatile single = &lemo::summarize_stage;
    auto volatile batch = &lemo::summarize_stages;
    auto volatile compact = &lemo::summarize_materialized_stage;
    auto volatile encode = &lemo::encode_stage_statistics;
    lemo::Materialization facts;
    auto volatile empty = &lemo::MaterializedBlocks::empty_buckets;
    return single && batch && compact && encode && empty && facts.blocks.size() == 0 ? 0 : 1;
}
