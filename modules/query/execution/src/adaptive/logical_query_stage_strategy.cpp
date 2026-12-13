#include "lemo/execution/adaptive/logical_query_stage_strategy.hpp"
#include "lemo/execution/adaptive/logical_query_stage.hpp"
#include "lemo/execution/adaptive/invalid_aqe_plan_exception.hpp"
#include "lemo/execution/adaptive/broadcast_query_stage_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/native_broadcast_join.hpp"
namespace lemo::execution::adaptive {
namespace c = catalyst;
namespace {
bool is_broadcast_stage(c::LogicalPlan::Ptr plan) {
    auto access = c::CurrentAccess::get();
    const auto stage = access.cast<const LogicalQueryStage>(plan);
    return stage && access.cast<const BroadcastQueryStageExec>(stage->physical_spark_plan());
}
}
LogicalQueryStageStrategy::Candidates LogicalQueryStageStrategy::apply(const c::LogicalPlan::Ptr &plan) const {
    if (!plan) throw std::invalid_argument("LogicalQueryStageStrategy requires an actual logical plan");
    auto access = c::CurrentAccess::get();
    if (const auto join = access.cast<const c::Join>(plan)) {
        const bool left = is_broadcast_stage(join->left()), right = is_broadcast_stage(join->right());
        if (left || right) {
            // A materialized build does not turn a nullable mark or scalar
            // cardinality check into an ordinary hash join. Keep the complete
            // original predicate and require the same right-side build.
            if (access.cast<const c::NullableMarkJoin>(join->join_type()) ||
                    access.cast<const c::LeftSingle>(join->join_type())) {
                if (left || !right)
                    throw InvalidAQEPlanException("Native mark or scalar join requires only a right broadcast stage", plan);
                return {c::NodeFactory<joins::BroadcastNestedLoopJoinExec>::make(access,
                    plan_later(join->left()), plan_later(join->right()), c::BuildRight, join->join_type(), join->condition())};
            }
            const auto build = left ? c::BuildLeft : c::BuildRight;
            const joins::BroadcastHashJoinOptions options{fields_.get<2>()};
            if (const auto keys = c::ExtractEquiJoinKeys::unapply(*join, defaults())) {
                if (!joins::NativeBroadcastJoinSides(build).supports(keys->join_type))
                    throw InvalidAQEPlanException("Invalid native broadcast hash join build side", plan);
                const auto support = c::FieldRead<StoredKeySupport>::read(access, fields_.get<3>());
                if (!hash_join_supported(keys->left_keys, keys->right_keys, support))
                    throw InvalidAQEPlanException("Unsupported native broadcast hash join keys", plan);
                return {c::NodeFactory<joins::BroadcastHashJoinExec>::make(access, keys->left_keys, keys->right_keys,
                    keys->join_type, build, keys->other_condition, plan_later(keys->left), plan_later(keys->right), false, options)};
            }
            if (const auto keys = c::ExtractSingleColumnNullAwareAntiJoin::unapply(*join, fields_.get<1>()); keys && right)
                return {c::NodeFactory<joins::BroadcastHashJoinExec>::make(access, keys->first, keys->second,
                    c::NodeFactory<c::LeftAnti>::make(access), c::BuildRight, std::nullopt,
                    plan_later(join->left()), plan_later(join->right()), true, options)};
            return {c::NodeFactory<joins::BroadcastNestedLoopJoinExec>::make(access,
                plan_later(join->left()), plan_later(join->right()), build, join->join_type(), join->condition())};
        }
    }
    if (const auto stage = access.cast<const LogicalQueryStage>(plan)) return {stage->physical_spark_plan()};
    return {};
}
} // namespace lemo::execution::adaptive
