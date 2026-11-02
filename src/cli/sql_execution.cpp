#include "cspark/optimizer/physical.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/native_planning/physical.hpp"
#include <stdexcept>

namespace cspark {
namespace {
PhysicalBuildOptions build_options(uint32_t buckets, const NativePlanningOptions &options) {
    if (!buckets || buckets > 4096) throw physical::InvalidPhysicalPlan("bucket count must be 1..4096");
    if (options.join_strategy != JoinStrategy::Auto && options.join_strategy != JoinStrategy::Shuffle && options.join_strategy != JoinStrategy::BroadcastRight)
        throw physical::PhysicalCapabilityUnavailable("unknown fixed Join construction strategy");
    PhysicalBuildOptions result;
    const auto window_limit = options.optimizer.rules.find(NativeOptimizerRule::WindowGroupLimit);
    const bool window_enabled = window_limit == options.optimizer.rules.end() || window_limit->second;
    if (window_enabled) result.window_group_limit_selector = [](const auto &candidates) {
        return physical::select_window_group_limits(candidates);
    };
    result.buckets = buckets; result.optimizer = options.optimizer;
    result.source_layout = options.source_layout; result.join_strategy = options.join_strategy; result.range_sort = options.range_sort; result.state_aggregates = options.state_aggregates; return result;
}
ExecutionPlan compile_physical(NativePhysicalBuild build, const NativePlanningOptions &options) {
    physical::PhysicalOptimizerOptions optimizer;
    optimizer.auto_broadcast = options.auto_broadcast;
    optimizer.auto_broadcast_threshold_bytes = options.auto_broadcast_threshold_bytes;
    switch (options.join_strategy) {
    case JoinStrategy::Auto: optimizer.join_policy = physical::JoinSelectionPolicy::Auto; break;
    case JoinStrategy::Shuffle: optimizer.join_policy = physical::JoinSelectionPolicy::Shuffle; break;
    case JoinStrategy::BroadcastRight: optimizer.join_policy = physical::JoinSelectionPolicy::BroadcastRight; break;
    default: throw physical::InvalidPhysicalPlan("unknown Join selection policy");
    }
    auto draft = physical::optimize_physical_plan(std::move(build.plan), optimizer);
    physical::PhysicalPreparationOptions preparation;
    preparation.hash_reuse = physical::select_hash_partitioning_reuse(draft.plan(), options.reuse_hash_partitioning);
    auto prepared = physical::prepare_physical_plan(std::move(draft), preparation);
    auto partitioned = physical::lower_physical_partitions(prepared);
    ExchangeReuseOptions reuse_options; reuse_options.enabled = options.exchange_reuse;
    const auto reuse = analyze_native_exchange_reuse(*build.session, prepared, partitioned, reuse_options);
    const auto verify = [&](const physical::PreparedPhysicalPlan &actual,
                            const physical::PartitionedPhysicalPlan &partitions, const ExchangeReuseAnalysis &proof) {
        return verify_native_exchange_reuse(*build.session,actual,partitions,proof,reuse_options);
    };
    const auto selected = physical::select_physical_exchange_reuse(prepared,partitioned,reuse,verify);
    auto lowered = physical::lower_physical_stages(prepared, partitioned,
        [&](const physical::FragmentRequest &request) { return encode_native_region(*build.session, request); },
        physical::PhysicalStageLoweringOptions{options.adaptive_coalesce, options.narrow_pipeline,
            [&](const NativeTaskFragment &parent, const NativeTaskFragment &child, uint32_t port) {
                return compose_native_regions(*build.session, parent, child, port);
            }}, &selected, verify);
    lowered.execution.strategy_reason += reuse.enabled ?
        " / exchange-reuse applied=" + std::to_string(lowered.reused_exchanges.size()) +
            " pruned-nodes=" + std::to_string(lowered.pruned_nodes.size()) :
        " / exchange-reuse disabled";
    validate_plan(lowered.execution); return std::move(lowered.execution);
}
} // namespace
NativePlanningOptions native_entry_options(JoinStrategy strategy,
                                          NativeOptimizerOptions optimizer) {
    NativePlanningOptions options; options.join_strategy = strategy; options.optimizer = std::move(optimizer);
    // Source splitting has its own fixed-range provider seam. No old scan or
    // Join policy is injected into the native logical builder.
    return options;
}
ExecutionPlan compile_native_query(const NativeQuery &query, const TableCatalog &tables,
                                   uint32_t buckets, const NativePlanningOptions &options) {
    return compile_physical(build_native_physical_query(query, tables, build_options(buckets, options)), options);
}
} // namespace cspark
