#include "cspark/common/planning_trace.hpp"
#include "cspark/optimizer/physical.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/native_planning/physical.hpp"
#include <stdexcept>
#include "cspark/master/adaptive_compilation.hpp"

namespace cspark {
namespace {
PhysicalBuildOptions build_options(uint32_t buckets, const NativePlanningOptions &options) {
    if (!buckets || buckets > 4096) throw physical::InvalidPhysicalPlan("bucket count must be 1..4096");
    if (options.join_strategy != JoinStrategy::Auto && options.join_strategy != JoinStrategy::Shuffle && options.join_strategy != JoinStrategy::BroadcastRight)
        throw physical::PhysicalCapabilityUnavailable("unknown fixed Join construction strategy");
    PhysicalBuildOptions result;
    result.runtime = options.runtime;
    const auto window_limit = options.optimizer.rules.find(NativeOptimizerRule::WindowGroupLimit);
    const bool window_enabled = window_limit == options.optimizer.rules.end() || window_limit->second;
    if (window_enabled) result.window_group_limit_selector = [](const auto &candidates) {
        return physical::select_window_group_limits(candidates);
    };
    result.buckets = buckets; result.optimizer = options.optimizer;
    result.source_layout = options.source_layout; result.join_strategy = options.join_strategy; result.range_sort = options.range_sort; result.state_aggregates = options.state_aggregates; return result;
}
CompiledQuery compile_physical(NativePhysicalBuild build, const NativePlanningOptions &options) {
    physical::PhysicalOptimizerOptions optimizer;
    optimizer.auto_broadcast = options.auto_broadcast;
    optimizer.auto_broadcast_threshold_bytes = options.auto_broadcast_threshold_bytes;
    switch (options.join_strategy) {
    case JoinStrategy::Auto: optimizer.join_policy = physical::JoinSelectionPolicy::Auto; break;
    case JoinStrategy::Shuffle: optimizer.join_policy = physical::JoinSelectionPolicy::Shuffle; break;
    case JoinStrategy::BroadcastRight: optimizer.join_policy = physical::JoinSelectionPolicy::BroadcastRight; break;
    default: throw physical::InvalidPhysicalPlan("unknown Join selection policy");
    }
    auto draft = trace_planning_call("planning.physical_optimize",[&]{return physical::optimize_physical_plan(std::move(build.plan), optimizer);});
    physical::PhysicalPreparationOptions preparation;
    preparation.hash_reuse = trace_planning_call("planning.hash_reuse_select",[&]{return physical::select_hash_partitioning_reuse(draft.plan(), options.reuse_hash_partitioning);});
    auto prepared = trace_planning_call("planning.physical_prepare",[&]{return physical::prepare_physical_plan(std::move(draft), preparation);});
    auto partitioned = trace_planning_call("planning.partition_lower",[&]{return physical::lower_physical_partitions(prepared);});
    ExchangeReuseOptions reuse_options; reuse_options.enabled = options.exchange_reuse;
    const auto reuse = trace_planning_call("planning.exchange_reuse_analyze",[&]{return analyze_native_exchange_reuse(*build.session, prepared, partitioned, reuse_options);});
    const auto verify = [&](const physical::PreparedPhysicalPlan &actual,
                            const physical::PartitionedPhysicalPlan &partitions, const ExchangeReuseAnalysis &proof) {
        return trace_planning_call("planning.exchange_reuse_verify",[&]{return verify_native_exchange_reuse(*build.session,actual,partitions,proof,reuse_options);});
    };
    const auto selected = trace_planning_call("planning.exchange_reuse_select",[&]{return physical::select_physical_exchange_reuse(prepared,partitioned,reuse,verify);});
    std::map<physical::NodeId, physical::FragmentRequest> requests;
    PlanningTraceScope stage_trace("planning.stage_lower");
    auto lowered = physical::lower_physical_stages(prepared, partitioned,
        [&](const physical::FragmentRequest &request) { requests.insert_or_assign(request.node.id,request); return encode_native_region(*build.session, request); },
        physical::PhysicalStageLoweringOptions{options.adaptive_coalesce}, &selected, verify);
    stage_trace.stop();
    PlanningTraceScope aqe_trace("planning.aqe_templates");
    lowered.execution.strategy_reason += reuse.enabled ?
        " / exchange-reuse applied=" + std::to_string(lowered.reused_exchanges.size()) +
            " pruned-nodes=" + std::to_string(lowered.pruned_nodes.size()) :
        " / exchange-reuse disabled";
    AdaptiveCompilationCallbacks callbacks;
    callbacks.select_broadcast = [optimizer](physical::JoinType type,const std::array<uint32_t,2> &ports,
        const std::array<std::optional<uint64_t>,2> &bytes,uint64_t threshold)->std::optional<uint32_t> {
        if(optimizer.join_policy!=physical::JoinSelectionPolicy::Auto)return {};
        auto policy=optimizer;policy.auto_broadcast=true;policy.auto_broadcast_threshold_bytes=threshold;
        return physical::select_broadcast_join({type,true,ports,bytes},policy).build_port;
    };
    auto session = std::shared_ptr<NativePlanningSession>(std::move(build.session));
    callbacks.inspect = [session](const NativeTaskFragment &fragment) {
        return prepare_native_adaptive_fragment(session, fragment);
    };
    callbacks.encode = [session](const physical::FragmentRequest &request) {
        auto encoded = trace_planning_call("planning.aqe_encode", [&] {
            return encode_native_region(*session, request);
        });
        validate_native_task_fragment(encoded.fragment);
        return encoded;
    };
    auto context = prepare_adaptive_physical_plan(
        std::make_shared<physical::PreparedPhysicalPlan>(std::move(prepared)),
        lowered, requests, std::move(callbacks));
    CompiledQuery result(std::move(lowered.execution));result.adaptive=std::move(context);return result;
}
} // namespace
NativePlanningOptions native_entry_options(JoinStrategy strategy,
                                          NativeOptimizerOptions optimizer) {
    NativePlanningOptions options; options.join_strategy = strategy; options.optimizer = std::move(optimizer);
    // Source splitting has its own fixed-range provider seam. No old scan or
    // Join policy is injected into the native logical builder.
    return options;
}
CompiledQuery compile_native_query(const NativeQuery &query, const TableCatalog &tables,
                                   uint32_t buckets, const NativePlanningOptions &options) {
    return compile_physical(build_native_physical_query(query, tables, build_options(buckets, options)), options);
}
} // namespace cspark
