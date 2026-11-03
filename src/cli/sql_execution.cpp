#include "cspark/common/planning_trace.hpp"
#include "cspark/optimizer/physical.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/native_planning/physical.hpp"
#include <stdexcept>
#include <algorithm>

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
    auto context = std::make_shared<AdaptivePhysicalPlan>();
    context->select_broadcast = [optimizer](physical::JoinType type,const std::array<uint32_t,2> &ports,
        const std::array<std::optional<uint64_t>,2> &bytes,uint64_t threshold)->std::optional<uint32_t> {
        if(optimizer.join_policy!=physical::JoinSelectionPolicy::Auto)return {};
        auto policy=optimizer;policy.auto_broadcast=true;policy.auto_broadcast_threshold_bytes=threshold;
        return physical::select_broadcast_join({type,true,ports,bytes},policy).build_port;
    };
    auto session = std::shared_ptr<NativePlanningSession>(std::move(build.session));
    std::map<physical::NodeId,std::pair<NativeTaskRegion,std::vector<NativeTaskSource>>> envelopes;
    for (const auto &stage : lowered.execution.stages) {
        if(!stage.native_fragment || !stage.native_variants.empty())continue;
        const bool region=is_native_region(*stage.native_fragment);
        NativeTaskRegion program;if(region)program=decode_native_region(*stage.native_fragment);
        const auto &join_fragment=region?program.nodes.front().fragment:*stage.native_fragment;
        if(join_fragment.partitioning.scope!=NativePartitionScope::HashJoin || join_fragment.partitioning.keys.size()!=2)continue;
        bool local=true;
        if(region)for(size_t i=0;i<program.nodes.size();++i) {
            const auto &node=program.nodes[i];
            if(!i)for(const auto &input:node.inputs)local &= input.external && !input.node && !input.read_group;
            else local &= node.fragment.partitioning.scope==NativePartitionScope::RowLocal && node.inputs.size()==1 && node.inputs.front().node==i && !node.inputs.front().external;
        }
        if(!local)continue;
        const physical::FragmentRequest *request=nullptr;
        for(const auto &trace:lowered.traces)if(trace.stage==stage.id && requests.count(trace.node) &&
            (!region || trace.computation==program.nodes.front().identity)) {
            const auto &candidate=requests.at(trace.node);
            if(candidate.kind==physical::PhysicalNodeKind::HashPartitionedJoin){if(request){request=nullptr;break;}request=&candidate;}
        }
        if(!request)continue;
        auto keys=join_fragment.partitioning.keys;
        if(region)for(auto &key:keys) {
            const auto binding=std::find_if(program.nodes.front().inputs.begin(),program.nodes.front().inputs.end(),[&](const auto &p){return p.port==key.port;});
            if(binding==program.nodes.front().inputs.end())throw physical::InvalidPhysicalPlan("adaptive region key binding missing");
            key.port=binding->external;
        }
        const bool ordinary=!join_fragment.join_keys && !join_fragment.state_codec && !join_fragment.composition &&
            !join_fragment.window && !join_fragment.window_frames && !join_fragment.window_values && !join_fragment.window_ranges &&
            !join_fragment.topn && !join_fragment.range && !join_fragment.any_join && !join_fragment.set_operations &&
            !join_fragment.values && !join_fragment.subqueries && !join_fragment.generators && join_fragment.output_lineage.empty();
        context->regions.emplace(stage.id,AdaptivePhysicalRegion{*request,*stage.native_fragment,keys,ordinary});
        if(region)envelopes.emplace(request->node.id,std::make_pair(std::move(program),stage.native_fragment->sources));
    }
    context->encode = [session,envelopes=std::move(envelopes)](const physical::FragmentRequest &request) {
        auto encoded=trace_planning_call("planning.aqe_encode",[&]{return encode_native_region(*session,request);});
        const auto envelope=envelopes.find(request.node.id);
        if(envelope!=envelopes.end()) {
            auto program=envelope->second.first;
            const auto &previous=program.nodes.front().fragment;
            if(previous.sources.size()!=encoded.fragment.sources.size())throw physical::InvalidPhysicalPlan("adaptive region input arity changed");
            for(size_t i=0;i<previous.sources.size();++i)if(previous.sources[i].port!=encoded.fragment.sources[i].port ||
                previous.sources[i].identity!=encoded.fragment.sources[i].identity || previous.sources[i].schema!=encoded.fragment.sources[i].schema)
                throw physical::InvalidPhysicalPlan("adaptive region input binding changed");
            for(auto &port:encoded.ports) {
                const auto binding=std::find_if(program.nodes.front().inputs.begin(),program.nodes.front().inputs.end(),[&](const auto &p){return p.port==port.native_port;});
                if(binding==program.nodes.front().inputs.end())throw physical::InvalidPhysicalPlan("adaptive region external binding missing");
                port.native_port=binding->external;
            }
            program.nodes.front().fragment=encoded.fragment;
            encoded.fragment=make_native_region(std::move(program),envelope->second.second);
        }
        validate_native_task_fragment(encoded.fragment);return encoded;
    };
    for(auto it=context->regions.begin();it!=context->regions.end();) {
        PlanningTraceScope check_trace("planning.aqe_template_check");
        const auto encoded=context->encode(it->second.request);
        if(!same_native_task_fragment(encoded.fragment,it->second.original))it=context->regions.erase(it);else ++it;
    }
    context->prepared=std::make_shared<physical::PreparedPhysicalPlan>(std::move(prepared));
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
