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
    PhysicalBuildOptions result; result.buckets = buckets; result.optimizer = options.optimizer;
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
    auto draft = physical::optimize_physical_plan(std::move(build.plan), optimizer);
    physical::PhysicalPreparationOptions preparation;
    preparation.reuse_hash_partitioning = options.reuse_hash_partitioning;
    auto prepared = physical::prepare_physical_plan(std::move(draft), preparation);
    auto partitioned = physical::lower_physical_partitions(prepared);
    ExchangeReuseOptions reuse_options; reuse_options.enabled = options.exchange_reuse;
    const auto reuse = analyze_native_exchange_reuse(*build.session, prepared, partitioned, reuse_options);
    const auto verify = [&](const physical::PreparedPhysicalPlan &actual,
                            const physical::PartitionedPhysicalPlan &partitions, const ExchangeReuseAnalysis &proof) {
        return verify_native_exchange_reuse(*build.session,actual,partitions,proof,reuse_options);
    };
    const auto selected = physical::select_physical_exchange_reuse(prepared,partitioned,reuse,verify);
    std::map<physical::NodeId, physical::FragmentRequest> requests;
    auto lowered = physical::lower_physical_stages(prepared, partitioned,
        [&](const physical::FragmentRequest &request) { requests.insert_or_assign(request.node.id,request); return encode_native_region(*build.session, request); },
        physical::PhysicalStageLoweringOptions{options.adaptive_coalesce, options.narrow_pipeline,
            [&](const NativeTaskFragment &parent, const NativeTaskFragment &child, uint32_t port) {
                return compose_native_regions(*build.session, parent, child, port);
            }}, &selected, verify);
    lowered.execution.strategy_reason += reuse.enabled ?
        " / exchange-reuse applied=" + std::to_string(lowered.reused_exchanges.size()) +
            " pruned-nodes=" + std::to_string(lowered.pruned_nodes.size()) :
        " / exchange-reuse disabled";
    validate_plan(lowered.execution);
    auto context = std::make_shared<AdaptivePhysicalPlan>();
    context->policy = optimizer;
    auto session = std::shared_ptr<NativePlanningSession>(std::move(build.session));
    std::map<physical::NodeId,std::vector<physical::FragmentRequest>> tails;
    for (const auto &stage : lowered.execution.stages) {
        std::vector<physical::FragmentRequest> chain;
        for (const auto &trace : lowered.traces) if (trace.stage==stage.id && requests.count(trace.node)) chain.push_back(requests.at(trace.node));
        if(chain.empty() || !stage.native_fragment || !stage.native_variants.empty() || chain.front().kind!=physical::PhysicalNodeKind::HashPartitionedJoin)continue;
        bool local=true;
        for(size_t i=1;i<chain.size();++i)local &= chain[i].kind==physical::PhysicalNodeKind::PartitionLocal && chain[i].inputs.size()==1;
        if(!local)continue;
        tails.emplace(chain.front().node.id,std::vector<physical::FragmentRequest>(chain.begin()+1,chain.end()));
        context->regions.emplace(stage.id,AdaptivePhysicalRegion{chain.front(),*stage.native_fragment});
    }
    context->encode = [session,tails=std::move(tails)](const physical::FragmentRequest &request) {
        auto encoded=encode_native_region(*session,request);
        const auto tail=tails.find(request.node.id);
        if(tail!=tails.end())for(const auto &consumer:tail->second) {
            const auto child=encode_native_region(*session,consumer);
            const auto port=std::find_if(child.ports.begin(),child.ports.end(),[&](const auto &p){return p.physical_port==consumer.inputs.front().port;});
            if(port==child.ports.end())throw physical::InvalidPhysicalPlan("adaptive local input binding missing");
            const auto fused=compose_native_regions(*session,encoded.fragment,child.fragment,port->native_port);
            if(!fused)throw physical::PhysicalCapabilityUnavailable("adaptive local region cannot compose");
            for(auto &binding:encoded.ports)binding.native_port=fused->producer_ports.at(binding.native_port);
            encoded.fragment=fused->fragment;
        }
        if(request.partition_pairs){encoded.fragment.partition_pairs=true;encoded.fragment.format_version=26;}
        validate_native_task_fragment(encoded.fragment);return encoded;
    };
    for(auto it=context->regions.begin();it!=context->regions.end();) {
        const auto encoded=context->encode(it->second.request);
        if(encode_native_task_fragment(encoded.fragment)!=encode_native_task_fragment(it->second.original))it=context->regions.erase(it);else ++it;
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
