#include "cspark/native_planning/adaptive.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/native_planning/distribution.hpp"
#include <duckdb/main/config.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <algorithm>
#include <stdexcept>

namespace cspark {
namespace {
namespace d = duckdb;
bool row_local(d::LogicalOperator &node) {
    using O=d::LogicalOperatorType;
    if(node.type==O::LOGICAL_GET)return node.children.empty();
    return (node.type==O::LOGICAL_PROJECTION || node.type==O::LOGICAL_FILTER) && node.children.size()==1 && row_local(*node.children[0]);
}
}
std::optional<NativeAdaptiveJoinProof> inspect_native_adaptive_join(const NativeTaskFragment &fragment) {
    // Restore before deciding eligibility: malformed persisted/compiler output
    // must not masquerade as an ordinary unsupported optimization shape.
    validate_native_task_fragment(fragment);
    d::DBConfig config;
    config.SetOptionByName(d::Identifier("enable_external_access"),d::Value::BOOLEAN(false));
    config.SetOptionByName(d::Identifier("autoload_known_extensions"),d::Value::BOOLEAN(false));
    config.SetOptionByName(d::Identifier("autoinstall_known_extensions"),d::Value::BOOLEAN(false));
    d::DuckDB database(nullptr,&config);d::Connection connection(database);
    auto graph=restore_native_task_plan(connection,fragment);
    if(!fragment.output_lineage.empty() || fragment.partitioning.scope!=NativePartitionScope::HashJoin || fragment.sources.size()!=2 || fragment.topn ||
        fragment.state_codec || fragment.composition || fragment.window || fragment.any_join || fragment.set_operations ||
        fragment.values || fragment.subqueries || fragment.generators)return {};
    auto *node=graph.root.get();using O=d::LogicalOperatorType;
    while((node->type==O::LOGICAL_PROJECTION || node->type==O::LOGICAL_FILTER) && node->children.size()==1)node=node->children[0].get();
    if(node->type!=O::LOGICAL_COMPARISON_JOIN || node->children.size()!=2 ||
        node->Cast<d::LogicalComparisonJoin>().join_type!=d::JoinType::INNER ||
        !row_local(*node->children[0]) || !row_local(*node->children[1]))return {};
    const auto demands=native_distribution_requirements(*node,1,true).front();
    if(demands.children.size()!=2 || std::any_of(demands.children.begin(),demands.children.end(),[](const auto &child){return child.kind!=NativeDistributionKind::Hash || !child.key_field;}))return {};
    const auto probe=native_fragment_sources(*node->children[0]),build=native_fragment_sources(*node->children[1]);
    if(probe.size()!=1 || build.size()!=1 || probe[0].port==build[0].port)return {};
    NativeAdaptiveJoinProof proof;proof.probe_port=probe[0].port;proof.build_port=build[0].port;
    const auto key=[&](uint32_t port){const auto found=std::find_if(fragment.partitioning.keys.begin(),fragment.partitioning.keys.end(),[&](const auto &value){return value.port==port;});if(found==fragment.partitioning.keys.end())throw std::invalid_argument("native adaptive Join key differs from restored graph");return *found;};
    proof.probe_key=key(proof.probe_port);proof.build_key=key(proof.build_port);
    proof.broadcast_fragment=fragment;
    proof.broadcast_fragment.format_version=17;proof.broadcast_fragment.join_keys=true;
    proof.broadcast_fragment.partitioning.scope=NativePartitionScope::BroadcastJoin;
    proof.broadcast_fragment.partitioning.broadcast=NativeBroadcastJoin{proof.build_port,proof.probe_port};
    // No BinarySerializer or optimizer: preserve every payload byte, source,
    // output field and feature. Existing Broadcast strict restore re-proves
    // the legal build side and actual source/key bindings on the same payload.
    (void)restore_native_task_plan(connection,proof.broadcast_fragment);
    proof.skew_fragment=fragment;proof.skew_fragment.format_version=18;proof.skew_fragment.join_keys=true;
    proof.skew_fragment.partitioning.scope=NativePartitionScope::SkewJoin;
    proof.skew_fragment.partitioning.broadcast.reset();
    (void)restore_native_task_plan(connection,proof.skew_fragment);
    return proof;
}
} // namespace cspark
