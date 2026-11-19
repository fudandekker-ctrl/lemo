#include "cspark/optimizer/physical.hpp"
#include "cspark/optimizer/runtime_filter.hpp"
#include <functional>
#include <iostream>

namespace p = cspark::physical;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
void rejects(const std::function<void()> &action, const char *message) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error(message);
}
void broadcast_selection_contract() {
    p::BroadcastSelectionInput input;
    input.hash_keys_supported = true; input.ports = {{7,9}};
    p::PhysicalOptimizerOptions options;
    const auto choose = [&](p::JoinType type, std::optional<uint64_t> left,
                            std::optional<uint64_t> right) {
        input.type = type; input.bytes = {{left,right}};
        return p::select_broadcast_join(input, options);
    };
    check(options.auto_broadcast && options.auto_broadcast_threshold_bytes == 10*1024*1024,
        "Spark automatic broadcast defaults changed");
    check(!choose(p::JoinType::Inner, {}, {}).build_port, "unknown sizes selected broadcast");
    check(choose(p::JoinType::Inner, 100, {}).build_port == 7, "known left requires right statistics");
    check(choose(p::JoinType::Inner, {}, 100).build_port == 9, "known right requires left statistics");
    check(choose(p::JoinType::Inner, 100, 200).build_port == 7, "smaller left not selected");
    check(choose(p::JoinType::Inner, 200, 100).build_port == 9, "smaller right not selected");
    check(choose(p::JoinType::Inner, 100, 100).build_port == 9, "equal sizes did not prefer right");
    const uint64_t threshold = options.auto_broadcast_threshold_bytes;
    check(choose(p::JoinType::Inner, threshold, {}).build_port == 7, "threshold equality was excluded");
    check(!choose(p::JoinType::Inner, threshold+1, UINT64_MAX).build_port, "oversized inputs selected broadcast");
    check(choose(p::JoinType::Left, 1, 100).build_port == 9, "Left Join broadcast its preserved side");
    check(!choose(p::JoinType::Left, 1, {}).build_port, "Left Join used illegal small side");
    check(choose(p::JoinType::Right, 100, 1).build_port == 7, "Right Join broadcast its preserved side");
    for (auto type : {p::JoinType::LeftSemi,p::JoinType::LeftAnti})
        check(choose(type, 1, 100).build_port == 9, "semi/anti Join chose an illegal side");
    for (auto type : {p::JoinType::Full,p::JoinType::Cross,p::JoinType::RightSemi,p::JoinType::RightAnti})
        check(!choose(type, 1, 1).build_port, "unsupported broadcast Join selected a side");
    options.auto_broadcast = false;
    check(choose(p::JoinType::Inner, 1, 1).reason == "automatic-disabled", "off switch did not suppress Auto");
    options.join_policy = p::JoinSelectionPolicy::BroadcastRight;
    options.auto_broadcast_threshold_bytes = -1;
    check(choose(p::JoinType::Inner, {}, {}).build_port == 9,
        "explicit broadcast depended on automatic switch, threshold or statistics");
    rejects([&]{choose(p::JoinType::Full, 1, 1);}, "explicit broadcast bypassed Join legality");
    options.join_policy = p::JoinSelectionPolicy::Shuffle;
    options.auto_broadcast = true;
    check(choose(p::JoinType::Inner, 1, 1).reason == "explicit-shuffle", "explicit Shuffle lost precedence");
    options.join_policy = p::JoinSelectionPolicy::Auto;
    check(choose(p::JoinType::Inner, 0, 0).reason == "threshold-disabled", "negative threshold did not disable Auto");
    options.auto_broadcast_threshold_bytes = 0;
    check(choose(p::JoinType::Inner, 0, {}).build_port == 7, "known zero bytes became unknown");
    check(!choose(p::JoinType::Inner, 1, 1).build_port, "zero threshold admitted positive bytes");
    input.hash_keys_supported = false;
    check(choose(p::JoinType::Inner, 0, 0).reason == "unsupported-hash-keys", "unsupported keys admitted broadcast");
    options.join_policy = p::JoinSelectionPolicy::BroadcastRight;
    rejects([&]{choose(p::JoinType::Inner, 0, 0);}, "explicit broadcast bypassed key support");
    input.ports = {{7,7}};
    rejects([&]{choose(p::JoinType::Inner, 0, 0);}, "duplicate input ports accepted");
}
// Owned descriptors only: no files, native planning session or master builder.
p::DraftPhysicalPlan join_plan(p::JoinType type=p::JoinType::Inner, size_t key_count=1, uint32_t right_key=0) {
    p::DraftPhysicalPlan draft({p::PlanId(1),0},p::SessionId(1));
    std::vector<p::InputPort> inputs;
    for (uint64_t id : {1,2}) {
        p::Columns fields{{p::ValueId(id), "k", duckdb::LogicalType::BIGINT, false,
            p::ValueRole::Business, {"contract:BIGINT", "", false, false}}};
        if(id==2 && right_key)fields.push_back({p::ValueId(20),"other_key",duckdb::LogicalType::BIGINT,false,
            p::ValueRole::Business,{"contract:BIGINT","",false,false}});
        p::FixedSource fixed;
        fixed.id = p::SourceId(id); fixed.identity = "optimizer-source-" + std::to_string(id);
        fixed.columns = fields; fixed.ranges.push_back({"/not-read/source.parquet", {}});
        draft.add_source(std::move(fixed));
        p::NodeDescription node{p::NodeId(id),{},{{0,p::DatasetId(id),fields}},{},{}};
        draft.add_node(std::make_unique<p::SourceNode>(node,p::SourceSpec{p::SourceId(id)}));
        p::InputPort input;
        input.port = static_cast<uint32_t>(id-1); input.producer = {p::NodeId(id),0};
        input.columns = fields; input.bindings = {{0,0,fields[0].value}};
        if(fields.size()==2)input.bindings.push_back({1,1,fields[1].value});
        input.domain = p::ConsumptionDomain::CoPartitioned; inputs.push_back(input);
        p::PhysicalEstimate estimate; estimate.bytes = id == 1 ? 200 : 100;
        draft.set_estimate(input.producer,estimate);
    }
    const p::RegionRef region{p::SessionId(1),p::RegionId(1)};
    p::NodeDescription node{p::NodeId(3),inputs,{{0,p::DatasetId(3),inputs[0].columns}},{region},{}};
    p::JoinSpec spec; spec.type=type; spec.predicate = region; spec.buckets = 3;
    p::JoinKey key;
    key.left = {{p::NodeId(1),0},0,p::ValueId(1)};
    key.right = {{p::NodeId(2),0},right_key,right_key?p::ValueId(20):p::ValueId(2)}; spec.keys = {key};
    spec.hash = {"v2.0.0","duckdb_hash","unsigned_hash_modulo",
        {duckdb::LogicalType::BIGINT},{inputs[0].columns[0].comparison}};
    for(size_t i=1;i<key_count;++i) {
        spec.keys.push_back(key);spec.hash.key_types.push_back(spec.hash.key_types.front());
        spec.hash.comparisons.push_back(spec.hash.comparisons.front());
    }
    draft.add_node(std::make_unique<p::HashPartitionedJoinNode>(node,spec));
    p::ResultContract result;
    result.root = {p::NodeId(3),0}; result.columns = inputs[0].columns;
    result.bindings = {{0,0,p::ValueId(1)}}; draft.set_result(result);
    return draft;
}
void owned_plan_selection_contract() {
    auto base = join_plan();
    p::PhysicalOptimizerOptions options; options.auto_broadcast = false;
    auto off = p::optimize_physical_plan(base.clone(),options);
    check(off.plan().node(p::NodeId(3)).kind() == p::PhysicalNodeKind::HashPartitionedJoin,
        "disabled optimization replaced Hash Join");
    auto remaining = p::optimize_non_equi_joins(std::move(off), {});
    check(remaining.plan().node(p::NodeId(3)).kind() == p::PhysicalNodeKind::HashPartitionedJoin &&
        remaining.plan().broadcast_candidates().at(p::NodeId(3)).reason == "automatic-disabled",
        "non-equi pass reconsidered a selected equi Join");
    auto on = p::optimize_physical_plan(base.clone());
    const auto &join = dynamic_cast<const p::BroadcastJoinNode &>(on.plan().node(p::NodeId(3)));
    check(join.parameters().build_port == 1 && join.parameters().probe_port == 0,
        "independent optimizer did not install the smaller right build");
    check(base.plan().node(p::NodeId(3)).kind() == p::PhysicalNodeKind::HashPartitionedJoin,
        "candidate changed the input clone");
    check(on.plan().identity() == base.plan().identity() && on.plan().session() == base.plan().session() &&
        on.plan().result().root == base.plan().result().root && on.plan().nodes().size() == 3,
        "selection changed identity or performed mandatory Exchange preparation");
    check(on.plan().estimates().at({p::NodeId(2),0}).bytes == 100 &&
        on.plan().broadcast_candidates().at(p::NodeId(3)).reason == "automatic-size",
        "selection lost size estimates or diagnostics");
    auto retained = p::optimize_physical_plan(std::move(on),options);
    check(retained.plan().node(p::NodeId(3)).kind() == p::PhysicalNodeKind::BroadcastJoin &&
        retained.plan().broadcast_candidates().at(p::NodeId(3)).reason == "selected-broadcast",
        "automatic off revoked an already selected implementation");
}
void hash_partitioning_selection_contract() {
    auto draft = join_plan();
    const auto on = p::select_hash_partitioning_reuse(draft.plan());
    const auto off = p::select_hash_partitioning_reuse(draft.plan(),false);
    check(on.retained_outputs == std::set<p::OutputRef>{{p::NodeId(3),0}} &&
        on.consumers == std::set<p::NodeId>{p::NodeId(3)}, "Hash reuse selected unsupported nodes");
    check(off.retained_outputs.empty() && off.consumers.empty(), "disabled Hash reuse retained choices");
    p::validate_hash_partitioning_reuse(draft.plan(),on);
    for (auto type : {p::JoinType::Left,p::JoinType::Right,p::JoinType::LeftSemi,p::JoinType::LeftAnti,
            p::JoinType::RightSemi,p::JoinType::RightAnti,p::JoinType::Full}) {
        auto candidate=join_plan(type);
        const auto choice=p::select_hash_partitioning_reuse(candidate.plan());
        check(bool(choice.retained_outputs.count({p::NodeId(3),0}))==(type!=p::JoinType::Full),
            "Hash reuse selected the wrong preserved-side Join type");
        p::validate_hash_partitioning_reuse(candidate.plan(),choice);
        check(p::select_hash_partitioning_reuse(candidate.plan(),false).retained_outputs.empty(),
            "disabled Hash reuse selected preserved-side output");
    }
    auto tuple=join_plan(p::JoinType::Inner,2);
    const auto tuple_choice=p::select_hash_partitioning_reuse(tuple.plan());
    check(tuple_choice.retained_outputs.count({p::NodeId(3),0}) && tuple_choice.consumers.count(p::NodeId(3)),
        "composite Hash Join lost tuple reuse selection");
    p::validate_hash_partitioning_reuse(tuple.plan(),tuple_choice);
    const auto tuple_broadcast=p::optimize_physical_plan(tuple.clone());
    check(tuple_broadcast.plan().node(p::NodeId(3)).kind()==p::PhysicalNodeKind::BroadcastJoin,
        "composite Join lost automatic broadcast eligibility");
    auto broadcast = p::optimize_physical_plan(draft.clone());
    const auto &join=dynamic_cast<const p::BroadcastJoinNode &>(broadcast.plan().node(p::NodeId(3)));
    p::OutputProperties probe,build;
    probe.partitioning.kind=p::PartitioningKind::Hash;
    probe.partitioning.partitions=3; probe.partitioning.hash=join.parameters().join.hash;
    probe.partitioning.keys={join.parameters().join.keys[0].left};
    build.partitioning.kind=p::PartitioningKind::Replicated; build.partitioning.partitions=1;
    auto output=join.derive_output_properties({{join.parameters().probe_port,probe},
        {join.parameters().build_port,build}}).at(0);
    check(output.partitioning.kind==p::PartitioningKind::Hash && output.partitioning.partitions==3 &&
        output.partitioning.keys[0].output==p::OutputRef{p::NodeId(3),0} && output.ordering.keys.empty(),
        "Broadcast lost probe Hash or invented ordering");
    const auto broadcast_choice=p::select_hash_partitioning_reuse(broadcast.plan());
    check(broadcast_choice.retained_outputs.count({p::NodeId(3),0})==1,
        "Inner Broadcast output cannot participate in Exchange omission");
    p::validate_hash_partitioning_reuse(broadcast.plan(),broadcast_choice);
    probe.partitioning.bucket_groups={{0,{0,1}}};
    check(join.derive_output_properties({{join.parameters().probe_port,probe},
        {join.parameters().build_port,build}}).at(0).partitioning.kind==p::PartitioningKind::Unknown,
        "Broadcast treated AQE groups as ordinary Hash buckets");
    auto bad = on; bad.session = p::SessionId(999);
    rejects([&]{p::validate_hash_partitioning_reuse(draft.plan(),bad);}, "foreign Hash reuse choice accepted");
    bad = on; bad.retained_outputs.insert({p::NodeId(1),0});
    rejects([&]{p::validate_hash_partitioning_reuse(draft.plan(),bad);}, "source received inferred Hash grant");
    bad = on; bad.consumers.insert(p::NodeId(1));
    rejects([&]{p::validate_hash_partitioning_reuse(draft.plan(),bad);}, "non-Join consumer received reuse grant");
}
void window_group_limit_selection_contract() {
    const std::vector<p::WindowGroupLimitCandidate> candidates{{1,0,10},{1,1,5},{1,2,5},{2,3,1000}};
    const auto selected = p::select_window_group_limits(candidates);
    check(selected.size() == 2 && selected[0].window == 1 && selected[0].function == 1 &&
        selected[0].limit == 5 && selected[1].limit == 1000,
        "WindowGroupLimit changed minimum, tie order or threshold");
    check(p::select_window_group_limits(candidates,false).empty(), "disabled WindowGroupLimit selected candidates");
    p::validate_window_group_limit_selection(candidates,selected);
    for (unsigned field = 0; field < 4; ++field) {
        auto bad = selected;
        if (field == 0) bad[0].window = 999;
        if (field == 1) bad[0].function = 999;
        if (field == 2) bad[0].limit = 4;
        if (field == 3) bad.push_back(bad.front());
        rejects([&]{p::validate_window_group_limit_selection(candidates,bad);}, "unproven WindowGroupLimit choice accepted");
    }
    for (uint64_t limit : {0,1001})
        rejects([&]{p::select_window_group_limits({{1,0,limit}});}, "invalid proven rank bound accepted");
}
void runtime_filter_selection_contract() {
    auto plan=p::optimize_physical_plan(join_plan());
    const p::RuntimeFilterPathProof proof=[](const auto &,auto){return true;};
    check(p::select_runtime_filters(plan.plan(),proof).empty(),"runtime filter was not opt-in");
    p::RuntimeFilterOptions options;options.enabled=true;
    p::RuntimeFilterOptions disabled;
    disabled.build_has_filter=[](const auto &)->bool {throw std::runtime_error("disabled benefit callback");};
    check(p::select_runtime_filters(plan.plan(),proof,disabled).empty(),"disabled filter evaluated benefit callback");
    check(p::select_runtime_filters(plan.plan(),{},options).empty(),"runtime filter bypassed native proof provider");
    check(p::select_runtime_filters(plan.plan(),[](const auto &,auto){return false;},options).empty(),
        "runtime filter bypassed a failed native proof");
    check(p::select_runtime_filters(join_plan().plan(),proof,options).empty(),"Shuffle Join entered the broadcast-only first scope");
    check(p::select_runtime_filters(plan.plan(),proof,options).empty(),"unknown build reduction admitted a filter");
    options.build_has_filter=[](const auto &node){return node.id()==p::NodeId(1);};
    check(p::select_runtime_filters(plan.plan(),proof,options).empty(),"probe predicate was treated as build reduction");
    options.build_has_filter=[](const auto &node){return node.id()==p::NodeId(2);};
    const auto selected=p::select_runtime_filters(plan.plan(),proof,options);
    check(selected.size()==1 && selected[0].build.node==p::NodeId(2) && selected[0].source==p::SourceId(1) &&
        selected[0].source_column==0 && selected[0].build_column==0,"runtime filter reversed build/probe lineage");
    auto reordered=p::optimize_physical_plan(join_plan(p::JoinType::Inner,1,1));
    const auto other_key=p::select_runtime_filters(reordered.plan(),proof,options);
    check(other_key.size()==1 && other_key[0].build_column==1,"runtime filter lost a non-leading build key");
    options.maximum_build_bytes=99;
    check(p::select_runtime_filters(plan.plan(),proof,options).empty(),"runtime filter ignored small-input budget");
    options.maximum_build_bytes=1024;options.maximum_filters=0;
    check(p::select_runtime_filters(plan.plan(),proof,options).empty(),"zero filter budget selected a candidate");
}
int main() {
    try {
        broadcast_selection_contract();
        owned_plan_selection_contract();
        hash_partitioning_selection_contract();
        window_group_limit_selection_contract();
        runtime_filter_selection_contract();
        std::cout << "PASS independent physical optimizer contracts\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
