#include "cspark/plan/physical_lowering.hpp"
#include <functional>
#include <iostream>

namespace {
using namespace cspark;
namespace p = cspark::physical;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
void rejects(const std::function<void()> &action, const char *message) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error(message);
}
p::Columns columns(uint64_t value, bool nullable) {
    return {{p::ValueId(value), "k", {TypeKind::BigInt}, nullable, p::ValueRole::Business, {"contract:BIGINT", "", false, false}}};
}
void source(p::DraftPhysicalPlan &draft, uint64_t id, bool nullable, size_t ranges) {
    auto fields = columns(id, nullable);
    p::FixedSource fixed;
    fixed.id = p::SourceId(id); fixed.identity = "contract-source-" + std::to_string(id); fixed.columns = fields;
    // Descriptor values only: this test never opens or creates source files.
    for (size_t i = 0; i < ranges; ++i)
        fixed.ranges.push_back({"/contract-only/not-read-" + std::to_string(id) + "-" + std::to_string(i) + ".parquet", {}});
    draft.add_source(std::move(fixed));
    p::NodeDescription node{p::NodeId(id), {}, {{0, p::DatasetId(id), std::move(fields)}}, {}, {{}, "protocol contract fixture"}};
    draft.add_node(std::make_unique<p::SourceNode>(std::move(node), p::SourceSpec{p::SourceId(id)}));
}
p::InputPort edge(const p::DraftPhysicalPlan &draft, uint32_t port, uint64_t parent) {
    p::InputPort input;
    input.port = port; input.producer = {p::NodeId(parent), 0};
    input.columns = draft.plan().output(input.producer).columns;
    input.bindings = {{0,0,input.columns[0].value}};
    return input;
}
void result(p::DraftPhysicalPlan &draft, p::OutputRef root) {
    p::ResultContract contract;
    contract.root = root; contract.columns = draft.plan().output(root).columns;
    contract.bindings = {{0,0,contract.columns[0].value}};
    draft.set_result(std::move(contract));
}
p::DraftPhysicalPlan union_plan(bool repeated = false, bool output_nullable = true) {
    p::DraftPhysicalPlan draft({p::PlanId(1),0},p::SessionId(1));
    source(draft,1,false,2);
    if (!repeated) source(draft,2,true,1);
    p::NodeDescription node{p::NodeId(3), {edge(draft,3,1), edge(draft,8,repeated?1:2)},
        {{0,p::DatasetId(3),columns(3,output_nullable)}}, {}, {{}, "explicit UnionAll fixture"}};
    draft.add_node(std::make_unique<p::UnionAllNode>(std::move(node),p::UnionAllSpec{}));
    result(draft,{p::NodeId(3),0});
    return draft;
}
p::DraftPhysicalPlan narrow_plan() {
    p::DraftPhysicalPlan draft({p::PlanId(2),0},p::SessionId(2));
    source(draft,1,false,2);
    const p::RegionRef region{p::SessionId(2),p::RegionId(1)};
    p::NodeDescription node{p::NodeId(3), {edge(draft,0,1)},
        {{0,p::DatasetId(3),columns(1,false)}}, {region}, {{}, "ordinary narrow fixture"}};
    p::LocalRegionSpec spec; spec.steps = {{p::LocalStepKind::Project,region}};
    draft.add_node(std::make_unique<p::PartitionLocalNode>(std::move(node),std::move(spec)));
    result(draft,{p::NodeId(3),0});
    return draft;
}
std::vector<p::PhysicalSourcePartition> splits(const p::FixedSource &source) {
    if (source.id == p::SourceId(1)) return {{7,{{0,{}}}},{9,{{1,{}}}}};
    return {{4,{{0,{}}}}};
}
p::EncodedPhysicalFragment fragment(const p::FragmentRequest &request) {
    p::EncodedPhysicalFragment encoded;
    auto &value = encoded.fragment;
    value.format_version = 2; value.engine_version = "v2.0.0"; value.build_id = native_fragment_build_id;
    value.payload = "opaque protocol-only fixture; never executed";
    value.partitioning.scope = NativePartitionScope::RowLocal;
    value.output_schema = request.output_schema;
    const auto port = request.source ? 0 : request.inputs.at(0).port;
    const auto schema = request.source ? request.output_schema : request.inputs.at(0).schema;
    value.sources = {{1,"contract-input",schema}};
    encoded.ports = {{port,1}};
    return encoded;
}
void read_is(const p::PartitionedPhysicalPlan &plan, p::OutputRef root, uint32_t port,
             uint32_t partition, uint32_t expected) {
    const auto reads = plan.reads(root,port,partition);
    check(reads.size()==1 && reads[0].partition==expected && !reads[0].bucket,"Union changed branch partition identity");
}
void union_contract() {
    auto prepared = p::prepare_physical_plan(union_plan());
    const p::OutputRef root{p::NodeId(3),0};
    auto partitioned = p::lower_physical_partitions(prepared,splits);
    check(partitioned.output(root).partitions==std::vector<uint32_t>({0,1,2}),"Union domain is not ordered concatenation");
    read_is(partitioned,root,3,0,7); read_is(partitioned,root,3,1,9); read_is(partitioned,root,8,2,4);
    check(partitioned.reads(root,8,0).empty() && partitioned.reads(root,8,1).empty() &&
        partitioned.reads(root,3,2).empty(),"Union reads another branch's partition");
    rejects([&]{partitioned.reads(root,3,3);},"unknown Union partition accepted");
    rejects([&]{partitioned.reads(root,99,0);},"unknown Union input port accepted");
    auto tampered = partitioned.graph();
    tampered.rdds.at(tampered.outputs.at(root)).concatenated_inputs = false;
    rejects([&]{p::validate_physical_rdd_graph(prepared,tampered);},"Union marker removal accepted");
    tampered = partitioned.graph();
    tampered.rdds.at(tampered.outputs.at({p::NodeId(1),0})).concatenated_inputs = true;
    rejects([&]{p::validate_physical_rdd_graph(prepared,tampered);},"Source masqueraded as Union");
    const auto lowered = p::lower_physical_stages(prepared,partitioned,fragment);
    validate_plan(lowered.execution); // Includes safe false -> true widening on the first branch.
    const auto &consumer = lowered.execution.stages.back();
    check(consumer.tasks.size()==3 && consumer.native_fragment->sources[0].schema[0].nullable,
        "Union did not use common widened input Schema");
    rejects([&]{p::prepare_physical_plan(union_plan(false,false));},"Union true -> false nullability accepted");
    for (int mismatch=0;mismatch<4;++mismatch) {
        auto plan = lowered.execution;
        auto &field = plan.stages.back().native_fragment->sources[0].schema[0];
        if (mismatch==0) field.id=2;
        if (mismatch==1) field.name="another_field";
        if (mismatch==2) field.type={TypeKind::Double};
        if (mismatch==3) field.nullable=false;
        rejects([&]{validate_plan(plan);},"Union relaxed an incompatible Schema contract");
    }
}
void repeated_branch_contract() {
    auto prepared = p::prepare_physical_plan(union_plan(true));
    const p::OutputRef root{p::NodeId(3),0};
    auto partitioned = p::lower_physical_partitions(prepared,splits);
    check(partitioned.output(root).partitions==std::vector<uint32_t>({0,1,2,3}),"repeated Union branch was deduplicated");
    read_is(partitioned,root,3,0,7); read_is(partitioned,root,3,1,9);
    read_is(partitioned,root,8,2,7); read_is(partitioned,root,8,3,9);
    const auto lowered = p::lower_physical_stages(prepared,partitioned,fragment);
    const auto &tasks = lowered.execution.stages.back().tasks;
    check(tasks.size()==4,"repeated Union branch lost tasks");
    for (size_t i=0;i<tasks.size();++i) {
        check(tasks[i].input_ports.size()==1 && tasks[i].input_ports[0].read_group==std::optional<uint32_t>(i<2?3:8),
            "repeated Union branch lost occurrence coverage group");
        check(tasks[i].inputs.size()==1 && tasks[i].inputs[0].producer &&
            tasks[i].inputs[0].producer->task_id==(i%2?9u:7u),"repeated Union branch changed producer task");
    }
}
void narrow_contract() {
    auto prepared = p::prepare_physical_plan(narrow_plan());
    const p::OutputRef root{p::NodeId(3),0};
    auto partitioned = p::lower_physical_partitions(prepared,splits);
    check(partitioned.output(root).partitions==std::vector<uint32_t>({7,9}),"ordinary Narrow partition identity changed");
    auto graph = partitioned.graph();
    graph.rdds.at(graph.outputs.at(root)).partitions={0,1};
    rejects([&]{p::validate_physical_rdd_graph(prepared,graph);},"ordinary Narrow domain was renumbered");
    rejects([&]{p::physical_partition_reads(graph,graph.outputs.at(root),0,0);},"ordinary Narrow read accepted absent parent partition");
    const auto lowered = p::lower_physical_stages(prepared,partitioned,fragment);
    auto plan = lowered.execution;
    check(!plan.stages.back().tasks[0].input_ports[0].read_group,"ordinary Narrow unexpectedly has a union coverage group");
    plan.stages.back().native_fragment->sources[0].schema[0].nullable=true;
    rejects([&]{validate_plan(plan);},"ordinary Narrow incorrectly permitted union nullability widening");
}
void terminal_projection_contract() {
    p::DraftPhysicalPlan draft({p::PlanId(5),0},p::SessionId(5));
    source(draft,1,false,2);
    const p::RegionRef region{p::SessionId(5),p::RegionId(1)};
    p::NodeDescription node{p::NodeId(3), {edge(draft,0,1)},
        {{0,p::DatasetId(3),columns(4,true)}}, {region}, {{}, "terminal projection fixture"}};
    node.inputs.front().domain = p::ConsumptionDomain::Complete;
    p::LocalRegionSpec spec; spec.steps = {{p::LocalStepKind::Project,region}};
    spec.terminal_order = {{{{p::NodeId(1),0},0,p::ValueId(1)},true,false,node.inputs.front().columns[0].comparison}};
    draft.add_node(std::make_unique<p::PartitionLocalNode>(node,spec));
    p::ResultContract contract; contract.root = {p::NodeId(3),0};
    contract.columns = node.outputs.front().columns;
    contract.bindings = {{0,0,p::ValueId(4)}};
    draft.set_result(contract);
    rejects([&]{draft.plan().validate();},"terminal projection accepted unordered result consumption");
    contract.ordered_partition_consumption = true; draft.set_result(contract);
    const auto prepared = p::prepare_physical_plan(std::move(draft));
    const auto &terminal = prepared.plan().node(p::NodeId(3));
    const auto required = terminal.required_inputs();
    check(required.size()==1 && required[0].ordering.size()==1 &&
        required[0].ordering[0].value.output==terminal.inputs().front().producer,
        "terminal input order was not rebound to its prepared producer");
    check(prepared.plan().result().ordering.empty() && prepared.plan().result().ordered_partition_consumption,
        "hidden-key result was replaced by a visible-key sort");
    size_t sorts = 0;
    for (const auto &entry : prepared.plan().nodes()) sorts += entry.second->kind()==p::PhysicalNodeKind::Sort;
    check(sorts==1,"terminal hidden key did not receive exactly one full input sort");
    const auto partitioned = p::lower_physical_partitions(prepared,splits);
    check(partitioned.output(contract.root).partitions==std::vector<uint32_t>{0},
        "terminal ordered projection retained multiple partitions");
    auto invalid = node; invalid.inputs.front().domain=p::ConsumptionDomain::PerPartition;
    rejects([&]{p::PartitionLocalNode bad(invalid,spec);},
        "terminal ordered projection accepted per-partition input");
}
} // namespace
int main() {
    try {
        union_contract(); repeated_branch_contract(); narrow_contract(); terminal_projection_contract();
        std::cout << "PASS physical UnionAll, Narrow isolation and terminal projection order contracts\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
