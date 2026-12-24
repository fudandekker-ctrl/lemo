#include "gtest_runner.hpp"
#include "../src/physical_compilation.hpp"
#include "lemo/plan/shared_shuffle.hpp"

namespace {
namespace p = lemo::physical;
namespace pc = lemo::physical::compilation;
pc::PhysicalComputationPlan narrow_graph() {
    pc::PhysicalComputationPlan graph;
    graph.identity={p::PlanId(71),0}; graph.session=p::SessionId(72);
    graph.execution.result_stage=2;
    p::Columns columns{{p::ValueId(1),"k",duckdb::LogicalType::BIGINT,true,p::ValueRole::Business,{}}};
    pc::PhysicalComputation source;
    source.id=1; source.request.identity=graph.identity; source.request.session=graph.session;
    source.request.kind=p::PhysicalNodeKind::Source;
    source.request.node={p::NodeId(1),{},{{0,p::DatasetId(1),columns}},{},{}};
    source.request.selected_node=std::make_shared<p::SourceNode>(source.request.node,p::SourceSpec{p::SourceId(1)});
    source.request.source=p::SourceId(1); source.request.output_schema=p::physical_wire_schema(columns);
    pc::ComputationPartition first; first.id=7;
    lemo::PlanInput external; external.uri="file:///contract-only/not-read.parquet";
    first.inputs={external}; first.input_ports={{0,{0},lemo::PartitionReadKind::Source,0}};
    first.output_ports={{0,lemo::OutputLayout::Single,1,0,0}}; source.partitions={first};
    pc::PhysicalComputation consumer;
    consumer.id=2; consumer.request.identity=graph.identity; consumer.request.session=graph.session;
    consumer.request.kind=p::PhysicalNodeKind::PartitionLocal;
    p::InputPort input; input.producer={p::NodeId(1),0}; input.columns=columns;
    input.bindings={{0,0,p::ValueId(1)}};
    const p::RegionRef region{graph.session,p::RegionId(1)};
    consumer.request.node={p::NodeId(2),{input},{{0,p::DatasetId(2),columns}},{region},{}};
    p::LocalRegionSpec local; local.steps={{p::LocalStepKind::Project,region}};
    consumer.request.selected_node=std::make_shared<p::PartitionLocalNode>(consumer.request.node,local);
    consumer.request.inputs={{0,input.producer,columns,p::physical_wire_schema(columns),{},columns,input.bindings}};
    consumer.request.output_schema=p::physical_wire_schema(columns);
    pc::ComputationPartition second; second.id=41;
    lemo::PlanInput parent; parent.producer=lemo::ProducerPartition{1,7,0,0};
    second.inputs={parent}; second.input_ports={{0,{0},lemo::PartitionReadKind::Narrow,0}};
    second.output_ports={{0,lemo::OutputLayout::Single,1,0,0}}; consumer.partitions={second};
    graph.computations={source,consumer};
    graph.traces={{p::NodeId(1),1,{},{}},{p::NodeId(2),2,{region},{}}};
    return graph;
}
pc::ExecutionRegionProofs proofs(const pc::PhysicalComputationPlan &graph) {
    return {graph.identity,graph.session,{},{}};
}
void split_consumer(pc::PhysicalComputationPlan &graph) {
    auto second=graph.computations[1].partitions.front(); second.id=42;
    graph.computations[1].partitions.push_back(std::move(second));
}

lemo::NativeTaskRegion aggregate_read_region() {
    using namespace lemo;
    NativeTaskRegion region;
    const StorageSchema schema{{1,"k",{StorageTypeId::BigInt},true}};
    for (uint32_t i=0;i<4;++i) {
        NativeExecutionRegionNode node;
        node.identity=i+1;
        node.fragment.format_version=(i==0 || i==3)?3:2;
        node.fragment.sources={{1,"input",schema}};
        node.fragment.output_schema=schema;
        node.fragment.partitioning.scope=(i==0 || i==3)?NativePartitionScope::PartialAggregate:NativePartitionScope::RowLocal;
        node.inputs={{1,i,i?0u:1u,{},{}}};
        region.nodes.push_back(std::move(node));
    }
    region.outputs={{0,4}};
    return region;
}
TEST(PhysicalCore, AggregateCoalesceLayoutAcceptsLinearAggregatePipelines) {
    // Metadata layout evidence only: physical phases and complete selected
    // inputs must still be authenticated by the source controller.
    EXPECT_TRUE(lemo::coalescible_aggregate_region(aggregate_read_region()));
}
TEST(PhysicalCore, AggregateCoalesceLayoutRejectsSharedOrForeignInputDomains) {
    auto region=aggregate_read_region();
    region.nodes[1].shared=true;
    EXPECT_FALSE(lemo::coalescible_aggregate_region(region));
    region=aggregate_read_region();region.nodes[2].inputs[0].external=2;
    EXPECT_FALSE(lemo::coalescible_aggregate_region(region));
    region=aggregate_read_region();region.nodes[2].inputs[0].nodes={1,2};
    EXPECT_FALSE(lemo::coalescible_aggregate_region(region));
    region=aggregate_read_region();region.outputs.push_back({1,1});
    EXPECT_FALSE(lemo::coalescible_aggregate_region(region));
}
TEST(PhysicalCore, AggregateCoalesceLayoutRejectsGlobalAndOrderedComputations) {
    auto region=aggregate_read_region();
    region.nodes.back().fragment.partitioning.scope=lemo::NativePartitionScope::Single;
    EXPECT_FALSE(lemo::coalescible_aggregate_region(region));
    region=aggregate_read_region();region.nodes[1].fragment.format_version=66;
    EXPECT_FALSE(lemo::coalescible_aggregate_region(region));
    region=aggregate_read_region();region.nodes.back().computation_identity=9;
    EXPECT_FALSE(lemo::coalescible_aggregate_region(region));
}

lemo::NativeTaskRegion join_read_region() {
    using namespace lemo;
    auto region=aggregate_read_region();
    auto &join=region.nodes.front();
    join.fragment.format_version=2;
    join.fragment.partitioning.scope=NativePartitionScope::HashJoin;
    join.fragment.sources.push_back({2,"right",join.fragment.sources.front().schema});
    join.inputs={{1,0,1,{},{}},{2,0,2,{},{}}};
    return region;
}
TEST(PhysicalCore, JoinCoalesceLayoutAcceptsAlignedInputsAndLocalPartialContinuation) {
    const auto region=join_read_region();
    EXPECT_TRUE(lemo::coalescible_join_region(region));
    EXPECT_TRUE(lemo::coalescible_join_fragment(region.nodes.front().fragment));
}
TEST(PhysicalCore, JoinCoalesceLayoutRejectsSharedAliasedAndForeignInputDomains) {
    auto region=join_read_region();region.nodes[0].shared=true;
    EXPECT_FALSE(lemo::coalescible_join_region(region));
    region=join_read_region();region.nodes[0].inputs[1].external=1;
    EXPECT_FALSE(lemo::coalescible_join_region(region));
    region=join_read_region();region.nodes[2].inputs[0].external=3;
    EXPECT_FALSE(lemo::coalescible_join_region(region));
    region=join_read_region();region.outputs.push_back({1,1});
    EXPECT_FALSE(lemo::coalescible_join_region(region));
}
TEST(PhysicalCore, JoinCoalesceLayoutRejectsGlobalOrderedAndAdditionalJoins) {
    auto region=join_read_region();region.nodes.back().fragment.partitioning.scope=lemo::NativePartitionScope::Single;
    EXPECT_FALSE(lemo::coalescible_join_region(region));
    region=join_read_region();region.nodes[1].fragment.format_version=66;
    EXPECT_FALSE(lemo::coalescible_join_region(region));
    region=join_read_region();region.nodes.back().fragment.partitioning.scope=lemo::NativePartitionScope::HashJoin;
    EXPECT_FALSE(lemo::coalescible_join_region(region));
}

TEST(PhysicalCore, PreparedRegionNumbersAreLocalButChildrenAndInputsRemainExact) {
    using namespace lemo;
    const auto lower = [](uint32_t offset, bool prepared, bool changed) {
        auto graph = narrow_graph();
        // The same two computations occur later in the enclosing Result graph.
        auto &source = graph.computations.front();
        auto &consumer = graph.computations.back();
        source.id += offset;
        consumer.id += offset;
        consumer.partitions.front().inputs.front().producer->stage_id = source.id;
        graph.execution.result_stage = consumer.id;
        for (auto &trace : graph.traces) trace.stage += offset;
        if (prepared) graph.prepared_exchange_roots.insert(consumer.id);
        const auto evidence = proofs(graph);
        auto selected = pc::plan_execution_regions(std::move(graph), evidence);
        auto compiled = pc::compile_execution_regions(std::move(selected), [&](const p::FragmentRequest &request) {
            p::EncodedPhysicalFragment encoded;
            auto &fragment = encoded.fragment;
            fragment.format_version = 2;
            fragment.engine_version = "v2.0.0";
            fragment.build_id = native_fragment_build_id;
            fragment.payload = request.source ? "source" : changed ? "different projection" : "projection";
            fragment.output_schema = request.output_schema;
            fragment.partitioning.scope = NativePartitionScope::RowLocal;
            fragment.sources = {{1, "input", request.output_schema}};
            encoded.ports = {{0, 1}};
            return encoded;
        });
        return pc::expand_execution_tasks(std::move(compiled));
    };
    const auto early = lower(5, true, false);
    const auto later = lower(20, true, false);
    const auto ordinary = lower(20, false, false);
    const auto changed = lower(20, true, true);
    ASSERT_EQ(early.execution.stages.size(), 1U);
    ASSERT_EQ(later.execution.stages.size(), 1U);
    ASSERT_EQ(ordinary.execution.stages.size(), 1U);
    ASSERT_EQ(changed.execution.stages.size(), 1U);
    const auto &first = early.execution.stages.front();
    const auto &second = later.execution.stages.front();
    // Stage IDs are dense per plan. Provenance still uses the original computation IDs.
    EXPECT_EQ(first.id, 0U);
    EXPECT_EQ(second.id, 0U);
    EXPECT_EQ(early.traces.at(0).computation, 6U);
    EXPECT_EQ(later.traces.at(0).computation, 21U);
    EXPECT_EQ(later.traces.at(1).computation, 22U);
    const auto original = decode_native_region(*ordinary.execution.stages.front().native_fragment);
    ASSERT_EQ(original.nodes.size(), 2U);
    EXPECT_EQ(original.nodes.front().identity, 21U);
    EXPECT_EQ(original.nodes.back().identity, 22U);
    EXPECT_TRUE(same_native_task_fragment(*first.native_fragment, *second.native_fragment));
    EXPECT_FALSE(same_native_task_fragment(*first.native_fragment, *ordinary.execution.stages.front().native_fragment));
    EXPECT_FALSE(same_native_task_fragment(*first.native_fragment, *changed.execution.stages.front().native_fragment));
    const auto region = decode_native_region(*second.native_fragment);
    ASSERT_EQ(region.nodes.size(), 2U);
    EXPECT_EQ(region.nodes.front().identity, 1U);
    EXPECT_EQ(region.nodes.back().identity, 2U);
    EXPECT_EQ(region.nodes.front().inputs.at(0).external, 1U);
    EXPECT_EQ(region.nodes.back().inputs.at(0).node, 1U);
    EXPECT_EQ(region.outputs.at(0).node, 2U);
    EXPECT_EQ(second.tasks.at(0).inputs.at(0).uri, "file:///contract-only/not-read.parquet");
}
TEST(PhysicalCore, RegionSelectionRequiresOneFinalTaskForEveryProducerOccurrence) {
    auto graph=narrow_graph(); const auto evidence=proofs(graph);
    auto selected=pc::plan_execution_regions(graph,evidence);
    EXPECT_EQ(selected.owner(1),2u); EXPECT_EQ(selected.owner(2),2u);
    ASSERT_EQ(selected.groups().size(),1u);
    EXPECT_EQ(selected.groups().at(2),(std::set<uint32_t>{1,2}));
    auto &task=graph.computations[1].partitions.front();
    task.inputs.push_back(task.inputs.front()); task.input_ports.front().inputs.push_back(1);
    auto repeated=pc::plan_execution_regions(graph,evidence);
    EXPECT_EQ(repeated.owner(1),2u);
    split_consumer(graph);
    auto fanout=pc::plan_execution_regions(graph,evidence);
    EXPECT_EQ(fanout.owner(1),1u); EXPECT_EQ(fanout.owner(2),2u);
    EXPECT_EQ(fanout.groups().size(),2u);
}

TEST(PhysicalCore, RegionSelectionRefusesBrokenCompilationAndGraphBeforeEncoding) {
    const auto valid=narrow_graph(); const auto evidence=proofs(valid);
    for (unsigned mutation=0;mutation<6;++mutation) {
        auto graph=valid;
        if (mutation==0) ++graph.identity.revision;
        if (mutation==1) graph.computations[1].request.session=p::SessionId(99);
        if (mutation==2) graph.execution.result_stage=99;
        if (mutation==3) graph.computations.push_back(graph.computations.front());
        if (mutation==4) graph.computations[1].partitions.front().input_ports.clear();
        if (mutation==5) {
            auto &task=graph.computations.front().partitions.front();
            task.inputs.front().uri.clear(); task.inputs.front().producer=lemo::ProducerPartition{2,41,0,0};
            task.input_ports.front().kind=lemo::PartitionReadKind::Narrow;
        }
        EXPECT_THROW(pc::plan_execution_regions(std::move(graph),evidence),p::InvalidPhysicalPlan);
    }
    EXPECT_EQ(pc::plan_execution_regions(valid,evidence).owner(1),2u);
}

TEST(PhysicalCore, RegionSelectionInlineRequirementCannotCrossDifferentTaskOwners) {
    auto graph=narrow_graph(); const auto evidence=proofs(graph);
    graph.computations[1].request.require_inline_inputs=true;
    EXPECT_EQ(pc::plan_execution_regions(graph,evidence).owner(1),2u);
    split_consumer(graph);
    EXPECT_THROW(pc::plan_execution_regions(graph,evidence),p::InvalidPhysicalPlan);
}

TEST(PhysicalCore, RegionSelectionNativeEvaluationProofRequiresUniqueSharedDomain) {
    auto graph=narrow_graph(); auto evidence=proofs(graph);
    evidence.native_evaluation_dependencies={{p::NodeId(1),p::NodeId(2)}};
    EXPECT_EQ(pc::plan_execution_regions(graph,evidence).owner(1),2u);
    auto missing=graph; missing.traces.pop_back();
    EXPECT_THROW(pc::plan_execution_regions(missing,evidence),p::EvaluationBoundaryUnavailable);
    auto ambiguous=graph; ambiguous.traces.push_back({p::NodeId(1),2,{},{}});
    EXPECT_THROW(pc::plan_execution_regions(ambiguous,evidence),p::EvaluationBoundaryUnavailable);
    auto fanout=graph; split_consumer(fanout);
    EXPECT_THROW(pc::plan_execution_regions(fanout,evidence),p::EvaluationBoundaryUnavailable);
    evidence.shared_boundaries.insert(p::NodeId(1));
    EXPECT_THROW(pc::plan_execution_regions(graph,evidence),p::EvaluationBoundaryUnavailable);
}
}

namespace {
lemo::ExecutionPlan validation_region_fixture() {
    using namespace lemo;
    const StorageSchema schema{{1,"key",{StorageTypeId::BigInt},true}};
    NativeTaskFragment leaf;
    leaf.format_version=2;leaf.engine_version="v2.0.0";leaf.build_id=native_fragment_build_id;
    leaf.payload="opaque validation fixture; never executed";
    leaf.sources={{1,"input",schema}};leaf.output_schema=schema;
    leaf.partitioning.scope=NativePartitionScope::RowLocal;
    NativeTaskRegion region;
    region.nodes={{11,leaf,{{1,0,7}}},{12,leaf,{{1,1,0}}}};
    region.outputs={{0,2}};
    auto computation=make_native_region_base(region,{{7,"input",schema}});
    PlanStage stage;stage.id=0;stage.native_fragment=computation->fragment();stage.checked_computations={computation};
    for (uint32_t i=0;i<8;++i) {
        PlanTask task;task.id=i;
        PlanInput input;input.uri="file:///validation-fixture/not-read.parquet";
        task.inputs={input};task.input_ports={{7,{0},PartitionReadKind::Source,0}};
        task.output_ports={{0,OutputLayout::Single,1,0,0}};
        stage.tasks.push_back(std::move(task));
    }
    ExecutionPlan plan;plan.partition_count=8;plan.result_stage=0;plan.stages.push_back(std::move(stage));
    return plan;
}
TEST(PhysicalCore, RegionEvidenceRetainsPerTaskChecksAndUsedVariantIdentity) {
    using namespace lemo;
    const auto plan=validation_region_fixture();
    std::shared_ptr<const ExecutionPlanValidation> proof;
    PlanValidationReuse reuse;
    EXPECT_EQ(validate_plan_reusing(plan,{},proof,reuse),std::vector<uint32_t>({0}));
    ASSERT_TRUE(proof);
    for (unsigned mutation=0;mutation<3;++mutation) {
        auto bad=plan;
        auto &task=bad.stages[0].tasks.back();
        if(mutation==0)task.input_ports[0].port=99;
        if(mutation==1)task.input_ports[0].read_group=1;
        if(mutation==2)task.output_ports.clear();
        std::shared_ptr<const ExecutionPlanValidation> rejected;
        EXPECT_THROW(validate_plan_reusing(bad,proof,rejected,reuse),std::invalid_argument);
    }
    std::shared_ptr<const ExecutionPlanValidation> repeated;
    EXPECT_NO_THROW(validate_plan_reusing(plan,proof,repeated,reuse));
    EXPECT_EQ(reuse.checked_stages,0u);
    auto variants=plan;
    auto region=*plan.stages[0].checked_computations[0]->region();
    region.nodes.back().identity=99;
    auto other=make_native_region_base(region,{{7,"input",plan.stages[0].native_fragment->output_schema}});
    variants.stages[0].native_variants.push_back(other->fragment());
    variants.stages[0].checked_computations.push_back(other);
    std::shared_ptr<const ExecutionPlanValidation> checked;
    // An unused variant does not establish output aliases. Once consumed it
    // must not change the computation owning the Stage's output port.
    EXPECT_NO_THROW(validate_plan_reusing(variants,{},checked,reuse));
    variants.stages[0].tasks.back().native_variant=1;
    EXPECT_THROW(validate_plan_reusing(variants,{},checked,reuse),std::invalid_argument);
    auto mixed=plan;
    region=*plan.stages[0].checked_computations[0]->region();
    region.nodes.front().fragment.payload+=" alternate computation";
    auto alternate=make_native_region_base(region,{{7,"input",plan.stages[0].native_fragment->output_schema}});
    mixed.stages[0].native_variants.push_back(alternate->fragment());
    mixed.stages[0].checked_computations.push_back(alternate);
    for (uint32_t first : {0u,1u}) {
        for(size_t i=0;i<mixed.stages[0].tasks.size();++i)mixed.stages[0].tasks[i].native_variant=uint32_t((i+first)%2);
        EXPECT_NO_THROW(validate_plan_reusing(mixed,{},checked,reuse));
        EXPECT_NO_THROW(validate_plan_reusing(mixed,checked,repeated,reuse));
        EXPECT_EQ(reuse.checked_stages,0u);
    }
    auto empty=plan;empty.stages[0].tasks.clear();
    EXPECT_THROW(validate_plan_reusing(empty,{},checked,reuse),std::invalid_argument);
}
}
