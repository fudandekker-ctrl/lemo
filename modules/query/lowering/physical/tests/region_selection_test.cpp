#include "gtest_runner.hpp"
#include "../src/physical_compilation.hpp"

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
