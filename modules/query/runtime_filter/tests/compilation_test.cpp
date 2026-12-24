#include "gtest_runner.hpp"
#include "lemo/runtime_filter/program.hpp"
#include <memory>

namespace {
using namespace lemo;
namespace p = lemo::physical;

class RuntimeFilterCompilationContracts : public ::testing::Test {
protected:
    const StorageSchema schema{{11, "k", {StorageTypeId::BigInt}, true}};
    p::DraftPhysicalPlan draft{{p::PlanId(1), 0}, p::SessionId(1)};
    p::LoweringResult lowered;
    std::vector<runtime_filter::SourceBinding> sources;
    std::vector<p::RuntimeFilterCandidate> candidates;
    PartitionFileSelectors selectors;
    unsigned selections = 0;

    void SetUp() override {
        for (uint64_t id : {1, 2}) {
            p::Columns fields{{p::ValueId(id), "k", duckdb::LogicalType::BIGINT, true,
                p::ValueRole::Business, {"fixture:BIGINT", "", false, false}}};
            p::FixedSource source;
            source.id = p::SourceId(id); source.identity = "source-" + std::to_string(id); source.columns = fields;
            source.ranges = {{"/fixture/not-read-" + std::to_string(id) + ".parquet", {}}};
            if (id == 1) source.snapshot = SourceSnapshot{"table-1", 7, "file:///metadata-1", 9};
            draft.add_source(std::move(source));
            p::NodeDescription description{p::NodeId(id), {}, {{0, p::DatasetId(id), fields}}, {}, {}};
            draft.add_node(std::make_unique<p::SourceNode>(std::move(description), p::SourceSpec{p::SourceId(id)}));
        }
        const auto edge = [&](uint32_t port, uint64_t source, p::ConsumptionDomain domain) {
            p::InputPort value; value.port = port; value.producer = {p::NodeId(source), 0};
            value.columns = draft.plan().output(value.producer).columns;
            value.bindings = {{0, 0, p::ValueId(source)}}; value.domain = domain; return value;
        };
        const p::RegionRef predicate{p::SessionId(1), p::RegionId(1)};
        const auto fields = draft.plan().output({p::NodeId(1), 0}).columns;
        p::NodeDescription join{p::NodeId(3), {edge(0, 1, p::ConsumptionDomain::PerPartition),
            edge(1, 2, p::ConsumptionDomain::ReplicatedBuild)}, {{0, p::DatasetId(3), fields}}, {predicate}, {}};
        p::BroadcastJoinSpec spec;
        spec.join.predicate = predicate;
        spec.join.keys = {{{{p::NodeId(1), 0}, 0, p::ValueId(1)}, {{p::NodeId(2), 0}, 0, p::ValueId(2)}}};
        spec.build_port = 1; spec.probe_port = 0;
        draft.add_node(std::make_unique<p::BroadcastJoinNode>(std::move(join), spec));
        p::ResultContract result; result.root = {p::NodeId(3), 0}; result.columns = fields;
        result.bindings = {{0, 0, p::ValueId(1)}}; draft.set_result(std::move(result));
        draft.plan().validate();

        // These are compiler handoff metadata, not executable native fragments.
        // compile_preparation consumes only their schema, port and Stage lineage.
        NativeTaskFragment fragment; fragment.output_schema = schema;
        fragment.sources = {{7, "source-1", schema}};
        PlanStage build; build.id = 10; build.native_fragment = fragment;
        build.tasks.resize(2); build.tasks[0].id = 0; build.tasks[1].id = 1;
        PlanStage target; target.id = 20; target.native_fragment = fragment;
        lowered.identity = draft.plan().identity(); lowered.session = draft.plan().session();
        PlanStage join_stage; join_stage.id = 30; join_stage.native_fragment = fragment;
        PlanTask join_task; join_task.inputs = {{{}, ProducerPartition{10, 0, 0, 0}},
            {{}, ProducerPartition{20, 0, 0, 0}}}; join_stage.tasks = {join_task};
        lowered.execution.stages = {build, target, join_stage};
        p::PhysicalStageOutput output; output.rdd = p::RddId(2); output.stage = 10;
        output.port = 0; output.read_kind = PartitionReadKind::Broadcast; output.exchange = 5;
        lowered.outputs.emplace(p::OutputRef{p::NodeId(2), 0}, output);
        lowered.traces = {{p::NodeId(1), 20}, {p::NodeId(3), 30}};
        sources = {{p::SourceId(1), {7, "source-1", schema}, {0}}};
        candidates = {{p::NodeId(3), {p::NodeId(2), 0}, 0, p::SourceId(1), 0, duckdb::LogicalType::BIGINT}};
    }
    ExecutionPreparationFactory compile(bool row_filters = true) const {
        return runtime_filter::compile_preparation(draft.plan(), lowered, candidates, sources, selectors, row_filters);
    }
    SelectedDomainReader reader() const {
        return [this](uint32_t stage, uint32_t port) -> std::optional<ScanKeyDomain> {
            EXPECT_EQ(stage, 10u); EXPECT_EQ(port, 0u);
            ScanKeyDomain value; value.schema = schema; return value;
        };
    }
    void local_join() {
        lowered.traces.back().stage = 20;
        PlanTask consumer; consumer.id = 0;
        consumer.inputs = {{{}, ProducerPartition{10, 0, 0, 0}}, {{}, ProducerPartition{10, 1, 0, 0}}};
        consumer.input_ports = {{8, {0, 1}, PartitionReadKind::Broadcast, 5}};
        lowered.execution.stages[1].tasks = {consumer};
        selectors.emplace(std::make_pair("table-1", "file:///metadata-1"),
            PartitionFileSelector{11, [this](const std::set<int64_t> &) {
                ++selections; return std::set<std::string>{"excluded.parquet"};
            }});
    }
};

TEST_F(RuntimeFilterCompilationContracts, RemoteJoinMapsProducerAndTargetAndBuildsFreshPreparation) {
    const auto factory = compile(); ASSERT_TRUE(bool(factory));
    auto preparation = factory();
    const auto inputs = preparation->scan_inputs(20, reader());
    ASSERT_EQ(inputs.size(), 1u);
    EXPECT_EQ(inputs[0].key_column, 0u); EXPECT_EQ(inputs[0].target_column, 0u); EXPECT_EQ(inputs[0].target_port, 7u);
    EXPECT_TRUE(preparation->scan_inputs(30, reader()).empty());
    EXPECT_TRUE(preparation->partition_inputs(20, reader()).empty());
    EXPECT_FALSE(preparation->before_stage(20, reader()).has_value());
    const SelectedDomainReader missing = [](uint32_t, uint32_t) -> std::optional<ScanKeyDomain> { return {}; };
    auto second = factory();
    EXPECT_TRUE(second->scan_inputs(20, missing).empty());
    EXPECT_TRUE(second->before_stage(20, missing).has_value());
    EXPECT_EQ(preparation->scan_inputs(20, reader()).size(), 1u);
    EXPECT_EQ(lowered.traces[0].stage, 20u); EXPECT_EQ(lowered.outputs.begin()->second.stage, 10u);
}

TEST_F(RuntimeFilterCompilationContracts, EmptySelectionAndDisabledOrPartitionOnlyRowsInstallNoFactory) {
    EXPECT_FALSE(bool(compile(false)));
    candidates[0].partition_only = true; EXPECT_FALSE(bool(compile()));
    candidates[0].partition_only = false;
    ASSERT_TRUE(bool(compile()));
    candidates.clear(); EXPECT_FALSE(bool(compile()));
}

TEST_F(RuntimeFilterCompilationContracts, MissingForeignOrAmbiguousCompilerCoordinatesFallBack) {
    const auto original = lowered; const auto original_sources = sources; const auto original_candidates = candidates;
    for (unsigned mode = 0; mode < 9; ++mode) {
        SCOPED_TRACE(mode); lowered = original; sources = original_sources; candidates = original_candidates;
        if (mode == 0) lowered.outputs.clear();
        if (mode == 1) lowered.outputs.begin()->second.read_kind = PartitionReadKind::Shuffle;
        if (mode == 2) sources.clear();
        if (mode == 3) candidates[0].source_column = 1;
        if (mode == 4) lowered.outputs.begin()->second.stage = 99;
        if (mode == 5) candidates[0].build_column = 1;
        if (mode == 6) lowered.traces.erase(lowered.traces.begin());
        if (mode == 7) lowered.traces.push_back({p::NodeId(1), 21});
        if (mode == 8) lowered.traces.push_back({p::NodeId(3), 31});
        EXPECT_FALSE(bool(compile()));
    }
    lowered = original; sources = original_sources; candidates = original_candidates;
    EXPECT_TRUE(bool(compile()));
}

TEST_F(RuntimeFilterCompilationContracts, WideOrInternalSchemasAreOptionalFallbacks) {
    const auto original = lowered; const auto original_sources = sources;
    for (unsigned mode = 0; mode < 4; ++mode) {
        SCOPED_TRACE(mode); lowered = original; sources = original_sources;
        auto &fields = mode < 2 ? sources[0].proxy.schema : lowered.execution.stages[0].native_fragment->output_schema;
        if (mode % 2 == 0) fields.resize(257, schema[0]);
        else fields[0].type.kind = StorageTypeId::InternalList;
        EXPECT_FALSE(bool(compile()));
    }
    lowered = original; sources = original_sources; EXPECT_TRUE(bool(compile()));
}

TEST_F(RuntimeFilterCompilationContracts, TargetNativePortsAndEveryVariantMustMatchSourceBinding) {
    const auto original = lowered;
    for (unsigned mode = 0; mode < 5; ++mode) {
        SCOPED_TRACE(mode); lowered = original;
        auto &stage = lowered.execution.stages[1];
        if (mode == 0) stage.native_fragment.reset();
        if (mode == 1) stage.native_fragment->sources[0].identity = "other-source";
        if (mode == 2) stage.native_fragment->sources[0].schema[0].id = 12;
        if (mode == 3) stage.native_fragment->sources.push_back({8, "source-1", schema});
        if (mode == 4) {
            stage.native_variants.push_back(*stage.native_fragment);
            stage.native_variants.back().sources[0].identity = "other-source";
        }
        EXPECT_FALSE(bool(compile()));
    }
    lowered = original; EXPECT_TRUE(bool(compile()));
}

TEST_F(RuntimeFilterCompilationContracts, OptionalEdgeCannotDependOnItsTargetOrCreateSelfDependency) {
    const auto original = lowered;
    PlanTask dependent; dependent.inputs = {{{}, ProducerPartition{20, 0, 0, 0}}};
    lowered.execution.stages[0].tasks = {dependent};
    EXPECT_FALSE(bool(compile()));
    lowered = original; lowered.traces[0].stage = 10;
    EXPECT_FALSE(bool(compile()));
    lowered = original; EXPECT_TRUE(bool(compile()));
}

TEST_F(RuntimeFilterCompilationContracts, LocalJoinUsesOnlyMatchingPartitionSelectorAndExactBusinessBroadcast) {
    EXPECT_TRUE(bool(compile()));
    lowered.traces.back().stage = 20;
    EXPECT_FALSE(bool(compile())); // Local row filtering belongs to the Join.
    local_join();
    const auto factory = compile(false); ASSERT_TRUE(bool(factory));
    auto preparation = factory();
    EXPECT_TRUE(preparation->scan_inputs(20, reader()).empty());
    const auto partitions = preparation->partition_inputs(20, reader());
    ASSERT_EQ(partitions.size(), 1u); ASSERT_TRUE(partitions[0].domain.has_value());
    EXPECT_EQ(partitions[0].producer_stage, 10u); EXPECT_EQ(partitions[0].exchange, 5u);
    EXPECT_EQ(partitions[0].domain->target_port, 7u); EXPECT_EQ(selections, 0u);
    EXPECT_EQ(partitions[0].files.field_id, 11u);
    EXPECT_EQ(partitions[0].files.exclude({1}), (std::set<std::string>{"excluded.parquet"}));
    EXPECT_EQ(selections, 1u);
    candidates[0].partition_only = true;
    EXPECT_TRUE(bool(compile(false))); // Partition-only pruning survives row filter disablement.
}

TEST_F(RuntimeFilterCompilationContracts, LocalPruningRefusesPartialForeignOrMismatchedBroadcastAndSelector) {
    local_join();
    const auto original = lowered; const auto original_selectors = selectors;
    for (unsigned mode = 0; mode < 8; ++mode) {
        SCOPED_TRACE(mode); lowered = original; selectors = original_selectors;
        auto &consumer = lowered.execution.stages[1].tasks[0];
        if (mode == 0) consumer.input_ports[0].inputs.pop_back();
        if (mode == 1) consumer.input_ports[0].exchange = 6;
        if (mode == 2) consumer.inputs[1].producer->port = 1;
        if (mode == 3) consumer.inputs[1].producer->partition = 1;
        if (mode == 4) consumer.inputs[1].producer->stage_id = 11;
        if (mode == 5) selectors.begin()->second.field_id = 12;
        if (mode == 6) {
            const auto selector = selectors.begin()->second; selectors.clear();
            selectors.emplace(std::make_pair("foreign", "file:///metadata-1"), selector);
        }
        if (mode == 7) lowered.execution.stages[0].native_fragment->output_schema[0].type.kind = StorageTypeId::Integer;
        EXPECT_FALSE(bool(compile()));
        EXPECT_EQ(selections, 0u);
    }
    lowered = original; selectors = original_selectors; EXPECT_TRUE(bool(compile(false)));
}
} // namespace
