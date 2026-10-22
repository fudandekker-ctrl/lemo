#include "cspark/master/planning.hpp"
#include "cspark/plan/dataset.hpp"
#include "cspark/master/materialization.hpp"
#include <iostream>
#include <stdexcept>

using namespace cspark;
namespace {
void check(bool ok) { if (!ok) throw std::runtime_error("dataset assertion failed"); }
template <class F> void rejects(F action) {
    bool rejected = false;
    try { action(); } catch (const std::exception &) { rejected = true; }
    check(rejected);
}
}
int main() {
    try {
        const Schema schema{{1, "key", {}, true}, {2, "value", {}, true}};
        const std::vector<PlanInput> inputs{{"/tmp/source-a.parquet", {}}, {"/tmp/source-b.parquet", {}}};
        auto map = source_dataset(7, schema, schema, "SELECT * FROM input", inputs, "key");
        auto merge = dependent_dataset(11, map, DependencyKind::HashExchange, 4, schema, "SELECT * FROM input");
        auto project = dependent_dataset(19, merge, DependencyKind::Narrow, 4, schema, "SELECT * FROM input");
        DatasetGraph graph{{}, 4, PartitionRule::DuckDBHash, {project, map, merge}, 19};
        const auto plan = compile_dataset_graph(graph);
        const auto distribution = dataset_properties(graph, 7);
        check(distribution.output == DistributionKind::Hash && distribution.buckets == 4 &&
            distribution.physical_blocks == 8 && distribution.hash_key == "key" && distribution.ordering.empty());
        check(dataset_properties(graph, 11).output == DistributionKind::Unknown);
        check(validate_plan(plan) == std::vector<uint32_t>({7, 11, 19}));
        check(plan.stages[2].tasks.size() == 4 && plan.stages[2].tasks[3].inputs.size() == 2);
        check(encode_plan(decode_plan(encode_plan(plan, "dataset-test"), "dataset-test"), "dataset-test") ==
            encode_plan(plan, "dataset-test"));
        auto coalesced = dependent_dataset(11, map, DependencyKind::HashExchange, 4, schema,
            "SELECT * FROM input", {{0, 2}, {1, 3}});
        const auto coalesced_plan = compile_dataset_graph({{}, 4, PartitionRule::DuckDBHash, {map, coalesced}, 11});
        check(coalesced_plan.stages[1].tasks.size() == 2 && coalesced_plan.stages[1].tasks[0].inputs.size() == 4);
        check(encode_plan(coalesced_plan, "q").find("CSPARK_EXECUTION_PLAN 2") == 0);
        check(decode_plan(encode_plan(coalesced_plan, "q"), "q").stages[1].explicit_read_sets);
        auto split = coalesced_plan;
        std::swap(split.stages[1].tasks[0].inputs[0], split.stages[1].tasks[1].inputs[0]);
        rejects([&] { validate_plan(split); });
        auto incomplete = coalesced_plan;
        incomplete.stages[1].tasks[0].inputs.pop_back();
        rejects([&] { validate_plan(incomplete); });
        rejects([&] { dependent_dataset(11, map, DependencyKind::HashExchange, 4, schema,
            "SELECT * FROM input", {{0, 1}, {1, 2, 3}}); });
        auto gather_hash = dependent_dataset(11, map, DependencyKind::Gather, 4, schema, "SELECT * FROM input");
        check(compile_dataset_graph({{}, 4, PartitionRule::DuckDBHash, {map, gather_hash}, 11})
            .stages[1].tasks[0].inputs.size() == 8);
        MaterializationState runtime(coalesced_plan, "q", std::string(64, 'a'));
        std::vector<ResultManifest> selected;
        for (uint32_t task = 0; task < 2; ++task) {
            ResultManifest manifest{{"q", 7, task, 0}, TaskOperation::HashProject, {}};
            for (uint32_t bucket = 0; bucket < 4; ++bucket)
                manifest.outputs.push_back({bucket, "/tmp/map-" + std::to_string(task) + "-" + std::to_string(bucket), bucket, 10});
            selected.push_back(manifest);
        }
        check(!runtime.ready(7));
        const auto &materialized = runtime.commit(7, selected);
        check(materialized.generation == 1 && materialized.blocks.size() == 8 &&
            materialized.statistics.partitions.at(3).rows == 6);
        check(runtime.commit(7, selected).generation == 1);
        auto changed = selected; changed[0].outputs[0].bytes++;
        rejects([&] { runtime.commit(7, changed); });
        auto duplicate = selected; duplicate[1] = selected[0];
        rejects([&] { runtime.commit(7, duplicate); });
        check(runtime.ready(7)->generation == 1);
        check(!runtime.invalidate({"q", 7, 0, 9}));
        check(runtime.invalidate(selected[0].identity) && !runtime.ready(7));
        rejects([&] { runtime.commit(7, selected); });
        selected[0].identity.attempt_id = 1;
        check(runtime.commit(7, selected).generation == 2);
        check(!runtime.invalidate({"q", 7, 0, 0}));
        auto legacy = cspark::legacy::scan_plan({"/tmp/legacy.parquet"}, 2);
        check(encode_plan(legacy, "legacy").find("CSPARK_EXECUTION_PLAN 1") == 0);
        check(decode_plan(encode_plan(legacy, "legacy"), "legacy").stages[0].dataset_input == DatasetInputKind::None);
        auto bad_contract = coalesced_plan;
        bad_contract.stages[1].dataset_input = DatasetInputKind::Gather;
        rejects([&] { decode_plan(encode_plan(bad_contract, "q"), "q"); });
        auto broken = graph;
        broken.datasets[2].partitions[0].inputs.pop_back();
        rejects([&] { compile_dataset_graph(broken); });
        broken = graph;
        broken.datasets[2].partitions[0].inputs[0].producer->partition = 1;
        rejects([&] { compile_dataset_graph(broken); });
        broken = graph; broken.datasets[2].dependencies.clear();
        rejects([&] { compile_dataset_graph(broken); });
        rejects([&] { dependent_dataset(12, map, DependencyKind::Narrow, 4, schema, "SELECT * FROM input"); });
        auto plain = source_dataset(1, schema, schema, "SELECT * FROM input", inputs);
        auto global = dependent_dataset(2, plain, DependencyKind::Gather, 4, schema, "SELECT * FROM input");
        check(dataset_properties({{}, 4, PartitionRule::FileRoundRobin, {plain, global}, 2}, 2).output == DistributionKind::Single);
        const auto gathered = compile_dataset_graph({{}, 4, PartitionRule::FileRoundRobin, {plain, global}, 2});
        check(gathered.stages.back().tasks.size() == 1 && gathered.stages.back().tasks[0].inputs.size() == 2);
        rejects([&] { dependent_dataset(2, plain, DependencyKind::HashExchange, 4, schema, "SELECT * FROM input"); });
        auto empty = source_dataset(1, schema, schema, "SELECT * FROM input", {{{}, {}, {}, true}});
        check(compile_dataset_graph({{}, 1, PartitionRule::FileRoundRobin, {empty}, 1}).stages[0].tasks[0].inputs[0].empty);
        std::cout << "PASS dataset dependency expansion and validation\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
