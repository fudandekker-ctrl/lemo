#include "gtest_runner.hpp"
#include "../src/consumer_rebinding.hpp"
#include "../src/replication_cost.hpp"
#include "lemo/adaptive/native_planning.hpp"
#include <stdexcept>
#include <type_traits>
namespace lemo { class OutputTracker; class MaterializationState; class AdaptivePlanState; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::OutputTracker>::value && !Complete<lemo::MaterializationState>::value &&
    !Complete<lemo::AdaptivePlanState>::value, "candidate API cannot expose live owners");
static int run_contract_scenario() {
    auto volatile select = &lemo::select_adaptive_plan;
    auto volatile physical = &lemo::replan_physical_stage;
    auto volatile coalesce = &lemo::coalesce_shuffle_reads;
    auto volatile boundaries = &lemo::coalesce_shuffle_reads_to_boundaries;
    auto volatile replay = &lemo::replay_source_shuffle_read_boundaries;
    // Original native sizing contracts: empty inputs and minimum-size neighbors.
    const bool sizing = lemo::coalesce_shuffle_boundaries({}, 100, 0).empty() &&
        lemo::coalesce_shuffle_boundaries({64,1,64},64,2) == std::vector<uint32_t>({0,1,3}) &&
        lemo::coalesce_group_parallelism({0,0},4) == std::vector<uint32_t>({4,4}) &&
        lemo::coalesce_shuffle_targets({100},64,1,2) == std::vector<uint64_t>({50});
    return select && physical && coalesce && boundaries && replay && sizing ? 0 : 1;
}

TEST(ModuleContracts, native_adaptive_api) {
    ASSERT_EQ(run_contract_scenario(), 0);
}

namespace {
using lemo::adaptive_detail::replication_cost;
using lemo::adaptive_detail::split_replication_cost;

TEST(ReplicationBudget, BroadcastChargesEveryProbeIncludingTheFirst) {
    const auto budget = lemo::AdaptiveOptimizationOptions{}.replication_bytes;
    ASSERT_EQ(budget, 256ULL << 20);
    const auto cost = replication_cost(0, 1ULL << 20, 256);
    EXPECT_EQ(cost.bytes, budget);
    EXPECT_TRUE(cost.fits(budget));
    EXPECT_FALSE(cost.fits(budget - 1));
    EXPECT_FALSE(replication_cost(0, 1ULL << 20, 257).fits(budget));
}

TEST(ReplicationBudget, SplitCountsOppositeGroupsAndAccumulatesAcrossBuckets) {
    // 2 x 3 pairs reread the 7-byte side twice and the 11-byte side once.
    const auto first = split_replication_cost(0, 7, 11, 2, 3);
    ASSERT_EQ(first.bytes, 25u);
    const auto next = split_replication_cost(*first.bytes, 5, 13, 1, 3);
    EXPECT_EQ(next.bytes, 35u);
    EXPECT_TRUE(next.fits(35));
    EXPECT_FALSE(next.fits(34));
    EXPECT_TRUE(split_replication_cost(0, 5, 13, 1, 3).fits(34));
}

TEST(ReplicationBudget, ZeroBudgetAllowsOnlyZeroExtraBytes) {
    EXPECT_TRUE(split_replication_cost(0, 11, 15, 1, 1).fits(0));
    EXPECT_TRUE(split_replication_cost(0, 0, 15, 1, 3).fits(0));
    EXPECT_FALSE(split_replication_cost(0, 1, 15, 1, 3).fits(0));
    EXPECT_TRUE(replication_cost(0, 0, 3).fits(0));
}

TEST(ReplicationBudget, OverflowDeclinesWithoutThrowingOrReportingWrappedCost) {
    EXPECT_TRUE(split_replication_cost(1, UINT64_MAX - 2, 1, 2, 2).fits(UINT64_MAX));
    for (const auto &cost : {replication_cost(0, UINT64_MAX, 2),
                             split_replication_cost(0, UINT64_MAX, 1, 2, 2),
                             split_replication_cost(1, UINT64_MAX, 0, 1, 2)}) {
        EXPECT_FALSE(cost.bytes.has_value());
        EXPECT_FALSE(cost.fits(UINT64_MAX));
    }
}

// Exercise the private Task/port transformation before candidate validation.
// The execution tests supply complete native computations and materializations.
using namespace lemo;
using adaptive_detail::needs_split_mapping;
using adaptive_detail::rebind_consumers;

struct PhysicalConsumerRebind : testing::Test {
    ExecutionPlan original;
    AdaptiveResultPlan candidate;

    void SetUp() override {
        original.stages.resize(2);
        auto &writer = original.stages[0];
        writer.exchanges = {{8, 0, ExchangeKind::Hash, 2, 1}};
        writer.tasks.resize(2);
        writer.tasks[0].id = 7;
        writer.tasks[1].id = 9;
        original.stages[1].id = original.result_stage = 1;
        candidate.plan = original;
        candidate.revised_stages = {0};
        candidate.rule = AdaptiveRule::Skew;
        auto &tasks = candidate.plan.stages[0].tasks;
        tasks.resize(3);
        tasks[0].id = 71;
        tasks[1].id = 5;
        tasks[2].id = 29;
    }

    void shared_consumer() {
        auto &reader = original.stages[1];
        for (uint32_t bucket = 0; bucket < 2; ++bucket) {
            PlanTask task;
            task.id = bucket;
            task.inputs = {{{}, ProducerPartition{0, 7, bucket, 0}}};
            task.inputs[0].shuffle = SharedShuffleRead{0, 2, bucket + 1};
            task.input_ports = {{1, {0}, PartitionReadKind::Shuffle, 8}};
            reader.tasks.push_back(std::move(task));
        }
        candidate.plan.stages[1] = reader;
    }

    void split_read(uint32_t bucket, bool higher_map_first) {
        auto &task = original.stages[1].tasks.at(bucket);
        task.inputs[0].shuffle->map_end = 1;
        task.inputs.push_back({{}, ProducerPartition{0, 9, bucket, 0}});
        task.inputs[1].shuffle = SharedShuffleRead{1, 2, bucket + 1};
        task.input_ports[0].inputs.push_back(1);
        if (higher_map_first) std::swap(task.input_ports[0].inputs[0], task.input_ports[0].inputs[1]);
        candidate.plan.stages[1] = original.stages[1];
    }

    void narrow_consumer() {
        original.stages[0].exchanges.clear();
        candidate.plan.stages[0].exchanges.clear();
        for (auto &task : candidate.plan.stages[0].tasks) task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
        auto &child = original.stages[1];
        child.native_fragment.emplace();
        child.native_fragment->partitioning.scope = NativePartitionScope::RowLocal;
        child.native_fragment->sources.resize(1);
        for (uint32_t parent : {7u, 9u}) {
            PlanTask task;
            task.id = parent + 10;
            task.inputs = {{{}, ProducerPartition{0, parent, 0, 0}}};
            task.input_ports = {{1, {0}, PartitionReadKind::Narrow, 0}};
            task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
            child.tasks.push_back(std::move(task));
        }
        candidate.plan.stages[1] = child;
    }

    void check_split_targets(AdaptiveRule rule) {
        shared_consumer();
        // The second consumer reads old Task 9 first. Its targets must
        // precede the independent split of Task 7, regardless of Stage order.
        PlanStage another;
        another.id = 2;
        PlanTask task;
        task.inputs = {{{}, ProducerPartition{0, 9, 0, 0}}, {{}, ProducerPartition{0, 7, 0, 0}}};
        task.input_ports = {{1, {0, 1}, PartitionReadKind::Shuffle, 8}};
        another.tasks.push_back(std::move(task));
        original.stages.push_back(another);
        candidate.plan.stages.push_back(std::move(another));
        candidate.rule = rule;
        ASSERT_TRUE(needs_split_mapping(original, original.stages[0]));
        ASSERT_TRUE(rebind_consumers(original, candidate, {{7, {71, 5}}, {9, {29}}}));
        EXPECT_EQ(candidate.revised_stages, (std::vector<uint32_t>{0, 1, 2}));
        const auto &shared = candidate.plan.stages[1].tasks.at(0).inputs.at(0);
        ASSERT_TRUE(shared.producer && shared.shuffle);
        EXPECT_EQ(shared.producer->task_id, 5u);
        EXPECT_EQ(*shared.shuffle, (SharedShuffleRead{0, 3, 1}));
        const auto &blocks = candidate.plan.stages[2].tasks.at(0).inputs;
        ASSERT_EQ(blocks.size(), 3u);
        const uint32_t expected[] = {29, 71, 5};
        for (size_t i = 0; i < blocks.size(); ++i) {
            ASSERT_TRUE(blocks[i].producer && !blocks[i].shuffle);
            EXPECT_EQ(blocks[i].producer->task_id, expected[i]);
        }
    }
};

TEST_F(PhysicalConsumerRebind, FullReadsUseSmallestSurvivorAcrossBuckets) {
    shared_consumer();
    EXPECT_FALSE(needs_split_mapping(original, original.stages[0]));
    ASSERT_TRUE(rebind_consumers(original, candidate, {}));
    EXPECT_EQ(candidate.revised_stages, (std::vector<uint32_t>{0, 1}));
    for (uint32_t bucket = 0; bucket < 2; ++bucket) {
        const auto &task = candidate.plan.stages[1].tasks.at(bucket);
        ASSERT_EQ(task.inputs.size(), 1u);
        ASSERT_TRUE(task.inputs[0].producer && task.inputs[0].shuffle);
        EXPECT_EQ(task.inputs[0].producer->task_id, 5u);
        EXPECT_EQ(task.inputs[0].producer->partition, bucket);
        EXPECT_EQ(*task.inputs[0].shuffle, (SharedShuffleRead{0, 3, bucket + 1}));
        EXPECT_EQ(original.stages[1].tasks[bucket].inputs[0].producer->task_id, 7u);
    }
}

TEST_F(PhysicalConsumerRebind, FirstReadStartingAtSecondMapRefuses) {
    shared_consumer();
    split_read(0, true);
    const auto &task = original.stages[1].tasks[0];
    EXPECT_FALSE(adaptive_detail::covers_all_maps(task.inputs[1], 2));
    EXPECT_FALSE(rebind_consumers(original, candidate, {{7, {71, 5}}, {9, {29}}}));
    EXPECT_EQ(task.input_ports[0].inputs, (std::vector<uint32_t>{1, 0}));
    EXPECT_EQ(*task.inputs[1].shuffle, (SharedShuffleRead{1, 2, 1}));
}

TEST_F(PhysicalConsumerRebind, LaterPartialReadRefusesWithoutChangingOriginal) {
    shared_consumer();
    split_read(1, false);
    EXPECT_FALSE(rebind_consumers(original, candidate, {{7, {71, 5}}, {9, {29}}}));
    const auto &first = original.stages[1].tasks[0].inputs.at(0);
    EXPECT_EQ(first.producer->task_id, 7u);
    EXPECT_EQ(*first.shuffle, (SharedShuffleRead{0, 2, 1}));
}

TEST_F(PhysicalConsumerRebind, EmptyReplacementRefusesFullJoinRead) {
    shared_consumer();
    candidate.plan.stages[0].tasks.clear();
    EXPECT_FALSE(rebind_consumers(original, candidate, {}));
}

TEST_F(PhysicalConsumerRebind, ExplicitBlocksExpandAndDeduplicateWithinEachPort) {
    PlanTask task;
    // Both old tasks feed both new tasks. Interleave a separate source slot.
    task.inputs = {{{}, ProducerPartition{0, 7, 0, 0}}, {"file:///kept", {}},
                   {{}, ProducerPartition{0, 9, 0, 0}}, {{}, ProducerPartition{0, 9, 0, 0}},
                   {{}, ProducerPartition{0, 7, 0, 0}}};
    task.input_ports = {{1, {0, 2}, PartitionReadKind::Shuffle, 8}, {2, {1}, PartitionReadKind::Source, 0},
                        {3, {3, 4}, PartitionReadKind::Shuffle, 8}};
    original.stages[1].tasks = {task};
    candidate.plan.stages[1] = original.stages[1];
    candidate.plan.stages[0].tasks.resize(2);
    candidate.rule = AdaptiveRule::Broadcast;
    ASSERT_TRUE(rebind_consumers(original, candidate, {}));
    const auto &updated = candidate.plan.stages[1].tasks.at(0);
    ASSERT_EQ(updated.inputs.size(), 5u);
    EXPECT_EQ(updated.input_ports.at(0).inputs, (std::vector<uint32_t>{0, 1}));
    EXPECT_EQ(updated.input_ports.at(1).inputs, (std::vector<uint32_t>{2}));
    EXPECT_EQ(updated.input_ports.at(2).inputs, (std::vector<uint32_t>{3, 4}));
    EXPECT_EQ(updated.inputs[2].uri, "file:///kept");
    for (auto first : {0u, 3u}) {
        ASSERT_TRUE(updated.inputs[first].producer && updated.inputs[first + 1].producer);
        EXPECT_EQ(updated.inputs[first].producer->task_id, 71u);
        EXPECT_EQ(updated.inputs[first + 1].producer->task_id, 5u);
    }
}

TEST_F(PhysicalConsumerRebind, NarrowChainInheritsEachRevisedTaskOnce) {
    narrow_consumer();
    EXPECT_FALSE(needs_split_mapping(original, original.stages[0]));
    ASSERT_TRUE(rebind_consumers(original, candidate, {}));
    const auto &tasks = candidate.plan.stages[1].tasks;
    ASSERT_EQ(tasks.size(), 3u);
    const uint32_t expected[] = {71, 5, 29};
    for (size_t i = 0; i < tasks.size(); ++i) {
        EXPECT_EQ(tasks[i].id, expected[i]);
        ASSERT_EQ(tasks[i].inputs.size(), 1u);
        ASSERT_TRUE(tasks[i].inputs[0].producer);
        EXPECT_EQ(tasks[i].inputs[0].producer->task_id, expected[i]);
    }
    EXPECT_EQ(original.stages[1].tasks.size(), 2u);
}

TEST_F(PhysicalConsumerRebind, SkewKeepsPerTaskTargetsAfterSharedConsumer) {
    check_split_targets(AdaptiveRule::Skew);
}

TEST_F(PhysicalConsumerRebind, CartesianKeepsPerTaskTargetsAfterSharedConsumer) {
    check_split_targets(AdaptiveRule::NonEquiSplit);
}

TEST_F(PhysicalConsumerRebind, BroadcastExpandsOncePerBucketForEachConsumer) {
    candidate.rule = AdaptiveRule::Broadcast;
    original.stages.resize(3);
    candidate.plan.stages.resize(3);
    for (uint32_t id : {1u, 2u}) {
        auto &reader = original.stages[id];
        reader.id = id;
        PlanTask task;
        task.input_ports = {{1, {0, 1, 2, 3}, PartitionReadKind::Shuffle, 8}};
        for (uint32_t bucket : {id - 1, 2 - id}) for (uint32_t map : {9u, 7u})
            task.inputs.push_back({{}, ProducerPartition{0, map, bucket, 0}});
        reader.tasks.push_back(std::move(task));
        candidate.plan.stages[id] = reader;
    }
    ASSERT_TRUE(rebind_consumers(original, candidate, {}));
    EXPECT_EQ(candidate.revised_stages, (std::vector<uint32_t>{0, 1, 2}));
    for (uint32_t id : {1u, 2u}) {
        const auto &task = candidate.plan.stages[id].tasks.at(0);
        EXPECT_EQ(task.input_ports.at(0).inputs, (std::vector<uint32_t>{0, 1, 2, 3, 4, 5}));
        ASSERT_EQ(task.inputs.size(), 6u);
        const uint32_t expected[] = {71, 5, 29};
        for (size_t i = 0; i < task.inputs.size(); ++i) {
            ASSERT_TRUE(task.inputs[i].producer);
            EXPECT_EQ(task.inputs[i].producer->task_id, expected[i % 3]);
            EXPECT_EQ(task.inputs[i].producer->partition, i < 3 ? id - 1 : 2 - id);
        }
        EXPECT_EQ(original.stages[id].tasks[0].inputs.size(), 4u);
    }
}

TEST_F(PhysicalConsumerRebind, BroadcastChecksOldTaskEvenForRepeatedBucket) {
    candidate.rule = AdaptiveRule::Broadcast;
    PlanTask task;
    task.inputs = {{{}, ProducerPartition{0, 7, 0, 0}}, {{}, ProducerPartition{0, 99, 0, 0}}};
    task.input_ports = {{1, {0, 1}, PartitionReadKind::Shuffle, 8}};
    original.stages[1].tasks = {task};
    candidate.plan.stages[1] = original.stages[1];
    EXPECT_THROW(rebind_consumers(original, candidate, {}), std::out_of_range);
    EXPECT_EQ(original.stages[1].tasks[0].inputs[1].producer->task_id, 99u);
}

TEST_F(PhysicalConsumerRebind, NarrowWriterExpandsItsOwnTaskDomainForWideChild) {
    narrow_consumer();
    auto &writer = original.stages[1];
    writer.exchanges = {{9, 0, ExchangeKind::Hash, 2, 1}};
    for (auto &task : writer.tasks) task.output_ports = {{0, OutputLayout::Hash, 2, 0, 1}};
    candidate.plan.stages[1] = writer;
    PlanStage reader;
    reader.id = 2;
    PlanTask task;
    task.inputs = {{{}, ProducerPartition{1, 19, 0, 0}}, {{}, ProducerPartition{1, 17, 0, 0}}};
    task.input_ports = {{1, {0, 1}, PartitionReadKind::Shuffle, 9}};
    reader.tasks.push_back(std::move(task));
    original.stages.push_back(reader);
    candidate.plan.stages.push_back(std::move(reader));
    EXPECT_FALSE(needs_split_mapping(original, original.stages[0]));
    ASSERT_TRUE(rebind_consumers(original, candidate, {}));
    const auto &inputs = candidate.plan.stages[2].tasks.at(0).inputs;
    ASSERT_EQ(inputs.size(), 3u);
    const uint32_t expected[] = {71, 5, 29};
    for (size_t i = 0; i < inputs.size(); ++i) {
        ASSERT_TRUE(inputs[i].producer);
        EXPECT_EQ(inputs[i].producer->stage_id, 1u);
        EXPECT_EQ(inputs[i].producer->task_id, expected[i]);
    }
}

// Each bucket expands to 1,000 distinct blocks. Overflow the per-Task
// budget with a retained source, or the total with one more shared read.
enum class Overflow { None, Task, Candidate };

void check_rebind_budget(Overflow overflow, AdaptiveRule rule = AdaptiveRule::Skew) {
    const uint32_t tasks = overflow == Overflow::Task ? 1 : 10;
    ExecutionPlan original;
    original.stages.resize(overflow == Overflow::Candidate ? 3 : 2);
    auto &writer = original.stages[0];
    writer.exchanges = {{8, 0, ExchangeKind::Hash, tasks * 10, 1}};
    writer.tasks.resize(rule == AdaptiveRule::Broadcast ? 2 : 1);
    if (writer.tasks.size() == 2) writer.tasks[1].id = 1;
    auto &reader = original.stages[1];
    reader.id = original.result_stage = 1;
    for (uint32_t i = 0; i < tasks; ++i) {
        PlanTask task;
        task.id = i;
        task.input_ports = {{1, {}, PartitionReadKind::Shuffle, 8}};
        for (uint32_t j = 0; j < 10; ++j) {
            for (const auto &old : writer.tasks) {
                task.input_ports[0].inputs.push_back(task.inputs.size());
                task.inputs.push_back({{}, ProducerPartition{0, old.id, i * 10 + j, 0}});
            }
        }
        reader.tasks.push_back(std::move(task));
    }
    if (overflow == Overflow::Task) {
        reader.tasks.back().inputs.push_back({{}, {}, true});
        reader.tasks.back().input_ports.push_back({2, {uint32_t(reader.tasks.back().inputs.size() - 1)}, PartitionReadKind::Source, 0});
    } else if (overflow == Overflow::Candidate) {
        PlanTask last;
        last.inputs = {{{}, ProducerPartition{0, 0, 0, 0}}};
        last.inputs[0].shuffle = SharedShuffleRead{0, uint32_t(writer.tasks.size()), tasks * 10};
        last.input_ports = {{1, {0}, PartitionReadKind::Broadcast, 8}};
        original.stages[2].id = 2;
        original.stages[2].tasks.push_back(std::move(last));
    }
    AdaptiveResultPlan candidate;
    candidate.plan = original;
    candidate.rule = rule;
    adaptive_detail::TaskReplacements mapping;
    auto &maps = candidate.plan.stages[0].tasks;
    maps.resize(1000);
    for (uint32_t id = 0; id < maps.size(); ++id) {
        maps[id].id = id;
        if (rule != AdaptiveRule::Broadcast) mapping[0].push_back(id);
    }
    const bool accepted = overflow == Overflow::None;
    ASSERT_EQ(rebind_consumers(original, candidate, mapping), accepted);
    EXPECT_EQ(reader.tasks.front().inputs.size(), 10 * writer.tasks.size() + (overflow == Overflow::Task));
    if (!accepted) return;
    for (const auto &task : candidate.plan.stages[1].tasks) {
        ASSERT_EQ(task.inputs.size(), 10000u);
        ASSERT_EQ(task.input_ports[0].inputs.size(), 10000u);
        EXPECT_EQ(task.input_ports[0].inputs.back(), 9999u);
        ASSERT_TRUE(task.inputs.back().producer);
        EXPECT_EQ(task.inputs.back().producer->task_id, 999u);
        EXPECT_EQ(task.inputs.back().producer->partition, task.id * 10 + 9);
    }
}

TEST(PhysicalConsumerBudget, AcceptsTenThousandPerTaskAndOneHundredThousandTotal) {
    check_rebind_budget(Overflow::None);
}

TEST(PhysicalConsumerBudget, RejectsTenThousandAndOneInOneTask) {
    check_rebind_budget(Overflow::Task);
}

TEST(PhysicalConsumerBudget, RejectsOneHundredThousandAndOneAcrossTasks) {
    check_rebind_budget(Overflow::Candidate);
}

TEST(PhysicalConsumerBudget, BroadcastChargesRepeatedOldMapsOncePerBucket) {
    check_rebind_budget(Overflow::None, AdaptiveRule::Broadcast);
}

TEST(PhysicalConsumerBudget, BroadcastRejectsOneExtraSharedReadAcrossConsumers) {
    check_rebind_budget(Overflow::Candidate, AdaptiveRule::Broadcast);
}

} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
