#include "gtest_runner.hpp"
#include "lemo/cli/native_shuffle_map_sizes.hpp"
#include "lemo/common/fingerprint.hpp"
#include "../../../../tests/native_task_plan_fixture.hpp"
#include "../../../../tests/selected_output_fixture.hpp"
#include <iostream>
#include <limits>
#include <set>
using namespace lemo;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto manifest(uint32_t task, uint64_t a, uint64_t b) {
    auto result = std::make_shared<ResultManifest>(); result->identity.task_id = task;
    OutputFile first; first.port = 4; first.partition = 0; first.bytes = a;
    OutputFile second; second.port = 4; second.partition = 1; second.bytes = b;
    result->outputs = {first,second}; return result;
}

static int run_contract() {
    try {
        Materialization source; source.blocks.producers = {manifest(7,0,30),manifest(42,10,20)};
        auto sizes = NativeShuffleMapSizes::create(source,{42,7},4,2);
        check(sizes.for_reducer(0) == std::vector<int64_t>({10,0}) && sizes.for_reducer(1) == std::vector<int64_t>({20,30}),
            "original map slot order must not be arrival order or sorted task IDs");
        source.blocks.producers.clear();
        check(sizes.for_reducer(1) == std::vector<int64_t>({20,30}), "derived numerical values do not borrow manifest storage");
        source.blocks.producers = {manifest(7,0,30)};
        auto missing = NativeShuffleMapSizes::create(source,{42,7},4,2);
        check(missing.for_reducer(0) == std::vector<int64_t>({-1,0}), "unknown map is distinct from known zero block");
        bool rejected = false;
        try { NativeShuffleMapSizes::create(source,{42},4,2); } catch (const std::invalid_argument &) { rejected = true; }
        check(rejected,"foreign selected map must not supply a different map slot");
        source.blocks.producers = {manifest(42,1,2)};
        auto bad = std::make_shared<ResultManifest>(*source.blocks.producers[0]); bad->outputs.pop_back(); source.blocks.producers = {bad};
        rejected = false;
        try { NativeShuffleMapSizes::create(source,{42},4,2); } catch (const std::invalid_argument &) { rejected = true; }
        check(rejected,"missing dense block is not a compact-empty proof");
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(NativeShuffleMapSizes, MapStatusAccountingAndStatistics) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}


TEST(NativeShuffleMapSizeBoundaries, EmptyAndUnknownMapsKeepReducerDomainAndSentinelValues) {
    Materialization source;
    const auto no_maps = NativeShuffleMapSizes::create(source, {}, 4, 2);
    EXPECT_TRUE(no_maps.for_reducer(0).empty()); EXPECT_TRUE(no_maps.for_reducer(1).empty());
    EXPECT_THROW(no_maps.for_reducer(-1), std::out_of_range);
    EXPECT_THROW(no_maps.for_reducer(2), std::out_of_range);
    const auto missing = NativeShuffleMapSizes::create(source, {42, 7}, 4, 2);
    EXPECT_EQ(missing.for_reducer(0), (std::vector<int64_t>{-1, -1}));
    const auto no_reducers = NativeShuffleMapSizes::create(source, {}, 4, 0);
    EXPECT_THROW(no_reducers.for_reducer(0), std::out_of_range);
    EXPECT_THROW(NativeShuffleMapSizes::create(source, {}, 4, -1), std::invalid_argument);
    EXPECT_EQ(missing.for_reducer(1), (std::vector<int64_t>{-1, -1}));
}

TEST(NativeShuffleMapSizeBoundaries, DuplicateSlotsNullAndRepeatedManifestsDoNotCreatePartialAccounting) {
    Materialization source; source.blocks.producers = {manifest(7, 10, 20)};
    EXPECT_THROW(NativeShuffleMapSizes::create(source, {7, 7}, 4, 2), std::invalid_argument);
    source.blocks.producers.push_back(nullptr);
    EXPECT_THROW(NativeShuffleMapSizes::create(source, {7}, 4, 2), std::invalid_argument);
    source.blocks.producers.back() = source.blocks.producers.front();
    EXPECT_THROW(NativeShuffleMapSizes::create(source, {7}, 4, 2), std::invalid_argument);
    source.blocks.producers.resize(1);
    EXPECT_EQ(NativeShuffleMapSizes::create(source, {7}, 4, 2).for_reducer(1), (std::vector<int64_t>{20}));
    EXPECT_EQ(source.blocks.producers[0]->outputs.size(), 2u);
}

TEST(NativeShuffleMapSizeBoundaries, DuplicateOutOfRangeAndMissingBlocksRejectWithDenseSuccessControl) {
    Materialization source;
    for (unsigned mode = 0; mode < 3; ++mode) {
        SCOPED_TRACE(mode); auto bad = manifest(7, 10, 20);
        if (mode == 0) bad->outputs[1].partition = 0;
        if (mode == 1) bad->outputs[1].partition = 2;
        if (mode == 2) bad->outputs.pop_back();
        source.blocks.producers = {bad};
        EXPECT_THROW(NativeShuffleMapSizes::create(source, {7}, 4, 2), std::invalid_argument);
    }
    source.blocks.producers = {manifest(7, 10, 20)};
    EXPECT_EQ(NativeShuffleMapSizes::create(source, {7}, 4, 2).for_reducer(0), (std::vector<int64_t>{10}));
}

TEST(NativeShuffleMapSizeBoundaries, OtherPortsDoNotFillOrConflictWithRequestedReducerSlots) {
    auto selected = manifest(7, 0, 20);
    auto unrelated = selected->outputs[0]; unrelated.port = 9; unrelated.partition = 99; unrelated.bytes = 1000;
    selected->outputs.push_back(unrelated);
    Materialization source; source.blocks.producers = {selected};
    EXPECT_EQ(NativeShuffleMapSizes::create(source, {7}, 4, 2).for_reducer(0), (std::vector<int64_t>{0}));
    selected->outputs.erase(selected->outputs.begin());
    EXPECT_THROW(NativeShuffleMapSizes::create(source, {7}, 4, 2), std::invalid_argument);
    selected->outputs.insert(selected->outputs.begin(), manifest(7, 0, 20)->outputs[0]);
    EXPECT_EQ(NativeShuffleMapSizes::create(source, {7}, 4, 2).for_reducer(1), (std::vector<int64_t>{20}));
}

TEST(NativeShuffleMapSizeBoundaries, DerivedValuesRetainSparkSignedLongBitsAndReleaseAllSourceOwnership) {
    Materialization source;
    auto first = manifest(7, uint64_t(std::numeric_limits<int64_t>::max()), uint64_t(1) << 63);
    auto second = manifest(42, std::numeric_limits<uint64_t>::max(), 0);
    std::weak_ptr<ResultManifest> first_owner = first, second_owner = second;
    source.blocks.producers = {first, second};
    const auto sizes = NativeShuffleMapSizes::create(source, {42, 7}, 4, 2);
    source.blocks.producers.clear(); first.reset(); second.reset();
    EXPECT_TRUE(first_owner.expired()); EXPECT_TRUE(second_owner.expired());
    EXPECT_EQ(sizes.for_reducer(0), (std::vector<int64_t>{-1, std::numeric_limits<int64_t>::max()}));
    EXPECT_EQ(sizes.for_reducer(1), (std::vector<int64_t>{0, std::numeric_limits<int64_t>::min()}));
}


TEST(NativeShuffleMapSizeBoundaries, AuthenticatedCompactEmptyBucketsCountWithoutDensePayloadRecords) {
    for (bool all_empty : {false, true}) {
        SCOPED_TRACE(all_empty);
        const auto plan = test::native_partitioned_scan({"/fixture/not-read.parquet"}, 2);
        const auto definition = make_plan_snapshot(plan, "map-size-empty");
        OutputTracker tracker(definition, "map-size-empty", definition->sha256());
        ResultManifest receipt{{"map-size-empty", 0, 0, 0}, {}};
        for (uint32_t bucket = 0; bucket < 2; ++bucket) {
            const bool empty = all_empty || bucket == 0;
            receipt.outputs.push_back({bucket, std::filesystem::path("/objects") /
                (remote_task_key(receipt.identity) + output_suffix(0, bucket)), empty ? 0u : 2u, empty ? 0u : 20u});
        }
        auto selected = test::selected_output(receipt);
        for (size_t index = 0; index < receipt.outputs.size(); ++index)
            if (!receipt.outputs[index].bytes) selected.sha256[index] = fingerprint_bytes("").sha256;
        auto spec = plan_task_spec(plan, plan.stages[0], plan.stages[0].tasks[0], receipt.identity, "/fixture/output");
        spec.sparse_shuffle = true;
        auto compact = OutputTracker::prepare_selected(spec, receipt, selected.worker, selected.sha256);
        ASSERT_TRUE(compact.is_compact_empty(0, 0));
        EXPECT_EQ(receipt.outputs.size(), 2u);
        EXPECT_EQ(selected.sha256.size(), 2u);
        ASSERT_EQ(compact.sources.size(), all_empty ? 0u : 1u);
        ASSERT_EQ(compact.sha256.size(), compact.sources.size());
        if (!all_empty) {
            EXPECT_EQ(compact.sources.front().key, receipt.outputs[1].path.filename().string());
            EXPECT_EQ(compact.sources.front().bytes, 20u);
            EXPECT_EQ(compact.sha256.front(), std::string(64, 'b'));
        }
        EXPECT_EQ(compact.local.outputs.size(), all_empty ? 0u : 1u);
        ASSERT_TRUE(tracker.register_selected(std::move(compact)));
        ASSERT_NE(tracker.complete(0), nullptr);
        const auto source = tracker.materialization_snapshot(0);
        ASSERT_NE(source->blocks.empty_buckets(0), nullptr);
        const auto sizes = NativeShuffleMapSizes::create(*source, {0}, 0, 2);
        EXPECT_EQ(sizes.for_reducer(0), (std::vector<int64_t>{0}));
        EXPECT_EQ(sizes.for_reducer(1), (std::vector<int64_t>{all_empty ? 0 : 20}));
        if (all_empty) EXPECT_THROW(NativeShuffleMapSizes::create(*source, {0}, 0, 1), std::invalid_argument);
        auto conflicting = *source;
        auto dense = std::make_shared<ResultManifest>(*conflicting.blocks.producers[0]);
        dense->outputs.push_back(receipt.outputs[0]);
        conflicting.blocks.producers[0] = dense;
        EXPECT_THROW(NativeShuffleMapSizes::create(conflicting, {0}, 0, 2), std::invalid_argument);
        EXPECT_EQ(sizes.for_reducer(0), (std::vector<int64_t>{0}));
        EXPECT_TRUE(tracker.ready(0));
    }
}

TEST(NativeShuffleMapSizeBoundaries, NetworkCompactionChecksOmittedBucketsBeforeRegistration) {
    const auto plan = test::native_partitioned_scan({"/fixture/not-read.parquet"}, 2);
    ResultManifest receipt;
    receipt.identity = {"sparse-receipt", 0, 0, 0};
    for (uint32_t bucket = 0; bucket < 2; ++bucket) {
        OutputFile file;
        file.partition = bucket;
        file.path = std::filesystem::path("/objects") / (remote_task_key(receipt.identity) + output_suffix(0, bucket));
        receipt.outputs.push_back(std::move(file));
    }
    auto spec = plan_task_spec(plan, plan.stages[0], plan.stages[0].tasks[0], receipt.identity, "/fixture/output");
    spec.sparse_shuffle = true;
    auto selected = test::selected_output(receipt);
    const auto prepare = [&] { return OutputTracker::prepare_selected(spec, receipt, selected.worker, selected.sha256); };
    EXPECT_THROW(prepare(), std::invalid_argument);
    selected.sha256.assign(2, fingerprint_bytes("").sha256);
    const auto path = receipt.outputs[1].path;
    receipt.outputs[1].path = "/objects/other";
    EXPECT_THROW(prepare(), std::invalid_argument);
    receipt.outputs[1].path = path;
    selected.sha256.pop_back();
    EXPECT_THROW(prepare(), std::invalid_argument);
    selected.sha256.push_back(fingerprint_bytes("").sha256);
    receipt.outputs[1].partition = 0;
    EXPECT_THROW(prepare(), std::runtime_error);
    receipt.outputs[1].partition = 1;
    const auto compact = prepare();
    EXPECT_TRUE(compact.is_compact_empty(0, 0));
    EXPECT_TRUE(compact.is_compact_empty(0, 1));
    EXPECT_TRUE(compact.local.outputs.empty());
    EXPECT_TRUE(compact.sources.empty());
    EXPECT_TRUE(compact.sha256.empty());

    // A previously materialized fallback must survive even for a zero-byte bucket.
    selected.sources[0].fallback = {"127.0.0.1", 9002};
    selected.sources[0].fallback_key = "saved";
    const auto retained = OutputTracker::prepare_selected(spec, std::move(selected));
    EXPECT_FALSE(retained.is_compact_empty(0, 0));
    EXPECT_TRUE(retained.is_compact_empty(0, 1));
    ASSERT_EQ(retained.sources.size(), 1u);
    EXPECT_EQ(retained.sources.front().fallback_key, "saved");
    ASSERT_EQ(retained.local.outputs.size(), 1u);
    EXPECT_EQ(retained.local.outputs.front().partition, 0u);
}

TEST(NativeShuffleMapSizeBoundaries, CompactEmptyBitmapCrossesWordBoundariesAndValidatesCompleteLayout) {
    const std::set<uint32_t> empty_indices{0,63,64,65,127,129};
    const auto plan=test::native_partitioned_scan({"/fixture/not-read.parquet"},130);
    const auto definition=make_plan_snapshot(plan,"bitmap-boundary");
    OutputTracker tracker(definition,"bitmap-boundary",definition->sha256());
    ResultManifest receipt{{"bitmap-boundary",0,0,0},{}};
    for (uint32_t bucket=0;bucket<130;++bucket) {
        const bool empty=empty_indices.count(bucket);
        receipt.outputs.push_back({bucket,std::filesystem::path("/objects") /
            (remote_task_key(receipt.identity)+output_suffix(0,bucket)),empty?0u:1u,empty?0u:10u});
    }
    auto selected=test::selected_output(receipt);
    for (uint32_t bucket : empty_indices) selected.sha256[bucket]=fingerprint_bytes("").sha256;
    auto spec=plan_task_spec(plan,plan.stages[0],plan.stages[0].tasks[0],receipt.identity,"/fixture/output");
    spec.sparse_shuffle=true;
    auto compact=OutputTracker::prepare_selected(spec,std::move(selected));
    EXPECT_EQ(compact.local.outputs.size(),124u);
    ASSERT_TRUE(tracker.register_selected(std::move(compact))); ASSERT_NE(tracker.complete(0),nullptr);
    const auto source=tracker.materialization_snapshot(0); ASSERT_TRUE(source);
    const auto *empty=source->blocks.empty_buckets(0); ASSERT_NE(empty,nullptr);
    for (uint32_t bucket=0;bucket<130;++bucket)
        EXPECT_EQ(empty->contains(0,bucket),bool(empty_indices.count(bucket))) << bucket;
    EXPECT_FALSE(empty->contains(0,130)); EXPECT_FALSE(empty->contains(1,64));
    const auto sizes=NativeShuffleMapSizes::create(*source,{0},0,130);
    for (uint32_t bucket=0;bucket<130;++bucket)
        EXPECT_EQ(sizes.for_reducer(bucket),(std::vector<int64_t>{empty_indices.count(bucket)?0:10})) << bucket;
    ASSERT_EQ(source->blocks.producers.size(),1u);
    const auto &manifest=*source->blocks.producers[0];
    EXPECT_NO_THROW(empty->validate_layout(spec,manifest));
    EXPECT_THROW(empty->validate_layout(spec,receipt),std::invalid_argument); // dense record conflicts with empty bit
    auto incomplete=manifest; incomplete.outputs.pop_back();
    EXPECT_THROW(empty->validate_layout(spec,incomplete),std::invalid_argument);
    auto duplicate=manifest; duplicate.outputs.push_back(duplicate.outputs.front());
    EXPECT_THROW(empty->validate_layout(spec,duplicate),std::invalid_argument);
    auto wrong_buckets=spec; wrong_buckets.output_ports[0].buckets=129;
    EXPECT_THROW(empty->validate_layout(wrong_buckets,manifest),std::invalid_argument);
    EXPECT_TRUE(tracker.ready(0));
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
