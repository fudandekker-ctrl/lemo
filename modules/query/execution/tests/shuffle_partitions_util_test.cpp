#include "gtest_runner.hpp"
// Static fixture oracle: Spark 4.0.1 ShufflePartitionsUtilSuite.scala,
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Not a distributed execution test.
#include "lemo/execution/adaptive/shuffle_partitions_util.hpp"
#include <iostream>
using namespace lemo::execution;
using lemo::execution::adaptive::ShufflePartitionsUtil;
using Stats = ShufflePartitionsUtil::Statistics;
auto stats(std::vector<uint64_t> bytes) { return std::make_shared<const lemo::MapOutputStatistics>(0, std::move(bytes)); }
auto range(int32_t start, int32_t end, int64_t size) { return std::make_shared<const CoalescedPartitionSpec>(start, end, size); }
auto partial(int32_t reducer, int32_t start, int32_t end, int64_t size) { return std::make_shared<const PartialReducerPartitionSpec>(reducer, start, end, size); }
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
void same(const std::vector<PartitionSpecs> &actual, const std::vector<PartitionSpecs> &expected) {
    check(actual.size() == expected.size(), "source expected shuffle count");
    for (size_t i = 0; i < expected.size(); ++i) {
        check(actual[i].size() == expected[i].size(), "source expected spec count");
        for (size_t j = 0; j < expected[i].size(); ++j)
            check(same_partition_spec(*actual[i][j], *expected[i][j]), "source expected ranges, sizes and skew splits");
    }
}
auto coalesce(const Stats &values, int64_t target = 100, int32_t minimum = 1, int64_t min_size = 0) {
    return ShufflePartitionsUtil::coalesce_partitions(values, std::vector<std::optional<PartitionSpecs>>(values.size()), target, minimum, min_size);
}

static int run_contract() {
    try {
        same(coalesce({stats({10,0,20,0,0})}), {{range(0,5,30)}});
        same(coalesce({stats({10,0,90,20,0})}), {{range(0,3,100), range(3,5,20)}});
        check(coalesce({stats({100,110,100,110,110})}).empty(), "unchanged layout returns no rewrite");
        same(coalesce({stats({30,30,0,40,110})}), {{range(0,4,100), range(4,5,110)}});
        same(coalesce({stats({0,0,0,0,0})}), {{range(0,5,0)}});
        same(coalesce({nullptr, nullptr}), {{range(0,0,0)}, {range(0,0,0)}});
        same(coalesce({stats({10,0,20}), nullptr}), {{range(0,3,30)}, {range(0,3,0)}});
        check(coalesce({stats({1,2}), stats({1,2,3})}).empty(), "different pre-shuffle reducer counts keep input layouts");
        check(coalesce({stats({})}).empty(), "defined zero-length stats differ from None stats");
        // Two-shuffle common boundaries with zero-size ranges skipped (source suite).
        same(coalesce({stats({200,0,0,0,0}), stats({100,0,300,0,0})},100,2),
            {{range(0,1,200),range(2,3,0)}, {range(0,1,100),range(2,3,300)}});
        // The source force-merges a tiny middle partition with the smaller neighbor.
        same(coalesce({stats({100,5,110})},100,1,10), {{range(0,2,105),range(2,3,110)}});
        same(coalesce({stats({110,5,100})},100,1,10), {{range(0,1,110),range(1,3,105)}});
        same(coalesce({stats({110,2})},100,1,10), {{range(0,2,112)}});
        check(coalesce({stats({20,20,20,20})},100,4).empty(), "min task parallelism lowers target to the original partition size");
        // Preserve two skew sections verbatim and coalesce the intervening regions.
        const Stats values{stats({10,5,300,10,8,10,10,20}), stats({10,10,10,8,10,200,7,20})};
        PartitionSpecs a{range(0,1,10),range(1,2,5),partial(2,0,1,100),partial(2,1,2,100),partial(2,2,3,100),
            range(3,4,10),range(4,5,8),range(5,6,10),range(5,6,10),range(6,7,10),range(7,8,20)};
        PartitionSpecs b{range(0,1,10),range(1,2,10),range(2,3,10),range(2,3,10),range(2,3,10),
            range(3,4,8),range(4,5,10),partial(5,0,1,100),partial(5,1,2,100),range(6,7,7),range(7,8,20)};
        same(ShufflePartitionsUtil::coalesce_partitions(values,{a,b},100,1,0),
            {{range(0,2,15),partial(2,0,1,100),partial(2,1,2,100),partial(2,2,3,100),range(3,5,18),range(5,6,10),range(5,6,10),range(6,8,30)},
             {range(0,2,20),range(2,3,10),range(2,3,10),range(2,3,10),range(3,5,18),partial(5,0,1,100),partial(5,1,2,100),range(6,8,27)}});
        check(ShufflePartitionsUtil::coalesce_partitions(values,{a,std::nullopt},100,1,0).empty(), "mixed defined specs keep input");
        check(ShufflePartitionsUtil::coalesce_partitions({values[0],nullptr},{a,b},100,1,0).empty(), "skew input requires every map statistic");
        auto unexpected = a; unexpected[0] = std::make_shared<const PartialMapperPartitionSpec>(0,0,1);
        check(ShufflePartitionsUtil::coalesce_partitions(values,{unexpected,b},100,1,0).empty(), "unexpected skew partition types keep input");
        check(ShufflePartitionsUtil::coalesce_partitions(values,{a,PartitionSpecs{range(0,1,10)}},100,1,0).empty(), "different skew indices keep input");
        const std::vector<std::pair<std::vector<int64_t>,std::vector<int32_t>>> split_cases{
            {{15,90,15,15,15,90,15},{0,2,5}}, {{30,15,90,10,90,15,30},{0,2,4,5}},
            {{15,1000,15,1000},{0,3}}, {{35,75,90,20,35,25,35},{0,2,3}}};
        for (const auto &test : split_cases)
            check(ShufflePartitionsUtil::split_size_list_by_target_size(test.first,100,0.2) == test.second,
                "fixed upstream splitSizeListByTargetSize small/merged partition cases");
        const std::vector<std::pair<std::vector<int64_t>,std::vector<int32_t>>> factor_cases{
            {{50,50,40,5},{0}}, {{40,5,50,45},{0}}, {{50,50,10,40,5},{0,2}}, {{10,40,5,50,50},{0,3}}};
        for (const auto &test : factor_cases)
            check(ShufflePartitionsUtil::split_size_list_by_target_size(test.first,100,0.5) == test.second,
                "fixed upstream factor=0.5 cases");
        check(ShufflePartitionsUtil::split_size_list_by_target_size({},100,0.2) == std::vector<int32_t>{0},
            "source empty list keeps the initial start index");
        std::vector<int64_t> map_sizes{10,20}; int reads = 0;
        auto provider = [&](int32_t shuffle, int32_t reducer) {
            check(shuffle == 10 && reducer == 0, "utility preserves the actual requested shuffle/reducer IDs");
            ++reads; return map_sizes;
        };
        auto split = ShufflePartitionsUtil::create_skew_partition_specs(10,0,2,provider);
        check(bool(split), "SPARK-36228 complete map statuses can split");
        same({*split},{{partial(0,0,1,10),partial(0,1,2,20)}});
        map_sizes[0] = -1;
        check(!ShufflePartitionsUtil::create_skew_partition_specs(10,0,2,provider) && reads == 2,
            "SPARK-36228 missing map output returns None and is not treated as zero");
        map_sizes = {88,97,97};
        check(!ShufflePartitionsUtil::create_skew_partition_specs(10,0,200,provider,0.5), "factor 0.5 forces merge and cannot split");
        auto factor_split = ShufflePartitionsUtil::create_skew_partition_specs(10,0,200,provider,0.2);
        check(bool(factor_split), "factor 0.2 allows source split");
        same({*factor_split},{{partial(0,0,2,185),partial(0,2,3,97)}});
        map_sizes.clear();
        check(!ShufflePartitionsUtil::create_skew_partition_specs(10,0,100,provider), "zero-map list cannot split");
        bool rejected = false;
        try { ShufflePartitionsUtil::coalesce_partitions(values,{},100,1,0); }
        catch (const std::logic_error &) { rejected = true; }
        check(rejected, "source statistics/spec arity assertion retained");
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(SparkShufflePartitionsUtil, SplitMergesOnlyBelowTheSmallOrCombinedLimit) {
    const auto starts = [](int64_t left, int64_t right) {
        return ShufflePartitionsUtil::split_size_list_by_target_size(
            {left, right}, 100, ShufflePartitionsUtil::small_partition_factor);
    };
    const std::vector<int32_t> separate{0, 1}, merged{0};
    EXPECT_EQ(starts(100, 20), separate);
    EXPECT_EQ(starts(101, 20), separate);
    EXPECT_EQ(starts(99, 20), merged);
    EXPECT_EQ(starts(101, 19), merged);
    EXPECT_EQ(starts(19, 101), merged);
}

TEST(SparkShufflePartitionsUtil, PartitionCoalescingAndPartialReducerSpecs) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
