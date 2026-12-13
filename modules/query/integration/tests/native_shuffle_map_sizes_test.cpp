#include "gtest_runner.hpp"
#include "lemo/cli/native_shuffle_map_sizes.hpp"
#include <iostream>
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

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
