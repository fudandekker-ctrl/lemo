#include "gtest_runner.hpp"
#include "lemo/common/partition_rows.hpp"
#include <algorithm>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <vector>

using namespace lemo;
namespace {
void require(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action) {
    bool failed = false;
    try { action(); } catch (const std::exception &) { failed = true; }
    require(failed, "invalid partition operation accepted");
}
}

static int run_contract() {
    try {
        rejects([] { PartitionRowSplitter invalid(0, 10); });
        rejects([] { PartitionRowSplitter invalid(3, 0); });
        for (uint32_t partitions : {1u, 3u, 7u, 257u}) {
            PartitionRowSplitter splitter(partitions, 2048);
            rejects([&] { splitter.selection(0); });
            for (uint32_t count : {2048u, 1u, 0u, 113u, 2048u}) {
                std::vector<uint64_t> hashes(count);
                std::vector<int64_t> ids(count);
                for (uint32_t i = 0; i < count; ++i) {
                    hashes[i] = i % 11 ? UINT64_MAX - i * 123456789ULL : 0;
                    ids[i] = static_cast<int64_t>(hashes[i] % partitions);
                }
                for (bool prepartitioned : {false, true}) {
                    if (prepartitioned) splitter.split_partitions(ids.data(), count);
                    else splitter.split_hashes(hashes.data(), count);
                    uint32_t active_rows=0;
                    for(auto partition:splitter.active_partitions()) {
                        const auto selected=splitter.selection(partition);
                        require(selected.count>0 && selected.count<=count,"active bucket dimensions are invalid");active_rows+=selected.count;
                    }
                    require(active_rows==count,"active bucket coverage differs");
                    std::vector<bool> seen(count, false);
                    uint32_t total = 0;
                    for (uint32_t partition = 0; partition < partitions; ++partition) {
                        const auto selected = splitter.selection(partition);
                        require(selected.count<=count && (!selected.count || selected.rows), "invalid selection dimensions");
                        for (uint32_t i = 0; i < selected.count; ++i) {
                            const auto row = selected.rows[i];
                            require(row < count && !seen[row], "partition split duplicated or invented a row");
                            require(ids[row] == partition, "partition split changed unsigned hash routing");
                            require(!i || selected.rows[i-1] < row, "partition split reordered rows within a bucket");
                            seen[row] = true; ++total;
                        }
                    }
                    require(total == count && std::all_of(seen.begin(), seen.end(), [](bool value) { return value; }),
                        "partition split omitted rows");
                    rejects([&] { splitter.selection(partitions); });
                }
            }
            rejects([&] { splitter.split_hashes(nullptr, 1); });
            rejects([&] { splitter.selection(0); });
            const uint64_t hash = 1;
            rejects([&] { splitter.split_hashes(&hash, 2049); });
            const int64_t negative[] = {0, -1};
            rejects([&] { splitter.split_partitions(negative, 2); });
            rejects([&] { splitter.selection(0); });
            const int64_t outside = partitions;
            rejects([&] { splitter.split_partitions(&outside, 1); });
            splitter.split_hashes(nullptr, 0);
            for (uint32_t partition = 0; partition < partitions; ++partition)
                require(splitter.selection(partition).count == 0, "empty batch reused failed selection");
        }
        PartitionRowSplitter known(3, 8);
        const int64_t ids[] = {2, 0, 2, 1, 0, 2};
        known.split_partitions(ids, 6);
        const std::vector<std::vector<uint32_t>> expected{{1,4}, {3}, {0,2,5}};
        for (uint32_t i=0;i<3;++i) {
            const auto selection = known.selection(i);
            require(selection.count==expected[i].size() && selection.rows,"known bucket dimensions");
            require(std::vector<uint32_t>(selection.rows,selection.rows+selection.count) == expected[i], "known bucket coverage");
        }
        const int64_t dictionary[]={2,99,0};const uint32_t selected[]={2,0,2};
        known.split_partitions(dictionary,3,selected);
        auto zero=known.selection(0),two=known.selection(2);
        require(zero.count==2 && zero.rows && zero.rows[0]==0 && zero.rows[1]==2 && two.count==1 && two.rows && two.rows[0]==1,
            "selected bucket batch copied, reordered or validated unselected values");
        std::cout << "PASS engine-neutral partition row coverage, stable order, empty/skew and failed-batch isolation\n";
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(PartitionRows, PartitionRowRoutingAndStableOffsets) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
