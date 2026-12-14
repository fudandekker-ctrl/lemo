#include "gtest_runner.hpp"
#include "lemo/spark_task/native_rdd_core.hpp"
#include <limits>

namespace {
using lemo::NativeRangeRDDPartition;

TEST(NativePartitionContract, ZippedJoinRetainsActualParentsAndRequiresMatchingIndices) {
    auto left = std::make_shared<NativeRangeRDDPartition>(3);
    auto right = std::make_shared<NativeRangeRDDPartition>(3);
    std::weak_ptr<const lemo::rdd::Partition> retained = left;
    lemo::NativeJoinRDDPartition joined(3, left, right);
    EXPECT_EQ(joined.index(), 3);
    EXPECT_EQ(joined.left(), left); EXPECT_EQ(joined.right(), right);
    EXPECT_THROW((lemo::NativeJoinRDDPartition(-1, left, right)), std::invalid_argument);
    EXPECT_THROW((lemo::NativeJoinRDDPartition(3, {}, right)), std::invalid_argument);
    EXPECT_THROW((lemo::NativeJoinRDDPartition(3, left, {})), std::invalid_argument);
    auto other = std::make_shared<NativeRangeRDDPartition>(4);
    EXPECT_THROW((lemo::NativeJoinRDDPartition(3, other, right)), std::invalid_argument);
    EXPECT_THROW((lemo::NativeJoinRDDPartition(3, left, other)), std::invalid_argument);
    left.reset();
    EXPECT_FALSE(retained.expired());
    EXPECT_EQ(joined.left()->index(), 3);
}

TEST(NativePartitionContract, CoalescedGroupPreservesParentOrderWithoutRenumbering) {
    auto first = std::make_shared<NativeRangeRDDPartition>(7);
    auto second = std::make_shared<NativeRangeRDDPartition>(2);
    lemo::NativeCoalescedRDDPartition group(0, {first, second});
    EXPECT_EQ(group.index(), 0);
    EXPECT_EQ(group.parent_indices(), (std::vector<int32_t>{7, 2}));
    ASSERT_EQ(group.parent_partitions().size(), 2U);
    EXPECT_EQ(group.parent_partitions()[0], first);
    EXPECT_EQ(group.parent_partitions()[1], second);
    EXPECT_THROW((lemo::NativeCoalescedRDDPartition(-1, {first})), std::invalid_argument);
    EXPECT_THROW((lemo::NativeCoalescedRDDPartition(0, {first, {}})), std::invalid_argument);
    // An empty group is a legal representation for the empty-parent/single
    // partition case. Full RDD coverage remains validate_groups' authority.
    lemo::NativeCoalescedRDDPartition empty(0, {});
    EXPECT_TRUE(empty.parent_indices().empty());
    EXPECT_TRUE(empty.parent_partitions().empty());
}

TEST(NativePartitionContract, UnionSeparatesOutputBranchAndOriginalParentIndices) {
    auto parent = std::make_shared<NativeRangeRDDPartition>(2);
    lemo::NativeUnionRDDPartition mapped(9, 4, parent);
    EXPECT_EQ(mapped.index(), 9);
    EXPECT_EQ(mapped.parent_index(), 4U);
    EXPECT_EQ(mapped.parent_partition(), parent);
    EXPECT_EQ(mapped.parent_partition()->index(), 2);
    EXPECT_THROW((lemo::NativeUnionRDDPartition(-1, 4, parent)), std::invalid_argument);
    EXPECT_THROW((lemo::NativeUnionRDDPartition(9, 4, {})), std::invalid_argument);
}

TEST(NativePartitionContract, LocalCollectionSliceRetainsUnsignedRowDomainAndRejectsEmptySlice) {
    const auto offset = std::numeric_limits<uint64_t>::max() - 2;
    lemo::NativeLocalTableRDDPartition slice(1, offset, 2);
    EXPECT_EQ(slice.index(), 1);
    EXPECT_EQ(slice.offset(), offset);
    EXPECT_EQ(slice.count(), 2U);
    EXPECT_THROW((lemo::NativeLocalTableRDDPartition(-1, 0, 1)), std::invalid_argument);
    EXPECT_THROW((lemo::NativeLocalTableRDDPartition(0, 0, 0)), std::invalid_argument);
    // The partition descriptor retains its native row range; collection
    // ownership and range containment are checked by the actual parent RDD.
}
}
