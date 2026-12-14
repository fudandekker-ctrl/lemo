#include "gtest_runner.hpp"
#include "lemo/master/disk_cache_generation.hpp"
#include <limits>

namespace {
using lemo::DiskCacheGeneration;
TEST(DiskCacheGenerationContract, AdmissionBoundsDoNotTurnEmptyDomainIntoReadyCache) {
    for (uint32_t count : {0u,1u,4096u}) {
        DiskCacheGeneration generation(count);
        EXPECT_EQ(generation.partition_count(),count);
        EXPECT_NE(generation.identity(),0u); EXPECT_FALSE(generation.retired());
        EXPECT_FALSE(generation.statistics()); EXPECT_FALSE(generation.storage_schema());
        EXPECT_FALSE(generation.sealed_storage_schema());
        // Before publication no partition is readable, including out-of-domain
        // indices. Bounds are only consulted for a Ready generation.
        EXPECT_FALSE(generation.partition(0));
        EXPECT_FALSE(generation.partition(std::numeric_limits<uint32_t>::max()));
    }
    EXPECT_THROW(DiskCacheGeneration(4097),std::invalid_argument);
    EXPECT_THROW((void)DiskCacheGeneration(std::numeric_limits<uint32_t>::max()),std::invalid_argument);
}
TEST(DiskCacheGenerationContract, UnfilledRetirementAndReleaseAreStableWithoutRemoteObligations) {
    DiskCacheGeneration generation(2);
    const auto identity=generation.identity();
    generation.retire(); generation.retire();
    EXPECT_TRUE(generation.retired()); EXPECT_EQ(generation.identity(),identity);
    EXPECT_EQ(generation.partition_count(),2u);
    EXPECT_FALSE(generation.partition(0)); EXPECT_FALSE(generation.partition(1));
    EXPECT_FALSE(generation.statistics()); EXPECT_FALSE(generation.storage_schema());
    EXPECT_FALSE(generation.sealed_storage_schema());
    EXPECT_TRUE(generation.release()); EXPECT_TRUE(generation.release());
    EXPECT_TRUE(generation.retired()); EXPECT_EQ(generation.identity(),identity);
}
TEST(DiskCacheGenerationContract, EqualPartitionDomainsHaveIndependentIdentityAndRetirement) {
    DiskCacheGeneration first(1),second(1),empty(0);
    EXPECT_NE(first.identity(),second.identity());
    EXPECT_NE(first.identity(),empty.identity()); EXPECT_NE(second.identity(),empty.identity());
    EXPECT_TRUE(first.release());
    EXPECT_TRUE(first.retired()); EXPECT_FALSE(second.retired()); EXPECT_FALSE(empty.retired());
    EXPECT_FALSE(second.statistics()); EXPECT_FALSE(empty.statistics());
    EXPECT_TRUE(second.release()); EXPECT_FALSE(empty.retired());
    EXPECT_TRUE(empty.release()); EXPECT_TRUE(empty.retired());
}
} // namespace
int main(int argc,char **argv) {
    lemo::test::initialize_googletest(argc,argv);
    return RUN_ALL_TESTS();
}
