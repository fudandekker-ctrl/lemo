#include "gtest_runner.hpp"
#include "../src/native_disk_cache_runtime.hpp"
#include "lemo/execution/query_execution_errors.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/master/disk_cache_generation.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "../../execution/tests/native_query_services_fixture.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/rdd/thread_context.hpp"

namespace {
using namespace lemo;
TEST(NativeCacheRuntimeContract, OwnerServiceAndUnknownLookupsDoNotCreateGenerations) {
    execution::PlanningHeapHost heap;
    heap.invoke([](execution::PlanningOwnerAccess &access) {
        auto first=make_native_disk_cache_runtime(access), second=make_native_disk_cache_runtime(access);
        EXPECT_EQ(first,second); EXPECT_TRUE(first->supports_disk_fill());
        EXPECT_FALSE(first->disk_generation({}));
        EXPECT_FALSE(first->retain_disk_generation({},1,1));
        EXPECT_FALSE(first->disk_cache_statistics({}));
        DiskCacheGeneration generation(1);
        EXPECT_FALSE(first->disk_fill_completed({},generation));
        EXPECT_NO_THROW(first->unpersist({},false));
        EXPECT_NO_THROW(first->unpersist({},true));
        EXPECT_FALSE(generation.retired());
    });
}
TEST(NativeCacheRuntimeContract, EncodingRequiresSingleReplicaDiskOnlyAndNativeRows) {
    execution::PlanningHeapHost heap;
    heap.invoke([](execution::PlanningOwnerAccess &access) {
        auto runtime=make_native_disk_cache_runtime(access);
        sql::internal::SQLConf conf;
        using Level=storage::StorageLevel;
        for (auto level : std::vector<Level::Ptr>{{},Level::memory_only(),Level::create(true,false,false,2)}) {
            try { (void)runtime->encode({}, {},level,conf,false); FAIL() << "unsupported storage admitted"; }
            catch (const execution::UnsupportedQueryExecutionPath &error) {
                EXPECT_STREQ(error.what(),"Unsupported QueryExecution path: native cache requires single-replica DISK_ONLY");
            }
        }
        for (bool columnar : {false,true}) {
            try { (void)runtime->encode({}, {},Level::disk_only(),conf,columnar); FAIL() << "non-native input admitted"; }
            catch (const execution::UnsupportedQueryExecutionPath &error) {
                EXPECT_STREQ(error.what(),"Unsupported QueryExecution path: DISK_ONLY caching requires native DuckDB rows");
            }
        }
    });
}
TEST(NativeCacheRuntimeContract, ActualRangeRddRegistersExactGenerationAndReplacesOnlyAfterRetirement) {
    execution::PlanningHeapHost heap;
    heap.invoke([](execution::PlanningOwnerAccess &access) {
        auto binding=util::ThreadContext::bind_root();
        auto context=NativeSparkContext::create_native_safe(
            +[]() -> util::CallSite { return {"native cache UT","Range registration without Task execution"}; });
        auto native=NativePlanningRuntime::create_native_safe();
        auto services=test::native_query::PlanningServices::create(native,context);
        auto attachment=NativePlanningServicesAttachment::from(catalyst::qualify_native(services));
        auto logical=test::native_query::make<catalyst::Range>(0,9,1,std::optional<int32_t>{3});
        auto leaf=test::native_query::make<execution::RangeExec>(logical,3);
        auto input=test::native_query::make<NativeRangePlanningRDD>(leaf,attachment);
        auto runtime=make_native_disk_cache_runtime(access);
        sql::internal::SQLConf conf;
        const auto level=storage::StorageLevel::disk_only();
        EXPECT_EQ(runtime->encode(input,leaf->output(),level,conf,false),input);
        const auto counters=execution::columnar::CacheStatisticsCounters::create(*context);
        EXPECT_EQ(runtime->persist(input,level,"cache-range",counters),input);
        auto original=runtime->disk_generation(input); ASSERT_TRUE(original);
        EXPECT_EQ(original->partition_count(),3u);
        EXPECT_EQ(runtime->disk_generation(input),original);
        EXPECT_EQ(runtime->retain_disk_generation(input,original->identity(),3),original);
        EXPECT_FALSE(runtime->retain_disk_generation(input,original->identity()+1,3));
        EXPECT_FALSE(runtime->retain_disk_generation(input,original->identity(),2));
        EXPECT_FALSE(runtime->disk_fill_completed(input,*original));
        EXPECT_FALSE(runtime->disk_cache_statistics(input));
        EXPECT_THROW(runtime->persist(input,level,"duplicate",counters),std::logic_error);
        original->retire();
        auto replacement=runtime->disk_generation(input); ASSERT_TRUE(replacement);
        EXPECT_NE(replacement->identity(),original->identity()); EXPECT_EQ(replacement->partition_count(),3u);
        EXPECT_TRUE(original->retired()); EXPECT_FALSE(replacement->retired());
        EXPECT_FALSE(runtime->retain_disk_generation(input,original->identity(),3));
        EXPECT_EQ(runtime->retain_disk_generation(input,replacement->identity(),3),replacement);
        runtime->unpersist(input,true);
        EXPECT_TRUE(replacement->retired()); EXPECT_FALSE(runtime->disk_generation(input));
        EXPECT_FALSE(runtime->retain_disk_generation(input,replacement->identity(),3));
        EXPECT_EQ(services->compilations,0); // no native compilation or Task compute
    });
    heap.collect(); heap.close();
}

TEST(NativeCacheRuntimeContract, DecodeWithoutNativeScanReportsUnsupportedPathBeforeGenerationMiss) {
    execution::PlanningHeapHost heap;
    heap.invoke([](execution::PlanningOwnerAccess &access) {
        auto runtime=make_native_disk_cache_runtime(access);
        sql::internal::SQLConf conf;
        for (bool columnar : {false,true}) {
            try { (void)runtime->decode({}, {}, {},conf,columnar,{}); FAIL() << "missing native scan admitted"; }
            catch (const execution::UnsupportedQueryExecutionPath &error) {
                EXPECT_STREQ(error.what(),"Unsupported QueryExecution path: native cache scan requires its native backend");
            }
        }
    });
}
} // namespace
int main(int argc,char **argv) {
    lemo::test::initialize_googletest(argc,argv);
    return RUN_ALL_TESTS();
}
