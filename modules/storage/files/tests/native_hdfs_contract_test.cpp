#include "storage_fixture.hpp"
#define LEMO_WITH_HDFSPP 1
#include "../src/hdfs_native_backend.cpp"
#undef LEMO_WITH_HDFSPP
namespace {
using namespace lemo;
using namespace lemo::storage_test;
class NativeHdfsContract : public testing::Test {
protected:
    void SetUp() override {hdfs::fixture=std::make_shared<hdfs::FixtureState>();}
    void TearDown() override {EXPECT_TRUE(hdfs::fixture->pending.empty());
        EXPECT_TRUE(hdfs::fixture->pending_connect.empty());
        EXPECT_TRUE(hdfs::fixture->pending_open.empty());
        EXPECT_TRUE(hdfs::fixture->pending_blocks.empty());hdfs::fixture.reset();}
};
TEST_F(NativeHdfsContract, CatalogListingReturnsOnlyDirectoriesAndRejectsPartialResults) {
    auto reader = native_hdfs_backend("127.0.0.1:8020", "warehouse", "user", HdfsNativeScope::Warehouse);
    hdfs::StatInfo directory, file;
    directory.file_type = hdfs::StatInfo::IS_DIR;
    directory.path = "orders";
    file.path = "notes";
    hdfs::fixture->listing = {directory, file};
    const auto uri = "hdfs://warehouse/sales";
    EXPECT_EQ(reader->directories(uri), std::vector<std::string>{"orders"});
    EXPECT_EQ(hdfs::fixture->path, "/sales");
    hdfs::fixture->listing_status = 2;
    EXPECT_THROW(reader->directories(uri), HdfsObjectNotFound);
    hdfs::fixture->listing_status = 5;
    EXPECT_THROW(reader->directories(uri), std::runtime_error);
    EXPECT_THROW(reader->directories("hdfs://other/sales"), std::invalid_argument);
}
struct ScopeCase {const char *name;HdfsNativeScope scope;unsigned expected_opens;};
class NativeHdfsScope : public NativeHdfsContract,public testing::WithParamInterface<ScopeCase> {};
TEST_P(NativeHdfsScope, ExactReadsHandlePartialSdkCompletionsAndRespectHandleScope) {
    auto reader=native_hdfs_backend("127.0.0.1:8020","warehouse","user",GetParam().scope);hdfs::fixture->max_chunk=1;
    char buffer[3];reader->read_range("hdfs://warehouse/path",0,buffer,3);
    EXPECT_EQ(std::string(buffer,3),"abc");
    reader->read_range("hdfs://warehouse/path",0,buffer,3);
    EXPECT_EQ(std::string(buffer,3),"abc");
    EXPECT_EQ(hdfs::fixture->opened,GetParam().expected_opens);
    EXPECT_EQ(hdfs::fixture->connected,1u);
    EXPECT_EQ(reader->stats().range_bytes,6u);
    EXPECT_EQ(reader->stats().range_requests,2u);
    EXPECT_EQ(hdfs::fixture->path,"/path");
    if(GetParam().scope==HdfsNativeScope::Warehouse)EXPECT_EQ(hdfs::fixture->retries,hdfs::Options::kNoRetry);
    reader.reset();
    EXPECT_EQ(hdfs::fixture->opened,hdfs::fixture->freed);
}
INSTANTIATE_TEST_SUITE_P(HandleScopes,NativeHdfsScope,testing::Values(
    ScopeCase{"TaskScan",HdfsNativeScope::Scan,1},ScopeCase{"Warehouse",HdfsNativeScope::Warehouse,2}),
    [](const testing::TestParamInfo<ScopeCase> &value){return value.param.name;});
struct EndpointCase {const char *name,*endpoint;};
class NativeHdfsEndpoint : public NativeHdfsContract,public testing::WithParamInterface<EndpointCase> {};
TEST_P(NativeHdfsEndpoint, EndpointValidationPrecedesClientCreation) {
    EXPECT_THROW(native_hdfs_backend(GetParam().endpoint,"warehouse","user"),std::invalid_argument);
    EXPECT_EQ(hdfs::fixture->connected,0u);
}
INSTANTIATE_TEST_SUITE_P(NumericEndpoints,NativeHdfsEndpoint,testing::Values(
    EndpointCase{"Hostname","localhost:8020"},EndpointCase{"PortZero","127.0.0.1:0"},EndpointCase{"PortOverflow","127.0.0.1:65536"},EndpointCase{"MissingPort","127.0.0.1"}),
    [](const testing::TestParamInfo<EndpointCase> &value){return value.param.name;});
TEST_F(NativeHdfsContract, ZeroProgressSdkReadFailsAndDoesNotCountBytes) {
    auto reader=native_hdfs_backend("127.0.0.1:8020","warehouse","user");hdfs::fixture->short_read=true;char bytes[3];
    EXPECT_THROW(reader->read_range("hdfs://warehouse/path",0,bytes,3),std::runtime_error);
    EXPECT_EQ(reader->stats().failed_requests,1u);
    EXPECT_EQ(reader->stats().range_bytes,0u);
    hdfs::fixture->short_read=false;reader->read_range("hdfs://warehouse/path",0,bytes,3);
    EXPECT_EQ(std::string(bytes,3),"abc");
}
TEST_F(NativeHdfsContract, WarehouseAbsenceIsDistinctFromGenericScanFailure) {
    hdfs::fixture->stat_missing=true;auto reader=native_hdfs_backend("127.0.0.1:8020","warehouse","user",HdfsNativeScope::Warehouse);
    EXPECT_THROW(reader->stat("hdfs://warehouse/path"),HdfsObjectNotFound);
    EXPECT_EQ(reader->stats().failed_requests,1u);
}
TEST_F(NativeHdfsContract, DeleteFalseNeedsIndependentConfirmationOfAbsence) {
    auto reader=native_hdfs_backend("127.0.0.1:8020","warehouse","user",HdfsNativeScope::Warehouse);hdfs::fixture->delete_missing=true;
    EXPECT_THROW(reader->remove("hdfs://warehouse/path"),std::runtime_error);
    hdfs::fixture->stat_missing=true;
    EXPECT_NO_THROW(reader->remove("hdfs://warehouse/path"));
    EXPECT_FALSE(hdfs::fixture->recursive);
}
TEST_F(NativeHdfsContract, ClosedUsesBlockConstructionFact) {
    auto reader=native_hdfs_backend("127.0.0.1:8020","warehouse","user");
    EXPECT_TRUE(reader->closed("hdfs://warehouse/path"));hdfs::fixture->construction=true;
    EXPECT_FALSE(reader->closed("hdfs://warehouse/path"));
}
TEST_F(NativeHdfsContract, CancellationDrainsPendingSdkReadBeforeCallerBufferReturns) {
    auto reader=native_hdfs_backend("127.0.0.1:8020","warehouse","user");hdfs::fixture->hold_read=true;char bytes[3];
    auto future=std::async(std::launch::async,[&] {
        try {reader->read_range("hdfs://warehouse/path",0,bytes,3);}catch(const Cancelled &){return true;}return false;
    });
    {
        std::unique_lock<std::mutex> lock(hdfs::fixture->mutex);
        EXPECT_TRUE(hdfs::fixture->entered.wait_for(lock,std::chrono::seconds(2),[]{return !hdfs::fixture->pending.empty();}));
    }
    reader->request_stop();
    EXPECT_EQ(future.wait_for(std::chrono::seconds(2)),std::future_status::ready);
    EXPECT_TRUE(future.get());
    EXPECT_TRUE(hdfs::fixture->pending.empty());
    EXPECT_EQ(hdfs::fixture->cancel_files,1u);
    EXPECT_THROW(reader->stat("hdfs://warehouse/path"),Cancelled);
}
TEST_F(NativeHdfsContract, ScanBoundsOutstandingReadsReleasesFailedSlotAndStopsWaiters) {
    auto reader = native_hdfs_backend("127.0.0.1:8020", "warehouse", "user");
    const auto uri = "hdfs://warehouse/path";
    char first;
    reader->read_range(uri, 0, &first, 1); // Open once before sharing the handle.
    auto &fixture = *hdfs::fixture;
    fixture.hold_read = true;
    std::vector<std::future<bool>> callers;
    callers.reserve(6);
    // If a later launch fails, cancel held SDK callbacks before joining.
    struct StopBeforeJoin {
        HdfsNativeBackend &reader;
        ~StopBeforeJoin() { reader.request_stop(); }
    } stop{*reader};
    for (int i = 0; i < 6; ++i) {
        callers.push_back(std::async(std::launch::async, [&] {
            char byte;
            try { reader->read_range(uri, 0, &byte, 1); }
            catch (const Cancelled &) { return true; }
            catch (const std::runtime_error &) { return false; }
            ADD_FAILURE() << "held read returned without an SDK completion";
            return false;
        }));
    }
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (reader->stats().range_requests < 7 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    EXPECT_EQ(reader->stats().range_requests, 7u);
    {
        std::unique_lock<std::mutex> lock(fixture.mutex);
        const auto saturated = [&] { return fixture.pending.size() >= 4; };
        if (fixture.entered.wait_until(lock, deadline, saturated)) {
            EXPECT_EQ(fixture.pending.size(), 4u);
            auto fail = std::move(fixture.pending.back());
            fixture.pending.pop_back();
            lock.unlock();
            fail();
            lock.lock();
            EXPECT_TRUE(fixture.entered.wait_until(lock, deadline, saturated));
            EXPECT_EQ(fixture.pending.size(), 4u);
        } else {
            ADD_FAILURE() << "concurrent scan reads did not reach the limit";
        }
    }
    reader->request_stop();
    unsigned cancelled = 0;
    const auto drained = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    for (auto &caller : callers) {
        ASSERT_EQ(caller.wait_until(drained), std::future_status::ready);
        cancelled += caller.get();
    }
    EXPECT_EQ(cancelled, 5u);
    EXPECT_EQ(fixture.reads, 6u); // Warmup, four initial reads and one replacement.
    EXPECT_EQ(reader->stats().range_bytes, 1u);
    EXPECT_EQ(reader->stats().failed_requests, 6u);
}
TEST_F(NativeHdfsContract, StatReturnsFixedIdentityAndRejectsDirectories) {
    auto reader=native_hdfs_backend("127.0.0.1:8020","warehouse","user");
    const auto info=reader->stat("hdfs://warehouse/path");
    EXPECT_EQ(info.bytes,3u);
    EXPECT_EQ(info.modified,7u);
    EXPECT_EQ(info.file_id,"9");
    hdfs::fixture->info.file_type=hdfs::StatInfo::IS_DIR;
    EXPECT_THROW(reader->stat("hdfs://warehouse/path"),std::runtime_error);
    EXPECT_EQ(reader->stats().status_requests,2u);
    EXPECT_EQ(reader->stats().failed_requests,1u);
}
struct OperationCase {const char *name;int operation;};
class NativeHdfsOperation : public NativeHdfsContract,public testing::WithParamInterface<OperationCase> {};
TEST_P(NativeHdfsOperation, FailedSdkOperationRemainsRetryableWithoutLeakingHandle) {
    auto reader=native_hdfs_backend("127.0.0.1:8020","warehouse","user");char bytes[3];
    hdfs::fixture->fail_connect=GetParam().operation==0;hdfs::fixture->fail_open=GetParam().operation==1;hdfs::fixture->fail_blocks=GetParam().operation==2;
    if(GetParam().operation==2) EXPECT_THROW(reader->closed("hdfs://warehouse/path"),std::runtime_error);
    else EXPECT_THROW(reader->read_range("hdfs://warehouse/path",0,bytes,3),std::runtime_error);
    hdfs::fixture->fail_connect=false;hdfs::fixture->fail_open=false;hdfs::fixture->fail_blocks=false;
    reader->read_range("hdfs://warehouse/path",0,bytes,3);EXPECT_EQ(std::string(bytes,3),"abc");
    EXPECT_TRUE(reader->closed("hdfs://warehouse/path"));reader.reset();EXPECT_EQ(hdfs::fixture->freed,1u);
}
TEST_P(NativeHdfsOperation, StopKeepsCallerStateAliveUntilDelayedCompletionIsDrained) {
    auto reader=native_hdfs_backend("127.0.0.1:8020","warehouse","user");char bytes[3];
    hdfs::fixture->hold_connect=GetParam().operation==0;hdfs::fixture->hold_open=GetParam().operation==1;hdfs::fixture->hold_blocks=GetParam().operation==2;
    auto future=std::async(std::launch::async,[&] {
        try {
            if(GetParam().operation==2)reader->closed("hdfs://warehouse/path");else reader->read_range("hdfs://warehouse/path",0,bytes,3);
        }catch(const Cancelled &){return true;}return false;
    });
    {
        std::unique_lock<std::mutex> lock(hdfs::fixture->mutex);
        EXPECT_TRUE(hdfs::fixture->entered.wait_for(lock,std::chrono::seconds(2),[]{return !hdfs::fixture->pending_connect.empty() || !hdfs::fixture->pending_open.empty() || !hdfs::fixture->pending_blocks.empty();}));
    }
    reader->request_stop();
    // The SDK only promises cancellation of Connect here. Open/locations may
    // complete later; the adapter must still drain their captured stack state.
    if(GetParam().operation!=0) {
        EXPECT_EQ(future.wait_for(std::chrono::milliseconds(0)),std::future_status::timeout);
        std::vector<std::function<void()>> pending;
        {std::lock_guard<std::mutex> lock(hdfs::fixture->mutex);
            if(GetParam().operation==1)pending.swap(hdfs::fixture->pending_open);else pending.swap(hdfs::fixture->pending_blocks);}
        for(auto &callback:pending)callback();
    }
    EXPECT_EQ(future.wait_for(std::chrono::seconds(2)),std::future_status::ready);EXPECT_TRUE(future.get());
    EXPECT_EQ(hdfs::fixture->reads,0u);reader.reset();
    EXPECT_EQ(hdfs::fixture->freed,GetParam().operation==1?1u:0u);
}
INSTANTIATE_TEST_SUITE_P(SdkOperations,NativeHdfsOperation,testing::Values(
    OperationCase{"Connect",0},OperationCase{"Open",1},OperationCase{"BlockLocations",2}),
    [](const testing::TestParamInfo<OperationCase> &value){return value.param.name;});
}
int main(int argc,char **argv) {lemo::test::initialize_googletest(argc,argv);return RUN_ALL_TESTS();}
