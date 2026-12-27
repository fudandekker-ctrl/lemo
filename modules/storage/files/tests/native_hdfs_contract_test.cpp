#include "storage_fixture.hpp"
#define LEMO_WITH_HDFSPP 1
#include "../src/hdfs_native_backend.cpp"
#undef LEMO_WITH_HDFSPP
#include "../src/hdfs_filesystem.cpp"
#include "lemo/executor/result_stream.hpp"
#include <array>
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
class NativeResultCursors : public Directory {
    void TearDown() override {
        hdfs::fixture.reset();
        Directory::TearDown();
    }
};
TEST_F(NativeResultCursors, DirectReadReusesOnlyFetchedFooterAndChecksIdentity) {
    environment_.set("LEMO_STORAGE_HDFS_READ_BACKEND", "libhdfspp");
    environment_.set("LEMO_STORAGE_HDFS_RPC_ENDPOINT", "127.0.0.1:8020");
    environment_.set("LEMO_STORAGE_HDFS_AUTHORITY", "warehouse");
    const std::string uri = "hdfs://warehouse/result.parquet";
    hdfs::fixture = std::make_shared<hdfs::FixtureState>();
    hdfs::fixture->bytes = "abcdefghij";
    hdfs::fixture->info.length = 10;
    DuckDBExecutor executor((root_ / "spill").string());
    HdfsReadSession session;
    session.configure(executor);
    EXPECT_THROW(session.direct_result_location(uri, 9), std::runtime_error);
    const auto path = session.direct_result_location(uri, 10);
    auto &fs = executor.register_file_system("lemo-hdfs-scan", std::make_unique<lemo::HdfsFileSystem>());
    auto file = fs.OpenFile(path, duckdb::FileFlags::FILE_FLAGS_READ, nullptr);
    EXPECT_EQ(session.stats().range_bytes, 0u);
    char out[4]{};
    file->Read(out, 4, 6);
    EXPECT_EQ(std::string(out, 4), "ghij");
    EXPECT_EQ(session.stats().range_bytes, 4u);
    file->Read(out, 4, 4);
    EXPECT_EQ(std::string(out, 4), "efgh");
    EXPECT_EQ(session.stats().range_bytes, 6u);
    auto second = fs.OpenFile(path, duckdb::FileFlags::FILE_FLAGS_READ, nullptr);
    second->Read(out, 4, 6);
    EXPECT_EQ(std::string(out, 4), "ghij");
    EXPECT_EQ(session.stats().range_requests, 2u);
    hdfs::fixture->short_read = true;
    EXPECT_THROW(file->Read(out, 4, 0), std::runtime_error);
    hdfs::fixture->short_read = false;
    ++hdfs::fixture->info.fileid;
    EXPECT_THROW(second->Read(out, 4, 6), std::runtime_error);
    session.request_stop();
    EXPECT_THROW(file->Read(out, 4, 6), Cancelled);
    EXPECT_EQ(ResultTail::retained.load(), 0u);
}
TEST_F(NativeResultCursors, DirectSmallParquetReadsOnceWithoutDigestPass) {
    environment_.set("LEMO_STORAGE_HDFS_READ_BACKEND", "libhdfspp");
    environment_.set("LEMO_STORAGE_HDFS_RPC_ENDPOINT", "127.0.0.1:8020");
    environment_.set("LEMO_STORAGE_HDFS_AUTHORITY", "warehouse");
    auto db = std::make_shared<DuckDBInstance>((root_ / "spill").string(), ExecutorResources{});
    DuckDBExecutor executor(db);
    executor.query("SET enable_external_file_cache=false");
    const auto file = root_ / "tiny.parquet";
    executor.query("COPY (SELECT i FROM range(500) t(i)) TO " + sql_string(file.string()) +
                   " (FORMAT PARQUET, COMPRESSION 'uncompressed')");
    hdfs::fixture = std::make_shared<hdfs::FixtureState>();
    hdfs::fixture->bytes = read(file);
    const auto size = hdfs::fixture->bytes.size();
    ASSERT_LT(size, 16384u);
    hdfs::fixture->info.length = size;
    HdfsReadSession session;
    session.configure(executor);
    const auto path = session.direct_result_location("hdfs://warehouse/tiny.parquet", size);
    EXPECT_EQ(session.stats().range_requests, 0u);
    {
        ParquetResultStream stream(db, path, LogicalSchema{{1, "i", {}, false}});
        for (int i = 0; i < 500; ++i) {
            const auto row = stream.next();
            ASSERT_TRUE(row);
            ASSERT_EQ(row->size(), 1u);
            EXPECT_EQ((*row)[0], std::to_string(i));
        }
        EXPECT_FALSE(stream.next());
    }
    EXPECT_EQ(session.stats().range_requests, 1u);
    EXPECT_EQ(session.stats().range_bytes, size);
    RecordProperty("direct_small_bytes", std::to_string(size));
    session.request_stop();
    EXPECT_EQ(ResultTail::retained.load(), 0u);
}
TEST_F(NativeResultCursors, ConcurrentReadersFallBackAndReclaimVerifiedBytes) {
    environment_.set("LEMO_STORAGE_HDFS_READ_BACKEND", "libhdfspp");
    environment_.set("LEMO_STORAGE_HDFS_RPC_ENDPOINT", "127.0.0.1:8020");
    environment_.set("LEMO_STORAGE_HDFS_AUTHORITY", "warehouse");
    using Clock = std::chrono::steady_clock;
    constexpr uint64_t limit = 8 * 1024 * 1024;
    auto db = std::make_shared<DuckDBInstance>((root_ / "cursor-spill").string(), ExecutorResources{});
    DuckDBExecutor executor(db);
    executor.query("SET threads=2");
    executor.query("SET enable_external_file_cache=false");
    auto parquet = [&](const std::string &name, int rows) {
        const auto file = root_ / (name + ".parquet");
        executor.query("COPY (SELECT i, repeat(chr(65+i::INT), 300000) AS label FROM range(" +
                       std::to_string(rows) + ") t(i) ORDER BY i) TO " + sql_string(file.string()) +
                       " (FORMAT PARQUET, COMPRESSION 'uncompressed', DICTIONARY_SIZE_LIMIT 0)");
        return read(file);
    };
    const auto large = parquet("large", 32);
    const auto small = parquet("small", 3);
    ASSERT_GT(large.size(), limit);
    ASSERT_LT(large.size(), 2 * limit);
    ASSERT_LT(2 * small.size(), limit);
    // Bind a separate mock SDK filesystem to each session before starting
    // any threads. The regular NameNode lookup creates and pins that client.
    const std::string big = "hdfs://warehouse/large.parquet";
    const std::string little = "hdfs://warehouse/small.parquet";
    auto prepare = [&](const std::string &uri, const std::string &data) {
        hdfs::fixture = std::make_shared<hdfs::FixtureState>();
        hdfs::fixture->bytes = data;
        hdfs::fixture->info.length = data.size();
        auto session = std::make_unique<HdfsReadSession>();
        session->configure(executor);
        session->location(uri, data.size());
        EXPECT_EQ(hdfs::fixture->connected, 1u);
        return session;
    };
    const LogicalSchema schema{{1, "i", {}, false}, {2, "label", {LogicalTypeId::Varchar}, false}};
    const auto large_digest = fingerprint_bytes(large).sha256;
    const auto small_digest = fingerprint_bytes(small).sha256;
    auto holder = prepare(big, large);
    ASSERT_EQ(holder->fingerprint(big, large.size(), [] {}, large_digest).sha256, large_digest);
    ASSERT_EQ(ResultTail::retained.load(), limit);
    RecordProperty("small_bytes", std::to_string(small.size()));
    RecordProperty("large_bytes", std::to_string(large.size()));
    auto check_row = [](const std::optional<ResultRow> &row, int i) {
        ASSERT_TRUE(row);
        ASSERT_EQ(row->size(), 2u);
        EXPECT_EQ((*row)[0], std::to_string(i));
        ASSERT_TRUE((*row)[1]);
        EXPECT_TRUE(*(*row)[1] == std::string(300000, static_cast<char>('A' + i)));
    };
    auto consume = [&](HdfsReadSession &session) {
        std::array<std::optional<ResultRow>, 3> rows;
        const auto begin = Clock::now();
        const auto receipt = session.fingerprint(little, small.size(), [] {}, small_digest);
        const auto verified_bytes = session.stats().range_bytes;
        ParquetResultStream stream(db, session.location(little), schema, ResultStreamStart::Deferred);
        rows[0] = stream.next();
        const auto first = Clock::now();
        for (int i = 1; i < 3; ++i) rows[i] = stream.next();
        const auto extra = stream.next();
        const auto end = Clock::now();
        EXPECT_EQ(receipt.sha256, small_digest);
        EXPECT_EQ(verified_bytes, small.size());
        EXPECT_FALSE(extra);
        for (int i = 0; i < 3; ++i) check_row(rows[i], i);
        auto us = [begin](auto time) {
            return std::chrono::duration_cast<std::chrono::microseconds>(time - begin).count();
        };
        return std::make_tuple(session.stats(), us(first), us(end));
    };
    auto measure = [&](const std::string &name, const auto &sample, bool contended) {
        const auto &[stats, first, end] = sample;
        if (contended) {
            EXPECT_GT(stats.range_bytes, small.size());
        } else {
            EXPECT_EQ(stats.range_bytes, small.size());
            EXPECT_EQ(stats.range_requests, 1u);
        }
        EXPECT_EQ(stats.failed_requests, 0u);
        RecordProperty(name + "_bytes", std::to_string(stats.range_bytes));
        RecordProperty(name + "_first_us", std::to_string(first));
        RecordProperty(name + "_full_us", std::to_string(end));
    };
    {
        auto a = prepare(little, small);
        auto b = prepare(little, small);
        ParquetResultStream stream(db, holder->location(big), schema);
        check_row(stream.next(), 0);
        auto first = std::async(std::launch::async, consume, std::ref(*a));
        auto second = std::async(std::launch::async, consume, std::ref(*b));
        for (int i = 1; i < 32; ++i) check_row(stream.next(), i);
        EXPECT_FALSE(stream.next());
        measure("reader_a", first.get(), true);
        measure("reader_b", second.get(), true);
        EXPECT_EQ(ResultTail::retained.load(), limit);
        EXPECT_GT(holder->stats().range_bytes, large.size());
        RecordProperty("large_read_bytes", std::to_string(holder->stats().range_bytes));
    }
    holder->request_stop();
    EXPECT_EQ(ResultTail::retained.load(), 0u);
    measure("reused", consume(*prepare(little, small)), false);
    EXPECT_EQ(ResultTail::retained.load(), 0u);
    // Use the identical Parquet bytes and row oracle without a digest pass.
    hdfs::fixture = std::make_shared<hdfs::FixtureState>();
    hdfs::fixture->bytes = large;
    hdfs::fixture->info.length = large.size();
    HdfsReadSession direct;
    direct.configure(executor);
    const auto path = direct.direct_result_location(big, large.size());
    EXPECT_EQ(direct.stats().range_bytes, 0u);
    {
        ParquetResultStream stream(db, path, schema);
        for (int i = 0; i < 32; ++i) check_row(stream.next(), i);
        EXPECT_FALSE(stream.next());
    }
    RecordProperty("direct_read_bytes", std::to_string(direct.stats().range_bytes));
    EXPECT_GT(direct.stats().range_bytes, 0u);
    EXPECT_LE(direct.stats().range_bytes, large.size());
    EXPECT_LE(ResultTail::retained.load(), 256u * 1024);
    direct.request_stop();
    EXPECT_EQ(ResultTail::retained.load(), 0u);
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
void check_scan_window(unsigned limit) {
    auto reader = native_hdfs_backend("127.0.0.1:8020", "warehouse", "user");
    const auto uri = "hdfs://warehouse/path";
    char first;
    reader->read_range(uri, 0, &first, 1); // Open once before sharing the handle.
    EXPECT_EQ(reader->stats().range_limit, limit);
    EXPECT_EQ(reader->stats().range_waits, 0u);
    EXPECT_EQ(reader->stats().range_wait_ns, 0u);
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
    while (reader->stats().range_waits < 6 - limit && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    EXPECT_EQ(reader->stats().range_requests, 7u);
    EXPECT_EQ(reader->stats().range_waits, 6 - limit);
    {
        std::unique_lock<std::mutex> lock(fixture.mutex);
        const auto saturated = [&] { return fixture.pending.size() >= limit; };
        if (fixture.entered.wait_until(lock, deadline, saturated)) {
            EXPECT_EQ(fixture.pending.size(), limit);
            auto fail = std::move(fixture.pending.back());
            fixture.pending.pop_back();
            lock.unlock();
            fail();
            lock.lock();
            EXPECT_TRUE(fixture.entered.wait_until(lock, deadline, saturated));
            EXPECT_EQ(fixture.pending.size(), limit);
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
    EXPECT_EQ(fixture.reads, limit + 2); // Warmup, saturated window and one replacement.
    EXPECT_EQ(reader->stats().range_peak, limit);
    EXPECT_GT(reader->stats().range_wait_ns, 0u);
    EXPECT_GE(reader->stats().range_ns, reader->stats().range_wait_ns);
    EXPECT_EQ(reader->stats().range_bytes, 1u);
    EXPECT_EQ(reader->stats().failed_requests, 6u);
}
TEST_F(NativeHdfsContract, ScanBoundsOutstandingReadsReleasesFailedSlotAndStopsWaiters) {
    Environment env;
    env.set("LEMO_WORKER_TRACE_HDFS_SCAN_RANGES", std::nullopt);
    check_scan_window(1);
}
class NativeHdfsScanWindow : public NativeHdfsContract, public testing::WithParamInterface<unsigned> {};
TEST_P(NativeHdfsScanWindow, DiagnosticWindowBoundsAndDrainsConcurrentReads) {
    Environment env;
    env.set("LEMO_QUERY_TRACE_ENABLED", "1");
    env.set("LEMO_WORKER_TRACE_HDFS_SCAN_RANGES", std::to_string(GetParam()));
    check_scan_window(GetParam());
}
INSTANTIATE_TEST_SUITE_P(Trace, NativeHdfsScanWindow, testing::Values(1u, 2u, 4u),
    [](const testing::TestParamInfo<unsigned> &info) { return "Limit" + std::to_string(info.param); });
TEST_F(NativeHdfsContract, ScanOverridesRejectUntracedAndUnsupportedValuesButIgnoreWarehouse) {
    Environment env;
    env.set("LEMO_QUERY_TRACE_ENABLED", "0");
    env.set("LEMO_WORKER_TRACE_HDFS_SCAN_RANGES", "2");
    EXPECT_THROW(native_hdfs_backend("127.0.0.1:8020", "warehouse", "user"), std::invalid_argument);
    env.set("LEMO_QUERY_TRACE_ENABLED", "1");
    env.set("LEMO_WORKER_TRACE_HDFS_SCAN_RANGES", "3");
    EXPECT_THROW(native_hdfs_backend("127.0.0.1:8020", "warehouse", "user"), std::invalid_argument);
    auto reader = native_hdfs_backend("127.0.0.1:8020", "warehouse", "user", HdfsNativeScope::Warehouse);
    char byte;
    reader->read_range("hdfs://warehouse/path", 0, &byte, 1);
    EXPECT_EQ(byte, 'a');
    EXPECT_EQ(reader->stats().range_limit, 0u);
    EXPECT_EQ(reader->stats().range_waits, 0u);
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
