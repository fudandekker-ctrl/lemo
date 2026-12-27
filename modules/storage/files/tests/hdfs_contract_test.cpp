#include "storage_fixture.hpp"
#include "curl_fixture.hpp"
#include "../src/hdfs.cpp"
#include "../src/hdfs_read_backend.cpp"
#include "../src/hdfs_filesystem.cpp"
namespace {
using namespace lemo;
using namespace lemo::storage_test;
namespace http=lemo::storage_test::http;
const std::string uri="hdfs://warehouse/a 'quoted'";
const std::string status="{\"FileStatus\":{\"type\":\"FILE\",\"length\":3,\"modificationTime\":7,\"fileId\":9}}";
class HdfsContract : public Directory {
protected:
    void SetUp() override {Directory::SetUp();http::reset();environment_.set("LEMO_STORAGE_HDFS_READ_BACKEND","webhdfs");}
    void TearDown() override {EXPECT_EQ(http::unexpected,0u);
    EXPECT_TRUE(http::responses.empty());
    EXPECT_TRUE(http::handles.empty());Directory::TearDown();}
    static void status_response() {http::responses.push_back({200,status});}
    static std::string file_status(uint64_t size) {
        return R"({"FileStatus":{"type":"FILE","length":)" + std::to_string(size) +
               R"(,"modificationTime":7,"fileId":9}})";
    }
    static FileFingerprint verify_bytes(HdfsReadSession &session, const std::string &data,
                                        const std::string &expected) {
        const auto identity = file_status(data.size());
        http::responses.push_back({200, identity});
        http::responses.push_back({200, identity});
        constexpr size_t chunk = 8 * 1024 * 1024;
        for (size_t offset = 0; offset < data.size(); offset += chunk) {
            http::responses.push_back({200, data.substr(offset, chunk)});
            http::responses.push_back({200, identity});
        }
        return session.fingerprint(uri, data.size(), [] {}, expected);
    }
    static duckdb::unique_ptr<duckdb::FileHandle> open_registered(DuckDBExecutor &executor,
                                                                HdfsReadSession &session,
                                                                const std::string &path, uint64_t bytes = 3) {
        session.configure(executor);
        auto &fs = executor.register_file_system("lemo-hdfs-scan", std::make_unique<lemo::HdfsFileSystem>());
        http::responses.push_back({200, file_status(bytes)});
        return fs.OpenFile(session.location(path, bytes), duckdb::FileFlags::FILE_FLAGS_READ, nullptr);
    }
};
TEST_F(HdfsContract, StatusAndRangesEncodeExactPathAndAccountSharedCopies) {
    WebHdfsReader reader("https://namenode:9871","warehouse","user name");
    status_response();
    EXPECT_EQ(reader.status_json(uri),status);
    ASSERT_EQ(http::requests.size(),1u);
    EXPECT_EQ(http::requests[0].url,"https://namenode:9871/webhdfs/v1/a%20%27quoted%27?op=GETFILESTATUS&user.name=user%20name");
    EXPECT_EQ(http::requests[0].options.numbers.at(CURLOPT_REDIR_PROTOCOLS),CURLPROTO_HTTPS);
    auto independent=reader.independent_reader();http::responses.push_back({200,"bc"});
    EXPECT_EQ(independent.read_range(uri,1,2),"bc");
    EXPECT_NE(http::requests.back().url.find("&offset=1&length=2"),std::string::npos);
    EXPECT_EQ(reader.stats().status_requests,1u);
    EXPECT_EQ(reader.stats().range_requests,1u);
    EXPECT_EQ(reader.stats().range_bytes,2u);
    reader.request_stop();
    EXPECT_THROW(independent.status_json(uri),Cancelled);
    EXPECT_EQ(reader.stats().failed_requests,1u);
}
struct RangeCase {const char *name;uint64_t offset,length;};
class HdfsRange : public HdfsContract,public testing::WithParamInterface<RangeCase> {};
TEST_P(HdfsRange, InvalidRangeDoesNotDispatch) {
    WebHdfsReader reader("http://namenode:9870","warehouse");
    EXPECT_THROW(reader.read_range(uri,GetParam().offset,GetParam().length),std::invalid_argument);
    char byte{};
    EXPECT_THROW(reader.read_range_into(uri, GetParam().offset, &byte, GetParam().length), std::invalid_argument);
    EXPECT_TRUE(http::requests.empty());
}
INSTANTIATE_TEST_SUITE_P(RangeLimits,HdfsRange,testing::Values(
    RangeCase{"Empty",0,0},RangeCase{"Oversized",0,8388609},RangeCase{"OffsetOverflow",UINT64_MAX,1},RangeCase{"EndOverflow",uint64_t(INT64_MAX),1}),
    [](const testing::TestParamInfo<RangeCase> &value){return value.param.name;});
struct ReadCase {const char *name;long status;std::string body;CURLcode code;};
class HdfsReadFailure : public HdfsContract,public testing::WithParamInterface<ReadCase> {};
TEST_P(HdfsReadFailure, FailedOrShortRangeNeverCountsSuccessfulBytes) {
    WebHdfsReader reader("http://namenode:9870","warehouse");
    const auto &value=GetParam();http::responses.push_back({value.status,value.body,{},value.code});
    EXPECT_THROW(reader.read_range(uri,0,3),std::exception);
    http::responses.push_back({value.status,value.body,{},value.code});
    char guarded[] = "[...]";
    try {
        reader.read_range_into(uri, 0, guarded + 1, 3);
        FAIL() << "unexpected successful range read";
    } catch (const HdfsObjectNotFound &) {
        EXPECT_EQ(value.status, 404);
    } catch (const std::exception &error) {
        EXPECT_NE(value.status, 404);
        if (value.status == 403)
            EXPECT_STREQ(error.what(), "WebHDFS: unexpected HTTP status 403");
    }
    EXPECT_EQ(guarded[0], '[');
    EXPECT_EQ(guarded[4], ']');
    EXPECT_EQ(reader.stats().range_requests,2u);
    EXPECT_EQ(reader.stats().failed_requests,2u);
    EXPECT_EQ(reader.stats().range_bytes,0u);
}
INSTANTIATE_TEST_SUITE_P(ReadFailures,HdfsReadFailure,testing::Values(
    ReadCase{"Short",200,"ab",CURLE_OK},ReadCase{"Long",200,"abcd",CURLE_OK},ReadCase{"Absent",404,"404",CURLE_OK},
    ReadCase{"Forbidden",403,"err",CURLE_OK},ReadCase{"Transport",0,"",CURLE_COULDNT_CONNECT}),
    [](const testing::TestParamInfo<ReadCase> &value){return value.param.name;});
TEST_F(HdfsContract, RangeCallbacksFillCallerBufferBeforeCompletionAndRespectRemainingCapacity) {
    auto backend = web_hdfs_backend(WebHdfsReader("http://namenode:9870", "warehouse"));
    EXPECT_THROW(backend->read_range(uri, 0, nullptr, 3), std::invalid_argument);
    EXPECT_TRUE(http::requests.empty());
    char guarded[] = "[...]";
    http::responses.push_back({200, "c", {}, CURLE_OK, [&] {
        auto &options = http::requests.back().options;
        char part[] = "ab";
        ASSERT_EQ(options.write(part, 1, 2, options.data.at(CURLOPT_WRITEDATA)), 2u);
        EXPECT_STREQ(guarded, "[ab.]");
    }});
    backend->read_range(uri, 5, guarded + 1, 3);
    EXPECT_STREQ(guarded, "[abc]");
    EXPECT_NE(http::requests.back().url.find("op=OPEN&offset=5&length=3"), std::string::npos);
    http::responses.push_back({200, "yz", {}, CURLE_OK, [&] {
        auto &options = http::requests.back().options;
        char part[] = "xx";
        ASSERT_EQ(options.write(part, 2, 1, options.data.at(CURLOPT_WRITEDATA)), 2u);
    }});
    EXPECT_THROW(backend->read_range(uri, 0, guarded + 1, 3), std::runtime_error);
    EXPECT_STREQ(guarded, "[xxc]");
    http::responses.push_back({200, "abc", {}, CURLE_OK, [&] { backend->request_stop(); }});
    EXPECT_THROW(backend->read_range(uri, 0, guarded + 1, 3), Cancelled);
    EXPECT_EQ(backend->stats().range_bytes, 3u);
    EXPECT_EQ(backend->stats().failed_requests, 2u);
}
TEST_F(HdfsContract, MissingStatusCanReturnBoundedErrorBodyForCallerValidation) {
    WebHdfsReader reader("http://namenode:9870","warehouse");
    http::responses.push_back({404,"missing document"});std::string missing;
    EXPECT_TRUE(reader.status_json(uri,&missing).empty());
    EXPECT_EQ(missing,"missing document");
    http::responses.push_back({404});
    EXPECT_THROW(reader.status_json(uri),HdfsObjectNotFound);
}
TEST_F(HdfsContract, StatusLimitAndHttpErrorsDoNotExposeRemoteBodies) {
    WebHdfsReader reader("http://namenode:9870","warehouse","private-user");
    http::responses.push_back({200,std::string(1048577,'x')});
    EXPECT_THROW(reader.status_json(uri),std::runtime_error);
    http::responses.push_back({403,"private-body"});
    try {reader.status_json(uri);FAIL()<<"unexpected success";} catch(const std::runtime_error &error) {
        EXPECT_EQ(std::string(error.what()),"WebHDFS: unexpected HTTP status 403");
    }
}
TEST_F(HdfsContract, CreateDispatchTracksDataNodeOnlyAndPreservesSource) {
    const auto source=root_/"source";write(source,"abc");WebHdfsReader reader("http://namenode:9870","warehouse");
    http::responses.push_back({307,{}, {"Location: http://datanode:9864/target"}});http::responses.push_back({201});
    bool dispatched=true;reader.create_result(uri,source,nullptr,&dispatched);
    EXPECT_TRUE(dispatched);
    ASSERT_EQ(http::requests.size(),2u);
    EXPECT_EQ(http::requests[0].method,"PUT");
    EXPECT_TRUE(http::requests[0].upload.empty());
    EXPECT_NE(http::requests[0].url.find("overwrite=false"),std::string::npos);
    EXPECT_EQ(http::requests[1].upload,"abc");
    EXPECT_EQ(read(source),"abc");
}
TEST_F(HdfsContract, SecureCreateRejectsDowngradeBeforeDataNodeDispatch) {
    WebHdfsReader reader("https://namenode:9871","warehouse");
    http::responses.push_back({307,{}, {"Location: http://datanode:9864/target"}});bool dispatched=true;
    EXPECT_THROW(reader.create_result(uri,root_/"absent",nullptr,&dispatched),std::invalid_argument);
    EXPECT_FALSE(dispatched);
    ASSERT_EQ(http::requests.size(),1u);
}
struct DeleteCase {const char *name;std::string body;long confirm;bool valid;};
class HdfsDelete : public HdfsContract,public testing::WithParamInterface<DeleteCase> {};
TEST_P(HdfsDelete, FalseDeleteRequiresIndependentAbsenceConfirmation) {
    WebHdfsReader reader("http://namenode:9870","warehouse");
    const auto &value=GetParam();http::responses.push_back({200,value.body});
    if(value.confirm) http::responses.push_back({value.confirm});
    if(value.valid) EXPECT_NO_THROW(reader.delete_result(uri));
    else EXPECT_THROW(reader.delete_result(uri),std::invalid_argument);
    EXPECT_NE(http::requests[0].url.find("recursive=false"),std::string::npos);
    EXPECT_EQ(http::requests.size(),value.confirm?2u:1u);
}
INSTANTIATE_TEST_SUITE_P(DeleteConfirmation,HdfsDelete,testing::Values(
    DeleteCase{"True","{\"boolean\":true}",0,true},DeleteCase{"FalseAbsent","{\"boolean\":false}",404,true},
    DeleteCase{"FalseExists","{\"boolean\":false}",200,false},DeleteCase{"InvalidBody","{\"boolean\":null}",0,false}),
    [](const testing::TestParamInfo<DeleteCase> &value){return value.param.name;});
struct StatusCase {const char *name;std::string body;};
class HdfsStatus : public HdfsContract,public testing::WithParamInterface<StatusCase> {};
TEST_P(HdfsStatus, RejectsUnusableStatusWithoutProducingIdentity) {
    WebHdfsReader reader("http://namenode:9870","warehouse");http::responses.push_back({200,GetParam().body});
    EXPECT_THROW(hdfs_detail::stat(reader,uri),std::runtime_error);
}
INSTANTIATE_TEST_SUITE_P(StatusValidation,HdfsStatus,testing::Values(
    StatusCase{"InvalidJson","not json"},StatusCase{"Duplicate","{\"FileStatus\":{},\"FileStatus\":{}}"},
    StatusCase{"Directory","{\"FileStatus\":{\"type\":\"DIRECTORY\",\"length\":0,\"modificationTime\":0}}"},
    StatusCase{"Negative","{\"FileStatus\":{\"type\":\"FILE\",\"length\":-1,\"modificationTime\":0}}"},
    StatusCase{"Fractional","{\"FileStatus\":{\"type\":\"FILE\",\"length\":1.5,\"modificationTime\":0}}"},
    StatusCase{"Overflow","{\"FileStatus\":{\"type\":\"FILE\",\"length\":18446744073709551615,\"modificationTime\":0}}"}),
    [](const testing::TestParamInfo<StatusCase> &value){return value.param.name;});
TEST_F(HdfsContract, MetadataReadVerifiesIdentityBeforeAndAfterExactRange) {
    HdfsReadSession session("http://namenode:9870","warehouse");
    status_response();http::responses.push_back({200,"abc"});status_response();
    EXPECT_EQ(session.read_metadata(uri),"abc");
    EXPECT_EQ(session.stats().status_requests,2u);
    ASSERT_EQ(http::requests.size(), 3u);
    EXPECT_NE(http::requests[1].url.find("op=OPEN&offset=0&length=3"), std::string::npos);
    EXPECT_EQ(session.stats().range_bytes,3u);
}
TEST_F(HdfsContract, MetadataMutationAfterReadRejectsBorrowedBytes) {
    HdfsReadSession session("http://namenode:9870","warehouse");
    status_response();http::responses.push_back({200,"abc"});
    http::responses.push_back({200,"{\"FileStatus\":{\"type\":\"FILE\",\"length\":3,\"modificationTime\":8,\"fileId\":9}}"});
    EXPECT_THROW(session.read_metadata(uri),std::runtime_error);
}
TEST_F(HdfsContract, RegisteredLocationsReuseIdentityAndRejectReceiptMismatch) {
    HdfsReadSession session("http://namenode:9870","warehouse");status_response();
    const auto location=session.location(uri,3);
    EXPECT_NE(location,uri);
    EXPECT_EQ(session.location(uri,3),location);
    EXPECT_THROW(session.location(uri,4),std::runtime_error);
    EXPECT_EQ(http::requests.size(),1u);
    session.request_stop();
    EXPECT_THROW(session.location(uri),Cancelled);
}
TEST_F(HdfsContract, NativeFilesystemBoundsAndCloseAreCheckedBeforeBackendAccess) {
    lemo::HdfsFileSystem filesystem;
    class Backend final : public HdfsReadBackend {
    public:
        hdfs_detail::Status stat(const std::string &) override {return {3,7,"9"};}
        void read_range(const std::string &,uint64_t offset,void *buffer,uint64_t count) override {std::memcpy(buffer,"abc"+offset,count);}
        void request_stop() noexcept override {}
        HdfsReadStats stats() const noexcept override {return {};}
    };
    auto state=std::make_shared<lemo::State>(std::make_unique<Backend>());
    const std::string capability="hdfs://lemo-scan-test/0.parquet";
    filesystem.registry->entries.emplace(capability,lemo::Route{state,{uri,{3,7,"9"}}});
    auto handle=filesystem.OpenFile(capability,duckdb::FileFlags::FILE_FLAGS_READ,nullptr);
    char bytes[4]{};
    EXPECT_EQ(filesystem.Read(*handle,bytes,2),2);
    EXPECT_EQ(std::string(bytes,2),"ab");
    EXPECT_EQ(filesystem.SeekPosition(*handle),2u);
    EXPECT_EQ(filesystem.Read(*handle,bytes,2),1);
    EXPECT_EQ(bytes[0],'c');
    EXPECT_THROW(filesystem.Read(*handle,bytes,1,3),std::runtime_error);
    EXPECT_THROW(filesystem.Seek(*handle,4),std::runtime_error);
    filesystem.Seek(*handle,0);
    EXPECT_EQ(filesystem.GetLastModifiedTime(*handle).value,7000);
    handle->Close();handle->Close();
    EXPECT_THROW(filesystem.GetFileSize(*handle),std::runtime_error);
    EXPECT_THROW(filesystem.OpenFile(capability,duckdb::FileFlags::FILE_FLAGS_WRITE,nullptr),std::runtime_error);
}
TEST_F(HdfsContract, FingerprintUsesKnownDigestAndCancellationDoesNotEraseCapability) {
    HdfsReadSession session("http://namenode:9870","warehouse");
    status_response();status_response();http::responses.push_back({200,"abc"});status_response();
    unsigned checks=0;const auto receipt=session.fingerprint(uri,3,[&]{++checks;});
    EXPECT_EQ(receipt.sha256,"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    EXPECT_EQ(checks,2u);
    EXPECT_EQ(session.stats().status_requests, 3u); // Registration plus two boundaries.
    struct Stop{};
    EXPECT_THROW(session.fingerprint(uri,3,[]{throw Stop{};}),Stop);
    EXPECT_NO_THROW(session.location(uri,3));
}
TEST_F(HdfsContract, EmptyFingerprintVerifiesIdentityWithoutReadingData) {
    HdfsReadSession session("http://namenode:9870", "warehouse");
    const std::string empty = R"({"FileStatus":{"type":"FILE","length":0,"modificationTime":7,"fileId":9}})";
    http::responses.push_back({200, empty});
    http::responses.push_back({200, empty});
    const auto receipt = session.fingerprint(uri, 0, [] {});
    EXPECT_EQ(receipt.bytes, 0u);
    EXPECT_EQ(receipt.sha256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    EXPECT_EQ(session.stats().status_requests, 2u);
    EXPECT_EQ(session.stats().range_requests, 0u);
}
TEST_F(HdfsContract, FingerprintChecksEachBoundaryOnceAcrossTwoRanges) {
    HdfsReadSession session("http://namenode:9870", "warehouse");
    constexpr uint64_t chunk = 8 * 1024 * 1024;
    const std::string identity = R"({"FileStatus":{"type":"FILE","length":8388609,"modificationTime":7,"fileId":9}})";
    http::responses.push_back({200, identity});
    session.location(uri, chunk + 1);
    http::responses.push_back({200, identity});
    http::responses.push_back({200, std::string(chunk, 'a')});
    http::responses.push_back({200, identity});
    http::responses.push_back({200, "z"});
    http::responses.push_back({200, identity});
    unsigned checks = 0;
    const std::string digest = "803f58c4aa79cfc809b39ebba55550f29b50f7e461e8cc5b61882941f834b65e";
    const auto receipt = session.fingerprint(uri, chunk + 1, [&] { ++checks; }, digest);
    EXPECT_EQ(receipt.bytes, chunk + 1);
    EXPECT_EQ(receipt.sha256, digest);
    EXPECT_EQ(checks, 3u);
    EXPECT_EQ(session.stats().status_requests, 4u);
    EXPECT_EQ(session.stats().range_requests, 2u);
    ASSERT_EQ(http::requests.size(), 6u);
    EXPECT_NE(http::requests[2].url.find("op=OPEN&offset=0&length=8388608"), std::string::npos);
    EXPECT_NE(http::requests[4].url.find("op=OPEN&offset=8388608&length=1"), std::string::npos);
    // The one byte overwritten by the last range must still come from HDFS.
    DuckDBExecutor executor((root_ / "spill").string());
    auto handle = open_registered(executor, session, uri, chunk + 1);
    http::responses.push_back({200, identity});
    http::responses.push_back({200, "a"});
    http::responses.push_back({200, identity});
    char value{};
    handle->Read(&value, 1, 0);
    EXPECT_EQ(value, 'a');
    http::responses.push_back({200, identity});
    http::responses.push_back({200, identity});
    char tail[3]{};
    handle->Read(tail, 3, chunk - 2);
    EXPECT_EQ(std::string(tail, 3), "aaz");
    EXPECT_EQ(session.stats().range_requests, 3u);
}
TEST_F(HdfsContract, VerifiedTailReadsOnlyMissingPrefixAndPreservesOffsetsAcrossThreeRanges) {
    constexpr size_t chunk = 8 * 1024 * 1024;
    std::string data(2 * chunk + 17, '\0');
    for (size_t i = 0; i < data.size(); ++i) data[i] = static_cast<char>(i % 251);
    const auto identity = file_status(data.size());
    DuckDBExecutor executor((root_ / "spill").string());
    HdfsReadSession session("http://namenode:9870", "warehouse");
    const auto digest = fingerprint_bytes(data).sha256;
    ASSERT_EQ(verify_bytes(session, data, digest).sha256, digest);
    auto handle = open_registered(executor, session, uri, data.size());
    const auto start = data.size() - chunk;
    const auto before = http::requests.size();
    http::responses.push_back({200, identity});
    http::responses.push_back({200, data.substr(start - 3, 3)});
    http::responses.push_back({200, identity});
    http::responses.push_back({200, identity});
    std::string actual(chunk + 3, '\0');
    handle->Read(actual.data(), actual.size(), start - 3);
    EXPECT_TRUE(std::equal(actual.begin(), actual.end(), data.begin() + start - 3));
    ASSERT_EQ(http::requests.size(), before + 4);
    EXPECT_NE(http::requests[before + 1].url.find("op=OPEN&offset=8388622&length=3"), std::string::npos);
    EXPECT_EQ(session.stats().range_bytes, data.size() + 3);
    EXPECT_EQ(session.stats().range_requests, 4u);
}
TEST_F(HdfsContract, AlignedResultReusesLastFullRangeOnlyWhenAllowanceIsAvailable) {
    constexpr size_t chunk = 8 * 1024 * 1024;
    std::string data(2 * chunk, 'b');
    std::fill_n(data.begin(), chunk, 'a');
    const auto identity = file_status(data.size());
    const auto digest = fingerprint_bytes(data).sha256;
    DuckDBExecutor executor((root_ / "spill").string());
    HdfsReadSession small("http://namenode:9870", "warehouse");
    verify_bytes(small, "abc", fingerprint_bytes("abc").sha256);
    for (bool available : {false, true}) {
        if (available) small.request_stop();
        HdfsReadSession session("http://namenode:9870", "warehouse");
        ASSERT_EQ(verify_bytes(session, data, digest).sha256, digest);
        auto handle = open_registered(executor, session, uri, data.size());
        http::responses.push_back({200, identity});
        http::responses.push_back({200, available ? "a" : "abb"});
        http::responses.push_back({200, identity});
        char bytes[3]{};
        handle->Read(bytes, 3, chunk - 1);
        EXPECT_EQ(std::string(bytes, 3), "abb");
        EXPECT_EQ(session.stats().range_bytes, data.size() + (available ? 1 : 3));
    }
}
TEST_F(HdfsContract, VerifiedTailCannotMaskShortPrefixOrChangedIdentity) {
    constexpr size_t chunk = 8 * 1024 * 1024;
    const std::string data(chunk + 5, 'x');
    const auto identity = file_status(data.size());
    DuckDBExecutor executor((root_ / "spill").string());
    HdfsReadSession session("http://namenode:9870", "warehouse");
    verify_bytes(session, data, fingerprint_bytes(data).sha256);
    auto handle = open_registered(executor, session, uri, data.size());
    char bytes[8]{};
    http::responses.push_back({200, identity});
    http::responses.push_back({200, "xxxx"});
    EXPECT_THROW(handle->Read(bytes, 8), std::invalid_argument);
    EXPECT_EQ(handle->SeekPosition(), 0u);
    http::responses.push_back({200, identity});
    http::responses.push_back({200, "xxxxx"});
    http::responses.push_back({200, file_status(data.size() + 1)});
    EXPECT_THROW(handle->Read(bytes, 8), std::runtime_error);
    EXPECT_EQ(handle->SeekPosition(), 0u);
    EXPECT_EQ(session.stats().range_bytes, data.size() + 5);
}
TEST_F(HdfsContract, FingerprintRejectsReplacedFileBeforeSecondRange) {
    HdfsReadSession session("http://namenode:9870", "warehouse");
    const std::string identity = R"({"FileStatus":{"type":"FILE","length":8388609,"modificationTime":7,"fileId":9}})";
    http::responses.push_back({200, identity});
    http::responses.push_back({200, identity});
    http::responses.push_back({200, std::string(8 * 1024 * 1024, 'a')});
    http::responses.push_back({200, R"({"FileStatus":{"type":"FILE","length":8388609,"modificationTime":7,"fileId":10}})"});
    EXPECT_THROW(session.fingerprint(uri, 8388609, [] {}), std::runtime_error);
    EXPECT_EQ(session.stats().range_requests, 1u);
    EXPECT_EQ(session.stats().status_requests, 3u);
}
TEST_F(HdfsContract, FingerprintRechecksRegisteredIdentityBeforeReadingAndReturning) {
    HdfsReadSession session("http://namenode:9870", "warehouse");
    const std::string changed = R"({"FileStatus":{"type":"FILE","length":3,"modificationTime":8,"fileId":9}})";
    status_response();
    session.location(uri, 3);
    status_response();
    http::responses.push_back({200, "abc"});
    http::responses.push_back({200, changed});
    EXPECT_THROW(session.fingerprint(uri, 3, [] {}), std::runtime_error);
    http::responses.push_back({200, changed});
    EXPECT_THROW(session.fingerprint(uri, 3, [] {}), std::runtime_error);
    EXPECT_EQ(session.stats().range_requests, 1u);
    EXPECT_EQ(session.stats().status_requests, 4u);
}
TEST_F(HdfsContract, RawParquetPrefetchTradesRangeCountForGapBytes) {
    DuckDBExecutor executor((root_ / "spill").string());
    executor.query("SET threads=1");
    executor.query("SET enable_external_file_cache=false");
    const auto file = root_ / "projected.parquet";
    executor.query("COPY (SELECT i, hash(i) AS gap, hash(i + 1) AS v FROM range(32768) t(i)) TO " +
                   sql_string(file.string()) + " (FORMAT PARQUET, COMPRESSION 'uncompressed')");
    auto data = read(file);
    auto identity = file_status(data.size());
    // Serve DuckDB's chosen byte ranges from one immutable file, without a
    // result digest, cached handle or scripted sequence of expected reads.
    auto serve = [&] {
        auto &request = http::requests.back();
        auto &options = request.options;
        auto output = options.data.at(CURLOPT_WRITEDATA);
        if (request.url.find("op=GETFILESTATUS") != std::string::npos) {
            ASSERT_EQ(options.write(identity.data(), 1, identity.size(), output), identity.size());
            return;
        }
        const auto pos = request.url.find("op=OPEN&offset=");
        ASSERT_NE(pos, std::string::npos);
        unsigned long long offset, length;
        ASSERT_EQ(std::sscanf(request.url.c_str() + pos, "op=OPEN&offset=%llu&length=%llu", &offset, &length), 2);
        ASSERT_LE(offset, data.size());
        ASSERT_LE(length, data.size() - offset);
        ASSERT_EQ(options.write(data.data() + offset, 1, length, output), length);
    };
    auto scan = [&](unsigned gap) {
        executor.query("SET parquet_prefetch_column_gap=" + std::to_string(gap));
        HdfsReadSession session("http://namenode:9870", "warehouse");
        session.configure(executor);
        for (unsigned i = 0; i < 64; ++i) http::responses.push_back({200, {}, {}, CURLE_OK, serve});
        const auto path = session.location(uri);
        const auto rows = executor.query("SELECT CASE WHEN v = hash(i + 1) THEN i ELSE error('bad value') END "
                                         "FROM read_parquet(" + sql_string(path) + ")");
        http::responses.clear();
        EXPECT_EQ(rows.rows, 32768u);
        EXPECT_EQ(session.stats().failed_requests, 0u);
        return session.stats();
    };
    const auto separate = scan(4096);
    const auto merged = scan(1048576);
    RecordProperty("separate_requests", std::to_string(separate.range_requests));
    RecordProperty("merged_requests", std::to_string(merged.range_requests));
    RecordProperty("separate_bytes", std::to_string(separate.range_bytes));
    RecordProperty("merged_bytes", std::to_string(merged.range_bytes));
    EXPECT_LT(merged.range_requests, separate.range_requests);
    EXPECT_GT(merged.range_bytes, separate.range_bytes);
}
TEST_F(HdfsContract, DuckDBScansVerifiedParquetWithoutAnotherDataRequest) {
    DuckDBExecutor executor((root_ / "spill").string());
    const auto file = root_ / "result.parquet";
    executor.query("COPY (SELECT i, i * 7 AS v FROM range(1000) t(i)) TO " +
                   sql_string(file.string()) + " (FORMAT PARQUET)");
    const auto data = read(file);
    HdfsReadSession session("http://namenode:9870", "warehouse");
    session.configure(executor);
    const auto digest = fingerprint_bytes(data).sha256;
    ASSERT_EQ(verify_bytes(session, data, digest).sha256, digest);
    const auto path = session.location(uri, data.size());
    // DuckDB chooses its own read boundaries. Only FileStatus may be needed now.
    for (unsigned i = 0; i < 64; ++i) http::responses.push_back({200, file_status(data.size())});
    const auto stats = executor.query("SELECT i FROM read_parquet(" + sql_string(path) + ") WHERE v = i * 7");
    http::responses.clear();
    EXPECT_EQ(stats.rows, 1000u);
    EXPECT_EQ(session.stats().range_requests, 1u);
    EXPECT_EQ(session.stats().range_bytes, data.size());
    EXPECT_GT(session.stats().status_requests, 3u);
    for (size_t i = 4; i < http::requests.size(); ++i)
        EXPECT_NE(http::requests[i].url.find("op=GETFILESTATUS"), std::string::npos);
}
TEST_F(HdfsContract, DuckDBReadsFooterAndLastRowGroupFromVerifiedLargeResult) {
    DuckDBExecutor executor((root_ / "spill").string());
    executor.query("SET threads=1");
    executor.query("SET enable_external_file_cache=false");
    const auto file = root_ / "large.parquet";
    executor.query("COPY (SELECT i, hash(i) AS v FROM range(600000) t(i)) TO " +
                   sql_string(file.string()) + " (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 65536)");
    const auto data = read(file);
    ASSERT_GT(data.size(), 8u * 1024 * 1024);
    ASSERT_LT(data.size(), 16u * 1024 * 1024);
    HdfsReadSession session("http://namenode:9870", "warehouse");
    session.configure(executor);
    const auto digest = fingerprint_bytes(data).sha256;
    ASSERT_EQ(verify_bytes(session, data, digest).sha256, digest);
    const auto before = http::requests.size();
    for (unsigned i = 0; i < 64; ++i) http::responses.push_back({200, file_status(data.size())});
    const auto stats = executor.query("SELECT i FROM read_parquet(" + sql_string(session.location(uri)) +
                                      ") WHERE i >= 599000 AND v = hash(i)");
    http::responses.clear();
    EXPECT_EQ(stats.rows, 1000u);
    EXPECT_EQ(session.stats().range_requests, 2u);
    EXPECT_EQ(session.stats().range_bytes, data.size());
    EXPECT_GT(http::requests.size(), before);
    for (size_t i = before; i < http::requests.size(); ++i)
        EXPECT_NE(http::requests[i].url.find("op=GETFILESTATUS"), std::string::npos);
}
TEST_F(HdfsContract, ReusedResultChecksIdentityAroundReadsAndIsPrivateToOneUri) {
    DuckDBExecutor executor((root_ / "spill").string());
    HdfsReadSession session("http://namenode:9870", "warehouse");
    verify_bytes(session, "abc", fingerprint_bytes("abc").sha256);
    auto handle = open_registered(executor, session, uri);
    char bytes[3]{};
    status_response(); status_response();
    handle->Read(bytes, 2, 1);
    EXPECT_EQ(std::string(bytes, 2), "bc");
    status_response();
    http::responses.push_back({200, R"({"FileStatus":{"type":"FILE","length":3,"modificationTime":7,"fileId":10}})"});
    EXPECT_THROW(handle->Read(bytes, 2, 0), std::runtime_error);
    EXPECT_EQ(session.stats().range_requests, 1u);
    status_response();
    auto other = open_registered(executor, session, "hdfs://warehouse/other");
    status_response(); http::responses.push_back({200, "xyz"}); status_response();
    other->Read(bytes, 3, 0);
    EXPECT_EQ(std::string(bytes, 3), "xyz");
    EXPECT_EQ(session.stats().range_requests, 2u);
    session.request_stop();
    EXPECT_THROW(handle->Read(bytes, 1, 0), Cancelled);
}
TEST_F(HdfsContract, MismatchedReceiptNeverProvidesReusableBytes) {
    DuckDBExecutor executor((root_ / "spill").string());
    HdfsReadSession session("http://namenode:9870", "warehouse");
    const auto expected = fingerprint_bytes("xyz").sha256;
    ASSERT_NE(verify_bytes(session, "abc", expected).sha256, expected);
    auto handle = open_registered(executor, session, uri);
    status_response(); http::responses.push_back({200, "xyz"}); status_response();
    char bytes[3]{};
    handle->Read(bytes, 3, 0);
    EXPECT_EQ(std::string(bytes, 3), "xyz");
    EXPECT_EQ(session.stats().range_requests, 2u);
}
TEST_F(HdfsContract, FullResultAllowanceFallsBackAndStopRestoresCapacity) {
    DuckDBExecutor executor((root_ / "spill").string());
    HdfsReadSession full("http://namenode:9870", "warehouse");
    const std::string data(8 * 1024 * 1024, 'a');
    verify_bytes(full, data, fingerprint_bytes(data).sha256);
    const auto digest = fingerprint_bytes("abc").sha256;
    for (bool available : {false, true}) {
        if (available) full.request_stop();
        HdfsReadSession session("http://namenode:9870", "warehouse");
        verify_bytes(session, "abc", digest);
        auto handle = open_registered(executor, session, uri);
        status_response();
        if (!available) http::responses.push_back({200, "abc"});
        status_response();
        char bytes[3]{};
        handle->Read(bytes, 3, 0);
        EXPECT_EQ(std::string(bytes, 3), "abc");
        EXPECT_EQ(session.stats().range_requests, available ? 1u : 2u);
    }
}
TEST_F(HdfsContract, SessionDestructionRevokesCapabilitiesInConfiguredEngine) {
    DuckDBExecutor executor((root_/"spill").string());std::string location;
    {
        HdfsReadSession session("http://namenode:9870","warehouse");
        status_response();location=session.location(uri,3);session.configure(executor);session.configure(executor);
    }
    EXPECT_THROW(executor.query("SELECT * FROM read_blob("+sql_string(location)+")"),std::exception);
    EXPECT_EQ(http::requests.size(),1u);
}
TEST_F(HdfsContract, ReadOutputRejectsChangedSizeBeforeFetchingAnyBytes) {
    environment_.set("LEMO_STORAGE_HDFS_WEB_ENDPOINT","http://namenode:9870");environment_.set("LEMO_STORAGE_HDFS_AUTHORITY","warehouse");
    status_response();char bytes[3];
    EXPECT_THROW(read_hdfs_output(uri,4,0,bytes,3),std::runtime_error);
    ASSERT_EQ(http::requests.size(),1u);
    EXPECT_EQ(http::requests[0].method,"GET");
}
}
int main(int argc,char **argv) {lemo::test::initialize_googletest(argc,argv);return RUN_ALL_TESTS();}
