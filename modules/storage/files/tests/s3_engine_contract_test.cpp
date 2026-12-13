#include "storage_fixture.hpp"
#include "lemo/storage/file_io_engine.hpp"
#include "../src/s3_result.cpp"
#include <duckdb/common/exception/http_exception.hpp>
#include "native_storage_fixture.hpp"
namespace {
namespace d=duckdb;
using namespace lemo;
using namespace lemo::storage_test;
class S3EngineContract : public Directory {
protected:
    std::shared_ptr<StorageState> state_=std::make_shared<StorageState>();
    std::unique_ptr<DuckDBExecutor> db_;
    fs::path source_;
    void SetUp() override {
        Directory::SetUp();source_=root_/"source";write(source_,std::string(150000,'z'));db_=std::make_unique<DuckDBExecutor>((root_/"spill").string());
        environment_.set("AWS_ACCESS_KEY_ID","unit-key");environment_.set("AWS_SECRET_ACCESS_KEY","unit-secret");environment_.set("AWS_SESSION_TOKEN",{});
        environment_.set("AWS_REGION","us-east-1");environment_.set("LEMO_STORAGE_S3_ENDPOINT","unit.invalid:9000");
        environment_.set("LEMO_STORAGE_S3_SSL_ENABLED","false");environment_.set("LEMO_STORAGE_S3_URL_STYLE","path");
        db_->register_file_system("storage-unit-object",std::make_unique<StorageFileSystem>(state_));
    }
    void TearDown() override {db_.reset();Directory::TearDown();}
};
TEST_F(S3EngineContract, NativeUploadHasHandleLocalPolicyAndExactEncodedBytes) {
    const auto receipt=fingerprint_local_file(source_);std::atomic<bool> stop{false};bool dispatched=false;
    const auto result=publish_s3_result(*db_,source_,"s3://bucket/result",receipt,stop,dispatched);
    EXPECT_TRUE(dispatched);
    EXPECT_EQ(result.bytes,receipt.bytes);
    EXPECT_EQ(result.sha256,receipt.sha256);
    EXPECT_EQ(state_->uploaded,std::string(150000,'z'));
    EXPECT_EQ(state_->writes,3u);
    EXPECT_EQ(state_->synced,1u);
    EXPECT_EQ(state_->aborted,0u);
    EXPECT_EQ(state_->retries,0u);
    EXPECT_NE(state_->headers.find("If-None-Match"),std::string::npos);
    EXPECT_NE(state_->headers.find(fingerprint_bytes("s3://bucket/result").sha256),std::string::npos);
    std::string global;db_->query("SELECT current_setting('extra_http_headers')::VARCHAR",[&](duckdb_data_chunk chunk){global=reinterpret_cast<d::DataChunk *>(chunk)->GetValue(0,0).GetValue<std::string>();return true;});
    EXPECT_EQ(global.find("If-None-Match"),std::string::npos);
}
struct FailureCase {const char *name;StorageState::Failure failure;};
class S3EngineFailure : public S3EngineContract,public testing::WithParamInterface<FailureCase> {};
TEST_P(S3EngineFailure, FailureAbortsHandleAndRetainsCorrectOwnershipState) {
    state_->failure=GetParam().failure;const auto receipt=fingerprint_local_file(source_);std::atomic<bool> stop{false};bool dispatched=false;
    if(GetParam().failure==StorageState::Failure::Conflict) EXPECT_THROW(publish_s3_result(*db_,source_,"s3://bucket/result",receipt,stop,dispatched),S3ObjectExists);
    else EXPECT_THROW(publish_s3_result(*db_,source_,"s3://bucket/result",receipt,stop,dispatched),PublicationUncertain);
    EXPECT_EQ(dispatched,GetParam().failure!=StorageState::Failure::Conflict);
    EXPECT_EQ(state_->aborted,1u);
    EXPECT_EQ(read(source_),std::string(150000,'z'));
}
INSTANTIATE_TEST_SUITE_P(UploadFailures,S3EngineFailure,testing::Values(
    FailureCase{"Write",StorageState::Failure::Write},FailureCase{"Sync",StorageState::Failure::Sync},
    FailureCase{"Conflict",StorageState::Failure::Conflict},FailureCase{"ConflictWithSecondaryFailure",StorageState::Failure::SecondaryConflict}),
    [](const testing::TestParamInfo<FailureCase> &value){return value.param.name;});
TEST_F(S3EngineContract, SourceFingerprintMismatchRefusesBeforeRemoteOpen) {
    std::atomic<bool> stop{false};bool dispatched=true;
    EXPECT_THROW(publish_s3_result(*db_,source_,"s3://bucket/result",{1,std::string(64,'0')},stop,dispatched),std::runtime_error);
    EXPECT_FALSE(dispatched);
    EXPECT_EQ(state_->opened,0u);
}
TEST_F(S3EngineContract, CancellationDuringWriteAbortsAndKeepsUnknownPublication) {
    std::atomic<bool> stop{false};state_->during=[&]{stop=true;};bool dispatched=false;
    EXPECT_THROW(publish_s3_result(*db_,source_,"s3://bucket/result",fingerprint_local_file(source_),stop,dispatched),PublicationUncertain);
    EXPECT_TRUE(dispatched);
    EXPECT_EQ(state_->aborted,1u);
}
TEST_F(S3EngineContract, MetadataFileIoRejectsSelectorsBeforeCreatingPrivateExecutor) {
    // S3FileIO creates its own executor, so this verifies its pure identity here;
    // the native publication fixture above does not masquerade as that connection.
    S3FileIO io;
    EXPECT_EQ(io.canonical_uri("s3://bucket/metadata"),"s3://bucket/metadata");
    EXPECT_EQ(io.scan_location("s3://bucket/metadata"),"s3://bucket/metadata");
    EXPECT_THROW(io.read_metadata("s3://bucket/*"),std::invalid_argument);
}
}
int main(int argc,char **argv) {lemo::test::initialize_googletest(argc,argv);return RUN_ALL_TESTS();}
