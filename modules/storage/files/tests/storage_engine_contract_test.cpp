#include "storage_fixture.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/storage/file_io_engine.hpp"
#include "lemo/storage/hdfs_native_backend.hpp"
#include "lemo/storage/hdfs_writer.hpp"
namespace {
using namespace lemo;
using namespace lemo::storage_test;
class StorageEngine : public Directory {
protected:
    std::unique_ptr<DuckDBExecutor> db_;
    void SetUp() override {Directory::SetUp();db_=std::make_unique<DuckDBExecutor>((root_/"spill").string());}
    void TearDown() override {db_.reset();Directory::TearDown();}
};
TEST_F(StorageEngine, LocalScanLocationsAreLeasedAndPermanentStopDoesNotAffectExecutor) {
    const auto file=root_/"input";write(file,"abc");StorageScanSession session(*db_,{"file://"+file.string()});
    EXPECT_EQ(session.location("file://"+file.string()),file.string());
    EXPECT_FALSE(session.read_stats());
    EXPECT_THROW(session.location("hdfs://warehouse/not-prepared"),std::invalid_argument);
    session.request_stop();session.request_stop();
    EXPECT_THROW(session.location("file://"+file.string()),Cancelled);
    EXPECT_EQ(db_->query("SELECT 42").rows,1u);
}
TEST_F(StorageEngine, MissingSharedLocalInputRefusesBeforeScanSessionConstruction) {
    EXPECT_THROW((StorageScanSession(*db_,{"file://"+(root_/"absent").string()})),std::runtime_error);
    EXPECT_EQ(db_->query("SELECT 42").rows,1u);
}
TEST_F(StorageEngine, HttpfsConfigurationIsRetrySafeAndDoesNotDisableSignatureChecks) {
    configure_httpfs(*db_);configure_httpfs(*db_);
    EXPECT_EQ(db_->query("SELECT 1 WHERE NOT current_setting('allow_unsigned_extensions')").rows,1u);
    EXPECT_EQ(db_->query("SELECT extension_name FROM duckdb_extensions() WHERE extension_name='httpfs' AND loaded AND install_mode='STATICALLY_LINKED'").rows,1u);
}
struct ConfigurationCase {const char *name,*key,*value;};
class StorageConfiguration : public StorageEngine,public testing::WithParamInterface<ConfigurationCase> {};
TEST_P(StorageConfiguration, InvalidS3ConfigurationDoesNotCreateSecretAndFailureIsRetryable) {
    environment_.set("AWS_ACCESS_KEY_ID","unit-key");environment_.set("AWS_SECRET_ACCESS_KEY","unit-secret");
    environment_.set("AWS_SESSION_TOKEN",{});environment_.set("AWS_REGION","us-east-1");
    environment_.set("LEMO_STORAGE_S3_ENDPOINT","unit.invalid");environment_.set("LEMO_STORAGE_S3_SSL_ENABLED","false");environment_.set("LEMO_STORAGE_S3_URL_STYLE","path");
    const auto &value=GetParam();environment_.set(value.key,value.value);
    EXPECT_THROW(configure_s3(*db_),std::exception);
    EXPECT_EQ(db_->query("SELECT name FROM duckdb_secrets() WHERE name='lemo_s3'").rows,0u);
    environment_.set("AWS_ACCESS_KEY_ID","unit-key");environment_.set("AWS_SECRET_ACCESS_KEY","unit-secret");
    environment_.set("LEMO_STORAGE_S3_SSL_ENABLED","false");environment_.set("LEMO_STORAGE_S3_URL_STYLE","path");
    EXPECT_NO_THROW(configure_s3(*db_));
    EXPECT_NO_THROW(configure_s3(*db_));
    EXPECT_EQ(db_->query("SELECT name FROM duckdb_secrets() WHERE name='lemo_s3'").rows,1u);
}
INSTANTIATE_TEST_SUITE_P(ConfigurationErrors,StorageConfiguration,testing::Values(
    ConfigurationCase{"IncompleteCredentials","AWS_SECRET_ACCESS_KEY",""},ConfigurationCase{"Ssl","LEMO_STORAGE_S3_SSL_ENABLED","invalid"},
    ConfigurationCase{"UrlStyle","LEMO_STORAGE_S3_URL_STYLE","invalid"}),
    [](const testing::TestParamInfo<ConfigurationCase> &value){return value.param.name;});
TEST_F(StorageEngine, NativeBackendSelectionIsExplicitAndUnknownValuesRefuse) {
    environment_.set("LEMO_STORAGE_HDFS_READ_BACKEND","webhdfs");
    EXPECT_TRUE(hdfs_backend_uses_webhdfs());
    environment_.set("LEMO_STORAGE_HDFS_READ_BACKEND","libhdfspp");
    EXPECT_FALSE(hdfs_backend_uses_webhdfs());
    environment_.set("LEMO_STORAGE_HDFS_READ_BACKEND","unknown");
    EXPECT_THROW(hdfs_backend_uses_webhdfs(),std::invalid_argument);
}
TEST_F(StorageEngine, DisabledNativeAdaptersRefuseRatherThanSilentlyFallback) {
    if(!native_hdfs_writer_available()) EXPECT_THROW(NativeHdfsWriter("hdfs://warehouse","config","user","/path"),std::runtime_error);
    try {
        auto native=native_hdfs_backend("127.0.0.1:1","warehouse","user");
        native->request_stop();
    EXPECT_THROW(native->stat("hdfs://warehouse/path"),Cancelled);
    } catch(const std::runtime_error &error) {EXPECT_EQ(std::string(error.what()),"libhdfspp backend was not built");}
}
}
int main(int argc,char **argv) {lemo::test::initialize_googletest(argc,argv);return RUN_ALL_TESTS();}
