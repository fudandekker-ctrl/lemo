#include "storage_fixture.hpp"
#include "native_storage_fixture.hpp"
#define configure_s3 configure_metadata_fixture
#include "../src/file_io_engine.cpp"
#undef configure_s3
namespace lemo {
namespace {
std::shared_ptr<storage_test::StorageState> metadata_state;
unsigned configure_calls=0;
}
void configure_metadata_fixture(DuckDBExecutor &executor) {
    ++configure_calls;
    executor.register_file_system("storage-unit-metadata",std::make_unique<storage_test::StorageFileSystem>(metadata_state));
}
}
namespace {
using namespace lemo;
using namespace lemo::storage_test;
struct MetadataCase {const char *name;size_t size;bool valid;};
class S3Metadata : public Directory,public testing::WithParamInterface<MetadataCase> {
    void SetUp() override {Directory::SetUp();lemo::metadata_state=std::make_shared<StorageState>();lemo::configure_calls=0;}
    void TearDown() override {lemo::metadata_state.reset();Directory::TearDown();}
};
TEST_P(S3Metadata, PrivateExecutorReturnsExactlyOneBoundedObjectOrRefuses) {
    S3FileIO io;lemo::metadata_state->bytes=std::string(GetParam().size,'x');
    if(GetParam().valid) EXPECT_EQ(io.read_metadata("s3://bucket/metadata"),lemo::metadata_state->bytes);
    else EXPECT_THROW(io.read_metadata("s3://bucket/metadata"),std::runtime_error);
    EXPECT_EQ(lemo::configure_calls,1u);
    EXPECT_GE(lemo::metadata_state->opened,1u);
}
INSTANTIATE_TEST_SUITE_P(MetadataLimits,S3Metadata,testing::Values(
    MetadataCase{"Empty",0,false},MetadataCase{"OneByte",1,true},MetadataCase{"AtLimit",8388608,true},MetadataCase{"AboveLimit",8388609,false}),
    [](const testing::TestParamInfo<MetadataCase> &value){return value.param.name;});
}
int main(int argc,char **argv) {lemo::test::initialize_googletest(argc,argv);return RUN_ALL_TESTS();}
