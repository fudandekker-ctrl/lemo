#include "storage_fixture.hpp"
#include "lemo/storage/uri.hpp"
#include "lemo/storage/hdfs.hpp"
#include "lemo/storage/file_io.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/common/managed_buffer.hpp"
#include <sys/stat.h>
namespace {
using namespace lemo;
using namespace lemo::storage_test;
struct UriCase { const char *name;std::string uri;bool valid; };
class StorageUri : public testing::TestWithParam<UriCase> {};
TEST_P(StorageUri, ExactObjectIdentity) {
    const auto &value=GetParam();
    if(value.valid) EXPECT_NO_THROW(validate_object_uri(value.uri));
    else EXPECT_THROW(validate_object_uri(value.uri),std::invalid_argument);
}
INSTANTIATE_TEST_SUITE_P(ObjectUris,StorageUri,testing::Values(
    UriCase{"S3QuotedKey","s3://bucket/key with 'quote'",true},
    UriCase{"S3EmptyBucket","s3:///key",false},UriCase{"S3UppercaseBucket","s3://Bucket/key",false},
    UriCase{"S3Query","s3://bucket/key?version=1",false},UriCase{"S3Fragment","s3://bucket/key#fragment",false},
    UriCase{"S3Glob","s3://bucket/*",false},UriCase{"S3Nul",std::string("s3://bucket/k\0tail",18),false},
    UriCase{"HdfsAuthorityPort","hdfs://host:8020/key",true},UriCase{"HdfsLeadingPortZero","hdfs://host:08020/key",false},
    UriCase{"HdfsPortOverflow","hdfs://host:65536/key",false},UriCase{"HdfsDotSegment","hdfs://host/a/../b",false},
    UriCase{"HdfsDuplicateSlash","hdfs://host/a//b",false},UriCase{"HdfsTrailingSlash","hdfs://host/a/",false},
    UriCase{"HdfsBadAuthority","hdfs://-host/a",false},UriCase{"FileQuotedPath","file:///tmp/a 'quoted'",true},
    UriCase{"FileHost","file://host/tmp/a",false},UriCase{"FileEscape","file:///tmp/a%20b",false},
    UriCase{"FileEmpty","file:///",false},UriCase{"UnknownScheme","https://host/a",false}),
    [](const testing::TestParamInfo<UriCase> &value){return value.param.name;});
struct RootCase { const char *name;std::optional<std::string> mode,root,expected,warehouse = {}; };
class StorageRoot : public testing::TestWithParam<RootCase> {};
TEST_P(StorageRoot, ResultStorageModeHasExplicitRootContract) {
    Environment env;env.set("LEMO_STORAGE_RESULT_MODE",GetParam().mode);env.set("LEMO_STORAGE_RESULT_ROOT_URI",GetParam().root);
    env.set("LEMO_METADATA_WAREHOUSE_URI", GetParam().warehouse);
    if(GetParam().expected) EXPECT_EQ(query_result_storage_root(),*GetParam().expected);
    else EXPECT_THROW(query_result_storage_root(),std::invalid_argument);
}
INSTANTIATE_TEST_SUITE_P(ResultRoots,StorageRoot,testing::Values(
    RootCase{"DefaultLocal",{}, {},""},RootCase{"ExplicitLocal","local",{},""},
    RootCase{"LocalRejectsRoot","local","s3://bucket/key",{}},RootCase{"UnknownMode","remote",{},{}},
    RootCase{"ClusterRequiresRoot","cluster",{},{}},RootCase{"ClusterS3","cluster","s3://bucket/results/","s3://bucket/results"},
    RootCase{"ClusterHdfs","cluster","hdfs://host/results","hdfs://host/results"},
    RootCase{"ImplicitHdfs",{},{},"hdfs://host/wh-query-results","hdfs://host/wh"},
    RootCase{"ImplicitS3",{},{},"s3://bucket/base/wh-query-results","s3://bucket/base/wh"},
    RootCase{"ExplicitRoot",{},"s3://bucket/results/","s3://bucket/results","s3://bucket/wh"},
    RootCase{"RootOnly",{},"hdfs://host/results","hdfs://host/results"},
    RootCase{"LocalWarehouse",{},{},"","/data/warehouse"},
    RootCase{"ExplicitLocalOverridesWarehouse","local",{},"","hdfs://host/wh"},
    RootCase{"RejectNested",{},"hdfs://host/wh/results",{},"hdfs://host/wh"},
    RootCase{"RejectAncestor",{},"s3://bucket/data",{},"s3://bucket/data/wh"},
    RootCase{"RejectEqual",{},"hdfs://host/wh/",{},"hdfs://host/wh"},
    RootCase{"RejectInvalidOverride",{},"/",{},"hdfs://host/wh"},
    RootCase{"ClusterRejectsFile","cluster","file:///tmp/results",{}}),
    [](const testing::TestParamInfo<RootCase> &value){return value.param.name;});
class LocalMetadata : public Directory,public testing::WithParamInterface<size_t> {};
TEST_P(LocalMetadata, MetadataByteBudgetIsExactAndBinarySafe) {
    const auto size=GetParam();std::string bytes(size,'x');if(size>3)bytes[2]='\0';
    const auto file=root_/"metadata 'quoted'";write(file,bytes);LocalFileIO io;
    if(!size) EXPECT_THROW(io.read_metadata(file.string()),std::runtime_error);
    else if(size>8*1024*1024) EXPECT_THROW(io.read_metadata(file.string()),IcebergManifestScanLimit);
    else EXPECT_EQ(io.read_metadata("file://"+file.string()),bytes);
}
INSTANTIATE_TEST_SUITE_P(MetadataSizes,LocalMetadata,testing::Values(size_t(0),size_t(1),size_t(8*1024*1024),size_t(8*1024*1024+1)),
    [](const testing::TestParamInfo<size_t> &value){return "Bytes"+std::to_string(value.param);});
class LocalPublication : public Directory {};
TEST_F(LocalPublication, ManagedBufferPublishesOwnedImmutableBinaryBytes) {
    const std::string bytes("a\0b",3);MemoryManagedBuffer buffer(bytes);
    const auto output=publish_local_buffer(buffer,root_/"output");
    EXPECT_EQ(output.bytes,3u);
    EXPECT_EQ(read(output.path),bytes);
    struct stat status{};
    ASSERT_EQ(::stat(output.path.c_str(),&status),0);
    EXPECT_EQ(status.st_mode&0222,0u);
    EXPECT_THROW(publish_local_buffer(buffer,output.path),std::system_error);
    EXPECT_EQ(read(output.path),bytes);
}
TEST_F(LocalPublication, BufferReadFailureRemovesPrivateStagingAndPreservesDestinationDomain) {
    struct Failure {};
    class Broken final : public ManagedBuffer {
    public:
        uint64_t size() const override {return 100000;}
        void read(uint64_t,void *,uint64_t) const override {throw Failure{};}
    } broken;
    EXPECT_THROW(publish_local_buffer(broken,root_/"output"),Failure);
    EXPECT_FALSE(fs::exists(root_/"output"));
    EXPECT_TRUE(fs::is_empty(root_));
    EXPECT_EQ(publish_local_bytes("healthy",root_/"output").bytes,7u);
    EXPECT_EQ(read(root_/"output"),"healthy");
}
struct PathCase {const char *name;std::string path;};
class PublicationPath : public Directory,public testing::WithParamInterface<PathCase> {};
TEST_P(PublicationPath, RejectsInvalidDestinationWithoutStaging) {
    const auto &path=GetParam().path;
    EXPECT_THROW(publish_local_bytes("bytes",path),std::invalid_argument);
    EXPECT_TRUE(fs::is_empty(root_));
}
INSTANTIATE_TEST_SUITE_P(InvalidDestinations,PublicationPath,testing::Values(
    PathCase{"Relative","relative"},PathCase{"DotDot","/tmp/a/../b"},PathCase{"Directory","/"},
    PathCase{"EmbeddedNul",std::string("/tmp/a\0b",8)}),
    [](const testing::TestParamInfo<PathCase> &value){return value.param.name;});
TEST_F(LocalPublication, AdoptionRejectsSamePathWithoutMutatingSource) {
    const auto source=root_/"source";write(source,"original");
    EXPECT_THROW(adopt_local_file(source,source),std::invalid_argument);
    EXPECT_EQ(read(source),"original");
}
TEST_F(LocalPublication, SymlinkParentCannotRedirectPublication) {
    const auto private_dir=root_/"private",link=root_/"link";fs::create_directory(private_dir);fs::create_directory_symlink(private_dir,link);
    EXPECT_THROW(publish_local_bytes("bytes",link/"output"),std::system_error);
    EXPECT_FALSE(fs::exists(private_dir/"output"));
}
}
int main(int argc,char **argv) {lemo::test::initialize_googletest(argc,argv);return RUN_ALL_TESTS();}
