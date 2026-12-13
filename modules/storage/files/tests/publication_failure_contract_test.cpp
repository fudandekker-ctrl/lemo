#include "storage_fixture.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <cerrno>
#include <fcntl.h>
namespace {
unsigned sync_calls=0;
unsigned fail_sync_call=0;
bool fail_stage_unlink=false,fail_source_unlink=false;
}
int storage_fixture_fsync(int descriptor) {
    if(++sync_calls==fail_sync_call) {errno=EIO;return -1;}
    return ::fsync(descriptor);
}
int storage_fixture_unlinkat(int directory,const char *name,int flags) {
    const std::string path=name;
    if((fail_stage_unlink && path.rfind(".lemo-publish-",0)==0) || (fail_source_unlink && path=="source")) {
        fail_stage_unlink=false;fail_source_unlink=false;errno=EIO;return -1;
    }
    return ::unlinkat(directory,name,flags);
}
#define fsync storage_fixture_fsync
#define unlinkat storage_fixture_unlinkat
#include "../src/immutable_file.cpp"
#undef fsync
#undef unlinkat
namespace {
using namespace lemo;
using namespace lemo::storage_test;
struct FailureCase {const char *name;bool adopt;unsigned sync;bool stage_unlink,source_unlink,visible,source_remains;};
class PublicationFailure : public Directory,public testing::WithParamInterface<FailureCase> {
    void SetUp() override {Directory::SetUp();sync_calls=0;fail_sync_call=0;fail_stage_unlink=false;fail_source_unlink=false;}
};
TEST_P(PublicationFailure, DurabilityFailurePreservesVisibilityAndOwnershipEvidence) {
    const auto source=root_/"source",destination=root_/"destination";write(source,"original");
    const auto &value=GetParam();fail_sync_call=value.sync;fail_stage_unlink=value.stage_unlink;fail_source_unlink=value.source_unlink;
    const auto publish=[&] {if(value.adopt)adopt_local_file(source,destination);else publish_local_file(source,destination);};
    if(value.visible) EXPECT_THROW(publish(),PublicationUncertain);
    else EXPECT_THROW(publish(),std::system_error);
    EXPECT_EQ(fs::exists(destination),value.visible);
    EXPECT_EQ(fs::exists(source),value.source_remains);
    if(value.visible) EXPECT_EQ(read(destination),"original");
    if(value.source_remains) EXPECT_EQ(read(source),"original");
    for(const auto &entry:fs::directory_iterator(root_)) EXPECT_NE(entry.path().filename().string().rfind(".lemo-publish-",0),0u);
    // Disable injection before fixture cleanup; an uncertain destination is
    // deliberately retained until this test's owner finishes inspecting it.
    fail_sync_call=0;fail_stage_unlink=false;fail_source_unlink=false;
}
INSTANTIATE_TEST_SUITE_P(PublicationBoundaries,PublicationFailure,testing::Values(
    FailureCase{"CopyFileSync",false,1,false,false,false,true},
    FailureCase{"CopyDirectorySync",false,2,false,false,true,true},
    FailureCase{"CopyStagingCleanup",false,0,true,false,true,true},
    FailureCase{"AdoptFileSync",true,1,false,false,false,true},
    FailureCase{"AdoptDestinationSync",true,2,false,false,true,true},
    FailureCase{"AdoptSourceCleanup",true,0,false,true,true,true},
    FailureCase{"AdoptSourceDirectorySync",true,3,false,false,true,false}),
    [](const testing::TestParamInfo<FailureCase> &value){return value.param.name;});
}
int main(int argc,char **argv) {lemo::test::initialize_googletest(argc,argv);return RUN_ALL_TESTS();}
