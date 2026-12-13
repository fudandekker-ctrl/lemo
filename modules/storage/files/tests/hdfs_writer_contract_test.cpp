#include "storage_fixture.hpp"
#include "lemo/storage/hdfs_writer.hpp"
struct WriterState {
    bool fail_new=false,fail_ready=false,fail_write=false,fail_close=false,owned=true,uncertain=false,drained=false;
    unsigned created=0,freed=0,cancelled=0,ready=0,writes=0,closed=0;
    std::string bytes,path;
};
static std::shared_ptr<WriterState> writer_state;
struct LemoWriter {std::shared_ptr<WriterState> state;};
extern "C" {
LemoWriter *lemo_hdfs_new(const char *,const char *,const char *,const char *path) {
    if(writer_state->fail_new)return nullptr;
    ++writer_state->created;writer_state->path=path;return new LemoWriter{writer_state};
}
int lemo_hdfs_ready(LemoWriter *writer) {++writer->state->ready;return writer->state->fail_ready?1:0;}
int lemo_hdfs_write(LemoWriter *writer,const unsigned char *bytes,size_t count) {
    ++writer->state->writes;if(writer->state->fail_write)return 1;
    writer->state->bytes.append(reinterpret_cast<const char *>(bytes),count);return 0;
}
int lemo_hdfs_close(LemoWriter *writer) {++writer->state->closed;return writer->state->fail_close?1:0;}
void lemo_hdfs_cancel(LemoWriter *writer) {++writer->state->cancelled;writer->state->drained=true;}
const char *lemo_hdfs_error(const LemoWriter *) {return "native writer fixture failure";}
bool lemo_hdfs_drained(const LemoWriter *writer) {return writer->state->drained;}
uint64_t lemo_hdfs_file_id(const LemoWriter *) {return 19;}
bool lemo_hdfs_owned(const LemoWriter *writer) {return writer->state->owned;}
bool lemo_hdfs_uncertain(const LemoWriter *writer) {return writer->state->uncertain;}
void lemo_hdfs_free(LemoWriter *writer) {++writer->state->freed;delete writer;}
}
#define LEMO_WITH_HDFS_WRITER 1
#include "../src/hdfs_writer.cpp"
#undef LEMO_WITH_HDFS_WRITER
namespace {
using namespace lemo;
class HdfsWriterContract : public testing::Test {
protected:
    void SetUp() override {writer_state=std::make_shared<WriterState>();}
    void TearDown() override {EXPECT_EQ(writer_state->created,writer_state->freed);writer_state.reset();}
};
TEST_F(HdfsWriterContract, WrapperForwardsEncodedBytesAndBridgeOwnershipFacts) {
    EXPECT_TRUE(native_hdfs_writer_available());
    {
        NativeHdfsWriter writer("hdfs://warehouse","configuration","user","/result");writer.ready();
        writer.append("a\0b",3);writer.append(nullptr,0);
        EXPECT_EQ(writer_state->bytes,std::string("a\0b",3));
    EXPECT_EQ(writer_state->writes,1u);
    EXPECT_EQ(writer_state->path,"/result");
        EXPECT_EQ(writer.file_id(),19u);
    EXPECT_TRUE(writer.owns_file());
    EXPECT_FALSE(writer.creation_uncertain());
    EXPECT_FALSE(writer.drained());
        writer_state->owned=false;writer_state->uncertain=true;
    EXPECT_FALSE(writer.owns_file());
    EXPECT_TRUE(writer.creation_uncertain());
        writer.close();
    EXPECT_EQ(writer_state->closed,1u);writer.request_stop();
    EXPECT_TRUE(writer.drained());
    }
    EXPECT_EQ(writer_state->created,1u);
    EXPECT_EQ(writer_state->freed,1u);
    EXPECT_GE(writer_state->cancelled,1u);
}
struct FailureCase {const char *name;int operation;};
class HdfsWriterFailure : public HdfsWriterContract,public testing::WithParamInterface<FailureCase> {};
TEST_P(HdfsWriterFailure, BridgeErrorsRetainDiagnosticAndStillCancelAndFree) {
    writer_state->fail_ready=GetParam().operation==0;writer_state->fail_write=GetParam().operation==1;writer_state->fail_close=GetParam().operation==2;
    {
        NativeHdfsWriter writer("hdfs://warehouse","configuration","user","/result");
        try {
            if(GetParam().operation==0)writer.ready();else if(GetParam().operation==1)writer.append("x",1);else writer.close();
            FAIL()<<"bridge failure ignored";
        } catch(const std::runtime_error &error) {EXPECT_EQ(std::string(error.what()),"native writer fixture failure");}
    }
    EXPECT_EQ(writer_state->cancelled,1u);
    EXPECT_EQ(writer_state->freed,1u);
}
INSTANTIATE_TEST_SUITE_P(BridgeFailures,HdfsWriterFailure,testing::Values(
    FailureCase{"Ready",0},FailureCase{"Append",1},FailureCase{"Close",2}),
    [](const testing::TestParamInfo<FailureCase> &value){return value.param.name;});
TEST_F(HdfsWriterContract, NullNonemptyAppendRefusesBeforeBridgeDispatch) {
    NativeHdfsWriter writer("hdfs://warehouse","configuration","user","/result");
    EXPECT_THROW(writer.append(nullptr,1),std::invalid_argument);
    EXPECT_EQ(writer_state->writes,0u);
    writer.append("x",1);
    EXPECT_EQ(writer_state->bytes,"x");
}
TEST_F(HdfsWriterContract, FailedBridgeConstructionHasNoUnownedHandleToFree) {
    writer_state->fail_new=true;
    EXPECT_THROW(NativeHdfsWriter("hdfs://warehouse","configuration","user","/result"),std::runtime_error);
    EXPECT_EQ(writer_state->created,0u);
    EXPECT_EQ(writer_state->freed,0u);
}
}
int main(int argc,char **argv) {lemo::test::initialize_googletest(argc,argv);return RUN_ALL_TESTS();}
