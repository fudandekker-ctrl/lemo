#include "storage_fixture.hpp"
#include "curl_fixture.hpp"
// Compile the production translation unit against the narrow easy-API fake.
// No business logic is copied and no production target changes its transport.
#include "../src/s3_write.cpp"
namespace {
using namespace lemo;
using namespace lemo::storage_test;
namespace http=lemo::storage_test::http;
const std::string digest="ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
const std::string object="s3://bucket/a 'quoted'.parquet";
class S3Contract : public Directory {
protected:
    fs::path source_;
    void SetUp() override {
        Directory::SetUp();source_=root_/"source";write(source_,"abc");http::reset();
        environment_.set("AWS_ACCESS_KEY_ID","unit-key");environment_.set("AWS_SECRET_ACCESS_KEY","unit-secret");
        environment_.set("AWS_SESSION_TOKEN",{});environment_.set("AWS_REGION","us-east-1");
        environment_.set("LEMO_STORAGE_S3_ENDPOINT","unit.invalid:9000");environment_.set("LEMO_STORAGE_S3_SSL_ENABLED","false");
        environment_.set("LEMO_STORAGE_S3_URL_STYLE","path");environment_.set("LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED","true");
    }
    void TearDown() override {
        EXPECT_EQ(http::unexpected,0u);
    EXPECT_TRUE(http::responses.empty());
        EXPECT_TRUE(http::handles.empty());Directory::TearDown();
    }
};
struct PutCase {const char *name;long status;CURLcode code;};
class S3Publish : public S3Contract,public testing::WithParamInterface<PutCase> {};
TEST_P(S3Publish, ConditionalPutReturnsReceiptConflictOrUnknownWithoutDelete) {
    const auto &value=GetParam();http::responses.push_back({value.status,{}, {},value.code});
    bool dispatched=true;
    if(value.status==200 && value.code==CURLE_OK) {
        const auto receipt=publish_s3_file(source_,object,nullptr,std::string(64,'a'),&dispatched);
        EXPECT_EQ(receipt.uri,object);
    EXPECT_EQ(receipt.bytes,3u);
    EXPECT_EQ(receipt.sha256,digest);
    } else if(value.status==412 && value.code==CURLE_OK) EXPECT_THROW(publish_s3_file(source_,object,nullptr,{},&dispatched),S3ObjectExists);
    else EXPECT_THROW(publish_s3_file(source_,object,nullptr,{},&dispatched),PublicationUncertain);
    EXPECT_TRUE(dispatched);
    ASSERT_EQ(http::requests.size(),1u);
    const auto &request=http::requests[0];
    EXPECT_EQ(request.method,"PUT");
    EXPECT_EQ(request.upload,"abc");
    EXPECT_EQ(request.url,"http://unit.invalid:9000/bucket/a%20%27quoted%27.parquet");
    EXPECT_NE(std::find(request.headers.begin(),request.headers.end(),"If-None-Match: *"),request.headers.end());
    EXPECT_EQ(read(source_),"abc");
}
INSTANTIATE_TEST_SUITE_P(PutOutcomes,S3Publish,testing::Values(
    PutCase{"Acknowledged",200,CURLE_OK},PutCase{"Conflict",412,CURLE_OK},PutCase{"ServerFailure",500,CURLE_OK},
    PutCase{"TransportFailure",0,CURLE_COULDNT_CONNECT}),[](const testing::TestParamInfo<PutCase> &value){return value.param.name;});
TEST_F(S3Contract, CancellationBeforeDispatchCannotCreateObject) {
    std::atomic<bool> stop{true};bool dispatched=true;
    EXPECT_THROW(publish_s3_file(root_/"absent",object,&stop,{},&dispatched),Cancelled);
    EXPECT_FALSE(dispatched);
    EXPECT_TRUE(http::requests.empty());
}
TEST_F(S3Contract, CancellationAfterDispatchRetainsUnknownOwnership) {
    std::atomic<bool> stop{false};bool dispatched=false;
    http::Response response;response.during=[&]{stop=true;};http::responses.push_back(std::move(response));
    EXPECT_THROW(publish_s3_file(source_,object,&stop,{},&dispatched),PublicationUncertain);
    EXPECT_TRUE(dispatched);
    ASSERT_EQ(http::requests.size(),1u);
    EXPECT_EQ(http::requests[0].method,"PUT");
}
TEST_F(S3Contract, SourceMutationAfterAcknowledgementCannotReturnReceipt) {
    http::Response response;response.during=[&]{write(source_,"changed");};http::responses.push_back(std::move(response));
    bool dispatched=false;
    EXPECT_THROW(publish_s3_file(source_,object,nullptr,{},&dispatched),PublicationUncertain);
    EXPECT_TRUE(dispatched);
    ASSERT_EQ(http::requests.size(),1u);
}
struct ConfigurationCase {const char *name,*key,*value;};
class S3Configuration : public S3Contract,public testing::WithParamInterface<ConfigurationCase> {};
TEST_P(S3Configuration, InvalidConfigurationRefusesBeforeDispatch) {
    const auto &value=GetParam();environment_.set(value.key,value.value);bool dispatched=true;
    if(std::string(value.key)=="LEMO_STORAGE_S3_SSL_ENABLED")
        EXPECT_THROW(publish_s3_file(source_,object,nullptr,{},&dispatched),std::invalid_argument);
    else EXPECT_THROW(publish_s3_file(source_,object,nullptr,{},&dispatched),std::runtime_error);
    EXPECT_FALSE(dispatched);
    EXPECT_TRUE(http::requests.empty());
}
INSTANTIATE_TEST_SUITE_P(ConfigurationErrors,S3Configuration,testing::Values(
    ConfigurationCase{"InvalidSsl","LEMO_STORAGE_S3_SSL_ENABLED","yes"},
    ConfigurationCase{"InvalidStyle","LEMO_STORAGE_S3_URL_STYLE","virtual"},
    ConfigurationCase{"InvalidRegion","AWS_REGION","region\nsecret"},
    ConfigurationCase{"EndpointHasPath","LEMO_STORAGE_S3_ENDPOINT","host/path"},
    ConfigurationCase{"MissingSecret","AWS_SECRET_ACCESS_KEY",""}),
    [](const testing::TestParamInfo<ConfigurationCase> &value){return value.param.name;});
struct VerifyCase {const char *name;long status;std::string body;bool equal;};
class S3Verify : public S3Contract,public testing::WithParamInterface<VerifyCase> {};
TEST_P(S3Verify, FileVerificationComparesExactBytesAndDoesNotMutateObject) {
    const auto &value=GetParam();http::responses.push_back({value.status,value.body});
    EXPECT_EQ(verify_s3_file(source_,object),value.equal);
    ASSERT_EQ(http::requests.size(),1u);
    EXPECT_EQ(http::requests[0].method,"GET");
    EXPECT_EQ(read(source_),"abc");
}
TEST_P(S3Verify, ReceiptVerificationUsesIndependentFixedDigest) {
    const auto &value=GetParam();http::responses.push_back({value.status,value.body});
    EXPECT_EQ(verify_s3_receipt(object,{3,digest}),value.equal);
    ASSERT_EQ(http::requests.size(),1u);
    EXPECT_EQ(http::requests[0].method,"GET");
}
INSTANTIATE_TEST_SUITE_P(VerificationBytes,S3Verify,testing::Values(
    VerifyCase{"Exact",200,"abc",true},VerifyCase{"Changed",200,"abd",false},VerifyCase{"Short",200,"ab",false},
    VerifyCase{"Long",200,"abcd",false},VerifyCase{"Absent",404,"not an object",false}),
    [](const testing::TestParamInfo<VerifyCase> &value){return value.param.name;});
TEST_F(S3Contract, ReceiptOwnershipTokenMustMatchReturnedMetadata) {
    http::responses.push_back({200,"abc",{"x-amz-meta-lemo-publication: other"}});
    EXPECT_FALSE(verify_s3_receipt(object,{3,digest},"expected"));
    http::responses.push_back({200,"abc",{"x-amz-meta-lemo-publication: expected"}});
    EXPECT_TRUE(verify_s3_receipt(object,{3,digest},"expected"));
}
struct RemovalCase {const char *name;long status;};
class S3Remove : public S3Contract,public testing::WithParamInterface<RemovalCase> {};
TEST_P(S3Remove, DeleteUsesEtagFromVerifiedGetAndNeverRetriesUnconditionally) {
    http::responses.push_back({200,"abc",{"ETag: \"known\""}});http::responses.push_back({GetParam().status});
    if(GetParam().status==204) EXPECT_EQ(remove_s3_receipt(object,{3,digest}),S3Removal::Removed);
    else if(GetParam().status==404) EXPECT_EQ(remove_s3_receipt(object,{3,digest}),S3Removal::AlreadyAbsent);
    else if(GetParam().status==412) EXPECT_THROW(remove_s3_receipt(object,{3,digest}),std::runtime_error);
    else EXPECT_THROW(remove_s3_receipt(object,{3,digest}),PublicationUncertain);
    ASSERT_EQ(http::requests.size(),2u);
    EXPECT_EQ(http::requests[0].method,"GET");
    EXPECT_EQ(http::requests[1].method,"DELETE");
    const auto &headers=http::requests[1].headers;
    EXPECT_NE(std::find(headers.begin(),headers.end(),"If-Match: \"known\""),headers.end());
}
INSTANTIATE_TEST_SUITE_P(DeleteOutcomes,S3Remove,testing::Values(
    RemovalCase{"Removed",204},RemovalCase{"AlreadyAbsent",404},RemovalCase{"ChangedAfterRead",412},RemovalCase{"Unknown",500}),
    [](const testing::TestParamInfo<RemovalCase> &value){return value.param.name;});
struct UnsafeRemoval {const char *name;std::string body;std::vector<std::string> headers;};
class S3RemoveRejection : public S3Contract,public testing::WithParamInterface<UnsafeRemoval> {};
TEST_P(S3RemoveRejection, UnverifiedIdentityNeverAuthorizesDelete) {
    http::responses.push_back({200,GetParam().body,GetParam().headers});
    EXPECT_THROW(remove_s3_receipt(object,{3,digest}),std::runtime_error);
    ASSERT_EQ(http::requests.size(),1u);
    EXPECT_EQ(http::requests[0].method,"GET");
}
INSTANTIATE_TEST_SUITE_P(UnsafeDelete,S3RemoveRejection,testing::Values(
    UnsafeRemoval{"ContentMismatch","abd",{"ETag: \"known\""}},UnsafeRemoval{"MissingEtag","abc",{}},
    UnsafeRemoval{"Versioned","abc",{"ETag: \"known\"","x-amz-version-id: version"}},
    UnsafeRemoval{"DuplicateEtag","abc",{"ETag: \"a\"","ETag: \"b\""}},
    UnsafeRemoval{"UnquotedEtag","abc",{"ETag: unquoted"}}),
    [](const testing::TestParamInfo<UnsafeRemoval> &value){return value.param.name;});
TEST_F(S3Contract, ExplicitlyDisabledConditionalDeleteRefusesBeforeAnyIo) {
    environment_.set("LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED","false");
    EXPECT_THROW(remove_s3_receipt(object,{3,digest}),std::runtime_error);
    EXPECT_TRUE(http::requests.empty());
}
TEST_F(S3Contract, AbsenceObservationUsesHeadAndRejectsVersionedTombstone) {
    http::responses.push_back({404});
    EXPECT_TRUE(s3_object_absent(object));
    EXPECT_EQ(http::requests.back().method,"HEAD");
    http::responses.push_back({200});
    EXPECT_FALSE(s3_object_absent(object));
    http::responses.push_back({404,{}, {"x-amz-version-id: tombstone"}});
    EXPECT_THROW(s3_object_absent(object),std::runtime_error);
}
TEST_F(S3Contract, LocalSourceRemovalComparesBytesBeforeConditionalDelete) {
    http::responses.push_back({200,"abc",{"ETag: \"known\""}});http::responses.push_back({204});
    EXPECT_EQ(remove_s3_file(source_,object,{3,digest}),S3Removal::Removed);
    EXPECT_EQ(read(source_),"abc");
}
struct BadReceipt {const char *name;FileFingerprint receipt;};
TEST_F(S3Contract, WarehouseReadsPinHeadIdentityAndRequireExactRange) {
    http::responses.push_back({200,{}, {"ETag: \"known\"","Content-Length: 9"}});
    const auto identity=inspect_s3_object(object);
    EXPECT_EQ(identity.bytes,9u);EXPECT_EQ(identity.etag,"\"known\"");
    http::responses.push_back({206,"abc",{"ETag: \"known\"","Content-Range: bytes 2-4/9"}});
    EXPECT_EQ(read_s3_object_range(object,identity,2,3),"abc");
    EXPECT_NE(std::find(http::requests.back().headers.begin(),http::requests.back().headers.end(),
        "If-Match: \"known\""),http::requests.back().headers.end());
    for(const auto &response:std::vector<http::Response>{
        {200,"abc",{"ETag: \"known\"","Content-Range: bytes 2-4/9"}},
        {206,"abc",{"ETag: \"changed\"","Content-Range: bytes 2-4/9"}},
        {206,"ab",{"ETag: \"known\"","Content-Range: bytes 2-4/9"}},
        {206,"abc",{"ETag: \"known\"","Content-Range: bytes 1-3/9"}}}) {
        http::responses.push_back(response);
        EXPECT_THROW(read_s3_object_range(object,identity,2,3),std::runtime_error);
    }
    const auto dispatched=http::requests.size();
    EXPECT_THROW(read_s3_object_range(object,identity,8,2),std::runtime_error);
    EXPECT_EQ(http::requests.size(),dispatched);
}
TEST_F(S3Contract, WarehouseHeadAndDeletionDistinguishAbsentChangedAndUnqualifiedStorage) {
    http::responses.push_back({404});EXPECT_THROW(inspect_s3_object(object),S3ObjectNotFound);
    for(const auto &response:std::vector<http::Response>{
        {403}, {200,{}, {"ETag: \"known\""}},
        {200,{}, {"ETag: \"known\"","Content-Length: 3","x-amz-version-id: version"}},
        {200,{}, {"ETag: \"known\"","Content-Length: -1"}}}) {
        http::responses.push_back(response);EXPECT_THROW(inspect_s3_object(object),std::runtime_error);
    }
    http::responses.push_back({200,{}, {"ETag: \"known\"","Content-Length: 3"}});
    http::responses.push_back({204});
    EXPECT_EQ(remove_s3_object_identity(object,{3,"\"known\""}),S3Removal::Removed);
    http::responses.push_back({200,{}, {"ETag: \"changed\"","Content-Length: 3"}});
    EXPECT_THROW(remove_s3_object_identity(object,{3,"\"known\""}),std::runtime_error);
    EXPECT_EQ(http::requests.back().method,"HEAD");
    environment_.set("LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED","false");
    const auto dispatched=http::requests.size();
    EXPECT_THROW(remove_s3_object_identity(object,{3,"\"known\""}),std::runtime_error);
    EXPECT_EQ(http::requests.size(),dispatched);
}
class S3BadReceipt : public S3Contract,public testing::WithParamInterface<BadReceipt> {};
TEST_P(S3BadReceipt, InvalidReceiptRefusesBeforeGet) {
    EXPECT_THROW(verify_s3_receipt(object,GetParam().receipt),std::runtime_error);
    EXPECT_TRUE(http::requests.empty());
}
INSTANTIATE_TEST_SUITE_P(ReceiptValidation,S3BadReceipt,testing::Values(
    BadReceipt{"ShortDigest",{3,"abc"}},BadReceipt{"UppercaseDigest",{3,std::string(64,'A')}},
    BadReceipt{"OversizedObject",{5ULL*1024*1024*1024+1,digest}}),
    [](const testing::TestParamInfo<BadReceipt> &value){return value.param.name;});
}
int main(int argc,char **argv) {lemo::test::initialize_googletest(argc,argv);return RUN_ALL_TESTS();}
