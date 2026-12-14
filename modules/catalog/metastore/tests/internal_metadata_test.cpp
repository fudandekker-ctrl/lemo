#include "gtest_runner.hpp"
#include "lemo/catalog/internal_metadata.hpp"
#include <exception>
#include <iomanip>
#include <limits>
#include <map>
#include <sstream>

namespace {
using namespace lemo;
const std::string data_digest(64,'a');
const std::string manifest_wire="LEMO_INTERNAL_MANIFEST 1\n\"table-id\"\n1\n\"parquet\" \"/data/a.parquet\" 3 7 \""+data_digest+"\"\n";
// Independently calculated with Python hashlib over the frozen bytes above.
const std::string manifest_digest="1260f769a50ecae1e1160ef08f864bca02f62190cfe702e233a33cdb4f305333";
const std::string snapshot_wire="LEMO_INTERNAL_TABLE 2\n\"table-id\" \"orders\" \"op\" \"\" 1\n1\n42 \"id\" 0 0 0 0\n0\n";
const uint64_t signed_limit=std::numeric_limits<int64_t>::max();
const size_t document_limit=8*1024*1024;
Schema schema() { return {{42,"id",{TypeKind::BigInt},false}}; }
InternalManifest manifest() { return {"table-id",{{"/data/a.parquet",3,{7,data_digest}}}}; }
InternalManifestRef reference(const std::string &path="/metadata/m1") {
    return {path,{137,manifest_digest},1,3,7};
}
InternalSnapshot snapshot() {
    InternalSnapshot value;value.table_id="table-id";value.name="orders";value.operation="op";
    value.revision=1;value.schema=schema();return value;
}
std::string replace_one(std::string text,const std::string &old,const std::string &replacement) {
    const auto position=text.find(old);
    if(position==std::string::npos)throw std::logic_error("invalid test substitution");
    text.replace(position,old.size(),replacement);return text;
}
// Malformed decoder fixtures are rendered independently; never pass them
// through the production encoder, which already rejects invalid objects.
std::string raw_manifest(const InternalManifest &value) {
    std::ostringstream out;out<<"LEMO_INTERNAL_MANIFEST 1\n"<<std::quoted(value.table_id)<<'\n'<<value.files.size()<<'\n';
    for(const auto &file:value.files)
        out<<"\"parquet\" "<<std::quoted(file.path)<<' '<<file.rows<<' '<<file.fingerprint.bytes<<' '
           <<std::quoted(file.fingerprint.sha256)<<'\n';
    return out.str();
}
std::string raw_snapshot(const InternalSnapshot &value) {
    std::ostringstream out;out<<"LEMO_INTERNAL_TABLE "<<value.version<<'\n'<<std::quoted(value.table_id)<<' '
        <<std::quoted(value.name)<<' '<<std::quoted(value.operation)<<' '<<std::quoted(value.parent_metadata)<<' '
        <<value.revision<<'\n'<<value.schema.size()<<'\n';
    for(const auto &field:value.schema)
        out<<field.id<<' '<<std::quoted(field.name)<<' '<<static_cast<unsigned>(field.type.kind)<<' '
           <<field.type.precision<<' '<<field.type.scale<<' '<<field.nullable<<'\n';
    out<<value.manifests.size()<<'\n';
    for(const auto &ref:value.manifests)
        out<<"\"manifest\" "<<std::quoted(ref.path)<<' '<<ref.fingerprint.bytes<<' '<<std::quoted(ref.fingerprint.sha256)
           <<' '<<ref.files<<' '<<ref.rows<<' '<<ref.data_bytes<<'\n';
    return out.str();
}
class ReadFailure : public std::runtime_error { public:using std::runtime_error::runtime_error; };
class MemoryFileIO final : public FileIO {
public:
    std::map<std::string,std::string> documents;
    std::exception_ptr failure;
    mutable std::vector<std::string> reads;
    std::string read_metadata(const std::string &uri) const override {
        reads.push_back(uri);
        if(failure)std::rethrow_exception(failure);
        const auto found=documents.find(uri);
        if(found==documents.end())throw ReadFailure("missing metadata: "+uri);
        return found->second;
    }
    std::string canonical_uri(const std::string &) const override {
        ADD_FAILURE()<<"metadata codec must preserve the fixed URI";
        throw std::logic_error("unexpected canonical_uri");
    }
    std::string scan_location(const std::string &) const override {
        ADD_FAILURE()<<"metadata codec must not open a data scan";
        throw std::logic_error("unexpected scan_location");
    }
};

TEST(InternalMetadata, EmptySnapshotV2KeepsIndependentGoldenBytesAndOwnedFields) {
    EXPECT_EQ(encode_internal_snapshot(snapshot()),snapshot_wire);
    const auto value=decode_internal_snapshot(snapshot_wire);
    EXPECT_EQ(value.version,2u);EXPECT_EQ(value.table_id,"table-id");EXPECT_EQ(value.name,"orders");
    EXPECT_EQ(value.operation,"op");EXPECT_EQ(value.revision,1);EXPECT_TRUE(value.parent_metadata.empty());
    EXPECT_EQ(value.schema,schema());EXPECT_TRUE(value.manifests.empty());
    EXPECT_EQ(encode_internal_snapshot(value),snapshot_wire);
}

TEST(InternalMetadata, SnapshotV2PreservesParentDecimalIdentityAndManifestCoordinates) {
    auto input=snapshot();input.revision=2;input.parent_metadata="/metadata/v1";input.operation="next";
    input.schema.push_back({99,"amount",{TypeKind::Decimal,12,3},true});input.manifests={reference()};
    const std::string expected="LEMO_INTERNAL_TABLE 2\n\"table-id\" \"orders\" \"next\" \"/metadata/v1\" 2\n2\n"
        "42 \"id\" 0 0 0 0\n99 \"amount\" 1 12 3 1\n1\n\"manifest\" \"/metadata/m1\" 137 \""+
        manifest_digest+"\" 1 3 7\n";
    EXPECT_EQ(encode_internal_snapshot(input),expected);
    const auto result=decode_internal_snapshot(expected);
    EXPECT_EQ(result.schema,input.schema);EXPECT_EQ(result.operation,"next");EXPECT_EQ(result.revision,2);
    EXPECT_EQ(result.parent_metadata,"/metadata/v1");ASSERT_EQ(result.manifests.size(),1u);
    EXPECT_TRUE(result.manifests[0]==reference());
}

TEST(InternalMetadata, ManifestV1KeepsIndependentGoldenBytesAndFileIdentity) {
    EXPECT_EQ(encode_internal_manifest(manifest()),manifest_wire);
    const auto value=decode_internal_manifest(manifest_wire);
    EXPECT_EQ(value.table_id,"table-id");ASSERT_EQ(value.files.size(),1u);
    EXPECT_EQ(value.files[0].path,"/data/a.parquet");EXPECT_EQ(value.files[0].rows,3u);
    EXPECT_EQ(value.files[0].fingerprint.bytes,7u);EXPECT_EQ(value.files[0].fingerprint.sha256,data_digest);
}

TEST(InternalMetadata, VersionsAndStrictUnsignedTokensRejectUnsupportedOrMalformedInputs) {
    for(const auto &word:{"0","1","3","-1","+2","2x","2.0","18446744073709551616"}) {
        SCOPED_TRACE(word);const auto wire=replace_one(snapshot_wire,"TABLE 2","TABLE "+std::string(word));
        EXPECT_THROW(decode_internal_snapshot(wire),std::invalid_argument);
    }
    try {decode_internal_snapshot(replace_one(snapshot_wire,"TABLE 2","TABLE 1"));FAIL();}
    catch(const std::invalid_argument &error) {EXPECT_STREQ(error.what(),"unsupported lemo internal snapshot version; expected 2");}
    for(const auto &word:{"0","2","-1","+1","1e0","18446744073709551616"}) {
        const auto wire=replace_one(manifest_wire,"MANIFEST 1","MANIFEST "+std::string(word));
        EXPECT_THROW(decode_internal_manifest(wire),std::invalid_argument);
    }
    EXPECT_THROW(decode_internal_snapshot(replace_one(snapshot_wire,"LEMO_INTERNAL_TABLE","UNKNOWN")),std::invalid_argument);
    EXPECT_THROW(decode_internal_manifest(replace_one(manifest_wire,"LEMO_INTERNAL_MANIFEST","UNKNOWN")),std::invalid_argument);
}

TEST(InternalMetadata, FirstAndLaterRevisionsRequireTheCorrectParentRelationship) {
    for(int fault=0;fault<5;++fault) {
        auto value=snapshot();
        if(fault==0)value.revision=0;
        if(fault==1)value.revision=-1;
        if(fault==2)value.parent_metadata="/metadata/parent";
        if(fault==3)value.revision=2;
        if(fault==4){value.revision=2;value.parent_metadata="relative-parent";}
        const auto wire=raw_snapshot(value);SCOPED_TRACE(fault);
        EXPECT_THROW(decode_internal_snapshot(wire),std::invalid_argument);
        EXPECT_THROW(encode_internal_snapshot(value),std::invalid_argument);
    }
    auto valid=snapshot();valid.revision=signed_limit;valid.parent_metadata="/metadata/parent";
    EXPECT_EQ(decode_internal_snapshot(encode_internal_snapshot(valid)).revision,std::numeric_limits<int64_t>::max());
}

TEST(InternalMetadata, QuotedIdentityRequiresNonemptyBoundedStringsAndRejectsNul) {
    for(int field=0;field<3;++field) {
        auto value=snapshot();auto &text=field==0?value.table_id:field==1?value.name:value.operation;
        text.clear();EXPECT_THROW(decode_internal_snapshot(raw_snapshot(value)),std::invalid_argument);
        text=std::string("a\0b",3);EXPECT_THROW(decode_internal_snapshot(raw_snapshot(value)),std::invalid_argument);
        text=std::string(16385,'x');EXPECT_THROW(decode_internal_snapshot(raw_snapshot(value)),std::invalid_argument);
        text=std::string(16384,'x');EXPECT_NO_THROW(decode_internal_snapshot(raw_snapshot(value)));
    }
    auto escaped=snapshot();escaped.name="order \"name\"";escaped.operation="slash\\and\nline";
    const auto result=decode_internal_snapshot(encode_internal_snapshot(escaped));
    EXPECT_EQ(result.name,escaped.name);EXPECT_EQ(result.operation,escaped.operation);
    const auto unquoted=replace_one(snapshot_wire,"\"table-id\"","table-id");
    EXPECT_THROW(decode_internal_snapshot(unquoted),std::invalid_argument);
}

TEST(InternalMetadata, SnapshotSchemaRejectsInvalidDomainsAndDuplicateFieldIdentities) {
    for(int fault=0;fault<9;++fault) {
        auto value=snapshot();
        if(fault==0)value.schema.clear();
        if(fault==1)value.schema[0].id=0;
        if(fault==2)value.schema[0].name.clear();
        if(fault==3)value.schema[0].type.kind=static_cast<TypeKind>(19);
        if(fault==4)value.schema[0].type={TypeKind::Decimal,2,3};
        if(fault==5)value.schema[0].type={TypeKind::Decimal,39,0};
        if(fault==6)value.schema[0].type={TypeKind::Decimal,38,39};
        if(fault==7)value.schema.push_back({42,"other",{TypeKind::BigInt},true});
        if(fault==8)value.schema.push_back({99,"id",{TypeKind::BigInt},true});
        const auto wire=raw_snapshot(value);SCOPED_TRACE(fault);
        EXPECT_THROW(decode_internal_snapshot(wire),std::invalid_argument);
        EXPECT_THROW(encode_internal_snapshot(value),std::invalid_argument);
    }
    for(const auto &field:{"4294967296 \"id\" 0 0 0 0","42 \"id\" 0 0 0 2","42 \"id\" -1 0 0 0"}) {
        const auto wire=replace_one(snapshot_wire,"42 \"id\" 0 0 0 0",field);
        EXPECT_THROW(decode_internal_snapshot(wire),std::invalid_argument);
    }
    auto boundary=snapshot();boundary.schema[0].id=std::numeric_limits<uint32_t>::max();
    const auto restored=decode_internal_snapshot(encode_internal_snapshot(boundary));
    ASSERT_EQ(restored.schema.size(),1u);
    EXPECT_EQ(restored.schema[0].id,std::numeric_limits<uint32_t>::max());
}

TEST(InternalMetadata, SchemaWidthAcceptsTenThousandAndRejectsTheNextField) {
    auto value=snapshot();value.schema.clear();
    for(uint32_t id=1;id<=10000;++id)value.schema.push_back({id,"f"+std::to_string(id),{TypeKind::BigInt},false});
    EXPECT_EQ(decode_internal_snapshot(encode_internal_snapshot(value)).schema.size(),10000u);
    value.schema.push_back({10001,"next",{TypeKind::BigInt},false});
    const auto wire=raw_snapshot(value);EXPECT_THROW(decode_internal_snapshot(wire),std::invalid_argument);
    EXPECT_THROW(encode_internal_snapshot(value),std::invalid_argument);
}

TEST(InternalMetadata, MetadataDocumentsEnforceEightMiBAndRejectTrailingNonWhitespace) {
    auto snapshot_at_limit=snapshot_wire+std::string(document_limit-snapshot_wire.size(),' ');
    auto manifest_at_limit=manifest_wire+std::string(document_limit-manifest_wire.size(),' ');
    EXPECT_NO_THROW(decode_internal_snapshot(snapshot_at_limit));
    EXPECT_NO_THROW(decode_internal_manifest(manifest_at_limit));
    snapshot_at_limit.push_back(' ');manifest_at_limit.push_back(' ');
    EXPECT_THROW(decode_internal_snapshot(snapshot_at_limit),std::invalid_argument);
    EXPECT_THROW(decode_internal_manifest(manifest_at_limit),std::invalid_argument);
    EXPECT_THROW(decode_internal_snapshot(snapshot_wire+"extra"),std::invalid_argument);
    EXPECT_THROW(decode_internal_manifest(manifest_wire+"extra"),std::invalid_argument);
    EXPECT_THROW(decode_internal_snapshot(snapshot_wire.substr(0,snapshot_wire.size()-2)),std::invalid_argument);
    EXPECT_THROW(decode_internal_manifest(manifest_wire.substr(0,manifest_wire.size()-2)),std::invalid_argument);
    EXPECT_EQ(decode_internal_snapshot(snapshot_wire).revision,1);
    EXPECT_EQ(decode_internal_manifest(manifest_wire).files.size(),1u);
}

TEST(InternalMetadata, ManifestHeaderRequiresNonemptyQuotedAndBoundedTableIdentity) {
    for(const auto &id:std::vector<std::string>{"",std::string("a\0b",3),std::string(16385,'x')}) {
        auto value=manifest();value.table_id=id;const auto wire=raw_manifest(value);
        EXPECT_THROW(decode_internal_manifest(wire),std::invalid_argument);
        EXPECT_THROW(encode_internal_manifest(value),std::invalid_argument);
    }
    auto boundary=manifest();boundary.table_id=std::string(16384,'x');
    EXPECT_EQ(decode_internal_manifest(encode_internal_manifest(boundary)).table_id,boundary.table_id);
    EXPECT_THROW(decode_internal_manifest(replace_one(manifest_wire,"\"table-id\"","table-id")),std::invalid_argument);
}

TEST(InternalMetadata, DataFilesRequireNormalizedAbsoluteUniquePathsAndParquetKind) {
    for(const auto &path:std::vector<std::string>{"relative.parquet","/data/../a.parquet","/data/a/./b.parquet","/","/data/","",
            "/"+std::string(16384,'p')}) {
        auto value=manifest();value.files[0].path=path;const auto wire=raw_manifest(value);
        EXPECT_THROW(decode_internal_manifest(wire),std::invalid_argument);
        EXPECT_THROW(encode_internal_manifest(value),std::invalid_argument);
    }
    auto duplicate=manifest();duplicate.files.push_back(duplicate.files[0]);
    EXPECT_THROW(decode_internal_manifest(raw_manifest(duplicate)),std::invalid_argument);
    EXPECT_THROW(decode_internal_manifest(replace_one(manifest_wire,"\"parquet\"","\"orc\"")),std::invalid_argument);
    auto legal=manifest();legal.files[0].path="/data/a b.parquet";
    const auto spaced=decode_internal_manifest(encode_internal_manifest(legal)); ASSERT_EQ(spaced.files.size(),1u);
    EXPECT_EQ(spaced.files[0].path,"/data/a b.parquet");
    legal.files[0].path="/"+std::string(16383,'p');
    const auto longest=decode_internal_manifest(encode_internal_manifest(legal)); ASSERT_EQ(longest.files.size(),1u);
    EXPECT_EQ(longest.files[0].path.size(),16384u);
}

TEST(InternalMetadata, DataFileRowsBytesAndDigestKeepTheirIndependentBounds) {
    for(int fault=0;fault<7;++fault) {
        auto value=manifest();
        if(fault==0)value.files[0].rows=signed_limit+1;
        if(fault==1)value.files[0].fingerprint.bytes=0;
        if(fault==2)value.files[0].fingerprint.bytes=signed_limit+1;
        if(fault==3)value.files[0].fingerprint.sha256=std::string(63,'a');
        if(fault==4)value.files[0].fingerprint.sha256=std::string(65,'a');
        if(fault==5)value.files[0].fingerprint.sha256=std::string(64,'A');
        if(fault==6)value.files[0].fingerprint.sha256=std::string(64,'z');
        SCOPED_TRACE(fault);const auto wire=raw_manifest(value);
        EXPECT_THROW(decode_internal_manifest(wire),std::invalid_argument);
        EXPECT_THROW(encode_internal_manifest(value),std::invalid_argument);
    }
    auto boundary=manifest();boundary.files[0].rows=0;boundary.files[0].fingerprint.bytes=signed_limit;
    auto result=decode_internal_manifest(encode_internal_manifest(boundary)); ASSERT_EQ(result.files.size(),1u);
    EXPECT_EQ(result.files[0].rows,0u);EXPECT_EQ(result.files[0].fingerprint.bytes,signed_limit);
    boundary.files[0].rows=signed_limit;
    result=decode_internal_manifest(encode_internal_manifest(boundary)); ASSERT_EQ(result.files.size(),1u);
    EXPECT_EQ(result.files[0].rows,signed_limit);
}

TEST(InternalMetadata, ManifestFileCountAcceptsTheLimitAndRejectsEmptyOrOversizedLists) {
    auto value=manifest();value.files.clear();
    EXPECT_THROW(decode_internal_manifest(raw_manifest(value)),std::invalid_argument);
    EXPECT_THROW(encode_internal_manifest(value),std::invalid_argument);
    for(unsigned i=0;i<10000;++i)value.files.push_back({"/data/"+std::to_string(i)+".parquet",0,{1,data_digest}});
    EXPECT_EQ(decode_internal_manifest(encode_internal_manifest(value)).files.size(),10000u);
    value.files.push_back({"/data/next.parquet",0,{1,data_digest}});
    const auto wire=raw_manifest(value);EXPECT_THROW(decode_internal_manifest(wire),std::invalid_argument);
    EXPECT_THROW(encode_internal_manifest(value),std::invalid_argument);
}

TEST(InternalMetadata, ManifestReferencesRequireTheirKindUniquePathsAndValidSummaryFields) {
    for(int fault=0;fault<11;++fault) {
        auto value=snapshot();value.manifests={reference()};auto &ref=value.manifests[0];
        if(fault==0)ref.path="relative";
        if(fault==1)ref.path="/metadata/../m1";
        if(fault==2)ref.fingerprint.bytes=0;
        if(fault==3)ref.fingerprint.bytes=document_limit+1;
        if(fault==4)ref.fingerprint.sha256=std::string(64,'A');
        if(fault==5)ref.files=0;
        if(fault==6)ref.files=10001;
        if(fault==7)ref.rows=signed_limit+1;
        if(fault==8)ref.data_bytes=0;
        if(fault==9)ref.data_bytes=signed_limit+1;
        if(fault==10)value.manifests.push_back(ref);
        SCOPED_TRACE(fault);const auto wire=raw_snapshot(value);
        EXPECT_THROW(decode_internal_snapshot(wire),std::invalid_argument);
        EXPECT_THROW(encode_internal_snapshot(value),std::invalid_argument);
    }
    auto value=snapshot();value.manifests={reference()};
    const auto wrong_kind=replace_one(raw_snapshot(value),"\"manifest\"","\"files\"");
    EXPECT_THROW(decode_internal_snapshot(wrong_kind),std::invalid_argument);
}

TEST(InternalMetadata, SnapshotReferenceCountHasAnIndependentTenThousandLimit) {
    auto value=snapshot();
    for(unsigned i=0;i<10000;++i)value.manifests.push_back(reference("/metadata/m"+std::to_string(i)));
    EXPECT_EQ(decode_internal_snapshot(encode_internal_snapshot(value)).manifests.size(),10000u);
    value.manifests.push_back(reference("/metadata/next"));
    const auto wire=raw_snapshot(value);EXPECT_THROW(decode_internal_snapshot(wire),std::invalid_argument);
    EXPECT_THROW(encode_internal_snapshot(value),std::invalid_argument);
}

TEST(InternalMetadata, SnapshotAggregateFileCountAndSignedTotalsRejectOverflow) {
    auto value=snapshot();
    for(unsigned i=0;i<100;++i) {
        auto ref=reference("/metadata/m"+std::to_string(i));ref.files=10000;ref.rows=0;ref.data_bytes=10000;
        ref.fingerprint.bytes=2*1024*1024;value.manifests.push_back(ref);
    }
    EXPECT_EQ(decode_internal_snapshot(encode_internal_snapshot(value)).manifests.size(),100u);
    auto extra=reference("/metadata/extra");extra.rows=0;value.manifests.push_back(extra);
    EXPECT_THROW(decode_internal_snapshot(raw_snapshot(value)),std::invalid_argument);
    for(bool rows:{false,true}) {
        auto overflow=snapshot();overflow.manifests={reference("/metadata/a"),reference("/metadata/b")};
        if(rows){overflow.manifests[0].rows=signed_limit;overflow.manifests[1].rows=1;}
        else {overflow.manifests[0].data_bytes=signed_limit;overflow.manifests[1].data_bytes=1;}
        EXPECT_THROW(decode_internal_snapshot(raw_snapshot(overflow)),std::invalid_argument);
        overflow.manifests[1].rows=0;overflow.manifests[1].data_bytes=1;
        if(!rows)overflow.manifests[0].data_bytes=signed_limit-1;
        EXPECT_NO_THROW(decode_internal_snapshot(raw_snapshot(overflow)));
    }
}

TEST(InternalMetadata, ManifestDescriptionUsesIndependentFingerprintAndCompleteSums) {
    const auto ref=describe_internal_manifest("/metadata/m1",manifest());
    EXPECT_EQ(ref.path,"/metadata/m1");EXPECT_EQ(ref.fingerprint.bytes,137u);
    EXPECT_EQ(ref.fingerprint.sha256,manifest_digest);EXPECT_EQ(ref.files,1u);
    EXPECT_EQ(ref.rows,3u);EXPECT_EQ(ref.data_bytes,7u);
    auto two=manifest();two.files.push_back({"/data/b.parquet",5,{11,std::string(64,'b')}});
    const auto summary=describe_internal_manifest("/metadata/two",two);
    EXPECT_EQ(summary.files,2u);EXPECT_EQ(summary.rows,8u);EXPECT_EQ(summary.data_bytes,18u);
}

TEST(InternalMetadata, ManifestDescriptionRejectsBadUriAndAggregateOverflowAfterEncodingValidFiles) {
    EXPECT_THROW(describe_internal_manifest("relative",manifest()),std::invalid_argument);
    for(bool rows:{false,true}) {
        auto value=manifest();value.files.push_back({"/data/b.parquet",1,{1,data_digest}});
        if(rows)value.files[0].rows=signed_limit;
        else value.files[0].fingerprint.bytes=signed_limit;
        ASSERT_NO_THROW(encode_internal_manifest(value));
        EXPECT_THROW(describe_internal_manifest("/metadata/m",value),std::invalid_argument);
        if(rows)value.files[0].rows=signed_limit-1;
        else value.files[0].fingerprint.bytes=signed_limit-1;
        EXPECT_NO_THROW(describe_internal_manifest("/metadata/m",value));
    }
}

TEST(InternalMetadata, ManifestReferenceEqualityChecksEachCoordinate) {
    const auto base=reference();EXPECT_TRUE(base==base);
    for(int field=0;field<6;++field) {
        auto changed=base;
        if(field==0)changed.path="/metadata/other";
        if(field==1)++changed.fingerprint.bytes;
        if(field==2)changed.fingerprint.sha256=std::string(64,'b');
        if(field==3)++changed.files;
        if(field==4)++changed.rows;
        if(field==5)++changed.data_bytes;
        EXPECT_FALSE(base==changed);EXPECT_FALSE(changed==base);
    }
}

TEST(InternalMetadata, EmptySnapshotNeedsNoFileIoAndUnsupportedVersionFailsBeforeReading) {
    MemoryFileIO io;auto value=snapshot();
    EXPECT_TRUE(internal_snapshot_files(value,io).empty());EXPECT_TRUE(io.reads.empty());
    value.version=1;value.manifests={reference()};
    EXPECT_THROW(internal_snapshot_files(value,io),std::invalid_argument);EXPECT_TRUE(io.reads.empty());
}

TEST(InternalMetadata, ExpandManifestsReadsOnlyPinnedMetadataAndPreservesFileOrder) {
    MemoryFileIO io;io.documents["/metadata/m1"]=manifest_wire;
    auto second=manifest();second.files[0]={"/data/b.parquet",5,{11,std::string(64,'b')}};
    io.documents["/metadata/m2"]=raw_manifest(second);
    auto second_ref=reference("/metadata/m2");second_ref.fingerprint=fingerprint_bytes(io.documents.at("/metadata/m2"));
    second_ref.rows=5;second_ref.data_bytes=11;
    auto value=snapshot();value.manifests={reference(),second_ref};
    const auto files=internal_snapshot_files(value,io);ASSERT_EQ(files.size(),2u);
    EXPECT_EQ(files[0].path,"/data/a.parquet");EXPECT_EQ(files[0].rows,3u);
    EXPECT_EQ(files[0].fingerprint.bytes,7u);EXPECT_EQ(files[0].fingerprint.sha256,data_digest);
    EXPECT_EQ(files[1].path,"/data/b.parquet");EXPECT_EQ(files[1].rows,5u);
    EXPECT_EQ(files[1].fingerprint.bytes,11u);EXPECT_EQ(files[1].fingerprint.sha256,std::string(64,'b'));
    EXPECT_EQ(io.reads,std::vector<std::string>({"/metadata/m1","/metadata/m2"}));
    EXPECT_TRUE(value.manifests[0]==reference());EXPECT_TRUE(value.manifests[1]==second_ref);
}

TEST(InternalMetadata, ExpandRejectsFingerprintAndSummaryMismatchBeforeReadingTheNextManifest) {
    for(int fault=0;fault<5;++fault) {
        MemoryFileIO io;io.documents["/metadata/m1"]=manifest_wire;io.documents["/metadata/m2"]=manifest_wire;
        auto value=snapshot();value.manifests={reference(),reference("/metadata/m2")};
        if(fault==0)++value.manifests[0].fingerprint.bytes;
        if(fault==1)value.manifests[0].fingerprint.sha256=std::string(64,'b');
        if(fault==2)++value.manifests[0].files;
        if(fault==3)++value.manifests[0].rows;
        if(fault==4)++value.manifests[0].data_bytes;
        SCOPED_TRACE(fault);EXPECT_THROW(internal_snapshot_files(value,io),std::invalid_argument);
        EXPECT_EQ(io.reads,std::vector<std::string>{"/metadata/m1"});
        value.manifests={reference()};io.reads.clear();
        EXPECT_EQ(internal_snapshot_files(value,io).size(),1u);
    }
}

TEST(InternalMetadata, ExpandRejectsCorrectlyHashedForeignIdentityOrMalformedManifest) {
    for(bool malformed:{false,true}) {
        MemoryFileIO io;io.documents["/metadata/m1"]=malformed?manifest_wire+"garbage":replace_one(manifest_wire,"table-id","other-id");
        auto value=snapshot();auto ref=reference();ref.fingerprint=fingerprint_bytes(io.documents.at(ref.path));value.manifests={ref};
        EXPECT_THROW(internal_snapshot_files(value,io),std::invalid_argument);
        EXPECT_EQ(io.reads,std::vector<std::string>{"/metadata/m1"});
    }
}

TEST(InternalMetadata, ExpandRejectsDuplicateDataPathsAcrossIndividuallyValidManifests) {
    MemoryFileIO io;io.documents["/metadata/m1"]=manifest_wire;io.documents["/metadata/m2"]=manifest_wire;
    auto value=snapshot();value.manifests={reference(),reference("/metadata/m2")};
    ASSERT_EQ(decode_internal_manifest(io.documents.at("/metadata/m2")).files.size(),1u);
    EXPECT_THROW(internal_snapshot_files(value,io),std::invalid_argument);
    EXPECT_EQ(io.reads,std::vector<std::string>({"/metadata/m1","/metadata/m2"}));
}

CatalogSnapshot pinned() { return {"table-id","orders",1,"/metadata/v1",schema()}; }
TEST(InternalMetadata, PinnedSnapshotReturnsReferencesWithoutOpeningTheirManifests) {
    MemoryFileIO io;auto value=snapshot();value.manifests={reference()};io.documents["/metadata/v1"]=raw_snapshot(value);
    const auto refs=internal_snapshot_manifests(pinned(),io);
    ASSERT_EQ(refs.size(),1u);EXPECT_TRUE(refs[0]==reference());
    EXPECT_EQ(io.reads,std::vector<std::string>{"/metadata/v1"});
}

TEST(InternalMetadata, PinnedSnapshotRejectsEachCatalogIdentityAndSchemaCoordinate) {
    for(int field=0;field<7;++field) {
        MemoryFileIO io;io.documents["/metadata/v1"]=snapshot_wire;auto ref=pinned();
        if(field==0)ref.table_id="other-id";
        if(field==1)ref.name="other-name";
        if(field==2)ref.revision=2;
        if(field==3)ref.schema[0].id=99;
        if(field==4)ref.schema[0].name="other";
        if(field==5)ref.schema[0].type={TypeKind::Integer};
        if(field==6)ref.schema[0].nullable=true;
        SCOPED_TRACE(field);EXPECT_THROW(internal_snapshot_manifests(ref,io),std::invalid_argument);
        EXPECT_EQ(io.reads,std::vector<std::string>{"/metadata/v1"});
    }
}

TEST(InternalMetadata, FileIoExceptionsPropagateUnchangedAndDoNotPoisonLaterReads) {
    for(bool expand:{false,true}) {
        MemoryFileIO io;io.failure=std::make_exception_ptr(ReadFailure("read interrupted"));
        auto value=snapshot();value.manifests={reference()};
        try {
            if(expand)(void)internal_snapshot_files(value,io);
            else (void)internal_snapshot_manifests(pinned(),io);
            FAIL()<<"read failure was swallowed";
        }catch(const ReadFailure &error){EXPECT_STREQ(error.what(),"read interrupted");}
        EXPECT_EQ(io.reads,std::vector<std::string>{expand?"/metadata/m1":"/metadata/v1"});
        io.failure=nullptr;io.reads.clear();
        io.documents["/metadata/m1"]=manifest_wire;io.documents["/metadata/v1"]=snapshot_wire;
        if(expand)EXPECT_EQ(internal_snapshot_files(value,io).size(),1u);
        else EXPECT_TRUE(internal_snapshot_manifests(pinned(),io).empty());
    }
}

} // namespace
int main(int argc,char **argv) {
    lemo::test::initialize_googletest(argc,argv);return RUN_ALL_TESTS();
}
