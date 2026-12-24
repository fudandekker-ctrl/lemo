#include "gtest_runner.hpp"
#include "lemo/catalog/metadata_model.hpp"
#include "lemo/catalog/managed_types.hpp"
#include <algorithm>
#include <type_traits>
#include <functional>
#include <iomanip>
#include <limits>
#include <sstream>

namespace {
using namespace lemo;
const std::string schema_wire = "1 42 \"id\" 0 0 0 0 ";
const std::string table_wire = "\"cat\" \"ns\" \"orders\" ";
const std::string info_wire = table_wire +
    R"("table-id" "iceberg" "managed" "metadata/v1" "warehouse/orders" 7 12 3 )" + schema_wire;
const std::string append_wire = table_wire + "\"op\" \"query\" \"table-id\" \"metadata/v1\" 0 3 " + schema_wire;
const LogicalSchema logical_id{{42, "id", {LogicalTypeId::BigInt}, false}};
LogicalSchema schema() { return {{42,"id",{LogicalTypeId::BigInt},false}}; }
MetadataWrite write() {
    MetadataWrite result;
    result.table={"cat","ns","orders"};result.operation="op";result.query="query";
    result.table_id="table-id";result.base_metadata="metadata/v1";result.schema_id=3;result.schema=logical_id;
    return result;
}
MetadataTableInfo table_info() {
    MetadataTableInfo result;
    result.table={"cat","ns","orders"};result.table_id="table-id";result.format="iceberg";
    result.ownership="managed";result.metadata="metadata/v1";result.location="warehouse/orders";
    result.revision=7;result.snapshot=12;result.schema_id=3;result.schema=logical_id;return result;
}
template<class T> std::string encode(const T &value,void (*writer)(std::ostream &,const T &)) {
    std::ostringstream out;writer(out,value);return out.str();
}
template<class T> T decode(const std::string &wire,T (*reader)(std::istream &)) {
    std::istringstream in(wire);return reader(in);
}
MetadataWrite read_write(const std::string &wire) { return decode<MetadataWrite>(wire,metadata_write); }
std::vector<MetadataFile> read_files(const std::string &wire) {
    return decode<std::vector<MetadataFile>>(wire,metadata_files);
}
MetadataFile file() {
    MetadataFile value;value.query="q";value.stage=1;value.task=2;value.attempt=3;
    value.path="data/a";value.rows=4;value.bytes=5;value.sha256="digest";return value;
}
void validation(const std::function<void()> &action,const char *message) {
    try { action();FAIL()<<"invalid model input accepted"; }
    catch(const MetadataError &error) {
        EXPECT_EQ(error.code,MetadataErrorCode::Validation);EXPECT_STREQ(error.what(),message);
    }
}
void check_table(const MetadataTable &table) {
    EXPECT_EQ(table.catalog,"cat");EXPECT_EQ(table.ns,"ns");EXPECT_EQ(table.name,"orders");
}

static_assert(!std::is_convertible_v<LogicalType, StorageType>);
static_assert(!std::is_convertible_v<StorageType, LogicalType>);
static_assert(!std::is_convertible_v<LogicalSchema, StorageSchema>);
static_assert(std::is_same_v<decltype(MetadataWrite::schema), LogicalSchema>);
static_assert(std::is_same_v<decltype(MetadataViewDefinition::schema), LogicalSchema>);
static_assert(std::is_same_v<decltype(MetadataViewCurrentVersion::schema), LogicalSchema>);
static_assert(!std::is_convertible_v<StorageSchema, LogicalSchema>);
static_assert(std::is_same_v<decltype(MetadataTableInfo::schema), LogicalSchema>);
static_assert(std::is_same_v<decltype(MetadataRead::storage_schema), StorageSchema>);

TEST(MetadataModel, TableScalarsKeepWireNumbersAndManagedCarriers) {
    using L = LogicalTypeId;
    using S = StorageTypeId;
    struct Case {
        LogicalTypeId wire;
        LogicalType logical;
        StorageType identity;
        StorageType managed;
        const char *annotation;
    };
    const Case cases[] = {
        {LogicalTypeId::BigInt, {L::BigInt}, {S::BigInt}, {S::BigInt}, ""},
        {LogicalTypeId::Decimal, {L::Decimal, 18, 3}, {S::Decimal, 18, 3}, {S::Decimal, 18, 3}, ""},
        {LogicalTypeId::Boolean, {L::Boolean}, {S::Boolean}, {S::Boolean}, ""},
        {LogicalTypeId::Varchar, {L::Varchar}, {S::Varchar}, {S::Varchar}, ""},
        {LogicalTypeId::Date, {L::Date}, {S::Date}, {S::Date}, ""},
        {LogicalTypeId::Integer, {L::Integer}, {S::Integer}, {S::Integer}, ""},
        {LogicalTypeId::Double, {L::Double}, {S::Double}, {S::Double}, ""},
        {LogicalTypeId::SmallInt, {L::SmallInt}, {S::SmallInt}, {S::Integer}, "lemo.logical-type.v1:SMALLINT"},
        {LogicalTypeId::Float, {L::Float}, {S::Float}, {S::Float}, ""},
        {LogicalTypeId::Uuid, {L::Uuid}, {S::Uuid}, {S::Uuid}, ""},
        {LogicalTypeId::Blob, {L::Blob}, {S::Blob}, {S::Blob}, ""},
        {LogicalTypeId::Timestamp, {L::Timestamp}, {S::Timestamp}, {S::Timestamp}, ""},
        {LogicalTypeId::Time, {L::Time}, {S::Time}, {S::Time}, ""},
        {LogicalTypeId::TimestampTz, {L::TimestampTz}, {S::TimestampTz}, {S::TimestampTz}, ""},
        {LogicalTypeId::TinyInt, {L::TinyInt}, {S::TinyInt}, {S::Integer}, "lemo.logical-type.v1:TINYINT"},
        {LogicalTypeId::UTinyInt, {L::UTinyInt}, {S::UTinyInt}, {S::Integer}, "lemo.logical-type.v1:UTINYINT"},
        {LogicalTypeId::USmallInt, {L::USmallInt}, {S::USmallInt}, {S::Integer}, "lemo.logical-type.v1:USMALLINT"},
        {LogicalTypeId::UInteger, {L::UInteger}, {S::UInteger}, {S::BigInt}, "lemo.logical-type.v1:UINTEGER"},
        {LogicalTypeId::UBigInt, {L::UBigInt}, {S::UBigInt}, {S::Decimal, 20, 0}, "lemo.logical-type.v1:UBIGINT"},
    };
    static_assert(sizeof(cases) / sizeof(Case) == static_cast<unsigned>(LogicalTypeId::Last) + 1);
    unsigned number = 0;
    for (const auto &item : cases) {
        SCOPED_TRACE(number);
        EXPECT_EQ(static_cast<unsigned>(item.wire), number++);
        EXPECT_EQ(scalar_storage_type(item.logical), item.identity);
        EXPECT_EQ(logical_scalar_type(item.identity), item.logical);
        EXPECT_EQ(static_cast<unsigned>(item.identity.kind), static_cast<unsigned>(item.wire));
        EXPECT_EQ(managed_storage_type(item.logical), item.managed);
        EXPECT_EQ(managed_type_annotation(item.logical), item.annotation);
        EXPECT_EQ(managed_logical_type(item.managed, item.annotation), item.logical);
    }
    EXPECT_EQ(managed_logical_type({S::BigInt}, "lemo.logical-type.v1:TIME"), LogicalType{L::Time});
    EXPECT_EQ(managed_logical_type({S::BigInt}, "user comment"), LogicalType{L::BigInt});
}

TEST(MetadataModel, TableScalarsRejectInvalidParametersInternalTypesAndMismatchedAnnotations) {
    const StorageType invalid[] = {
        {StorageTypeId::Decimal, 0, 0}, {StorageTypeId::Decimal, 39, 0}, {StorageTypeId::Decimal, 4, 5},
        {StorageTypeId::BigInt, 3, 0}, {StorageTypeId::Integer, 0, 0, {}, {{StorageTypeId::BigInt}}},
        {StorageTypeId::InternalList, 0, 0, {}, {{StorageTypeId::BigInt}}}, {static_cast<StorageTypeId>(99)}
    };
    for (const auto &type : invalid) {
        SCOPED_TRACE(static_cast<int>(type.kind));
        EXPECT_THROW(logical_scalar_type(type), std::invalid_argument);
        EXPECT_THROW(validate_table_scalar(type), std::invalid_argument);
    }
    EXPECT_THROW(scalar_storage_type(LogicalType{LogicalTypeId::Decimal, 40, 1}), std::invalid_argument);
    EXPECT_THROW(logical_scalar_type(StorageType{static_cast<StorageTypeId>(19)}), std::invalid_argument);
    EXPECT_THROW(managed_logical_type({StorageTypeId::Integer}, "lemo.logical-type.v1:TIME"), std::invalid_argument);
    EXPECT_THROW(managed_logical_type({StorageTypeId::Decimal, 20, 1}, "lemo.logical-type.v1:UBIGINT"), std::invalid_argument);
    EXPECT_THROW(managed_logical_type({StorageTypeId::Integer}, "lemo.logical-type.v2:TINYINT"), std::invalid_argument);
}

TEST(MetadataModel, ResolveNamesUsesExplicitDefaultsAndPreservesCase) {
    const auto one=resolve_metadata_table("Orders","Sales","Daily");
    EXPECT_EQ(one.catalog,"Sales");EXPECT_EQ(one.ns,"Daily");EXPECT_EQ(one.name,"Orders");
    const auto two=resolve_metadata_table("Ns.Orders","Sales","ignored");
    EXPECT_EQ(two.catalog,"Sales");EXPECT_EQ(two.ns,"Ns");EXPECT_EQ(two.name,"Orders");
    check_table(resolve_metadata_table("cat.ns.orders","ignored","ignored"));
    const auto defaults=resolve_metadata_table("orders");
    EXPECT_EQ(defaults.catalog,"local");EXPECT_EQ(defaults.ns,"default");
    EXPECT_EQ(resolve_metadata_table(std::string(128,'a')).name.size(),128u);
    EXPECT_EQ(resolve_metadata_table("0_table-name").name,"0_table-name");
}

TEST(MetadataModel, ResolveNamesRejectsMissingComponentsInvalidBytesAndOversizedDefaults) {
    for(const auto &name:std::vector<std::string>{"", ".orders", "ns.", "cat..orders", "a.b.c.d",
            "with space", "\"quoted\"", "a/b", "中文", std::string("a\0b",3),std::string(129,'a')}) {
        SCOPED_TRACE(name);EXPECT_THROW(resolve_metadata_table(name),std::invalid_argument);
    }
    EXPECT_THROW(resolve_metadata_table("orders","", "ns"),std::invalid_argument);
    EXPECT_THROW(resolve_metadata_table("orders","cat",std::string(129,'n')),std::invalid_argument);
    check_table(resolve_metadata_table("cat.ns.orders"));
}

TEST(MetadataModel, RowWriteSettingsSelectOnlyTheRequestedCommandProperties) {
    const MetadataProperties properties{{"write.delete.mode","MERGE-ON-READ"},
        {"write.delete.isolation-level","SNAPSHOT"},{"write.update.mode","copy-on-write"},
        {"write.update.isolation-level","serializable"},{"write.merge.mode","MeRgE-On-ReAd"}};
    for(auto command:{IcebergRowWriteCommand::Delete,IcebergRowWriteCommand::Update,IcebergRowWriteCommand::Merge}) {
        const auto fallback=iceberg_row_write_settings(command,{});
        EXPECT_EQ(fallback.mode,IcebergRowWriteMode::CopyOnWrite);
        EXPECT_EQ(fallback.isolation,IcebergRowWriteIsolation::Serializable);
        const auto selected=iceberg_row_write_settings(command,properties);
        EXPECT_EQ(selected.mode,command==IcebergRowWriteCommand::Update?IcebergRowWriteMode::CopyOnWrite:IcebergRowWriteMode::MergeOnRead);
        EXPECT_EQ(selected.isolation,command==IcebergRowWriteCommand::Delete?IcebergRowWriteIsolation::Snapshot:IcebergRowWriteIsolation::Serializable);
    }
    EXPECT_EQ(iceberg_row_write_settings(IcebergRowWriteCommand::Delete,{{"write.merge.mode","invalid"}}).mode,
              IcebergRowWriteMode::CopyOnWrite);
}

TEST(MetadataModel, UnsupportedRowWriteOptionsRetainTheirErrorClassification) {
    for(auto command:{IcebergRowWriteCommand::Delete,IcebergRowWriteCommand::Update,IcebergRowWriteCommand::Merge}) {
        const std::string name=command==IcebergRowWriteCommand::Delete?"delete":command==IcebergRowWriteCommand::Update?"update":"merge";
        for(const auto &entry:MetadataProperties{{"write."+name+".mode","unknown"},{"write."+name+".isolation-level","unknown"}}) {
            try { (void)iceberg_row_write_settings(command,{{entry.first,entry.second}});FAIL(); }
            catch(const MetadataError &error) { EXPECT_EQ(error.code,MetadataErrorCode::Unsupported); }
        }
    }
    EXPECT_THROW(iceberg_row_write_settings(static_cast<IcebergRowWriteCommand>(0),{}),MetadataError);
}

TEST(MetadataModel, TableAndSchemaV1HaveIndependentGoldenEncodings) {
    EXPECT_EQ(encode(MetadataTable{"cat","ns","orders"},metadata_table),table_wire);
    check_table(decode<MetadataTable>(table_wire,metadata_table));
    EXPECT_EQ(encode(schema(),metadata_schema),schema_wire);
    EXPECT_EQ(decode<LogicalSchema>(schema_wire,metadata_schema),schema());
    LogicalSchema fields{{42,"id",{LogicalTypeId::BigInt},false},{99,"amount",{LogicalTypeId::Decimal,12,2},true}};
    const std::string expected="2 42 \"id\" 0 0 0 0 99 \"amount\" 1 12 2 1 ";
    EXPECT_EQ(encode(fields,metadata_schema),expected);
    EXPECT_EQ(decode<LogicalSchema>(expected,metadata_schema),fields);
}

TEST(MetadataModel, SchemaRejectsTruncationInvalidKindsAndDuplicateIdentities) {
    for(const auto &wire:std::vector<std::string>{"", "0 ","1001 ","1 42 \"id\" 99 0 0 0 ",
            "1 42 \"id\" -1 0 0 0 ","1 42 \"id\" 1 2 3 0 ",
            "1 0 \"id\" 0 0 0 0 ","1 42 \"\" 0 0 0 0 ",
            "2 42 \"id\" 0 0 0 0 42 \"other\" 0 0 0 0 ",
            "2 42 \"id\" 0 0 0 0 99 \"id\" 0 0 0 0 ","1 42 \"id\" 0 0 "}) {
        SCOPED_TRACE(wire);EXPECT_THROW(decode<LogicalSchema>(wire,metadata_schema),std::invalid_argument);
    }
    EXPECT_THROW(encode(LogicalSchema{},metadata_schema),std::invalid_argument);
    EXPECT_EQ(decode<LogicalSchema>(schema_wire,metadata_schema),schema());
    LogicalSchema boundary;
    for(uint32_t id=1;id<=1000;++id)boundary.push_back({id,"f"+std::to_string(id),{LogicalTypeId::BigInt},true});
    EXPECT_EQ(decode<LogicalSchema>(encode(boundary,metadata_schema),metadata_schema),boundary);
}

TEST(MetadataModel, PropertiesKeepQuotedBytesAndEnforceKeyValueAndCountBounds) {
    const MetadataProperties properties{{"owner","a \"quoted\" \\ team\n"}};
    EXPECT_EQ(decode<MetadataProperties>(encode(properties,metadata_properties),metadata_properties),properties);
    MetadataProperties boundary{{std::string(128,'k'),std::string(16384,'v')}};
    EXPECT_EQ(decode<MetadataProperties>(encode(boundary,metadata_properties),metadata_properties),boundary);
    for(unsigned i=0;i<1000;++i)boundary.emplace("key"+std::to_string(i),"v");
    EXPECT_THROW(encode(boundary,metadata_properties),std::invalid_argument);
    boundary.erase("key999");
    EXPECT_EQ(decode<MetadataProperties>(encode(boundary,metadata_properties),metadata_properties).size(),1000u);
    for(const auto &wire:std::vector<std::string>{"1001 ","1 \"exists\" \"v\" ","1 \"location\" \"v\" ",
            "1 \"\" \"v\" ","2 \"k\" \"a\" \"k\" \"b\" ","1 \"k\" ",
            "1 \""+std::string(129,'k')+"\" \"v\" ","1 \"k\" \""+std::string(16385,'v')+"\" "}) {
        EXPECT_THROW(decode<MetadataProperties>(wire,metadata_properties),std::invalid_argument);
    }
}

TEST(MetadataModel, GenericTextRejectsEmbeddedNulAndOneMiBOverflow) {
    for(const auto &value:{std::string("a\0b",3),std::string(1048577,'x')}) {
        std::ostringstream wire;wire<<std::quoted(value)<<" \"name\" \"type\" \"warehouse\" 1 1 ";
        EXPECT_THROW(decode<MetadataCatalog>(wire.str(),metadata_catalog),std::invalid_argument);
    }
    EXPECT_EQ(decode<MetadataCatalog>("\"id\" \"cat\" \"internal\" \"warehouse\" 7 1 ",metadata_catalog).configuration_version,7);
}

TEST(MetadataModel, CatalogNamespaceAndTableInfoPreserveOwnedIdentityAndVersionFields) {
    MetadataCatalog catalog{"catalog-id","cat","internal","warehouse",7,false};
    const std::string catalog_wire="\"catalog-id\" \"cat\" \"internal\" \"warehouse\" 7 0 ";
    EXPECT_EQ(encode(catalog,metadata_catalog),catalog_wire);
    const auto restored=decode<MetadataCatalog>(catalog_wire,metadata_catalog);
    EXPECT_EQ(restored.id,"catalog-id");EXPECT_EQ(restored.name,"cat");EXPECT_EQ(restored.type,"internal");
    EXPECT_EQ(restored.warehouse,"warehouse");EXPECT_EQ(restored.configuration_version,7);EXPECT_FALSE(restored.managed);
    const MetadataNamespace ns{"cat","ns",{{"owner","team"}}};
    const auto decoded=decode<MetadataNamespace>("\"cat\" \"ns\" 1 \"owner\" \"team\" ",metadata_namespace);
    EXPECT_EQ(encode(ns,metadata_namespace),"\"cat\" \"ns\" 1 \"owner\" \"team\" ");
    EXPECT_EQ(decoded.catalog,"cat");EXPECT_EQ(decoded.name,"ns");EXPECT_EQ(decoded.properties,ns.properties);
    const auto info=table_info();
    const std::string expected=table_wire+"\"table-id\" \"iceberg\" \"managed\" \"metadata/v1\" \"warehouse/orders\" 7 12 3 "+schema_wire;
    EXPECT_EQ(encode(info,metadata_table_info),expected);
    const auto result=decode<MetadataTableInfo>(expected,metadata_table_info);
    check_table(result.table);EXPECT_EQ(result.table_id,"table-id");EXPECT_EQ(result.revision,7);
    EXPECT_EQ(result.snapshot,12);EXPECT_EQ(result.schema_id,3);EXPECT_EQ(result.schema,logical_id);
    EXPECT_EQ(result.metadata,"metadata/v1");EXPECT_EQ(result.location,"warehouse/orders");
    EXPECT_EQ(result.format,"iceberg");EXPECT_EQ(result.ownership,"managed");
}

TEST(MetadataModel, AppendWritePreservesTheV1EnvelopeWithoutOptionalMarkers) {
    EXPECT_EQ(encode(write(),metadata_write),append_wire);
    const auto result=read_write(append_wire);
    check_table(result.table);EXPECT_EQ(result.operation,"op");EXPECT_EQ(result.query,"query");
    EXPECT_EQ(result.table_id,"table-id");EXPECT_EQ(result.base_metadata,"metadata/v1");
    EXPECT_EQ(result.schema_id,3);EXPECT_EQ(result.schema,logical_id);
    EXPECT_FALSE(result.overwrite);EXPECT_FALSE(result.pg_receipt);EXPECT_FALSE(result.row_delta);
    EXPECT_FALSE(result.cow_delete);EXPECT_FALSE(result.is_partition_overwrite());EXPECT_TRUE(result.rewrite_files.empty());
    auto receipt=write();receipt.pg_receipt=true;
    EXPECT_EQ(encode(receipt,metadata_write),"pg_receipt "+append_wire);
    EXPECT_TRUE(read_write("pg_receipt "+append_wire).pg_receipt);
}

TEST(MetadataModel, LegacyPartitionSetsNormalizeDeterministicallyAndKeepInputUnchanged) {
    auto input=write();input.overwrite=true;input.overwrite_partitions=std::vector<int64_t>{7,-1,0};
    const auto encoded=encode(input,metadata_write);
    EXPECT_EQ(encoded,"partition_set_overwrite 3 -1 0 7 "+table_wire+"\"op\" \"query\" \"table-id\" \"metadata/v1\" 1 3 "+schema_wire);
    EXPECT_EQ(*input.overwrite_partitions,std::vector<int64_t>({7,-1,0}));
    const auto decoded=read_write(encoded);ASSERT_TRUE(decoded.overwrite_partitions);
    EXPECT_EQ(*decoded.overwrite_partitions,std::vector<int64_t>({-1,0,7}));
    input.overwrite_partitions.reset();input.overwrite_partition=0;
    const auto single=read_write(encode(input,metadata_write));ASSERT_TRUE(single.overwrite_partition);
    EXPECT_EQ(*single.overwrite_partition,0);EXPECT_TRUE(single.is_partition_overwrite());
}

TEST(MetadataModel, PartitionSetBoundsAndDuplicatesAreRejectedWithValidationErrors) {
    for(auto values:{std::vector<int64_t>{},std::vector<int64_t>{1,1},std::vector<int64_t>(10001,1)}) {
        if(values.size()>10000)for(size_t i=0;i<values.size();++i)values[i]=i;
        validation([&]{normalize_overwrite_partitions(values);},values.size()==2?
            "partition overwrite values must be distinct":"partition overwrite requires 1 to 10000 values");
    }
    std::vector<int64_t> boundary(10000);for(size_t i=0;i<boundary.size();++i)boundary[i]=10000-i;
    normalize_overwrite_partitions(boundary);ASSERT_EQ(boundary.size(),10000u);
    EXPECT_EQ(boundary.front(),1);EXPECT_EQ(boundary.back(),10000);
}

TEST(MetadataModel, TypedPartitionValuesDistinguishNullEmptyAndArbitraryBinaryBytes) {
    auto input=write();input.overwrite=true;
    input.overwrite_values=MetadataPartitionValues{42,{std::string("\0\xff",2),std::string{},std::nullopt}};
    const auto wire=encode(input,metadata_write);
    EXPECT_EQ(wire,"partition_values_overwrite 42 3 0 1 \"\" 1 \"00ff\" "+table_wire+
        "\"op\" \"query\" \"table-id\" \"metadata/v1\" 1 3 "+schema_wire);
    ASSERT_TRUE(input.overwrite_values->values[0]);EXPECT_EQ(*input.overwrite_values->values[0],std::string("\0\xff",2));
    const auto result=read_write(wire);ASSERT_TRUE(result.overwrite_values);
    EXPECT_EQ(result.overwrite_values->source_id,42u);
    EXPECT_EQ(result.overwrite_values->values,std::vector<std::optional<std::string>>({std::nullopt,std::string{},std::string("\0\xff",2)}));
}

TEST(MetadataModel, TypedPartitionScopeEnforcesIdentityCountDistinctnessAndByteBudget) {
    for(auto scope:{MetadataPartitionValues{0,{"a"}},MetadataPartitionValues{42,{}},
                    MetadataPartitionValues{42,std::vector<std::optional<std::string>>(10001)}}) {
        if(scope.values.size()>10000)for(size_t i=0;i<scope.values.size();++i)scope.values[i]="p"+std::to_string(i);
        validation([&]{normalize_overwrite_values(scope);},"typed overwrite requires a source and 1 to 10000 values");
    }
    for(auto values:std::vector<std::vector<std::optional<std::string>>>{{std::nullopt,std::nullopt},{"a","a"}}) {
        MetadataPartitionValues scope{42,values};
        validation([&]{normalize_overwrite_values(scope);},"partition overwrite values must be distinct");
    }
    MetadataPartitionValues boundary{42,{std::string(512*1024,'x')}};
    EXPECT_NO_THROW(normalize_overwrite_values(boundary));
    boundary.values.push_back("y");
    validation([&]{normalize_overwrite_values(boundary);},"partition overwrite values exceed the metadata limit");
}

TEST(MetadataModel, TypedOverwriteProducerRejectsOtherWriteEnvelopesBeforeEncoding) {
    for(int mode=0;mode<6;++mode) {
        SCOPED_TRACE(mode);auto input=write();input.overwrite=true;input.overwrite_values=MetadataPartitionValues{42,{"a"}};
        if(mode==0)input.overwrite=false;
        if(mode==1)input.overwrite_partition=1;
        if(mode==2)input.overwrite_partitions=std::vector<int64_t>{1};
        if(mode==3)input.cow_delete=MetadataIntegerEquality{42,1};
        if(mode==4)input.rewrite_partition=1;
        if(mode==5)input.rewrite_files={"a","b"};
        std::ostringstream out;
        validation([&]{metadata_write(out,input);},"typed overwrite envelopes are mutually exclusive");
        EXPECT_TRUE(out.str().empty());
    }
    auto input=write();input.overwrite_partition=1;input.overwrite_partitions=std::vector<int64_t>{2};
    validation([&]{(void)encode(input,metadata_write);},"partition overwrite envelopes are mutually exclusive");
}

TEST(MetadataModel, TypedPartitionDecoderRejectsMalformedPresenceAndHexWithoutPoisoningLaterReads) {
    for(const auto &prefix:{"partition_values_overwrite 42 0 ","partition_values_overwrite 42 10001 ",
            "partition_values_overwrite 42 1 2 ","partition_values_overwrite 42 1 1 \"f\" ",
            "partition_values_overwrite 42 1 1 \"FF\" ","partition_values_overwrite 42 1 1 \"xz\" "}) {
        EXPECT_THROW(read_write(prefix+append_wire),std::invalid_argument);
    }
    const auto recovered=read_write(append_wire);EXPECT_EQ(recovered.operation,"op");
}

TEST(MetadataModel, RowDeltaCommandsAndReceiptMarkerRetainTheirFixedSnapshot) {
    for(auto command:{IcebergRowWriteCommand::Delete,IcebergRowWriteCommand::Update,IcebergRowWriteCommand::Merge}) {
        for(bool receipt:{false,true}) {
            auto input=write();input.pg_receipt=receipt;input.row_delta=MetadataRowDelta{command,12};
            const auto expected=(receipt?std::string("pg_receipt "):std::string{})+
                "row_delta "+std::to_string(static_cast<unsigned>(command))+" 12 "+append_wire;
            EXPECT_EQ(encode(input,metadata_write),expected);
            const auto result=read_write(expected);ASSERT_TRUE(result.row_delta);
            EXPECT_EQ(result.row_delta->command,command);EXPECT_EQ(result.row_delta->base_snapshot,12);
            EXPECT_EQ(result.pg_receipt,receipt);
        }
    }
}

TEST(MetadataModel, RowDeltaRejectsInvalidBasesAndEveryCompetingEnvelope) {
    for(int fault=0;fault<12;++fault) {
        SCOPED_TRACE(fault);auto input=write();input.row_delta=MetadataRowDelta{IcebergRowWriteCommand::Delete,0};
        if(fault==0)input.row_delta->command=static_cast<IcebergRowWriteCommand>(0);
        if(fault==1)input.row_delta->command=static_cast<IcebergRowWriteCommand>(4);
        if(fault==2)input.row_delta->base_snapshot=-1;
        if(fault==3)input.schema_id=-1;
        if(fault==4)input.base_metadata.clear();
        if(fault==5)input.overwrite=true;
        if(fault==6)input.overwrite_partition=0;
        if(fault==7)input.overwrite_partitions=std::vector<int64_t>{0};
        if(fault==8)input.overwrite_values=MetadataPartitionValues{42,{"a"}};
        if(fault==9)input.cow_delete=MetadataIntegerEquality{42,0};
        if(fault==10)input.cow_update=true;
        if(fault==11)input.rewrite_files={"a","b"};
        validation([&]{validate_metadata_row_delta(input);},"invalid Iceberg row delta envelope");
        validation([&]{(void)encode(input,metadata_write);},"invalid Iceberg row delta envelope");
    }
    auto legal=write();legal.row_delta=MetadataRowDelta{IcebergRowWriteCommand::Delete,0};
    EXPECT_NO_THROW(validate_metadata_row_delta(legal));
    legal.rewrite_partition=0;
    validation([&]{validate_metadata_row_delta(legal);},"invalid Iceberg row delta envelope");
    EXPECT_THROW(read_write("row_delta 4 0 "+append_wire),MetadataError);
}

TEST(MetadataModel, CowAndRewriteMarkersPreserveTheirSeparateScopes) {
    for(bool update:{false,true}) {
        auto input=write();input.pg_receipt=true;input.cow_delete=MetadataIntegerEquality{42,-7};input.cow_update=update;
        const auto expected=std::string("pg_receipt ")+(update?"cow_update":"cow_delete")+" 42 -7 "+append_wire;
        EXPECT_EQ(encode(input,metadata_write),expected);const auto result=read_write(expected);
        ASSERT_TRUE(result.cow_delete);EXPECT_EQ(result.cow_delete->field_id,42u);EXPECT_EQ(result.cow_delete->value,-7);
        EXPECT_EQ(result.cow_update,update);EXPECT_TRUE(result.pg_receipt);
    }
    for(bool partition:{false,true}) {
        auto input=write();input.rewrite_files={"data/a","data/b"};input.pg_receipt=true;
        if(partition)input.rewrite_partition=0;
        const auto expected=std::string(partition?"rewrite_partition 0 ":"rewrite_files ")+
            R"(2 "data/a" "data/b" pg_receipt )"+append_wire;
        EXPECT_EQ(encode(input,metadata_write),expected);
        const auto result=read_write(expected);
        EXPECT_EQ(result.rewrite_files,input.rewrite_files);EXPECT_EQ(result.rewrite_partition,input.rewrite_partition);
        EXPECT_TRUE(result.pg_receipt);
    }
    EXPECT_THROW(read_write("rewrite_files 1 \"a\" "+append_wire),std::invalid_argument);
    EXPECT_THROW(read_write("rewrite_files 33 "+append_wire),std::invalid_argument);
    EXPECT_THROW(read_write("row_bad 0 "+append_wire),std::invalid_argument);
}

TEST(MetadataModel, PlainAndMatchedFileRecordsKeepTheirIndependentWireVersions) {
    const auto input=file();const std::string record="\"q\" 1 2 3 \"data/a\" 4 5 \"digest\" ";
    EXPECT_EQ(encode_metadata_seal_selection({input}),"1 "+record);
    const auto restored=read_files("1 "+record);ASSERT_EQ(restored.size(),1u);
    EXPECT_EQ(restored[0].query,"q");EXPECT_EQ(restored[0].stage,1u);EXPECT_EQ(restored[0].task,2u);
    EXPECT_EQ(restored[0].attempt,3u);EXPECT_EQ(restored[0].path,"data/a");EXPECT_EQ(restored[0].rows,4u);
    EXPECT_EQ(restored[0].bytes,5u);EXPECT_EQ(restored[0].sha256,"digest");
    EXPECT_FALSE(restored[0].matched_rows);EXPECT_FALSE(restored[0].position_delete);
    auto counted=input;counted.matched_rows=0;
    EXPECT_EQ(encode_metadata_seal_selection({counted}),"matched_rows 1 "+record+"0 ");
    const auto result=read_files("matched_rows 1 "+record+"4 ");
    ASSERT_EQ(result.size(),1u);
    ASSERT_TRUE(result[0].matched_rows);EXPECT_EQ(*result[0].matched_rows,4u);
    EXPECT_THROW(read_files("matched_rows 1 "+record+"5 "),std::invalid_argument);
    EXPECT_THROW(encode_metadata_seal_selection({input,counted}),std::invalid_argument);
}

TEST(MetadataModel, PositionDeleteFilesKeepRolesAndCanonicalReferencesWithoutMutatingProducer) {
    auto deletion=file();deletion.path="data/delete";
    deletion.position_delete=MetadataPositionDeleteFile{{"data/b","data/a"}};
    const std::string expected=R"(position_deletes 2 "q" 1 2 3 "data/a" 4 5 "digest" 0 "q" 1 2 3 "data/delete" 4 5 "digest" 1 2 "data/a" "data/b" )";
    EXPECT_EQ(encode_metadata_seal_selection({file(),deletion}),expected);
    const auto result=read_files(expected);ASSERT_EQ(result.size(),2u);
    EXPECT_FALSE(result[0].position_delete);ASSERT_TRUE(result[1].position_delete);
    EXPECT_EQ(result[1].path,"data/delete");
    EXPECT_EQ(result[1].position_delete->referenced_data_files,std::vector<std::string>({"data/a","data/b"}));
    EXPECT_EQ(deletion.position_delete->referenced_data_files,std::vector<std::string>({"data/b","data/a"}));
    deletion.matched_rows=0;
    validation([&]{(void)encode_metadata_seal_selection({deletion});},"position delete files cannot carry UPDATE match counts");
    EXPECT_THROW(read_files("position_deletes 0 "),std::invalid_argument);
    EXPECT_THROW(read_files("position_deletes 1 \"q\" 1 2 3 \"data/a\" 4 5 \"digest\" 0 "),std::invalid_argument);
}

TEST(MetadataModel, DeleteReferencesEnforcePathIdentityAndSelectionBudget) {
    for(auto paths:std::vector<std::vector<std::string>>{{},{""},{"a","a"},{std::string("a\0b",3)},
            {std::string(1048577,'a')},std::vector<std::string>(10001,"a")}) {
        if(paths.size()>10000)for(size_t i=0;i<paths.size();++i)paths[i]="data/"+std::to_string(i);
        MetadataPositionDeleteFile value{paths};
        EXPECT_THROW(normalize_position_delete_references(value),MetadataError);
    }
    MetadataPositionDeleteFile boundary{{std::string(1048576,'a')}};
    EXPECT_NO_THROW(normalize_position_delete_references(boundary));
    boundary.referenced_data_files.push_back("b");
    validation([&]{normalize_position_delete_references(boundary);},"position delete references exceed the Seal limit");
}

TEST(MetadataModel, SealSelectionEnforcesRecordAndByteLimits) {
    EXPECT_EQ(encode_metadata_seal_selection({}),"0 ");EXPECT_TRUE(read_files("0 ").empty());
    auto input=file();input.query.clear();input.path.clear();input.sha256.clear();
    EXPECT_NO_THROW(encode_metadata_seal_selection(std::vector<MetadataFile>(10000,input)));
    validation([&]{(void)encode_metadata_seal_selection(std::vector<MetadataFile>(10001,input));},
               "too many selected files for SealWrite (limit 10000)");
    input=file();input.path.clear();
    const std::string fixed_record=R"(1 "q" 1 2 3 "" 4 5 "digest" )";
    input.path=std::string(metadata_seal_selection_limit-fixed_record.size(),'x');
    EXPECT_EQ(encode_metadata_seal_selection({input}).size(),metadata_seal_selection_limit);
    input.path.push_back('x');
    validation([&]{(void)encode_metadata_seal_selection({input});},
               "selected file record too large for SealWrite (limit 1 MiB)");
    EXPECT_THROW(read_files("10001 "),std::invalid_argument);
    EXPECT_THROW(read_files("matched_bad 0 "),std::invalid_argument);
    EXPECT_THROW(read_files("position_bad 0 "),std::invalid_argument);
}

TEST(MetadataModel, PinnedTimePreservesLegacyPhysicalSchemaPrefix) {
    const auto prefix = "physical_schema " + schema_wire + table_wire;
    const std::string logical = R"(1 42 "id" 12 0 0 0 )";
    const auto info = prefix + R"("table-id" "iceberg" "managed" "metadata/v1" "warehouse/orders" 7 12 3 )" + logical;
    const auto read = prefix + R"("tx" "table-id" "metadata/v1" 12 3 7 )" + logical + "0 ";
    const auto table = decode<MetadataTableInfo>(info, metadata_table_info);
    const auto pinned = decode<MetadataRead>(read, metadata_read);
    EXPECT_EQ(table.schema, (LogicalSchema{{42, "id", {LogicalTypeId::Time}, false}}));
    EXPECT_EQ(table.storage_schema, (StorageSchema{{42, "id", {StorageTypeId::BigInt}, false}}));
    EXPECT_EQ(pinned.schema, table.schema);
    EXPECT_EQ(pinned.storage_schema, table.storage_schema);
    EXPECT_EQ(encode(table, metadata_table_info), info);
    EXPECT_EQ(encode(pinned, metadata_read), read);
    auto invalid = pinned;
    invalid.storage_schema.front().id = 17;
    EXPECT_THROW(encode(invalid, metadata_read), std::invalid_argument);
    const std::string changed = R"(physical_schema 1 17 "id" 0 0 0 0 )";
    EXPECT_THROW(decode<MetadataRead>(changed + read.substr(prefix.size() - table_wire.size()), metadata_read),
                 std::invalid_argument);
    EXPECT_THROW(decode<MetadataTableInfo>(changed + info.substr(prefix.size() - table_wire.size()), metadata_table_info),
                 std::invalid_argument);
}

TEST(MetadataModel, ReadEnvelopePreservesFilesAndSeparatesSnapshotFromCatalogRevision) {
    MetadataRead input;input.table={"cat","ns","orders"};input.transaction_id="tx";input.table_id="table-id";
    input.metadata="metadata/v1";input.snapshot=12;input.schema_id=3;input.revision=7;input.schema=logical_id;
    input.files={"data/a","data/b"};
    const auto expected=table_wire+"\"tx\" \"table-id\" \"metadata/v1\" 12 3 7 "+schema_wire+"2 \"data/a\" \"data/b\" ";
    EXPECT_EQ(encode(input,metadata_read),expected);const auto result=decode<MetadataRead>(expected,metadata_read);
    check_table(result.table);EXPECT_EQ(result.transaction_id,"tx");EXPECT_EQ(result.table_id,"table-id");
    EXPECT_EQ(result.metadata,"metadata/v1");EXPECT_EQ(result.snapshot,12);EXPECT_EQ(result.schema_id,3);
    EXPECT_EQ(result.revision,7);EXPECT_EQ(result.schema,logical_id);EXPECT_EQ(result.files,input.files);
    const auto prefix=table_wire+"\"tx\" \"table-id\" \"metadata/v1\" 12 3 7 "+schema_wire;
    EXPECT_THROW(decode<MetadataRead>(prefix+"100001 ",metadata_read),std::invalid_argument);
    EXPECT_THROW(decode<MetadataRead>(prefix+"1 ",metadata_read),std::invalid_argument);
}

MetadataRewritePreview preview() {
    MetadataRewritePreview value;value.base.table={"cat","ns","orders"};value.base.table_id="table-id";
    value.base.metadata="metadata/v1";value.base.schema=logical_id;
    value.files={{"data/a",32,4},{"data/b",64,8}};return value;
}
TEST(MetadataModel, RewritePreviewV1AndV2KeepScopeAndFixedBase) {
    for(bool partition:{false,true}) {
        auto input=preview();if(partition)input.partition=-1;
        const std::string expected=std::string(partition?"LEMO_REWRITE_PREVIEW 1 ":"LEMO_REWRITE_PREVIEW 2 ")+
            table_wire+R"("" "table-id" "metadata/v1" 0 0 0 )"+schema_wire+"0 "+
            (partition?"-1 ":"")+"2\n\"data/a\" 32 4\n\"data/b\" 64 8\n";
        EXPECT_EQ(encode(input,metadata_rewrite_preview),expected);
        const auto result=decode<MetadataRewritePreview>(expected,metadata_rewrite_preview);
        EXPECT_EQ(result.partition,input.partition);EXPECT_EQ(result.base.table_id,"table-id");
        EXPECT_EQ(result.base.metadata,"metadata/v1");EXPECT_TRUE(result.base.files.empty());
        ASSERT_EQ(result.files.size(),2u);EXPECT_EQ(result.files[0].path,"data/a");
        EXPECT_EQ(result.files[0].bytes,32u);EXPECT_EQ(result.files[1].rows,8u);
    }
    auto empty=preview();empty.files.clear();EXPECT_TRUE(decode<MetadataRewritePreview>(encode(empty,metadata_rewrite_preview),metadata_rewrite_preview).files.empty());
}

TEST(MetadataModel, RewritePreviewRejectsPinsInvalidCandidatesAndExcessBudgets) {
    for(int fault=0;fault<9;++fault) {
        auto value=preview();
        if(fault==0)value.base.transaction_id="pin";
        if(fault==1)value.base.files={"held"};
        if(fault==2)value.files.resize(1);
        if(fault==3)value.files.resize(33,MetadataRewriteCandidate{"file",1,1});
        if(fault==4)value.files[0].path.clear();
        if(fault==5)value.files[0].path=std::string(4097,'x');
        if(fault==6)value.files[0].bytes=0;
        if(fault==7)value.files[0].bytes=metadata_rewrite_byte_limit;
        if(fault==8)value.files[0].rows=std::numeric_limits<uint64_t>::max();
        SCOPED_TRACE(fault);
        const auto wire=encode(value,metadata_rewrite_preview);
        EXPECT_THROW(decode<MetadataRewritePreview>(wire,metadata_rewrite_preview),std::invalid_argument);
    }
    EXPECT_THROW(decode<MetadataRewritePreview>("LEMO_REWRITE_PREVIEW 3 ",metadata_rewrite_preview),std::invalid_argument);
    auto boundary=preview();boundary.files[0].bytes=metadata_rewrite_byte_limit-64;
    EXPECT_EQ(decode<MetadataRewritePreview>(encode(boundary,metadata_rewrite_preview),metadata_rewrite_preview).files.size(),2u);
}

MetadataTableDescription description() {
    MetadataTableDescription value;value.table=table_info();value.source_identity="source-id";
    value.definition_version="metadata/v1";value.layout={1,{{0,{}},{1,{{42,1000,"id_part","bucket[32]"}}}}};
    value.capabilities={"read","write"};return value;
}
TEST(MetadataModel, DescriptionsPreserveHistoricalLayoutsAndUnknownTransformsAsMetadata) {
    const auto input=description();
    const auto expected=info_wire+R"("source-id" "metadata/v1" 1 2 0 0 1 1 42 1000 "id_part" "bucket[32]" 2 "read" "write" )";
    EXPECT_EQ(encode(input,metadata_table_description),expected);
    const auto result=decode<MetadataTableDescription>(expected,metadata_table_description);
    check_table(result.table.table);EXPECT_EQ(result.table.table_id,"table-id");
    EXPECT_EQ(result.table.metadata,"metadata/v1");EXPECT_EQ(result.table.schema,logical_id);
    EXPECT_EQ(result.table.revision,7);EXPECT_EQ(result.table.snapshot,12);
    EXPECT_EQ(result.source_identity,"source-id");EXPECT_EQ(result.definition_version,"metadata/v1");
    EXPECT_EQ(result.layout.default_spec_id,1);ASSERT_EQ(result.layout.specs.size(),2u);
    EXPECT_EQ(result.layout.specs[0].spec_id,0);EXPECT_TRUE(result.layout.specs[0].fields.empty());
    ASSERT_EQ(result.layout.specs[1].fields.size(),1u);
    EXPECT_EQ(result.layout.specs[1].fields[0].source_id,42);EXPECT_EQ(result.layout.specs[1].fields[0].field_id,1000);
    EXPECT_EQ(result.layout.specs[1].fields[0].name,"id_part");EXPECT_EQ(result.layout.specs[1].fields[0].transform,"bucket[32]");
    EXPECT_EQ(result.capabilities,std::vector<std::string>({"read","write"}));
    auto unknown=input;unknown.layout.specs[1].fields[0].transform="future-transform[7]";
    const auto future=decode<MetadataTableDescription>(encode(unknown,metadata_table_description),metadata_table_description);
    ASSERT_EQ(future.layout.specs.size(),2u);
    ASSERT_EQ(future.layout.specs[1].fields.size(),1u);
    EXPECT_EQ(future.layout.specs[1].fields[0].transform,"future-transform[7]");
}

TEST(MetadataModel, DescriptionDecoderRejectsMissingIdentityAndMalformedLayoutCoordinates) {
    for(int fault=0;fault<12;++fault) {
        auto value=description();
        if(fault==0)value.source_identity.clear();
        if(fault==1)value.definition_version.clear();
        if(fault==2)value.layout.default_spec_id=-1;
        if(fault==3)value.layout.default_spec_id=7;
        if(fault==4){value.layout.default_spec_id=0;value.layout.specs[1].spec_id=0;}
        if(fault==5)value.layout.specs[1].fields[0].source_id=0;
        if(fault==6)value.layout.specs[1].fields[0].field_id=0;
        if(fault==7)value.layout.specs[1].fields[0].name.clear();
        if(fault==8)value.layout.specs[1].fields[0].transform.clear();
        if(fault==9 || fault==10) {
            auto duplicate=value.layout.specs[1].fields[0];
            if(fault==9)duplicate.name="another_name";
            else duplicate.field_id=1001;
            value.layout.specs[1].fields.push_back(duplicate);
        }
        if(fault==11)value.layout.specs[0].spec_id=-1;
        SCOPED_TRACE(fault);
        const auto wire=encode(value,metadata_table_description);
        EXPECT_THROW(decode<MetadataTableDescription>(wire,metadata_table_description),std::invalid_argument);
    }
}

TEST(MetadataModel, DescriptionCollectionCountsRejectOversizeAndKeepTheLegalMaximum) {
    auto value=description();value.layout.specs.clear();value.layout.default_spec_id=0;
    for(int32_t id=0;id<10000;++id)value.layout.specs.push_back({id,{}});
    const auto restored=decode<MetadataTableDescription>(encode(value,metadata_table_description),metadata_table_description);
    ASSERT_EQ(restored.layout.specs.size(),10000u);
    EXPECT_EQ(restored.layout.specs.front().spec_id,0);EXPECT_EQ(restored.layout.specs.back().spec_id,9999);
    value.layout.specs.push_back({10000,{}});
    EXPECT_THROW(encode(value,metadata_table_description),std::invalid_argument);
    value.layout.specs.clear();EXPECT_THROW(encode(value,metadata_table_description),std::invalid_argument);
    value=description();value.layout.specs[1].fields.clear();
    for(int32_t i=0;i<1001;++i)value.layout.specs[1].fields.push_back({42,1000+i,"p"+std::to_string(i),"bucket["+std::to_string(i+1)+"]"});
    EXPECT_THROW(encode(value,metadata_table_description),std::invalid_argument);
    const std::string prefix=table_wire+R"("table-id" "iceberg" "managed" "metadata/v1" "warehouse/orders" 7 12 3 )"+
        schema_wire+R"("source-id" "metadata/v1" )";
    for(const auto &layout:{"0 0 ","0 10001 ","0 1 0 1001 "})
        EXPECT_THROW(decode<MetadataTableDescription>(prefix+layout,metadata_table_description),std::invalid_argument);
}

TEST(MetadataModel, CatalogDescriptionEnforcesKindAndUniqueBoundedCapabilities) {
    MetadataCatalogDescription value{{"id","cat","iceberg","warehouse",1,true},"external",{"read"}};
    const std::string expected=R"("id" "cat" "iceberg" "warehouse" 1 1 "external" 1 "read" )";
    EXPECT_EQ(encode(value,metadata_catalog_description),expected);
    const auto result=decode<MetadataCatalogDescription>(expected,metadata_catalog_description);
    EXPECT_EQ(result.kind,"external");EXPECT_EQ(result.capabilities,std::vector<std::string>{"read"});
    value.kind="unknown";const auto invalid_kind=encode(value,metadata_catalog_description);
    EXPECT_THROW(decode<MetadataCatalogDescription>(invalid_kind,metadata_catalog_description),std::invalid_argument);
    value.kind="internal";
    MetadataCapabilities too_many;for(unsigned i=0;i<65;++i)too_many.push_back("cap"+std::to_string(i));
    for(auto capabilities:std::vector<MetadataCapabilities>{{"read","read"},{""},{std::string(129,'x')},too_many}) {
        value.capabilities=capabilities;EXPECT_THROW(encode(value,metadata_catalog_description),std::invalid_argument);
    }
    for(const auto &suffix:std::vector<std::string>{"65 ",R"(1 "" )", "1 \""+std::string(129,'x')+"\" "}) {
        const std::string prefix=R"("id" "cat" "iceberg" "warehouse" 1 1 "internal" )";
        EXPECT_THROW(decode<MetadataCatalogDescription>(prefix+suffix,metadata_catalog_description),std::invalid_argument);
    }
    value.capabilities.clear();for(unsigned i=0;i<64;++i)value.capabilities.push_back("cap"+std::to_string(i));
    EXPECT_EQ(decode<MetadataCatalogDescription>(encode(value,metadata_catalog_description),metadata_catalog_description).capabilities,value.capabilities);
    EXPECT_THROW(decode<MetadataCatalogDescription>("\"id\" \"cat\" \"iceberg\" \"warehouse\" 1 1 \"internal\" 2 \"read\" \"read\" ",metadata_catalog_description),std::invalid_argument);
}

} // namespace
int main(int argc,char **argv) {
    lemo::test::initialize_googletest(argc,argv);return RUN_ALL_TESTS();
}
