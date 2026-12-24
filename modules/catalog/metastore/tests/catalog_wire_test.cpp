#include "gtest_runner.hpp"
#include "../src/catalog_wire.hpp"
#include <limits>

namespace {
using namespace lemo;
namespace codec = lemo::catalog_wire_detail;
const std::string digest(64, 'a');

LogicalSchema schema() {
    return {{99, "amount", {LogicalTypeId::Decimal, 38, 7}, true},
            {2, "key", {LogicalTypeId::BigInt}, false}};
}
// Expected protobuf fields are specified independently of the production encoder.
void set_schema(google::protobuf::RepeatedPtrField<wire::ColumnField> *fields) {
    auto *amount = fields->Add();
    amount->set_id(99); amount->set_name("amount"); amount->set_nullable(true);
    amount->mutable_type()->set_kind(wire::TYPEKIND_DECIMAL);
    amount->mutable_type()->set_precision(38); amount->mutable_type()->set_scale(7);
    auto *key = fields->Add();
    key->set_id(2); key->set_name("key"); key->set_nullable(false);
    key->mutable_type()->set_kind(wire::TYPEKIND_BIGINT);
}
void expect_schema(const google::protobuf::RepeatedPtrField<wire::ColumnField> &fields) {
    ASSERT_EQ(fields.size(), 2);
    EXPECT_EQ(fields[0].id(), 99u); EXPECT_EQ(fields[0].name(), "amount");
    EXPECT_TRUE(fields[0].nullable()); EXPECT_EQ(fields[0].type().kind(), wire::TYPEKIND_DECIMAL);
    EXPECT_EQ(fields[0].type().precision(), 38u); EXPECT_EQ(fields[0].type().scale(), 7u);
    EXPECT_EQ(fields[1].id(), 2u); EXPECT_EQ(fields[1].name(), "key");
    EXPECT_FALSE(fields[1].nullable()); EXPECT_EQ(fields[1].type().kind(), wire::TYPEKIND_BIGINT);
    EXPECT_EQ(fields[1].type().precision(), 0u); EXPECT_EQ(fields[1].type().scale(), 0u);
}

TEST(CatalogWire, CommitEncodingPreservesAllCoordinatesAndSchemaOrder) {
    const CatalogCommit value{"request", "table", "orders", 4294967301LL, "s3://bucket/metadata", schema()};
    const auto result = codec::convert(value);
    EXPECT_EQ(result.request_id(), "request"); EXPECT_EQ(result.table_id(), "table");
    EXPECT_EQ(result.name(), "orders"); EXPECT_EQ(result.expected_revision(), 4294967301LL);
    EXPECT_EQ(result.metadata_uri(), "s3://bucket/metadata"); expect_schema(result.schema());
    EXPECT_EQ(value.schema, schema());
}
TEST(CatalogWire, CommitDecodingPreservesIndependentMessageFields) {
    wire::CatalogCommit message;
    message.set_request_id("request"); message.set_table_id("table"); message.set_name("orders");
    message.set_expected_revision(4294967301LL); message.set_metadata_uri("hdfs://host/path");
    set_schema(message.mutable_schema());
    const auto result = codec::convert(message);
    EXPECT_EQ(result.request_id, "request"); EXPECT_EQ(result.table_id, "table");
    EXPECT_EQ(result.name, "orders"); EXPECT_EQ(result.expected_revision, 4294967301LL);
    EXPECT_EQ(result.metadata_uri, "hdfs://host/path"); EXPECT_EQ(result.schema, schema());
    EXPECT_EQ(message.schema_size(), 2);
}
TEST(CatalogWire, SnapshotEncodingKeepsRevisionAndSchemaSeparateFromCommit) {
    const CatalogSnapshot value{"table", "orders", 4294967302LL, "/metadata/v2", schema()};
    const auto result = codec::convert(value);
    EXPECT_EQ(result.table_id(), "table"); EXPECT_EQ(result.name(), "orders");
    EXPECT_EQ(result.revision(), 4294967302LL); EXPECT_EQ(result.metadata_uri(), "/metadata/v2");
    expect_schema(result.schema());
}
TEST(CatalogWire, SnapshotDecodingPreservesIndependentMessageFields) {
    wire::CatalogSnapshot message;
    message.set_table_id("table"); message.set_name("orders");
    message.set_revision(4294967302LL); message.set_metadata_uri("file:///metadata/v2");
    set_schema(message.mutable_schema());
    const auto result = codec::convert(message);
    EXPECT_EQ(result.table_id, "table"); EXPECT_EQ(result.name, "orders");
    EXPECT_EQ(result.revision, 4294967302LL); EXPECT_EQ(result.metadata_uri, "file:///metadata/v2");
    EXPECT_EQ(result.schema, schema());
}
TEST(CatalogWire, DefaultMessagesRemainEmptyWithoutInventingStoreValidation) {
    const auto commit = codec::convert(wire::CatalogCommit{});
    EXPECT_TRUE(commit.request_id.empty()); EXPECT_TRUE(commit.table_id.empty()); EXPECT_TRUE(commit.name.empty());
    EXPECT_EQ(commit.expected_revision, 0); EXPECT_TRUE(commit.metadata_uri.empty()); EXPECT_TRUE(commit.schema.empty());
    const auto snapshot = codec::convert(wire::CatalogSnapshot{});
    EXPECT_TRUE(snapshot.table_id.empty()); EXPECT_TRUE(snapshot.name.empty()); EXPECT_EQ(snapshot.revision, 0);
    EXPECT_TRUE(snapshot.metadata_uri.empty()); EXPECT_TRUE(snapshot.schema.empty());
    EXPECT_EQ(codec::convert(commit).schema_size(), 0);
    EXPECT_EQ(codec::convert(snapshot).schema_size(), 0);
}
TEST(CatalogWire, SignedCoordinatesAndLengthAwareStringsAreNotNormalized) {
    const std::string text("a\0b\"\\", 6);
    for (const auto number : {std::numeric_limits<int64_t>::min(), int64_t{0}, std::numeric_limits<int64_t>::max()}) {
        SCOPED_TRACE(number);
        CatalogCommit commit{text, text, text, number, text, {}};
        const auto encoded = codec::convert(commit);
        EXPECT_EQ(encoded.request_id(), text); EXPECT_EQ(encoded.table_id(), text);
        EXPECT_EQ(encoded.name(), text); EXPECT_EQ(encoded.metadata_uri(), text);
        EXPECT_EQ(encoded.expected_revision(), number);
        wire::CatalogCommit independent;
        independent.set_request_id(text); independent.set_table_id(text); independent.set_name(text);
        independent.set_metadata_uri(text); independent.set_expected_revision(number);
        const auto decoded = codec::convert(independent);
        EXPECT_EQ(decoded.request_id, text); EXPECT_EQ(decoded.table_id, text);
        EXPECT_EQ(decoded.name, text); EXPECT_EQ(decoded.metadata_uri, text); EXPECT_EQ(decoded.expected_revision, number);
        CatalogSnapshot snapshot{text, text, number, text, {}};
        EXPECT_EQ(codec::convert(snapshot).revision(), number);
        wire::CatalogSnapshot input; input.set_revision(number);
        EXPECT_EQ(codec::convert(input).revision, number);
    }
}
TEST(CatalogWire, PublishedFilesKeepCompleteAndHistoricalAcknowledgements) {
    for (const auto &hash : {std::string{}, digest}) {
        for (const auto bytes : {int64_t{0}, int64_t{4294967301LL}, std::numeric_limits<int64_t>::max()}) {
            const PublishedFile value{"file:///data/object", bytes, hash};
            const auto encoded = codec::convert(value);
            EXPECT_EQ(encoded.uri(), value.uri); EXPECT_EQ(encoded.bytes(), bytes); EXPECT_EQ(encoded.sha256(), hash);
            wire::PublishedFile independent;
            independent.set_uri("s3://bucket/object"); independent.set_bytes(bytes); independent.set_sha256(hash);
            const auto decoded = codec::convert(independent);
            EXPECT_EQ(decoded.uri, "s3://bucket/object"); EXPECT_EQ(decoded.bytes, bytes); EXPECT_EQ(decoded.sha256, hash);
        }
    }
    const auto empty = codec::convert(wire::PublishedFile{});
    EXPECT_TRUE(empty.uri.empty()); EXPECT_EQ(empty.bytes, 0); EXPECT_TRUE(empty.sha256.empty());
}
TEST(CatalogWire, ReferenceIndexEncodingPreservesDuplicatesOrderAndEachDescriptor) {
    const ReferenceIndex value{{"/z", "/a", "/z"}, {{"/g2", 9, digest}, {"/g1", 0, ""}, {"/g2", 9, digest}}};
    const auto result = codec::convert(value);
    ASSERT_EQ(result.roots_size(), 3); ASSERT_EQ(result.groups_size(), 3);
    EXPECT_EQ(result.roots(0), "/z"); EXPECT_EQ(result.roots(1), "/a"); EXPECT_EQ(result.roots(2), "/z");
    EXPECT_EQ(result.groups(0).uri(), "/g2"); EXPECT_EQ(result.groups(0).bytes(), 9); EXPECT_EQ(result.groups(0).sha256(), digest);
    EXPECT_EQ(result.groups(1).uri(), "/g1"); EXPECT_EQ(result.groups(1).bytes(), 0); EXPECT_TRUE(result.groups(1).sha256().empty());
    EXPECT_EQ(result.groups(2).uri(), "/g2"); EXPECT_EQ(result.groups(2).bytes(), 9); EXPECT_EQ(result.groups(2).sha256(), digest);
}
TEST(CatalogWire, ReferenceIndexDecodingPreservesIndependentRepeatedFields) {
    wire::ReferenceIndex message;
    message.add_roots("/z"); message.add_roots("/a"); message.add_roots("/z");
    auto *group = message.add_groups(); group->set_uri("/g2"); group->set_bytes(4294967301LL); group->set_sha256(digest);
    group = message.add_groups(); group->set_uri("/g1"); group->set_bytes(0);
    const auto result = codec::convert(message);
    EXPECT_EQ(result.roots, (std::vector<std::string>{"/z", "/a", "/z"}));
    ASSERT_EQ(result.groups.size(), 2u);
    EXPECT_EQ(result.groups[0].uri, "/g2"); EXPECT_EQ(result.groups[0].bytes, 4294967301LL); EXPECT_EQ(result.groups[0].sha256, digest);
    EXPECT_EQ(result.groups[1].uri, "/g1"); EXPECT_EQ(result.groups[1].bytes, 0); EXPECT_TRUE(result.groups[1].sha256.empty());
    EXPECT_TRUE(codec::convert(wire::ReferenceIndex{}).roots.empty());
    EXPECT_TRUE(codec::convert(wire::ReferenceIndex{}).groups.empty());
    EXPECT_EQ(codec::convert(ReferenceIndex{}).roots_size(), 0);
    EXPECT_EQ(codec::convert(ReferenceIndex{}).groups_size(), 0);
}
TEST(CatalogWire, StateEncodingMapsEachNativeStateAndRetainsAbsence) {
    EXPECT_FALSE(codec::state(std::optional<WriteState>{}).has_state());
    const auto prepared = codec::state(WriteState::Prepared);
    ASSERT_TRUE(prepared.has_state()); EXPECT_EQ(prepared.state(), wire::WRITE_PREPARED);
    const auto committed = codec::state(WriteState::Committed);
    ASSERT_TRUE(committed.has_state()); EXPECT_EQ(committed.state(), wire::WRITE_COMMITTED);
    const auto aborted = codec::state(WriteState::Aborted);
    ASSERT_TRUE(aborted.has_state()); EXPECT_EQ(aborted.state(), wire::WRITE_ABORTED);
}
TEST(CatalogWire, StateDecodingDistinguishesMissingFromExplicitPrepared) {
    wire::CatalogState message;
    EXPECT_FALSE(codec::state(message));
    EXPECT_THROW(codec::present_state(message), std::invalid_argument);
    message.set_state(wire::WRITE_PREPARED);
    EXPECT_EQ(codec::state(message), WriteState::Prepared); EXPECT_EQ(codec::present_state(message), WriteState::Prepared);
    message.set_state(wire::WRITE_COMMITTED);
    EXPECT_EQ(codec::state(message), WriteState::Committed); EXPECT_EQ(codec::present_state(message), WriteState::Committed);
    message.set_state(wire::WRITE_ABORTED);
    EXPECT_EQ(codec::state(message), WriteState::Aborted); EXPECT_EQ(codec::present_state(message), WriteState::Aborted);
    message.clear_state(); EXPECT_FALSE(codec::state(message));
}
TEST(CatalogWire, UnknownIncomingStateIsRejectedAndLaterValidMessageStillDecodes) {
    wire::CatalogState message;
    for (const auto number : {-1, 3, std::numeric_limits<int>::max()}) {
        SCOPED_TRACE(number);
        message.set_state(static_cast<wire::WriteStateValue>(number));
        ASSERT_TRUE(message.has_state());
        EXPECT_THROW(codec::state(message), std::invalid_argument);
        EXPECT_THROW(codec::present_state(message), std::invalid_argument);
    }
    message.set_state(wire::WRITE_COMMITTED);
    EXPECT_EQ(codec::present_state(message), WriteState::Committed);
}
TEST(CatalogWire, EveryPublicScalarKindRetainsItsNamedProtocolKindInBothDirections) {
    const std::vector<std::pair<LogicalTypeId, wire::TypeKindValue>> kinds{
        {LogicalTypeId::BigInt, wire::TYPEKIND_BIGINT}, {LogicalTypeId::Decimal, wire::TYPEKIND_DECIMAL},
        {LogicalTypeId::Boolean, wire::TYPEKIND_BOOLEAN}, {LogicalTypeId::Varchar, wire::TYPEKIND_VARCHAR},
        {LogicalTypeId::Date, wire::TYPEKIND_DATE}, {LogicalTypeId::Integer, wire::TYPEKIND_INTEGER},
        {LogicalTypeId::Double, wire::TYPEKIND_DOUBLE}, {LogicalTypeId::SmallInt, wire::TYPEKIND_SMALLINT},
        {LogicalTypeId::Float, wire::TYPEKIND_FLOAT}, {LogicalTypeId::Uuid, wire::TYPEKIND_UUID},
        {LogicalTypeId::Blob, wire::TYPEKIND_BLOB}, {LogicalTypeId::Timestamp, wire::TYPEKIND_TIMESTAMP},
        {LogicalTypeId::Time, wire::TYPEKIND_TIME}, {LogicalTypeId::TimestampTz, wire::TYPEKIND_TIMESTAMPTZ},
        {LogicalTypeId::TinyInt, wire::TYPEKIND_TINYINT}, {LogicalTypeId::UTinyInt, wire::TYPEKIND_UTINYINT},
        {LogicalTypeId::USmallInt, wire::TYPEKIND_USMALLINT}, {LogicalTypeId::UInteger, wire::TYPEKIND_UINTEGER},
        {LogicalTypeId::UBigInt, wire::TYPEKIND_UBIGINT}};
    for (const auto &entry : kinds) {
        SCOPED_TRACE(static_cast<int>(entry.first));
        const LogicalType type{entry.first, entry.first == LogicalTypeId::Decimal ? 38u : 0u,
                            entry.first == LogicalTypeId::Decimal ? 7u : 0u};
        const CatalogCommit native{"request", "table", "name", 0, "/metadata", {{3, "value", type, true}}};
        const auto encoded = codec::convert(native);
        ASSERT_EQ(encoded.schema_size(), 1);
        EXPECT_EQ(encoded.schema(0).type().kind(), entry.second);
        wire::CatalogSnapshot independent;
        auto *field = independent.add_schema(); field->set_id(3); field->set_name("value"); field->set_nullable(true);
        field->mutable_type()->set_kind(entry.second); field->mutable_type()->set_precision(type.precision);
        field->mutable_type()->set_scale(type.scale);
        EXPECT_EQ(codec::convert(independent).schema, native.schema);
    }
}
TEST(CatalogWire, InvalidIncomingSchemaTypePropagatesWithoutModifyingMessage) {
    wire::CatalogCommit commit; set_schema(commit.mutable_schema());
    commit.mutable_schema(1)->mutable_type()->set_kind(static_cast<wire::TypeKindValue>(999));
    EXPECT_THROW(codec::convert(commit), std::invalid_argument);
    EXPECT_EQ(static_cast<int>(commit.schema(1).type().kind()), 999);
    wire::CatalogSnapshot snapshot; set_schema(snapshot.mutable_schema());
    snapshot.mutable_schema(0)->mutable_type()->set_scale(39);
    EXPECT_THROW(codec::convert(snapshot), std::invalid_argument);
    EXPECT_EQ(snapshot.schema(0).type().scale(), 39u);
    commit.mutable_schema(1)->mutable_type()->set_kind(wire::TYPEKIND_BIGINT);
    EXPECT_EQ(codec::convert(commit).schema, schema());
}
TEST(CatalogWire, InvalidOutgoingSchemaTypePropagatesWithoutModifyingNativeInput) {
    CatalogCommit commit{"request", "table", "name", 0, "/metadata", schema()};
    commit.schema[1].type.kind = static_cast<LogicalTypeId>(999);
    EXPECT_THROW(codec::convert(commit), std::invalid_argument);
    EXPECT_EQ(static_cast<int>(commit.schema[1].type.kind), 999);
    CatalogSnapshot snapshot{"table", "name", 1, "/metadata", schema()};
    snapshot.schema[0].type.scale = 39;
    EXPECT_THROW(codec::convert(snapshot), std::invalid_argument);
    EXPECT_EQ(snapshot.schema[0].type.scale, 39u);
    snapshot.schema[0].type.scale = 7;
    expect_schema(codec::convert(snapshot).schema());
}
} // namespace
int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
