#include "gtest_runner.hpp"
#include "iceberg_memory_io.hpp"
#include "../src/iceberg/view_metadata.hpp"
#include <limits>
namespace {
using namespace lemo::metadata;
using Json = nlohmann::json;
template<class T> T take(iceberg::Result<T> result) { if (!result) throw std::runtime_error(result.error().message); return std::move(*result); }
iceberg::Schema schema() { return iceberg::Schema({iceberg::SchemaField::MakeRequired(9, "id", std::make_shared<iceberg::LongType>())}); }
ViewMetadata::Definition definition() { return {"postgresql", "select id from orders", "warehouse", {"analytics"}, {{"operation", "create"}}, 4294967301LL}; }
ViewMetadata view() { return take(ViewMetadata::Create("view-id", "/warehouse/view", schema(), definition(), {{"owner", "user"}})); }
TEST(ViewMetadataUnit, CreateKeepsIdentityDefinitionSchemaAndIndependentVersionCoordinates) {
    const auto value = view(); const auto &doc = value.document();
    EXPECT_EQ(value.uuid(), "view-id"); EXPECT_EQ(doc.at("format-version"), 1); EXPECT_EQ(doc.at("location"), "/warehouse/view"); EXPECT_EQ(doc.at("current-version-id"), 1);
    ASSERT_EQ(doc.at("schemas").size(), 1u); EXPECT_EQ(doc.at("schemas")[0].at("schema-id"), 0); EXPECT_EQ(doc.at("schemas")[0].at("fields")[0].at("id"), 9); EXPECT_EQ(doc.at("schemas")[0].at("fields")[0].at("type"), "long");
    ASSERT_EQ(doc.at("versions").size(), 1u); const auto &version = doc.at("versions")[0];
    EXPECT_EQ(version.at("version-id"), 1); EXPECT_EQ(version.at("schema-id"), 0); EXPECT_EQ(version.at("timestamp-ms"), 4294967301LL); EXPECT_EQ(version.at("default-catalog"), "warehouse"); EXPECT_EQ(version.at("default-namespace"), Json::array({"analytics"})); EXPECT_EQ(version.at("summary").at("operation"), "create");
    EXPECT_EQ(version.at("representations")[0], (Json{{"type", "sql"}, {"dialect", "postgresql"}, {"sql", "select id from orders"}}));
    EXPECT_EQ(doc.at("version-log"), (Json::array({{{"version-id", 1}, {"timestamp-ms", 4294967301LL}}}))); EXPECT_EQ(doc.at("properties").at("owner"), "user");
}
TEST(ViewMetadataUnit, ParseAcceptsIndependentV1DocumentAndKeepsUnknownProperties) {
    const std::string input = R"({"format-version":1,"view-uuid":"independent","location":"/view","current-version-id":7,"schemas":[{"type":"struct","schema-id":3,"fields":[]}],"versions":[{"version-id":7,"schema-id":3,"timestamp-ms":9,"summary":{},"default-namespace":[],"representations":[{"type":"sql","dialect":"postgresql","sql":"select 1"}]}],"version-log":[{"version-id":7,"timestamp-ms":9}],"properties":{"future":"preserved"}})";
    const auto value = take(ViewMetadata::Parse(input)); EXPECT_EQ(value.uuid(), "independent"); EXPECT_EQ(value.document().at("current-version-id"), 7); EXPECT_EQ(value.document().at("properties").at("future"), "preserved");
    EXPECT_EQ(Json::parse(take(value.Serialize())), Json::parse(input));
}
TEST(ViewMetadataUnit, ParseRejectsBrokenIdentitySchemaVersionRepresentationAndHistory) {
    const auto original = view().document(); std::vector<Json> invalid;
    auto change = original; change["format-version"] = 2; invalid.push_back(change);
    change = original; change["view-uuid"] = ""; invalid.push_back(change);
    change = original; change["location"] = ""; invalid.push_back(change);
    change = original; change["schemas"].push_back(change["schemas"][0]); invalid.push_back(change);
    change = original; change["versions"][0]["schema-id"] = 99; invalid.push_back(change);
    change = original; change["versions"][0]["version-id"] = 0; invalid.push_back(change);
    change = original; change["versions"][0]["representations"] = Json::array(); invalid.push_back(change);
    change = original; change["versions"][0]["representations"][0]["type"] = "binary"; invalid.push_back(change);
    change = original; change["versions"][0]["default-namespace"] = 7; invalid.push_back(change);
    change = original; change["current-version-id"] = 2; invalid.push_back(change);
    change = original; change["version-log"] = Json::array(); invalid.push_back(change);
    change = original; change["properties"]["owner"] = 1; invalid.push_back(change);
    for (const auto &doc : invalid) { SCOPED_TRACE(doc.dump()); EXPECT_FALSE(ViewMetadata::Parse(doc.dump())); }
    EXPECT_FALSE(ViewMetadata::Parse("not json")); EXPECT_FALSE(ViewMetadata::Parse("{}")); EXPECT_FALSE(ViewMetadata::Parse(std::string(8 * 1024 * 1024 + 1, 'x')));
}
TEST(ViewMetadataUnit, ReplaceReusesEqualSchemaAddsChangedSchemaAndLeavesOldDocumentImmutable) {
    const auto original = view(); auto next_definition = definition(); next_definition.sql = "select id from other"; next_definition.timestamp_ms = 4294967302LL;
    const auto next = take(original.Replace(schema(), next_definition)); EXPECT_EQ(next.document().at("current-version-id"), 2); EXPECT_EQ(next.document().at("schemas").size(), 1u); EXPECT_EQ(next.document().at("versions")[1].at("schema-id"), 0); EXPECT_EQ(original.document().at("versions").size(), 1u);
    iceberg::Schema changed({iceberg::SchemaField::MakeOptional(10, "name", std::make_shared<iceberg::StringType>())});
    const auto third = take(next.Replace(changed, next_definition)); EXPECT_EQ(third.document().at("current-version-id"), 3); EXPECT_EQ(third.document().at("schemas").size(), 2u); EXPECT_EQ(third.document().at("versions")[2].at("schema-id"), 1);
}
TEST(ViewMetadataUnit, DialectReplacementIsCaseInsensitiveButCannotDropDifferentDialectWithoutPermission) {
    auto same = definition(); same.dialect = "POSTGRESQL"; EXPECT_TRUE(view().Replace(schema(), same));
    same.dialect = "spark"; EXPECT_FALSE(view().Replace(schema(), same));
    const auto changed = take(view().Replace(schema(), same, {{"replace.drop-dialect.allowed", "TrUe"}})); EXPECT_EQ(changed.document().at("versions")[1].at("representations")[0].at("dialect"), "spark");
    auto missing = definition(); missing.sql.clear(); EXPECT_FALSE(view().Replace(schema(), missing)); missing = definition(); missing.dialect.clear(); EXPECT_FALSE(view().Replace(schema(), missing));
}
TEST(ViewMetadataUnit, PropertyUpdateModesKeepOnlyTheirAssignedDefinitionKeys) {
    const auto original = take(ViewMetadata::Create("id", "/view", schema(), definition(), {{"owner", "user"}, {"view.query.out.x", "old"}, {"view.sqlConfig.x", "old"}, {"lemo.view.column-comment.9", "old"}}));
    const auto merge = take(original.Replace(schema(), definition(), {{"new", "value"}})); EXPECT_EQ(merge.document().at("properties").size(), 5u);
    const auto replace = take(original.Replace(schema(), definition(), {{"new", "value"}}, ViewMetadata::PropertyUpdate::Replace)); EXPECT_EQ(replace.document().at("properties"), (Json{{"new", "value"}}));
    const auto refresh = take(original.Replace(schema(), definition(), {{"new", "value"}}, ViewMetadata::PropertyUpdate::RefreshDefinition)); EXPECT_EQ(refresh.document().at("properties"), (Json{{"owner", "user"}, {"new", "value"}}));
    EXPECT_EQ(original.document().at("properties").size(), 4u);
}
TEST(ViewMetadataUnit, PropertyOnlyUpdateDoesNotCreateVersionAndRejectsSetRemoveConflict) {
    const auto original = view(); const auto updated = take(original.UpdateProperties({{"owner", "new"}, {"new", "value"}}));
    EXPECT_EQ(updated.document().at("versions"), original.document().at("versions")); EXPECT_EQ(updated.document().at("version-log"), original.document().at("version-log")); EXPECT_EQ(updated.document().at("properties").at("owner"), "new");
    EXPECT_FALSE(original.UpdateProperties({{"owner", "new"}}, {"owner"}));
    const auto removed = take(original.UpdateProperties({}, {"owner"})); EXPECT_FALSE(removed.document().contains("properties"));
}
TEST(ViewMetadataUnit, HistoryRetentionKeepsCurrentAndRejectsInvalidBudget) {
    auto value = view();
    for (int i = 0; i < 4; ++i) value = take(value.Replace(schema(), definition()));
    const auto retained = take(value.UpdateProperties({{"version.history.num-entries", "2"}})); EXPECT_EQ(retained.document().at("versions").size(), 2u); EXPECT_EQ(retained.document().at("current-version-id"), 5); EXPECT_EQ(retained.document().at("version-log").size(), 2u);
    for (const auto &budget : {"0", "-1", "two", "2x", "2147483648"}) EXPECT_FALSE(value.UpdateProperties({{"version.history.num-entries", budget}}));
    EXPECT_EQ(take(value.UpdateProperties({{"version.history.num-entries", "+1"}})).document().at("versions").size(), 1u);
}
TEST(ViewMetadataUnit, ExhaustedVersionAndSchemaIdsFailWithoutMutatingOriginal) {
    auto doc = view().document(); const auto limit = std::numeric_limits<int32_t>::max();
    doc["versions"][0]["version-id"] = limit; doc["current-version-id"] = limit; doc["version-log"][0]["version-id"] = limit;
    const auto exhausted = take(ViewMetadata::Parse(doc.dump())); EXPECT_FALSE(exhausted.Replace(schema(), definition())); EXPECT_EQ(exhausted.document(), doc);
    doc = view().document(); doc["schemas"][0]["schema-id"] = limit; doc["versions"][0]["schema-id"] = limit;
    const auto schema_limit = take(ViewMetadata::Parse(doc.dump())); iceberg::Schema changed({}); EXPECT_FALSE(schema_limit.Replace(changed, definition())); EXPECT_EQ(schema_limit.document(), doc);
}
TEST(ViewMetadataUnit, ReadAndWriteUseFixedUriAndCloseStreamsInOrder) {
    lemo::test::IcebergMemoryIO io; const auto value = view();
    ASSERT_TRUE(value.Write(io, "/fixed")); EXPECT_EQ(io.state->events, (std::vector<std::string>{"output", "create", "write", "flush", "output-close"})); EXPECT_TRUE(io.state->files.contains("/fixed"));
    io.state->events.clear(); const auto loaded = take(ViewMetadata::Read(io, "/fixed")); EXPECT_EQ(loaded.document(), value.document()); EXPECT_EQ(io.state->events, (std::vector<std::string>{"input", "size", "open", "read", "input-close"}));
    EXPECT_FALSE(value.Write(io, "/fixed")); EXPECT_EQ(io.state->files.at("/fixed"), take(value.Serialize()));
}
TEST(ViewMetadataUnit, ReadFailuresPropagateAndAlwaysCloseAfterReadAttempt) {
    for (const auto &stage : {"input", "size", "open", "read", "input-close"}) {
        SCOPED_TRACE(stage); lemo::test::IcebergMemoryIO io; io.state->files["/fixed"] = take(view().Serialize()); io.state->failures.insert(stage);
        const auto result = ViewMetadata::Read(io, "/fixed"); ASSERT_FALSE(result); EXPECT_EQ(result.error().message, stage);
        if (std::string(stage) == "read") { ASSERT_FALSE(io.state->events.empty()); EXPECT_EQ(io.state->events.back(), "input-close"); }
    }
    lemo::test::IcebergMemoryIO io; io.state->files["/fixed"] = take(view().Serialize()); io.state->failures = {"read", "input-close"};
    const auto failed_read = ViewMetadata::Read(io, "/fixed");
    ASSERT_FALSE(failed_read); EXPECT_EQ(failed_read.error().message, "read");
    for (int64_t size : {-1LL, 8LL * 1024 * 1024 + 1}) { io.state->events.clear(); io.state->failures.clear(); io.state->declared_size = size; EXPECT_FALSE(ViewMetadata::Read(io, "/fixed")); EXPECT_EQ(io.state->events, (std::vector<std::string>{"input", "size"})); }
}
TEST(ViewMetadataUnit, WriteFailuresSkipUnsafeLaterStepsButAlwaysCloseOpenedStream) {
    for (const auto &stage : {"output", "create", "write", "flush", "output-close"}) {
        SCOPED_TRACE(stage); lemo::test::IcebergMemoryIO io; io.state->failures.insert(stage);
        const auto result = view().Write(io, "/fixed"); ASSERT_FALSE(result); EXPECT_EQ(result.error().message, stage);
        if (std::string(stage) == "write" || std::string(stage) == "flush") { ASSERT_FALSE(io.state->events.empty()); EXPECT_EQ(io.state->events.back(), "output-close"); }
        if (std::string(stage) == "write") EXPECT_EQ(io.state->events, (std::vector<std::string>{"output", "create", "write", "output-close"}));
    }
    lemo::test::IcebergMemoryIO io; io.state->failures = {"write", "output-close"};
    const auto failed_write = view().Write(io, "/fixed");
    ASSERT_FALSE(failed_write); EXPECT_EQ(failed_write.error().message, "write");
}
} // namespace
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
