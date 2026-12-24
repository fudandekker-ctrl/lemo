#include "gtest_runner.hpp"
#include "lemo/protocol/remote_task.hpp"

namespace {
lemo::ScanKeyDomain domain() {
    lemo::ScanKeyDomain value; value.target_port = 7; value.target_column = 0; value.key_column = 0;
    value.schema = {{1, "key", {lemo::StorageTypeId::Integer}, false}};
    lemo::ScanKeyBlock block; block.producer = {"query", 1, 2, 3}; block.incarnation = "inc"; block.port = 4; block.partition = 5;
    block.sha256 = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    block.file = {{"127.0.0.1", 12345}, "key-block", 3, {}, {}, lemo::InputOrigin::ExchangeOutput};
    value.blocks = {block}; return value;
}
TEST(ScanKeyDomain, FixedFieldsAndExactPreparationBudgetRoundTrip) {
    auto value = domain(); value.blocks[0].file.bytes = 1024 * 1024;
    auto decoded = lemo::decode_scan_key_domains(lemo::encode_scan_key_domains({value}));
    ASSERT_EQ(decoded.size(), 1u);
    EXPECT_EQ(decoded[0].target_port, 7u);
    EXPECT_EQ(decoded[0].schema, value.schema);
    ASSERT_EQ(decoded[0].blocks.size(), 1u); const auto &block = decoded[0].blocks[0];
    EXPECT_EQ(block.producer, value.blocks[0].producer);
    EXPECT_EQ(block.incarnation, "inc");
    EXPECT_EQ(block.port, 4u);
    EXPECT_EQ(block.partition, 5u);
    EXPECT_EQ(block.file.bytes, 1024u * 1024);
    EXPECT_EQ(block.file.key, "key-block");
    EXPECT_EQ(block.file.owner.str(), "127.0.0.1:12345");
    EXPECT_EQ(block.sha256, value.blocks[0].sha256);
    EXPECT_EQ(block.file.origin, lemo::InputOrigin::ExchangeOutput);
    EXPECT_TRUE(lemo::encode_scan_key_domains({}).empty());
    EXPECT_TRUE(lemo::decode_scan_key_domains("").empty());
}
struct InvalidDomain { const char *name; unsigned kind; };
class ScanKeyInvalid : public testing::TestWithParam<InvalidDomain> {};
TEST_P(ScanKeyInvalid, RejectsInvalidCoverageIdentityOrBudget) {
    auto value = domain();
    switch (GetParam().kind) {
        case 0: value.key_column = 1; break;
        case 1: value.schema.clear(); break;
        case 2: value.schema[0].type.kind = lemo::StorageTypeId::Varchar; break;
        case 3: value.blocks.clear(); break;
        case 4: value.blocks[0].incarnation.clear(); break;
        case 5: value.blocks[0].sha256[0] = 'A'; break;
        case 6: value.blocks.push_back(value.blocks[0]); value.blocks[1].producer.attempt_id = 99; break;
        case 7: value.blocks.push_back(value.blocks[0]); value.blocks[1].producer.stage_id = 99; break;
        case 8: value.blocks.push_back(value.blocks[0]); value.blocks[1].port = 99; break;
        case 9: value.blocks[0].empty = true; break;
        case 10: value.blocks[0].file.origin = lemo::InputOrigin::Unknown; break;
        case 11: value.blocks[0].file.bytes = 1024 * 1024 + 1; break;
        case 12: value.blocks[0].file.fallback_key = "fallback"; break;
        case 13: value.blocks[0].file.key = "../unsafe"; break;
    }
    EXPECT_THROW(lemo::encode_scan_key_domains({value}), std::runtime_error);
    EXPECT_NO_THROW(lemo::encode_scan_key_domains({domain()}));
}
INSTANTIATE_TEST_SUITE_P(Invalid, ScanKeyInvalid, testing::Values(
    InvalidDomain{"KeyColumn", 0}, InvalidDomain{"EmptySchema", 1}, InvalidDomain{"NonIntegerKey", 2}, InvalidDomain{"NoBlocks", 3},
    InvalidDomain{"MissingIncarnation", 4}, InvalidDomain{"DigestAlphabet", 5}, InvalidDomain{"DuplicateCoordinateDifferentAttempt", 6},
    InvalidDomain{"MixedStages", 7}, InvalidDomain{"MixedPorts", 8}, InvalidDomain{"EmptyWithPayload", 9},
    InvalidDomain{"UnknownOrigin", 10}, InvalidDomain{"ByteBudget", 11}, InvalidDomain{"FallbackWithoutOwner", 12}, InvalidDomain{"UnsafeKey", 13}),
    [](const auto &info) { return info.param.name; });
TEST(ScanKeyDomain, EmptyProofHasNoPayloadAndParserRefusesTrailingEnvelope) {
    auto value = domain(); value.blocks[0].empty = true; value.blocks[0].file = {};
    const auto wire = lemo::encode_scan_key_domains({value}); auto decoded = lemo::decode_scan_key_domains(wire);
    ASSERT_EQ(decoded.size(), 1u);
    EXPECT_TRUE(decoded[0].blocks[0].empty);
    EXPECT_EQ(decoded[0].blocks[0].file.bytes, 0u);
    EXPECT_THROW(lemo::decode_scan_key_domains(wire + "junk"), std::runtime_error);
    EXPECT_THROW(lemo::decode_scan_key_domains("SCAN_KEYS 2 0"), std::runtime_error);
    EXPECT_THROW(lemo::decode_scan_key_domains("SCAN_KEYS 1 17"), std::runtime_error);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
