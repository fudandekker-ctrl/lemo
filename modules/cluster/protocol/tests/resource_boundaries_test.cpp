#include "gtest_runner.hpp"
#include "lemo/protocol/worker_resources.hpp"
#include <climits>

namespace {
TEST(ResourceWire, FixedRepresentationAndOptionalZeroAreDistinct) {
    lemo::WorkerResourceConfig value; value.slots = 2; value.threads = 4; value.memory_bytes = 512;
    EXPECT_EQ(lemo::encode_worker_resources(value), "LEMO_RESOURCES 1 \"shared\" 2 4 512 0 0 0");
    auto decoded = lemo::decode_worker_resources("LEMO_RESOURCES 1 \"shared\" 2 4 512 0 0 0");
    EXPECT_EQ(decoded, value);
    value.max_temp_bytes = 0; value.process_partial = true;
    EXPECT_EQ(lemo::encode_worker_resources(value), "LEMO_RESOURCES 1 \"shared\" 2 4 512 1 0 1");
    decoded = lemo::decode_worker_resources("LEMO_RESOURCES 1 \"shared\" 2 4 512 1 0 1");
    EXPECT_EQ(decoded, value);
    ASSERT_TRUE(decoded.max_temp_bytes);
    EXPECT_EQ(*decoded.max_temp_bytes, 0u);
}
struct InvalidWire { const char *name; const char *wire; };
class ResourceWireInvalid : public testing::TestWithParam<InvalidWire> {};
TEST_P(ResourceWireInvalid, RefusesMalformedOrUnsupportedInput) {
    EXPECT_THROW(lemo::decode_worker_resources(GetParam().wire), std::invalid_argument);
    EXPECT_EQ(lemo::decode_worker_resources("LEMO_RESOURCES 1 \"shared\" 1 1 1 0 0 0").memory_bytes, 1u);
}
INSTANTIATE_TEST_SUITE_P(Invalid, ResourceWireInvalid, testing::Values(
    InvalidWire{"Version", "LEMO_RESOURCES 2 \"shared\" 1 1 1 0 0 0"},
    InvalidWire{"UnquotedMode", "LEMO_RESOURCES 1 shared 1 1 1 0 0 0"},
    InvalidWire{"UnsupportedMode", "LEMO_RESOURCES 1 \"fixed\" 1 1 1 0 0 0"},
    InvalidWire{"ZeroSlots", "LEMO_RESOURCES 1 \"shared\" 0 1 1 0 0 0"},
    InvalidWire{"TooManySlots", "LEMO_RESOURCES 1 \"shared\" 65 1 1 0 0 0"},
    InvalidWire{"NegativeThreads", "LEMO_RESOURCES 1 \"shared\" 1 -1 1 0 0 0"},
    InvalidWire{"ThreadsOverflow", "LEMO_RESOURCES 1 \"shared\" 1 2147483648 1 0 0 0"},
    InvalidWire{"MemoryOverflow", "LEMO_RESOURCES 1 \"shared\" 1 1 9223372036854775808 0 0 0"},
    InvalidWire{"UnexpectedSpill", "LEMO_RESOURCES 1 \"shared\" 1 1 1 0 1 0"},
    InvalidWire{"InvalidBoolean", "LEMO_RESOURCES 1 \"shared\" 1 1 1 1 0 2"},
    InvalidWire{"TrailingData", "LEMO_RESOURCES 1 \"shared\" 1 1 1 0 0 0 extra"},
    InvalidWire{"Truncated", "LEMO_RESOURCES 1 \"shared\" 1 1 1 0 0"}), [](const auto &info) { return info.param.name; });
TEST(ResourceWire, MaximumSupportedBudgetsRoundTrip) {
    lemo::WorkerResourceConfig value; value.slots = 64; value.threads = INT32_MAX; value.memory_bytes = INT64_MAX; value.max_temp_bytes = INT64_MAX;
    EXPECT_NO_THROW(lemo::validate_worker_resources(value));
    EXPECT_EQ(lemo::decode_worker_resources(lemo::encode_worker_resources(value)), value);
}
struct StatusCase { const char *name; int mutation; };
class ResourceStatusInvalid : public testing::TestWithParam<StatusCase> {};
TEST_P(ResourceStatusInvalid, ValidationAndDecoderRejectInvalidRevisionOrText) {
    lemo::WorkerResourceStatus value;
    switch (GetParam().mutation) {
        case 0: value.revision = 0; break;
        case 1: value.target_revision = 0; break;
        case 2: value.confirmed_revision = 2; break;
        case 3: value.state = "unknown"; break;
        case 4: value.error = std::string("bad\0error", 9); break;
        case 5: value.request_id = std::string(16385, 'x'); break;
    }
    EXPECT_THROW(lemo::validate_worker_resource_status(value), std::invalid_argument);
    EXPECT_THROW(lemo::decode_worker_resource_status(lemo::encode_worker_resource_status(value)), std::invalid_argument);
}
INSTANTIATE_TEST_SUITE_P(Invalid, ResourceStatusInvalid, testing::Values(
    StatusCase{"ZeroRevision", 0}, StatusCase{"RegressedTarget", 1}, StatusCase{"FutureConfirmation", 2},
    StatusCase{"UnknownState", 3}, StatusCase{"EmbeddedNul", 4}, StatusCase{"OversizedId", 5}), [](const auto &info) { return info.param.name; });
TEST(ResourceWire, StatusPreservesSeparateEffectiveTargetAndQuotedDiagnostics) {
    lemo::WorkerResourceStatus value; value.revision = 5; value.target_revision = 6; value.confirmed_revision = 4;
    value.state = "failed"; value.request_id = "resize"; value.error = "quote \" and slash \\"; value.target.slots = 3;
    const auto copy = lemo::decode_worker_resource_status(lemo::encode_worker_resource_status(value));
    EXPECT_EQ(copy.revision, 5u);
    EXPECT_EQ(copy.target_revision, 6u);
    EXPECT_EQ(copy.confirmed_revision, 4u);
    EXPECT_EQ(copy.state, "failed");
    EXPECT_EQ(copy.request_id, "resize");
    EXPECT_EQ(copy.error, value.error);
    EXPECT_EQ(copy.effective.slots, 2u);
    EXPECT_EQ(copy.target.slots, 3u);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
