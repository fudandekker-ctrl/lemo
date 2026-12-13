#include "gtest_runner.hpp"
#include "lemo/worker/client.hpp"
#include "../src/task_result_metadata.hpp"

namespace lemo {
class MetadataPageRpcFixture {
public:
    inline static unsigned calls = 0;
    explicit MetadataPageRpcFixture(Endpoint, int) {}
    ShuffleMetadataPage shuffle_metadata(const ShuffleMetadataRequest &request, const std::function<void()> &check) {
        check(); ++calls; return {request.read.snapshot, request.offset, 1, {}};
    }
};
}
#define NetworkClient MetadataPageRpcFixture
#include "../src/shuffle_metadata_cache.hpp"
#undef NetworkClient

namespace {
lemo::ShuffleMetadataRequest request() {
    lemo::ShuffleMetadataRequest value; value.query = "query"; value.count = 1;
    value.read.tracker = {"127.0.0.1", 12345}; value.read.snapshot = std::string(64, 'a');
    value.read.stage = 1; value.read.port = 2; value.read.exchange = 3; value.read.map_end = 10; value.read.bucket_end = 10;
    return value;
}
struct SliceCase { const char *name; unsigned kind; };
class MetadataSlice : public testing::TestWithParam<SliceCase> {};
TEST_P(MetadataSlice, EverySelectionCoordinateParticipatesInCacheIdentity) {
    lemo::MetadataPageRpcFixture::calls = 0; lemo::worker_detail::ShuffleMetadataCache cache(10000);
    auto original = request(); auto first = cache.get(original, [] {});
    EXPECT_EQ(cache.get(original, [] {}), first);
    auto next = original;
    switch (GetParam().kind) {
        case 0: ++next.read.tracker.port; break;
        case 1: next.query = "other"; break;
        case 2: next.read.snapshot = std::string(64, 'b'); break;
        case 3: ++next.read.stage; break;
        case 4: ++next.read.port; break;
        case 5: ++next.read.exchange; break;
        case 6: ++next.read.map_begin; break;
        case 7: ++next.read.map_end; break;
        case 8: ++next.read.bucket_begin; break;
        case 9: ++next.read.bucket_end; break;
        case 10: ++next.offset; break;
        case 11: ++next.count; break;
    }
    auto second = cache.get(next, [] {});
    EXPECT_NE(second, first);
    EXPECT_EQ(lemo::MetadataPageRpcFixture::calls, 2u);
    EXPECT_EQ(cache.get(original, [] {}), first);
    EXPECT_EQ(cache.get(next, [] {}), second);
}
INSTANTIATE_TEST_SUITE_P(Selection, MetadataSlice, testing::Values(
    SliceCase{"Tracker", 0}, SliceCase{"Query", 1}, SliceCase{"Snapshot", 2}, SliceCase{"Stage", 3}, SliceCase{"Port", 4},
    SliceCase{"Exchange", 5}, SliceCase{"MapBegin", 6}, SliceCase{"MapEnd", 7}, SliceCase{"BucketBegin", 8}, SliceCase{"BucketEnd", 9},
    SliceCase{"Offset", 10}, SliceCase{"Count", 11}), [](const auto &info) { return info.param.name; });
TEST(MetadataCacheHandoff, ZeroCapacityAndCancelledHitDoNotBecomeUnboundedOrBypassStop) {
    lemo::MetadataPageRpcFixture::calls = 0; lemo::worker_detail::ShuffleMetadataCache disabled(0);
    disabled.get(request(), [] {}); disabled.get(request(), [] {});
    EXPECT_EQ(lemo::MetadataPageRpcFixture::calls, 2u);
    lemo::worker_detail::ShuffleMetadataCache cache; cache.get(request(), [] {}); const auto before = lemo::MetadataPageRpcFixture::calls;
    EXPECT_THROW(cache.get(request(), [] { throw lemo::Cancelled(); }), lemo::Cancelled);
    EXPECT_EQ(lemo::MetadataPageRpcFixture::calls, before);
    EXPECT_TRUE(cache.get(request(), [] {}));
    EXPECT_EQ(lemo::MetadataPageRpcFixture::calls, before);
}
TEST(TaskResultHeader, BuildsOwnedManifestWithoutMutation) {
    lemo::ResultManifest manifest{{"query", 1, 2, 3}, {{0, "/fixed/file.parquet", 1, 100, 0}}};
    const auto header = lemo::worker_detail::task_result_header(manifest);
    EXPECT_FALSE(header.use_legacy());
    ASSERT_TRUE(header.has_result());
    EXPECT_EQ(header.result().identity().query_id(), "query");
    EXPECT_EQ(header.result().outputs_size(), 1);
    EXPECT_EQ(header.sha256_size(), 0);
    EXPECT_EQ(header.observation_sequence(), 0u);
    EXPECT_EQ(manifest.outputs[0].path.string(), "/fixed/file.parquet");
}
TEST(TaskResultHeader, DigestReservationTriggersLegacyAndClearsManifest) {
    lemo::ResultManifest manifest; manifest.identity = {"query", 1, 2, 3};
    for (uint32_t i = 0; i < 10000; ++i) manifest.outputs.push_back({i, "/" + std::string(789, 'x'), 1, 100, 0});
    const auto encoded_bytes = lemo::protobuf::to_wire(manifest).ByteSizeLong();
    ASSERT_LT(encoded_bytes, lemo::transport_detail::metadata_limit);
    ASSERT_GT(encoded_bytes + 10000 * 68 + 32, lemo::transport_detail::metadata_limit);
    const auto header = lemo::worker_detail::task_result_header(manifest);
    EXPECT_TRUE(header.use_legacy());
    EXPECT_FALSE(header.has_result());
    EXPECT_EQ(header.sha256_size(), 0);
    EXPECT_EQ(header.observation_sequence(), 0u);
    EXPECT_EQ(manifest.outputs.size(), 10000u);
}

}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
