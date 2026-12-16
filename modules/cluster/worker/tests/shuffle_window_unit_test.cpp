#include "gtest_runner.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "../src/shuffle_inputs.hpp"
#include <fstream>
#include <unistd.h>

namespace lemo {
class WindowFetchFixture {
public:
    inline static std::atomic<unsigned> downloads{0};
    std::shared_ptr<void> fetch(const ShuffleReadRequest &request,
        const CancellationContext &check, ShuffleReadBudget &budget) {
        const auto &source = request.source;
        const auto &destination = request.destination;
        check(); auto permit = budget.reserve_read(check); ++downloads;
        if (source.key == "fail") throw ShuffleFetchFailure(request.input, "injected fetch failure");
        std::ofstream out(destination, std::ios::binary); out << source.key; out.close();
        if (!out) throw std::runtime_error("fixture write failed"); check(); return permit;
    }
};
}
#define ShuffleReader WindowFetchFixture
#include "../src/shuffle_window.cpp"
#undef ShuffleReader

namespace {
namespace fs = std::filesystem;
class ShuffleWindowUnit : public testing::Test {
protected:
    fs::path root;
    void SetUp() override {
        std::string pattern = (fs::temp_directory_path() / "lemo-cluster-ut-XXXXXX").string();
        auto *made = mkdtemp(pattern.data());
    ASSERT_NE(made, nullptr); root = made; lemo::WindowFetchFixture::downloads = 0;
    }
    void TearDown() override { if (!HasFailure()) fs::remove_all(root); }
    lemo::ShuffleReadRequest request(uint32_t index, std::string bytes = "abc") {
        return {index, {{"127.0.0.1", 12345}, bytes, bytes.size()}, root / std::to_string(index), std::string(64, 'a')};
    }
};
TEST_F(ShuffleWindowUnit, DemandEvictionKeepsResidentBytesAndDescriptorCountBounded) {
    lemo::ShuffleReadBudget budget(3); lemo::worker_detail::ShuffleReadWindow window({request(0), request(1, "xyz")}, budget, 3, {}, 1);
    char text[3]; window.read(0, text, 3, 0);
    EXPECT_EQ(std::string(text, 3), "abc");
    EXPECT_EQ(window.resident_bytes(), 3u);
    window.read(1, text, 3, 0);
    EXPECT_EQ(std::string(text, 3), "xyz");
    EXPECT_FALSE(fs::exists(root / "0"));
    window.read(0, text, 3, 0);
    EXPECT_EQ(std::string(text, 3), "abc");
    EXPECT_EQ(window.resident_bytes(), 3u);
    EXPECT_EQ(lemo::WindowFetchFixture::downloads, 3u);
    EXPECT_EQ(window.descriptor_opens(), 3u); window.finish();
}
TEST_F(ShuffleWindowUnit, PrefetchFinishRetainsCompleteVerifiedWorkingSet) {
    lemo::ShuffleReadBudget budget(6); lemo::worker_detail::ShuffleReadWindow window({request(0), request(1, "xyz")}, budget, 6, {});
    window.finish();
    EXPECT_EQ(lemo::WindowFetchFixture::downloads, 2u);
    EXPECT_EQ(window.resident_bytes(), 6u);
    char text[2]; window.read(1, text, 2, 1);
    EXPECT_EQ(std::string(text, 2), "yz");
    EXPECT_EQ(lemo::WindowFetchFixture::downloads, 2u);
    EXPECT_THROW(window.read(1, text, 2, 2), lemo::worker_detail::ShuffleStagingError);
}
TEST_F(ShuffleWindowUnit, ChangedVerifiedFileFailsBeforeCopyingBytes) {
    lemo::ShuffleReadBudget budget(3); lemo::worker_detail::ShuffleReadWindow window({request(0)}, budget, 3, {});
    window.finish(); { std::ofstream out(root / "0"); out << "abcd"; }
    char text = '?';
    EXPECT_THROW(window.read(0, &text, 1, 0), lemo::worker_detail::ShuffleStagingError);
    EXPECT_EQ(text, '?');
}
TEST_F(ShuffleWindowUnit, FetchFailurePropagatesAndReturnsResidentCharge) {
    lemo::ShuffleReadBudget budget(4); lemo::worker_detail::ShuffleReadWindow window({request(0, "fail")}, budget, 4, {});
    EXPECT_THROW(window.finish(), lemo::ShuffleFetchFailure);
    EXPECT_EQ(window.resident_bytes(), 0u);
    EXPECT_THROW(window.wait(0), lemo::ShuffleFetchFailure);
}
TEST_F(ShuffleWindowUnit, InvalidDescriptorDuplicateAndCapacityRefuseBeforeFetch) {
    lemo::ShuffleReadBudget budget(3);
    EXPECT_THROW((lemo::worker_detail::ShuffleReadWindow({request(0)}, budget, 3, {}, 65)), std::invalid_argument);
    EXPECT_THROW((lemo::worker_detail::ShuffleReadWindow({request(0), request(0)}, budget, 3, {})), std::invalid_argument);
    EXPECT_THROW((lemo::worker_detail::ShuffleReadWindow({request(0)}, budget, 2, {})), lemo::worker_detail::ShuffleStagingError);
    EXPECT_EQ(lemo::WindowFetchFixture::downloads, 0u);
}
TEST_F(ShuffleWindowUnit, WindowFailureKeepsOriginalInputWhenAnotherBlockIsRequested) {
    lemo::ShuffleReadBudget budget(7);
    lemo::worker_detail::ShuffleReadWindow window({request(0), request(7, "fail")}, budget, 7, {});
    EXPECT_THROW(window.finish(), lemo::ShuffleFetchFailure);
    char text = '?';
    try { window.read(0, &text, 1, 0); FAIL() << "expected original fetch failure"; }
    catch (const lemo::ShuffleFetchFailure &error) { EXPECT_EQ(error.input, 7u); }
    EXPECT_EQ(text, '?');
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
