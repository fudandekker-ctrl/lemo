#include "gtest_runner.hpp"
#include "../src/query/metric_inputs.hpp"
#include "lemo/common/cancelled.hpp"
#include <cstdlib>
#include <fstream>

namespace {
namespace fs = std::filesystem;
using namespace lemo;

class MasterMetricInputs : public testing::Test {
protected:
    const std::string key = "q71-stage-2-task-3-attempt-4";
    fs::path job, directory;
    ResultManifest receipt, candidate;
    std::vector<std::string> downloads;
    std::function<void()> cancelled;
    unsigned preparations = 0;

    void SetUp() override {
        auto pattern = (fs::temp_directory_path() / "lemo-metric-inputs-XXXXXX").string();
        ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
        job = pattern;
        directory = job / "metric-input" / key;
        receipt.identity = {"q", 2, 3, 4};
        receipt.outputs = {{0, "/objects/" + key + "-port-0-part-0", 0, 0, 0},
                           {1, "/objects/" + key + "-port-0-part-1", 1, 8, 0}};
        const auto digest = fingerprint_bytes("abc").sha256;
        receipt.metrics = {{1, "zero", true, {}, 0, {}},
                           {2, "first", false, "/objects/" + key + "-metric-1", 3, digest},
                           {3, "last", false, "/objects/" + key + "-metric-2", 3, digest}};
        candidate = receipt;
    }
    void TearDown() override {
        if (job.empty()) return;
        std::error_code error;
        fs::remove_all(job, error);
        EXPECT_FALSE(error) << "failed to remove " << job << ": " << error.message();
    }
    std::function<bool()> prepare(ResultManifest *full, std::function<void(const ResultManifest &)> inspect = {}) {
        return master_detail::prepare_metric_inputs(job, key, receipt, full,
            [&](const std::string &object, uint64_t bytes, const fs::path &path) {
                downloads.push_back(object);
                EXPECT_EQ(bytes, 3u);
                if (fs::exists(path)) throw std::runtime_error("destination exists");
                std::ofstream out(path);
                out << "abc";
                out.close();
                EXPECT_TRUE(out.good());
            }, cancelled, [&](const ResultManifest &local) {
                ++preparations;
                if (inspect) inspect(local);
                return [] { return true; };
            });
    }
    void expect_restored() {
        ASSERT_EQ(candidate.metrics.size(), receipt.metrics.size());
        for (size_t i = 0; i < receipt.metrics.size(); ++i)
            EXPECT_EQ(candidate.metrics[i].path, receipt.metrics[i].path);
        EXPECT_FALSE(fs::exists(job / "metric-input"));
    }
};

TEST_F(MasterMetricInputs, ReusesFullOutputAndRestoresPathsBeforeCommit) {
    auto commit = prepare(&candidate, [&](const ResultManifest &local) {
        EXPECT_EQ(local.outputs.data(), candidate.outputs.data());
        EXPECT_TRUE(local.metrics[0].path.empty());
        EXPECT_EQ(local.metrics[1].path, directory / "1.parquet");
        EXPECT_EQ(local.metrics[2].path, directory / "2.parquet");
        EXPECT_TRUE(fs::is_regular_file(local.metrics[1].path));
        EXPECT_TRUE(fs::is_regular_file(local.metrics[2].path));
    });
    EXPECT_EQ(downloads, (std::vector<std::string>{key + "-metric-1", key + "-metric-2"}));
    expect_restored();
    EXPECT_TRUE(commit());
    const auto *storage = candidate.outputs.data();
    auto refreshed = prepare(&candidate, [&](const ResultManifest &local) {
        EXPECT_EQ(local.outputs.data(), storage);
        EXPECT_EQ(local.metrics[1].path, directory / "1.parquet");
        EXPECT_EQ(local.metrics[2].path, directory / "2.parquet");
    });
    EXPECT_EQ(preparations, 2u);
    expect_restored();
    EXPECT_TRUE(refreshed());
}
TEST_F(MasterMetricInputs, CompactSelectionStillPreparesEveryOriginalOutput) {
    auto commit = prepare(nullptr, [&](const ResultManifest &local) {
        ASSERT_EQ(local.outputs.size(), 2u);
        EXPECT_EQ(local.outputs[0].bytes, 0u);
        EXPECT_EQ(local.outputs[1].bytes, 8u);
        EXPECT_EQ(local.metrics[1].path, directory / "1.parquet");
    });
    EXPECT_EQ(receipt.metrics[1].path, fs::path("/objects") / (key + "-metric-1"));
    expect_restored();
    EXPECT_TRUE(commit());
}
TEST_F(MasterMetricInputs, FilelessReceiptIsBorrowedWithoutDownload) {
    receipt.metrics.resize(1);
    auto commit = prepare(nullptr, [&](const ResultManifest &local) { EXPECT_EQ(&local, &receipt); });
    EXPECT_TRUE(downloads.empty());
    EXPECT_FALSE(fs::exists(job / "metric-input"));
    EXPECT_TRUE(commit());
}
TEST_F(MasterMetricInputs, ForeignObjectStopsBeforeSecondDownload) {
    receipt.metrics[2].path = "/objects/foreign";
    candidate = receipt;
    EXPECT_THROW(prepare(&candidate), std::logic_error);
    EXPECT_EQ(downloads, std::vector<std::string>{key + "-metric-1"});
    EXPECT_EQ(preparations, 0u);
    expect_restored();
}
TEST_F(MasterMetricInputs, DigestMismatchReclaimsBothDownloads) {
    receipt.metrics[2].sha256 = fingerprint_bytes("xyz").sha256;
    candidate = receipt;
    EXPECT_THROW(prepare(&candidate), std::logic_error);
    EXPECT_EQ(downloads.size(), 2u);
    EXPECT_EQ(preparations, 0u);
    expect_restored();
}
TEST_F(MasterMetricInputs, CancellationDuringVerificationRestoresTheCandidate) {
    cancelled = [] { throw Cancelled(); };
    EXPECT_THROW(prepare(&candidate), Cancelled);
    EXPECT_EQ(downloads.size(), 1u);
    EXPECT_EQ(preparations, 0u);
    expect_restored();
}
TEST_F(MasterMetricInputs, FailedDownloadLeavesExistingDestinationUntouched) {
    fs::create_directories(directory);
    std::ofstream(directory / "2.parquet") << "prior";
    EXPECT_THROW(prepare(&candidate), std::runtime_error);
    EXPECT_EQ(downloads.size(), 2u);
    EXPECT_EQ(preparations, 0u);
    EXPECT_FALSE(fs::exists(directory / "1.parquet"));
    EXPECT_EQ(fingerprint_local_file(directory / "2.parquet").sha256, fingerprint_bytes("prior").sha256);
    EXPECT_EQ(candidate.metrics[1].path, receipt.metrics[1].path);
}
TEST_F(MasterMetricInputs, PreparationFailureReleasesInputsForRetry) {
    EXPECT_THROW(prepare(&candidate, [](const auto &) { throw std::logic_error("merge failed"); }), std::logic_error);
    expect_restored();
    EXPECT_TRUE(prepare(&candidate)());
    EXPECT_EQ(preparations, 2u);
    expect_restored();
}
} // namespace
