#include "gtest_runner.hpp"
#include "lemo/storage/hdfs_writer.hpp"
#include "lemo/storage/hdfs.hpp"
#include "lemo/common/durable_metadata.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/common/wire_namespace.hpp"
#include <transport.pb.h>
#include <fstream>
#include <unistd.h>

namespace lemo::hdfs_candidate_fixture {
inline bool fail_delete = false, unknown_create = false, fail_append = false;
inline unsigned deletes = 0, stops = 0;
inline std::string written;
}
namespace lemo {
bool candidate_writer_available() { return true; }
class CandidateWriterFixture {
public:
    CandidateWriterFixture(const std::string &, const std::string &, const std::string &, const std::string &) {}
    void ready() { if (hdfs_candidate_fixture::unknown_create) throw std::runtime_error("unknown create"); }
    void append(const void *data, uint64_t bytes) {
        if (hdfs_candidate_fixture::fail_append) throw std::runtime_error("append failure");
        hdfs_candidate_fixture::written.append(static_cast<const char *>(data), bytes);
    }
    void close() {}
    void request_stop() { ++hdfs_candidate_fixture::stops; }
    bool drained() const { return true; }
    bool owns_file() const { return !hdfs_candidate_fixture::unknown_create; }
    bool creation_uncertain() const { return hdfs_candidate_fixture::unknown_create; }
};
class CandidateDeleteFixture {
public:
    CandidateDeleteFixture(const std::string &, const std::string &, const std::string &) {}
    void delete_result(const std::string &) {
        ++hdfs_candidate_fixture::deletes;
        if (hdfs_candidate_fixture::fail_delete) throw std::runtime_error("delete failed");
    }
};
}
#define native_hdfs_writer_available candidate_writer_available
#define NativeHdfsWriter CandidateWriterFixture
#define WebHdfsReader CandidateDeleteFixture
#include "../src/hdfs_results.cpp"
#undef WebHdfsReader
#undef NativeHdfsWriter
#undef native_hdfs_writer_available

namespace {
namespace fs = std::filesystem;
namespace fake = lemo::hdfs_candidate_fixture;
class HdfsCandidates : public testing::Test {
protected:
    fs::path root; std::optional<std::string> authority;
    void SetUp() override {
        if (const auto *v = getenv("LEMO_STORAGE_HDFS_AUTHORITY")) authority = v;
        setenv("LEMO_STORAGE_HDFS_AUTHORITY", "warehouse", 1);
        std::string pattern = (fs::temp_directory_path() / "lemo-cluster-ut-XXXXXX").string();
        auto *made = mkdtemp(pattern.data());
    ASSERT_NE(made, nullptr); root = made;
        fake::fail_delete = fake::unknown_create = fake::fail_append = false; fake::deletes = fake::stops = 0; fake::written.clear();
    }
    void TearDown() override {
        if (authority) setenv("LEMO_STORAGE_HDFS_AUTHORITY", authority->c_str(), 1); else unsetenv("LEMO_STORAGE_HDFS_AUTHORITY");
        if (!HasFailure()) fs::remove_all(root);
    }
    static std::string uri() { return "hdfs://warehouse/results/candidate.parquet"; }
    void record(uint32_t ownership, uint64_t bytes = 3) {
        fs::create_directories(root / "journal"); lemo::wire::HdfsCandidateRecord value;
        value.set_version(1); value.set_uri(uri()); value.set_query_id("query"); value.set_bytes(bytes); value.set_ownership(ownership);
        lemo::durable_metadata::write(root / "journal" / (lemo::fingerprint_bytes(uri()).sha256 + ".pb"), value.SerializeAsString());
    }
};
TEST_F(HdfsCandidates, CandidatePinPreventsDeletionAndReturnsQuotaAfterDrain) {
    lemo::HdfsResultStore store("hdfs://warehouse/results", "session", 3);
    auto factory = store.scoped("query", "task", 0, [] {}); auto sink = factory->create("port-0-0.parquet");
    sink->append("abc", 3); auto result = sink->seal();
    EXPECT_EQ(fake::written, "abc");
    EXPECT_EQ(result->size(), 3u);
    EXPECT_THROW(sink->append("x", 1), std::logic_error);
    EXPECT_THROW(sink->seal(), std::logic_error);
    sink.reset(); store.reap();
    EXPECT_EQ(fake::deletes, 0u);
    EXPECT_EQ(store.charged_bytes(), 3u);
    EXPECT_FALSE(store.query_drained("query"));
    result.reset(); store.reap();
    EXPECT_EQ(fake::deletes, 1u);
    EXPECT_EQ(store.charged_bytes(), 0u);
    EXPECT_TRUE(store.query_drained("query"));
}
TEST_F(HdfsCandidates, OnlySelectedLiveCandidateAllowsDirectRead) {
    lemo::HdfsResultStore store("hdfs://warehouse/results", "session", 3);
    auto factory = store.scoped("query", "task", 0, [] {});
    auto sink = factory->create("port-0-0.parquet");
    sink->append("a", 1);
    sink->append("bc", 2);
    auto result = std::dynamic_pointer_cast<const lemo::HdfsResultBuffer>(sink->seal());
    ASSERT_TRUE(result);
    const auto path = lemo::hdfs_result_uri(*result->entry());
    EXPECT_FALSE(store.is_live_result(path, 3));
    lemo::promote_hdfs_result(*result->entry());
    EXPECT_TRUE(store.is_live_result(path, 3));
    EXPECT_FALSE(store.is_live_result(path, 2));
    EXPECT_FALSE(store.is_live_result(path + "-other", 3));
    sink.reset();
    EXPECT_TRUE(store.is_live_result(path, 3));
    result.reset();
    EXPECT_FALSE(store.is_live_result(path, 3));
    store.reap();
    EXPECT_FALSE(store.is_live_result(path, 3));
}
TEST_F(HdfsCandidates, CapacityAndAppendFailureRetainAttemptChargeUntilCleanup) {
    lemo::HdfsResultStore store("hdfs://warehouse/results", "session", 3);
    auto factory = store.scoped("query", "task", 0, [] {}); auto sink = factory->create("port-0-0.parquet");
    fake::fail_append = true;
    EXPECT_THROW(sink->append("abc", 3), std::runtime_error);
    EXPECT_THROW(sink->seal(), std::runtime_error);
    EXPECT_EQ(store.charged_bytes(), 3u);
    EXPECT_THROW(sink->append("x", 1), std::runtime_error);
    EXPECT_EQ(store.charged_bytes(), 3u);
    sink.reset(); fake::fail_delete = true;
    EXPECT_THROW(store.reap(), std::runtime_error);
    EXPECT_EQ(store.charged_bytes(), 3u);
    fake::fail_delete = false; store.reap();
    EXPECT_EQ(store.charged_bytes(), 0u);
    EXPECT_EQ(store.pending_candidates(), 0u);
}
TEST_F(HdfsCandidates, UnknownCreateQuarantinesOwnershipWithoutBlindDelete) {
    fake::unknown_create = true; lemo::HdfsResultStore store("hdfs://warehouse/results", "session", 3);
    auto factory = store.scoped("query", "task", 0, [] {});
    EXPECT_THROW(factory->create("port-0-0.parquet"), std::runtime_error);
    EXPECT_EQ(store.pending_candidates(), 1u);
    EXPECT_THROW(store.reap(), std::runtime_error);
    EXPECT_EQ(fake::deletes, 0u);
    EXPECT_FALSE(store.query_drained("query"));
    EXPECT_GT(fake::stops, 0u);
}
TEST_F(HdfsCandidates, RecoveryUnknownReservesWholeBudgetAndRefusesNewCreation) {
    record(1); lemo::HdfsResultStore store("hdfs://warehouse/results", "session", 10, root / "journal");
    EXPECT_EQ(store.charged_bytes(), 10u);
    EXPECT_THROW(store.reap(), std::runtime_error);
    EXPECT_EQ(fake::deletes, 0u);
    auto factory = store.scoped("new", "task", 0, [] {});
    EXPECT_THROW(factory->create("port-0-0.parquet"), std::runtime_error);
    EXPECT_EQ(store.pending_candidates(), 1u);
    EXPECT_EQ(store.charged_bytes(), 10u);
}
TEST_F(HdfsCandidates, RecoveredArchiveRequiresDigestEvenWhenPinnedAndPromoted) {
    record(2);
    lemo::wire::ArchivedResultRecord archive;
    archive.set_confirmed(true);
    archive.set_uri(uri());
    archive.set_bytes(3);
    fs::create_directories(root / "retained-results");
    lemo::durable_metadata::write(root / "retained-results" / "archived.pb", archive.SerializeAsString());
    lemo::HdfsResultStore store("hdfs://warehouse/results", "session", 10, root / "journal");
    EXPECT_EQ(store.charged_bytes(), 3u);
    EXPECT_EQ(store.pending_candidates(false), 0u);
    EXPECT_FALSE(store.is_live_result(uri(), 3));
}
TEST_F(HdfsCandidates, ConfirmedRecoveryKeepsChargeOnDeleteFailureThenUnblocksCreation) {
    record(2); fake::fail_delete = true; lemo::HdfsResultStore store("hdfs://warehouse/results", "session", 10, root / "journal");
    EXPECT_FALSE(store.is_live_result(uri(), 3));
    EXPECT_EQ(store.charged_bytes(), 10u);
    EXPECT_THROW(store.reap(), std::runtime_error);
    EXPECT_FALSE(fs::is_empty(root / "journal"));
    fake::fail_delete = false; store.reap();
    EXPECT_EQ(store.charged_bytes(), 0u);
    EXPECT_TRUE(fs::is_empty(root / "journal"));
    auto factory = store.scoped("new", "task", 0, [] {});
    EXPECT_NO_THROW(factory->create("port-0-0.parquet"));
}
TEST_F(HdfsCandidates, StoppedStoreAndWrongPortRefuseBeforeWriterCreation) {
    lemo::HdfsResultStore store("hdfs://warehouse/results", "session", 3); auto factory = store.scoped("query", "task", 0, [] {});
    EXPECT_THROW(factory->create("port-1-0.parquet"), std::invalid_argument);
    EXPECT_EQ(store.pending_candidates(), 0u);
    store.request_stop();
    EXPECT_THROW(factory->create("port-0-0.parquet"), lemo::Cancelled);
    EXPECT_EQ(store.pending_candidates(), 0u);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
