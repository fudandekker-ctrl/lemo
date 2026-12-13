#include "gtest_runner.hpp"
#include "../src/file_publication_operations.hpp"
#include <cstdlib>
#include "lemo/transport/endpoint.hpp"
#include <iostream>
namespace {
using namespace lemo;
namespace fs = std::filesystem;
struct FakeCatalog {
    std::optional<WriteState> state = WriteState::Prepared;
    WriteState aborted = WriteState::Aborted;
    std::vector<std::string> owned{"s3://bucket/object"};
    std::vector<PublishedFile> published, fenced, acknowledged;
    int aborts = 0;
    bool fail_ack = false;
    std::optional<WriteState> write_state(const std::string &id) { EXPECT_EQ(id, "operation"); return state; }
    std::vector<std::string> owned_files(const std::string &id) { EXPECT_EQ(id, "operation"); return owned; }
    std::vector<PublishedFile> published_files(const std::string &id) { EXPECT_EQ(id, "operation"); return published; }
    void record_published_file(const std::string &id, const PublishedFile &file) {
        EXPECT_EQ(id, "operation"); if (fail_ack) throw NetworkError("ack lost"); acknowledged.push_back(file);
    }
    WriteState abort_write(const std::string &id) { EXPECT_EQ(id, "operation"); ++aborts; return aborted; }
    std::vector<PublishedFile> fence_orphan_files(const std::string &id) { EXPECT_EQ(id, "operation"); return fenced; }
};
struct FakeS3 {
    int puts = 0, verifies = 0, deletes = 0;
    FileFingerprint selected;
    bool verified = true, fail_put = false, fail_delete = false;
    std::function<void()> after_put;
    std::string token;
    std::vector<std::string> removed;
    S3FileReceipt publish(const fs::path &source, const std::string &uri, const std::atomic<bool> *, const std::string &value) {
        EXPECT_TRUE(fs::is_regular_file(source)); EXPECT_EQ(uri, "s3://bucket/object"); ++puts; token = value;
        if (fail_put) throw PublicationUncertain("PUT uncertain");
        if (after_put) after_put(); return {uri, selected.bytes, selected.sha256};
    }
    bool verify(const std::string &uri, const FileFingerprint &value, const std::string &provided) {
        EXPECT_EQ(uri, "s3://bucket/object"); EXPECT_EQ(value.bytes, selected.bytes); EXPECT_EQ(value.sha256, selected.sha256); ++verifies; token = provided; return verified;
    }
    S3Removal remove(const std::string &uri, const FileFingerprint &) {
        ++deletes; if (fail_delete) throw NetworkError("DELETE unknown"); removed.push_back(uri);
        return deletes == 1 ? S3Removal::Removed : S3Removal::AlreadyAbsent;
    }
};
class FilePublicationUnit : public ::testing::Test {
protected:
    fs::path root, source, receipt;
    FakeCatalog catalog;
    FakeS3 s3;
    FileFingerprint fingerprint;
    const std::string uri = "s3://bucket/object";
    void SetUp() override {
        auto pattern = (fs::temp_directory_path() / "lemo-publication-ut-XXXXXX").string(); const auto value = mkdtemp(pattern.data()); ASSERT_NE(value, nullptr);
        root = value; source = root / "source"; receipt = root / "receipt";
        std::ofstream(source, std::ios::binary) << "payload"; fingerprint = fingerprint_local_file(source); s3.selected = fingerprint;
    }
    void TearDown() override { if (HasFailure()) std::cerr << "Publication fixture retained: " << root << '\n'; else { std::error_code error; fs::remove_all(root, error); EXPECT_FALSE(error); } }
    PublishedFile publish(const std::atomic<bool> *stop = nullptr) {
        return file_publication_detail::publish_reserved_s3_file(catalog, s3, "operation", source, uri, fingerprint, stop, receipt);
    }
    PublishedFile reconcile() { return file_publication_detail::reconcile_reserved_s3_file(catalog, s3, "operation", source, uri, receipt); }
    std::string fixed_receipt() const {
        return "LEMO_S3_PUBLICATION 1\n\"operation\"\n\"s3://bucket/object\"\n7 \"" + fingerprint.sha256 + "\"\n";
    }
    void evidence(const std::string &bytes, bool intent = false) { std::ofstream(intent ? fs::path(receipt.string() + ".intent") : receipt, std::ios::binary) << bytes; }
};
TEST_F(FilePublicationUnit, SuccessfulPutPersistsRecoverableEvidenceBeforeCatalogAcknowledgement) {
    const auto file = publish(); EXPECT_EQ(s3.puts, 1); EXPECT_EQ(file.uri, uri); EXPECT_EQ(file.bytes, 7); EXPECT_EQ(file.sha256, fingerprint.sha256);
    ASSERT_EQ(catalog.acknowledged.size(), 1u); EXPECT_EQ(catalog.acknowledged[0].uri, uri); EXPECT_EQ(catalog.acknowledged[0].sha256, fingerprint.sha256);
    std::ifstream input(receipt); const std::string contents((std::istreambuf_iterator<char>(input)), {}); EXPECT_EQ(contents, fixed_receipt()); EXPECT_EQ(s3.token.size(), 64u); EXPECT_EQ(s3.token.find_first_not_of("0123456789abcdef"), std::string::npos);
    EXPECT_TRUE(fs::exists(source)); EXPECT_EQ(s3.deletes, 0);
}
TEST_F(FilePublicationUnit, OnlyPreparedOwnedUnacknowledgedObjectsMayReachPut) {
    for (const auto state : {WriteState::Committed, WriteState::Aborted}) { catalog.state = state; EXPECT_THROW(publish(), CatalogConflict); }
    catalog.state.reset(); EXPECT_THROW(publish(), CatalogConflict); catalog.state = WriteState::Prepared;
    catalog.owned.clear(); EXPECT_THROW(publish(), CatalogConflict); catalog.owned = {uri}; catalog.published = {{uri, 7, fingerprint.sha256}};
    EXPECT_THROW(publish(), CatalogConflict);
    EXPECT_EQ(s3.puts, 0); EXPECT_TRUE(catalog.acknowledged.empty()); EXPECT_FALSE(fs::exists(receipt));
}
TEST_F(FilePublicationUnit, InvalidSelectionChangedSourceAndExistingEvidenceFailBeforePut) {
    const auto original = fingerprint; fingerprint.sha256 = "bad"; EXPECT_THROW(publish(), std::invalid_argument); fingerprint = original;
    fingerprint.bytes = std::numeric_limits<uint64_t>::max(); EXPECT_THROW(publish(), std::invalid_argument); fingerprint = original;
    std::ofstream(source, std::ios::binary) << "changed"; EXPECT_THROW(publish(), std::runtime_error);
    std::ofstream(source, std::ios::binary) << "payload"; evidence(fixed_receipt()); EXPECT_THROW(publish(), std::runtime_error); fs::remove(receipt);
    evidence(fixed_receipt() + std::string(64, 'a') + "\n", true); EXPECT_THROW(publish(), std::runtime_error); EXPECT_EQ(s3.puts, 0);
}
TEST_F(FilePublicationUnit, CancellationBeforePutAndAfterPutHaveDifferentOutcomeContracts) {
    std::atomic<bool> stop{true}; EXPECT_THROW(publish(&stop), Cancelled); EXPECT_EQ(s3.puts, 0);
    stop = false; s3.after_put = [&] { stop = true; };
    EXPECT_THROW(publish(&stop), PublicationUncertain); EXPECT_EQ(s3.puts, 1); EXPECT_TRUE(fs::exists(source)); EXPECT_TRUE(fs::exists(receipt)); EXPECT_TRUE(catalog.acknowledged.empty()); EXPECT_EQ(s3.deletes, 0);
}
TEST_F(FilePublicationUnit, AckLossAndChangedUploadedBytesNeverTriggerAutomaticRemovalOrReplay) {
    catalog.fail_ack = true; EXPECT_THROW(publish(), PublicationUncertain); EXPECT_EQ(s3.puts, 1); EXPECT_EQ(s3.deletes, 0); EXPECT_TRUE(fs::exists(receipt));
    catalog.fail_ack = false; const auto recovered = reconcile(); EXPECT_EQ(recovered.sha256, fingerprint.sha256); EXPECT_EQ(s3.puts, 1); EXPECT_EQ(s3.verifies, 1); EXPECT_EQ(catalog.acknowledged.size(), 1u);
}
TEST_F(FilePublicationUnit, DifferentPutReceiptStaysUncertainWithoutAcknowledgingWrongBytes) {
    ++s3.selected.bytes; EXPECT_THROW(publish(), PublicationUncertain); EXPECT_EQ(s3.puts, 1); EXPECT_TRUE(catalog.acknowledged.empty()); EXPECT_EQ(s3.deletes, 0); EXPECT_TRUE(fs::exists(source)); EXPECT_TRUE(fs::exists(receipt.string() + ".intent"));
}
TEST_F(FilePublicationUnit, ReceiptReconciliationVerifiesRemoteBytesWithoutPutAndPreservesIdentity) {
    evidence(fixed_receipt()); const auto recovered = reconcile(); EXPECT_EQ(recovered.uri, uri); EXPECT_EQ(recovered.bytes, 7); EXPECT_EQ(recovered.sha256, fingerprint.sha256);
    EXPECT_EQ(s3.verifies, 1); EXPECT_TRUE(s3.token.empty()); EXPECT_EQ(s3.puts, 0); EXPECT_EQ(s3.deletes, 0);
    catalog.fail_ack = true; EXPECT_THROW(reconcile(), PublicationUncertain); EXPECT_TRUE(fs::exists(receipt));
}
TEST_F(FilePublicationUnit, IntentRecoveryRequiresExactTokenAndRejectsDifferentEvidenceBeforeRemoteRead) {
    const std::string token(64, 'b'); evidence(fixed_receipt() + token + "\n", true);
    reconcile(); EXPECT_EQ(s3.token, token); EXPECT_EQ(s3.verifies, 1); EXPECT_EQ(s3.puts, 0);
    evidence(fixed_receipt() + std::string(64, 'g') + "\n", true); EXPECT_THROW(reconcile(), std::runtime_error); EXPECT_EQ(s3.verifies, 1);
    evidence("LEMO_S3_PUBLICATION 1\nwrong\n", true); EXPECT_THROW(reconcile(), std::runtime_error); EXPECT_EQ(s3.verifies, 1);
}
TEST_F(FilePublicationUnit, ReconciliationRejectsRemoteMismatchAndWrongLocalReceiptWithoutAcknowledgement) {
    evidence(fixed_receipt()); s3.verified = false; EXPECT_THROW(reconcile(), std::runtime_error); EXPECT_TRUE(catalog.acknowledged.empty()); EXPECT_EQ(s3.verifies, 1);
    evidence(fixed_receipt() + "trailing"); EXPECT_THROW(reconcile(), std::runtime_error); EXPECT_EQ(s3.verifies, 1); EXPECT_EQ(s3.puts, 0);
    catalog.state = WriteState::Aborted; EXPECT_THROW(reconcile(), CatalogConflict);
}
TEST_F(FilePublicationUnit, ReclaimConfirmsAbortBeforeRemovingOnlyCompleteFencedSet) {
    catalog.owned = {uri, "s3://bucket/second", "s3://bucket/unacknowledged"}; catalog.fenced = {{uri, 7, fingerprint.sha256}, {"s3://bucket/second", 0, fingerprint.sha256}};
    const auto result = file_publication_detail::reclaim_s3_request(catalog, s3, "operation");
    EXPECT_EQ(catalog.aborts, 1); EXPECT_EQ(result.removed, 1u); EXPECT_EQ(result.already_absent, 1u); EXPECT_EQ(result.retained_reservations, 1u); EXPECT_EQ(s3.removed, (std::vector<std::string>{uri, "s3://bucket/second"}));
}
TEST_F(FilePublicationUnit, ReclaimRejectsUnknownCommittedMixedBackendAndMalformedFenceBeforeDelete) {
    catalog.state.reset(); EXPECT_THROW(file_publication_detail::reclaim_s3_request(catalog, s3, "operation"), std::runtime_error);
    catalog.state = WriteState::Committed; EXPECT_THROW(file_publication_detail::reclaim_s3_request(catalog, s3, "operation"), std::runtime_error); EXPECT_EQ(catalog.aborts, 0);
    catalog.state = WriteState::Prepared; catalog.owned = {"/local"}; EXPECT_THROW(file_publication_detail::reclaim_s3_request(catalog, s3, "operation"), std::invalid_argument); EXPECT_EQ(catalog.aborts, 0);
    catalog.owned = {uri}; catalog.aborted = WriteState::Committed; EXPECT_THROW(file_publication_detail::reclaim_s3_request(catalog, s3, "operation"), std::runtime_error); EXPECT_EQ(s3.deletes, 0);
    catalog.aborted = WriteState::Aborted; catalog.fenced = {{uri, -1, "hash"}}; EXPECT_THROW(file_publication_detail::reclaim_s3_request(catalog, s3, "operation"), std::runtime_error); EXPECT_EQ(s3.deletes, 0);
}
} // namespace
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
