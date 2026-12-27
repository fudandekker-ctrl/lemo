#include "foundation_fixture.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/common/managed_buffer.hpp"
#include "lemo/common/durable_metadata.hpp"
#include "lemo/common/runtime_sessions.hpp"
#include "lemo/common/temporary_cleanup.hpp"
#include "lemo/common/cancelled.hpp"
#include <sys/stat.h>
namespace {
namespace fs = std::filesystem;
class FoundationFile : public lemo::test::FoundationFiles {};
constexpr auto abc = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
constexpr auto empty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
TEST_F(FoundationFile, FailedTemporaryDeletesRetryOnlyRetiredDirectoryIdentities) {
    lemo::TemporaryCleanup cleanup([](const fs::path &path, std::error_code &error) -> std::uintmax_t {
        if (fs::exists(path/"busy")) {
            error = std::make_error_code(std::errc::device_or_resource_busy);
            return 0;
        }
        return fs::remove_all(path, error);
    });
    for (int i = 0; i < 40; ++i) {
        auto path = root/std::to_string(i);
        fs::create_directory(path);
        write(path/"busy", "x");
        ASSERT_EQ(cleanup.remove(path), std::errc::device_or_resource_busy);
    }
    cleanup.retry();
    fs::rename(root/"0", root/"original");
    fs::create_directory(root/"0");
    fs::rename(root/"1", root/"moved");
    fs::create_directory(root/"live");
    fs::create_directory_symlink(root/"live", root/"1");
    for (int i = 2; i < 40; ++i) fs::remove(root/std::to_string(i)/"busy");
    cleanup.retry();
    cleanup.retry();
    EXPECT_TRUE(fs::is_directory(root/"0"));
    EXPECT_TRUE(fs::is_symlink(root/"1"));
    EXPECT_TRUE(fs::exists(root/"live"));
    for (int i = 2; i < 40; ++i) EXPECT_FALSE(fs::exists(root/std::to_string(i)));
}

TEST_F(FoundationFile, FixedShaVectorsAcrossStreamingAndChunkBoundary) {
    EXPECT_EQ(lemo::fingerprint_bytes("").sha256, empty);
    EXPECT_EQ(lemo::empty_sha256(), empty);
    EXPECT_EQ(lemo::fingerprint_bytes("abc").sha256, abc);
    lemo::FingerprintStream stream; stream.append(nullptr, 0); stream.append("a", 1); stream.append("bc", 2);
    auto digest = stream.finish();
    EXPECT_EQ(digest.bytes, 3u);
    EXPECT_EQ(digest.sha256, abc);
    EXPECT_THROW(stream.finish(), std::logic_error);
    EXPECT_THROW(stream.append("x", 1), std::invalid_argument);
    lemo::FingerprintStream rejected;
    EXPECT_THROW(rejected.append(nullptr, 1), std::invalid_argument);
    rejected.append("abc", 3);
    EXPECT_EQ(rejected.finish().sha256, abc);
    const std::string million(1000000, 'a'); write(root / "large", million);
    EXPECT_EQ(lemo::fingerprint_local_file(root / "large").sha256, "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0");
}
TEST_F(FoundationFile, LogicalSegmentsHashOnlySelectedBytesIncludingReorderedPieces) {
    write(root / "source", "c--ab"); const std::vector<lemo::FileSegment> parts{{0, 3, 2}, {2, 0, 1}};
    EXPECT_EQ(lemo::validate_file_segments(parts, 5), 3u);
    EXPECT_EQ(lemo::fingerprint_local_segments(root / "source", parts).sha256, abc);
    std::string result(3, '?'); const auto bytes = read(root / "source");
    lemo::visit_file_segments(parts, 1, 2, [&](uint64_t physical, uint64_t count, uint64_t copied) { result.replace(copied, count, bytes.substr(physical, count)); });
    EXPECT_EQ(result.substr(0, 2), "bc");
    EXPECT_THROW(lemo::visit_file_segments(parts, 3, 1, [](auto, auto, auto) {}), std::out_of_range);
    EXPECT_EQ(lemo::fingerprint_local_segment(root / "source", 3, 2).bytes, 2u);
    EXPECT_EQ(lemo::fingerprint_local_segment(root / "source", 5, 0).sha256, empty);
    EXPECT_THROW(lemo::fingerprint_local_segment(root / "source", 4, 2), std::runtime_error);
}
struct BadSegments { const char *name; std::vector<lemo::FileSegment> parts; };
class SegmentRefusal : public testing::TestWithParam<BadSegments> {};
TEST_P(SegmentRefusal, RejectsMalformedCoverageOrPhysicalBounds) {
    EXPECT_THROW(lemo::validate_file_segments(GetParam().parts, 10), std::invalid_argument);
}
INSTANTIATE_TEST_SUITE_P(Invalid, SegmentRefusal, testing::Values(
    BadSegments{"Empty", {}}, BadSegments{"ZeroLength", {{0, 0, 0}}}, BadSegments{"LogicalGap", {{0, 0, 1}, {2, 1, 1}}},
    BadSegments{"LogicalOverlap", {{0, 0, 2}, {1, 2, 1}}}, BadSegments{"PhysicalEnd", {{0, 10, 1}}},
    BadSegments{"PhysicalOverflow", {{0, UINT64_MAX, 1}}}), [](const auto &v) { return v.param.name; });
TEST_F(FoundationFile, FingerprintRefusesSymlinkDirectoryAndEmbeddedNul) {
    write(root / "source", "abc"); fs::create_symlink("source", root / "link");
    EXPECT_THROW(lemo::fingerprint_local_file(root / "link"), std::runtime_error);
    EXPECT_THROW(lemo::fingerprint_local_file(root), std::runtime_error);
    EXPECT_THROW(lemo::fingerprint_local_file(fs::path(std::string("bad\0path", 8))), std::runtime_error);
    EXPECT_EQ(lemo::fingerprint_local_file(root / "source").sha256, abc);
}
TEST_F(FoundationFile, CancellationDuringReadAndReplacementAreRejectedWithoutResult) {
    write(root / "source", std::string(150000, 'a')); unsigned checks = 0;
    EXPECT_THROW(lemo::fingerprint_local_file(root / "source", [&] { if (++checks == 3) throw lemo::Cancelled(); }), lemo::Cancelled);
    EXPECT_EQ(checks, 3u);
    EXPECT_EQ(fs::file_size(root / "source"), 150000u);
    checks = 0;
    EXPECT_THROW(lemo::fingerprint_local_file(root / "source", [&] {
        if (++checks == 2) { fs::rename(root / "source", root / "old"); write(root / "source", std::string(150000, 'a')); }
    }), std::runtime_error);
    EXPECT_EQ(lemo::fingerprint_local_file(root / "source").bytes, 150000u);
}
TEST_F(FoundationFile, DurableEnvelopeHasFixedDigestAndBinaryRoundTrip) {
    lemo::durable_metadata::write(root / "journal" / "record", "abc");
    EXPECT_EQ(read(root / "journal" / "record"), std::string("LEMO_RESULT_METADATA 1\n") + abc + "\nabc");
    const std::string binary("a\0b\xff", 4); lemo::durable_metadata::write(root / "journal" / "record", binary);
    EXPECT_EQ(lemo::durable_metadata::read(root / "journal" / "record"), binary);
    EXPECT_FALSE(fs::exists(root / "journal" / "record.tmp"));
    lemo::durable_metadata::erase(root / "journal" / "record");
    EXPECT_FALSE(fs::exists(root / "journal" / "record"));
    EXPECT_NO_THROW(lemo::durable_metadata::erase(root / "journal" / "record"));
}
TEST_F(FoundationFile, CorruptEnvelopeAndSymlinkReadAreRejected) {
    const auto record = root / "record"; lemo::durable_metadata::write(record, "abc");
    auto wire = read(record); wire.back() = 'd'; write(record, wire);
    EXPECT_THROW(lemo::durable_metadata::read(record), std::runtime_error);
    write(record, "LEMO_RESULT_METADATA 2\n");
    EXPECT_THROW(lemo::durable_metadata::read(record), std::runtime_error);
    lemo::durable_metadata::write(record, "abc"); fs::create_symlink(record, root / "link");
    EXPECT_THROW(lemo::durable_metadata::read(root / "link"), std::runtime_error);
}
TEST_F(FoundationFile, OversizedMetadataAndSymlinkTemporaryPreservePreviousRecord) {
    const auto record = root / "record"; lemo::durable_metadata::write(record, "abc");
    EXPECT_THROW(lemo::durable_metadata::write(record, std::string(16 * 1024 * 1024, 'x')), std::runtime_error);
    EXPECT_EQ(lemo::durable_metadata::read(record), "abc"); write(root / "outside", "keep");
    fs::create_symlink("outside", root / "record.tmp");
    EXPECT_THROW(lemo::durable_metadata::write(record, "next"), std::runtime_error);
    EXPECT_EQ(read(root / "outside"), "keep");
    EXPECT_EQ(lemo::durable_metadata::read(record), "abc");
}
TEST_F(FoundationFile, RuntimeSessionCleanupPreservesCurrentUnknownNamesAndSymlinkTarget) {
    const auto current = "session-" + std::string(32, 'a'), old = "session-" + std::string(32, 'b');
    fs::create_directory(root / current); fs::create_directory(root / old); fs::create_directory(root / "logs"); fs::create_directory(root / "session-custom");
    fs::create_directory(root / "outside"); fs::create_symlink("outside", root / ("session-" + std::string(32, 'c')));
    lemo::reap_runtime_sessions(root, current);
    EXPECT_TRUE(fs::exists(root / current));
    EXPECT_FALSE(fs::exists(root / old));
    EXPECT_TRUE(fs::exists(root / "logs"));
    EXPECT_TRUE(fs::exists(root / "session-custom"));
    EXPECT_TRUE(fs::exists(root / "outside"));
    EXPECT_TRUE(fs::is_symlink(root / ("session-" + std::string(32, 'c'))));
}
TEST_F(FoundationFile, ClusterSessionOwnsOnlyGeneratedTemporaryDirectories) {
    const auto old = "session-" + std::string(32, 'a');
    const auto id = std::string(32, 'b');
    fs::create_directory(root / old);
    fs::create_directories(root / "tmp" / old);
    fs::create_directory(root / "tmp" / "user-files");
    fs::create_directory(root / "result-history");
    write(root / "result-history" / "keep.pb", "receipt");
    const auto current = root / "tmp" / ("session-" + id);
    {
        lemo::RuntimeSession session;
        EXPECT_THROW(session.open(root, "../escape"), std::invalid_argument);
        EXPECT_EQ(session.open(root, id), current);
        EXPECT_TRUE(fs::exists(root / old));
        EXPECT_FALSE(fs::exists(root / "tmp" / old));
        write(current / "active", "live");
        fs::create_directory(root / "tmp" / old);
        session.sweep();
        EXPECT_FALSE(fs::exists(root / "tmp" / old));
        EXPECT_EQ(read(current / "active"), "live");
    }
    EXPECT_FALSE(fs::exists(current));
    EXPECT_TRUE(fs::exists(root / "tmp" / "user-files"));
    EXPECT_EQ(read(root / "result-history" / "keep.pb"), "receipt");
}
TEST_F(FoundationFile, RoleLeaseSurvivesAppearanceOfLegacyLockUntilOwnerExits) {
    lemo::RoleRootLease contender;
    {
        lemo::RoleRootLease owner;
        owner.acquire(root);
        write(root / "worker.lock", "");
        EXPECT_THROW(contender.acquire(root), std::runtime_error);
    }
    EXPECT_NO_THROW(contender.acquire(root));
}
TEST_F(FoundationFile, ProcessScratchPreservesLiveLeasesAndCleansAbandonedAdapters) {
    const auto original = fs::temp_directory_path();
    const auto tmp = root / "tmp";
    const auto abandoned = tmp / "lemo-io-123456";
    fs::create_directories(abandoned / "lemo-schema-abcdef");
    write(abandoned / ".lemo-owned", "");
    write(abandoned / "lemo-schema-abcdef" / "payload", "stale");
    fs::create_directory_symlink(root, abandoned / "redirect");
    fs::create_directory(tmp / "lemo-io-abcdef");
    fs::create_directory_symlink(tmp / "lemo-io-abcdef", tmp / "lemo-io-654321");
    fs::path active;
    {
        lemo::ProcessScratch owner;
        owner.open(root);
        active = fs::temp_directory_path();
        EXPECT_EQ(active.parent_path(),tmp);
        EXPECT_FALSE(fs::exists(abandoned));
        write(active / "input", "live");
        {
            lemo::ProcessScratch contender;
            contender.open(root);
            EXPECT_NE(active,fs::temp_directory_path());
            EXPECT_EQ(read(active / "input"),"live");
        }
        EXPECT_EQ(fs::temp_directory_path(),active);
        EXPECT_TRUE(fs::is_directory(tmp / "lemo-io-abcdef"));
        EXPECT_TRUE(fs::is_symlink(tmp / "lemo-io-654321"));
    }
    EXPECT_FALSE(fs::exists(active));
    EXPECT_EQ(fs::temp_directory_path(),original);
}
TEST_F(FoundationFile, ScratchExitDoesNotFollowReplacementLinkEvenWithMarker) {
    const auto other = root / "other";
    fs::create_directories(other);
    write(other / ".lemo-owned", "");
    write(other / "keep", "outside");
    {
        lemo::ProcessScratch owner;
        owner.open(root);
        const auto active = fs::temp_directory_path();
        fs::rename(active, root / "moved");
        fs::create_directory_symlink(other, active);
    }
    EXPECT_EQ(read(other / "keep"), "outside");
    EXPECT_TRUE(fs::exists(other / ".lemo-owned"));
}
TEST_F(FoundationFile, ClusterSessionRejectsRedirectedTemporaryRoot) {
    const auto old = "session-" + std::string(32, 'a');
    fs::create_directories(root / "outside" / old);
    fs::create_directory_symlink(root / "outside", root / "tmp");
    lemo::RuntimeSession session;
    EXPECT_THROW(session.open(root, std::string(32, 'b')), std::runtime_error);
    EXPECT_TRUE(fs::exists(root / "outside" / old));
}
TEST(FoundationBuffer, BoundedBinaryReadAndReservationLifetime) {
    auto lease = std::make_shared<int>(7); std::weak_ptr<int> weak = lease;
    auto buffer = std::make_shared<lemo::MemoryManagedBuffer>(std::string("a\0b", 3), lease); lease.reset();
    char text[2]; buffer->read(1, text, 2);
    EXPECT_EQ(std::string(text, 2), std::string("\0b", 2));
    EXPECT_NO_THROW(buffer->read(3, nullptr, 0));
    EXPECT_THROW(buffer->read(3, text, 1), std::out_of_range);
    EXPECT_THROW(buffer->read(0, nullptr, 1), std::invalid_argument);
    EXPECT_FALSE(weak.expired()); buffer.reset();
    EXPECT_TRUE(weak.expired());
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
