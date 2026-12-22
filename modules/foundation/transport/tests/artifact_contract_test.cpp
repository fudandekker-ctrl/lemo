#include "../../common/tests/foundation_fixture.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/common/cancelled.hpp"
namespace {
class FoundationArtifact : public lemo::test::FoundationFiles {};
TEST_F(FoundationArtifact, AtomicValidationPreservesExistingAndFreeKeys) {
    write(root / "payload", "abc");
    lemo::NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
    server.publish("existing", root / "payload");
    EXPECT_THROW(server.publish_batch({{"fresh", root / "payload"}, {"existing", root / "payload"}}), std::runtime_error);
    EXPECT_FALSE(server.acquire_local_artifact("fresh", 3));
    EXPECT_TRUE(server.acquire_local_artifact("existing", 3));
    EXPECT_THROW(server.publish_batch({{"fresh", root / "payload"}, {"fresh", root / "payload"}}), std::runtime_error);
    EXPECT_FALSE(server.acquire_local_artifact("fresh", 3));
    EXPECT_THROW(server.publish_segment("fresh", root / "payload", 2, 2), std::runtime_error);
    EXPECT_THROW(server.publish("../escape", root / "payload"), std::runtime_error);
    EXPECT_THROW(server.publish_buffer("fresh", nullptr), std::runtime_error);
    server.publish_segment("fresh", root / "payload", 1, 2);
    auto read = server.acquire_local_artifact("fresh", 2); ASSERT_TRUE(read);
    EXPECT_EQ(read->offset, 1u); EXPECT_EQ(read->bytes, 2u);
    EXPECT_THROW(server.acquire_local_artifact("fresh", 3), std::runtime_error);
    EXPECT_TRUE(server.acquire_local_artifact("fresh", 2));
}
TEST_F(FoundationArtifact, RevokeBlocksNewReadersAndNotifiesOutsideLockOnLastRelease) {
    lemo::NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
    auto buffer = std::make_shared<lemo::MemoryManagedBuffer>("abc");
    std::weak_ptr<const lemo::ManagedBuffer> weak = buffer;
    server.publish_buffer("block-a", buffer); buffer.reset();
    auto first = server.acquire_local_artifact("block-a", 3); auto second = server.acquire_local_artifact("block-a", 3);
    ASSERT_TRUE(first); ASSERT_TRUE(second); unsigned callbacks = 0;
    server.set_artifact_drained_handler([&](const std::string &key) { ++callbacks; EXPECT_EQ(key, "block-a"); EXPECT_TRUE(server.erase_artifacts(key)); });
    EXPECT_FALSE(server.erase_artifacts("block-")); EXPECT_FALSE(server.acquire_local_artifact("block-a", 3));
    first.reset(); EXPECT_EQ(callbacks, 0u); EXPECT_FALSE(weak.expired());
    second.reset(); EXPECT_EQ(callbacks, 1u); EXPECT_TRUE(weak.expired());
    EXPECT_TRUE(server.erase_artifacts("block-"));
    server.publish_buffer("block-a", std::make_shared<lemo::MemoryManagedBuffer>("new"));
    EXPECT_TRUE(server.acquire_local_artifact("block-a", 3));
}
TEST_F(FoundationArtifact, RevokeDuringVerificationKeepsAdmittedSegmentUntilRelease) {
    const auto file = root / "payload";
    write(file, "xabcx");
    lemo::NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
    const auto digest = lemo::fingerprint_bytes("abc").sha256;
    server.publish_segments({{"segment", file, 1, 3, {}, digest}});
    unsigned checkpoints = 0, drained = 0;
    server.set_artifact_drained_handler([&](const std::string &key) {
        EXPECT_EQ(key, "segment");
        ++drained;
    });
    auto read = server.acquire_local_artifact("segment", 3, [&] {
        if (++checkpoints != 2) return; // First fingerprint checkpoint, after reader admission.
        EXPECT_FALSE(server.erase_artifacts("segment"));
        EXPECT_FALSE(server.acquire_local_artifact("segment", 3));
    });
    ASSERT_GE(checkpoints, 2u);
    ASSERT_TRUE(read);
    EXPECT_EQ(read->sha256, digest);
    EXPECT_EQ(drained, 0u);
    read.reset();
    EXPECT_EQ(drained, 1u);
    EXPECT_TRUE(server.erase_artifacts("segment"));
}
TEST_F(FoundationArtifact, ImmutableReceiptRejectsMutationAndCancellationWithoutLeakingReaders) {
    write(root / "payload", "abc");
    lemo::NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
    lemo::ArtifactPublication publication{"object", root / "payload", 0, 3};
    publication.sha256 = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    server.publish_segments({publication});
    EXPECT_TRUE(server.acquire_local_artifact("object", 3));
    EXPECT_THROW(server.acquire_local_artifact("object", 3, [] { throw lemo::Cancelled(); }), lemo::Cancelled);
    EXPECT_TRUE(server.acquire_local_artifact("object", 3));
    write(root / "payload", "bad");
    EXPECT_THROW(server.acquire_local_artifact("object", 3), std::runtime_error);
    EXPECT_TRUE(server.erase_artifacts("object"));
    EXPECT_EQ(read(root / "payload"), "bad");
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
