#include "gtest_runner.hpp"
#include "lemo/transport/server.hpp"
#include <fstream>
#include <unistd.h>

TEST(ArtifactRegistry, BatchConflictPreservesRegistrations) {
    const auto root = std::filesystem::temp_directory_path() /
        ("lemo-artifact-registry-batch-" + std::to_string(getpid()));
    struct Cleanup {
        std::filesystem::path path;
        ~Cleanup() { std::error_code error; std::filesystem::remove_all(path, error); }
    } cleanup{root};
    std::filesystem::create_directories(root);
    const auto file = root / "payload";
    { std::ofstream out(file); out << "payload"; }
    lemo::NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
    server.publish("existing", file);
    try {
        server.publish_batch({{"new", file}, {"existing", file}});
        FAIL() << "Conflicting batch must be rejected";
    } catch (const std::runtime_error &error) {
        EXPECT_NE(std::string(error.what()).find("artifact key already registered"), std::string::npos);
    }
    EXPECT_FALSE(server.acquire_local_artifact("new", 7));
    EXPECT_TRUE(server.acquire_local_artifact("existing", 7));
    ASSERT_NO_THROW(server.publish("new", file));
    EXPECT_TRUE(server.acquire_local_artifact("new", 7));
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
