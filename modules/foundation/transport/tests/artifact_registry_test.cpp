#include "gtest_runner.hpp"
#include "lemo/transport/server.hpp"
#include <fstream>
#include <iostream>
#include <unistd.h>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
}
int run_legacy_case(int argc, char **argv) {
    const auto root = std::filesystem::temp_directory_path() /
        ("lemo-artifact-registry-" + std::to_string(getpid()));
    struct Cleanup {
        std::filesystem::path path;
        ~Cleanup() { std::error_code error; std::filesystem::remove_all(path, error); }
    } cleanup{root};
    try {
        require(argc == 2, "expected artifact registry case");
        std::filesystem::create_directories(root);
        const auto file = root / "payload";
        { std::ofstream out(file); out << "payload"; }
        lemo::NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
        server.publish("existing", file);
        const std::string name = argv[1];
        if (name == "batch-conflict") {
            bool rejected = false;
            try { server.publish_batch({{"new", file}, {"existing", file}}); }
            catch (const std::runtime_error &error) {
                rejected = std::string(error.what()).find("artifact key already registered") != std::string::npos;
            }
            require(rejected && !server.acquire_local_artifact("new", 7) &&
                bool(server.acquire_local_artifact("existing", 7)),
                "batch conflict exposed partial registrations or removed an existing artifact");
            server.publish("new", file);
            require(bool(server.acquire_local_artifact("new", 7)), "batch conflict poisoned a free artifact key");
        } else if (name == "revoke-drain") {
            auto reader = server.acquire_local_artifact("existing", 7);
            require(bool(reader), "published artifact has no reader");
            require(!server.erase_artifacts("existing") &&
                !server.acquire_local_artifact("existing", 7) && std::filesystem::exists(file),
                "revocation admitted a new reader or released active payload");
            reader.reset();
            require(server.erase_artifacts("existing") && server.erase_artifacts("existing") &&
                std::filesystem::exists(file), "drained revocation removed caller-owned payload");
        } else throw std::runtime_error("unknown artifact registry case");
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(FoundationArtifactRegistry, batch_conflict) {
    char program[] = "test"; char selected[] = "batch-conflict";
    char *arguments[] = {program, selected};
    EXPECT_EQ(run_legacy_case(2, arguments), 0);
}

TEST(FoundationArtifactRegistry, revoke_drain) {
    char program[] = "test"; char selected[] = "revoke-drain";
    char *arguments[] = {program, selected};
    EXPECT_EQ(run_legacy_case(2, arguments), 0);
}
int main(int argc, char **argv) {
    if (argc == 2 && argv[1][0] != '-') {
        std::string selected = argv[1];
        for (auto &c : selected) if (c == '-') c = '_';
        testing::GTEST_FLAG(filter) = "FoundationArtifactRegistry." + selected;
        argc = 1;
    }
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
