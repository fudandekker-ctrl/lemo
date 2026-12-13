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
static int run_contract_scenario(int argc, char **argv) {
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
        if (name == "revoke-drain") {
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

TEST(ArtifactRegistryTest, revoke_drain) {
    char program[] = "artifact_registry_test";
    char scenario[] = "revoke-drain";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
