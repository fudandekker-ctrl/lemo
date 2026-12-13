#include "gtest_runner.hpp"
#include "lemo/transport/client.hpp"
#include <iostream>

int run_legacy_case(int argc, char **argv) {
    try {
        if (argc != 2) throw std::runtime_error("expected RPC admission case");
        const std::string name = argv[1];
        const lemo::Endpoint endpoint{"127.0.0.1", 1};
        lemo::RpcClient client(endpoint, 100);
        unsigned consumed = 0, completed = 0;
        bool rejected = false;
        try {
            if (name == "timeout") {
                lemo::RpcClient invalid(endpoint, 0);
            } else if (name == "cancelled") {
                lemo::CancellationSource source;
                source.cancel();
                client.read_artifacts({{"valid", 1}},
                    [&](size_t, const char *, size_t) { ++consumed; },
                    [&](size_t, std::exception_ptr) { ++completed; },
                    lemo::CancellationContext{}.with(source.token()));
            } else {
                std::vector<lemo::ArtifactReadRequest> requests;
                if (name == "count") requests = {{"one", 1}, {"two", 1}, {"three", 1}};
                else if (name == "size") requests = {{"one", 1048576}, {"two", 1}};
                else if (name == "key") requests = {{"../escape", 1}};
                else throw std::logic_error("unknown RPC admission case");
                client.read_artifacts(requests,
                    [&](size_t, const char *, size_t) { ++consumed; },
                    [&](size_t, std::exception_ptr) { ++completed; });
            }
        } catch (const lemo::Cancelled &) {
            rejected = name == "cancelled";
        } catch (const std::runtime_error &error) {
            const std::string detail = error.what();
            const auto expected = name == "timeout" ? "timeout must be positive" :
                name == "count" ? "invalid artifact batch count" : "invalid artifact batch size/key";
            rejected = detail.find(expected) != std::string::npos;
        }
        if (!rejected || consumed || completed || client.timeout_ms() != 100)
            throw std::runtime_error("RPC admission reached callbacks or changed its client configuration");
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(FoundationClientAdmission, timeout) {
    char program[] = "test"; char selected[] = "timeout";
    char *arguments[] = {program, selected};
    EXPECT_EQ(run_legacy_case(2, arguments), 0);
}

TEST(FoundationClientAdmission, cancelled) {
    char program[] = "test"; char selected[] = "cancelled";
    char *arguments[] = {program, selected};
    EXPECT_EQ(run_legacy_case(2, arguments), 0);
}

TEST(FoundationClientAdmission, count) {
    char program[] = "test"; char selected[] = "count";
    char *arguments[] = {program, selected};
    EXPECT_EQ(run_legacy_case(2, arguments), 0);
}

TEST(FoundationClientAdmission, size) {
    char program[] = "test"; char selected[] = "size";
    char *arguments[] = {program, selected};
    EXPECT_EQ(run_legacy_case(2, arguments), 0);
}

TEST(FoundationClientAdmission, key) {
    char program[] = "test"; char selected[] = "key";
    char *arguments[] = {program, selected};
    EXPECT_EQ(run_legacy_case(2, arguments), 0);
}
int main(int argc, char **argv) {
    if (argc == 2 && argv[1][0] != '-') {
        std::string selected = argv[1];
        for (auto &c : selected) if (c == '-') c = '_';
        testing::GTEST_FLAG(filter) = "FoundationClientAdmission." + selected;
        argc = 1;
    }
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
