#include "gtest_runner.hpp"
#include "../src/memory_admission.hpp"
#include <iostream>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
}
static int run_contract_scenario(int argc, char **argv) {
    try {
        require(argc == 2, "expected a memory admission case");
        using lemo::worker_detail::MemoryAdmission;
        const std::string name = argv[1];
        if (name == "unknown-rss-recovery") {
            MemoryAdmission gate(1000);
            require(!gate.allow({}), "unknown RSS admitted new work");
            require(!gate.allow(801), "unknown RSS pause cleared above low watermark");
            require(gate.allow(800), "known RSS at low watermark did not resume admission");
        } else if (name == "headroom-overflow") {
            MemoryAdmission gate(1000);
            require(!gate.allow(100, UINT64_MAX), "oversized prospective batch wrapped into headroom");
            require(gate.allow(100, 800), "headroom rejection incorrectly paused admission");
            require(!gate.allow(UINT64_MAX, 1), "resident size overflow admitted work");
            require(!gate.allow(801) && gate.allow(800), "extreme resident size lost hysteresis");
        } else if (name == "tiny-limit") {
            MemoryAdmission gate(1);
            require(gate.limit() == 1 && gate.allow(0, 1), "one-byte budget rejected its exact available byte");
            require(!gate.allow(0, 2), "one-byte budget admitted an oversized batch");
            require(!gate.allow(1), "one-byte high watermark admitted work");
            require(gate.allow(0, 1), "one-byte budget did not recover at zero RSS");
        } else {
            throw std::runtime_error("unknown memory admission case");
        }
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(MemoryAdmissionTest, headroom_overflow) {
    char program[] = "memory_admission_test";
    char scenario[] = "headroom-overflow";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(MemoryAdmissionTest, tiny_limit) {
    char program[] = "memory_admission_test";
    char scenario[] = "tiny-limit";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(MemoryAdmissionTest, unknown_rss_recovery) {
    char program[] = "memory_admission_test";
    char scenario[] = "unknown-rss-recovery";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
