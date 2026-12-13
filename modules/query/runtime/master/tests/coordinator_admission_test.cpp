#include "gtest_runner.hpp"
#include "lemo/master/coordinator.hpp"
#include "lemo/master/task_scheduler.hpp"
#include <filesystem>
#include <iostream>
#include <unistd.h>

static int run_contract_scenario(int argc, char **argv) {
    const auto root = std::filesystem::temp_directory_path() /
        ("lemo-coordinator-admission-" + std::to_string(getpid()));
    struct Cleanup {
        std::filesystem::path path;
        ~Cleanup() { std::error_code error; std::filesystem::remove_all(path, error); }
    } cleanup{root};
    try {
        if (argc != 2) throw std::runtime_error("expected coordinator admission case");
        const std::string name = argv[1];
        if (name == "shared-domain") {
            auto scheduler = std::make_shared<lemo::TaskSchedulerImpl>();
            auto domain = std::make_shared<lemo::SqlExecutionDomain>();
            lemo::SchedulingHooks hooks;
            hooks.discover = [] { return std::vector<lemo::SchedulingWorker>{}; };
            hooks.reserve = [](const auto &, const auto &) { return false; };
            hooks.release = [](const auto &, const auto &) {};
            hooks.valid = [](const auto &) { return false; };
            hooks.accept = [](const auto &, const auto &) { return false; };
            hooks.finish_query = [](const auto &, const auto &, bool) {};
            lemo::NetworkCoordinator owner(root / "owner", {}, hooks, scheduler, {}, {}, domain);
            const auto rejects_domain = [&](const std::string &job) {
                bool rejected = false;
                try {
                    lemo::NetworkCoordinator other(root / job, {}, hooks, scheduler, {}, {}, domain);
                } catch (const std::exception &error) {
                    rejected = std::string(error.what()).find(
                        "SQL execution domain is closed or already running a Job") != std::string::npos;
                }
                if (!rejected || std::filesystem::exists(root / job))
                    throw std::runtime_error("shared execution domain accepted another Job");
            };
            rejects_domain("concurrent");
            owner.finish_shared_execution();
            owner.finish_shared_execution();
            rejects_domain("after-close");
            std::cout << "PASS shared-domain\n";
            return 0;
        }
        std::shared_ptr<lemo::TaskSchedulerImpl> scheduler;
        std::string expected;
        if (name == "missing-owner") expected = "master scheduler owner required";
        else if (name == "missing-hooks") {
            scheduler = std::make_shared<lemo::TaskSchedulerImpl>();
            expected = "incomplete scheduling hooks";
        } else throw std::runtime_error("unknown coordinator admission case");
        bool rejected = false;
        try {
            lemo::NetworkCoordinator coordinator(root / "job", {}, {}, scheduler);
        } catch (const std::exception &error) {
            rejected = std::string(error.what()).find(expected) != std::string::npos;
        }
        if (!rejected || std::filesystem::exists(root))
            throw std::runtime_error("coordinator admission failed after creating owned artifacts");
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(CoordinatorAdmissionTest, missing_hooks) {
    char program[] = "coordinator_admission_test";
    char scenario[] = "missing-hooks";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(CoordinatorAdmissionTest, missing_owner) {
    char program[] = "coordinator_admission_test";
    char scenario[] = "missing-owner";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(CoordinatorAdmissionTest, shared_domain) {
    char program[] = "coordinator_admission_test";
    char scenario[] = "shared-domain";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
