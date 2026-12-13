#include "gtest_runner.hpp"
#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "lemo/master/dag_scheduler.hpp"
#include <iostream>
#include <unistd.h>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
}
static int run_contract_scenario(int argc, char **argv) {
    const auto root = std::filesystem::temp_directory_path() /
        ("lemo-dag-installation-" + std::to_string(getpid()));
    struct Cleanup {
        std::filesystem::path path;
        ~Cleanup() { std::error_code error; std::filesystem::remove_all(path, error); }
    } cleanup{root};
    try {
        require(argc == 2, "expected a DAG installation case");
        std::filesystem::create_directories(root);
        const auto plan = lemo::test::native_partitioned_scan({root / "source.parquet"});
        const auto snapshot = lemo::make_plan_snapshot(plan, "dag-install");
        lemo::StageOutputTracker outputs(snapshot, "dag-install", std::string(64, 'a'), root);
        lemo::DAGScheduler dag(snapshot, outputs);
        const auto stage = plan.stages.front().id;
        const std::string name = argv[1];
        unsigned installed = 0;
        if (name == "duplicate-stage") {
            bool rejected = false;
            try { dag.replace_unstarted_tasks(snapshot, {stage, stage}, [&] { ++installed; }); }
            catch (const std::runtime_error &error) {
                rejected = std::string(error.what()) ==
                    "DAG stage: adaptive stage changes dependencies or duplicates stage";
            }
            require(rejected && installed == 0, "duplicate stage reached output installation");
            dag.replace_unstarted_tasks(snapshot, {stage}, [&] { ++installed; });
            require(installed == 1, "invalid replacement damaged the waiting stage");
        } else if (name == "abort-fence") {
            dag.abort(true);
            dag.abort(true);
            bool rejected = false;
            try { dag.replace_unstarted_tasks(snapshot, {stage}, [&] { ++installed; }); }
            catch (const std::runtime_error &error) {
                rejected = std::string(error.what()) == "DAG stage: query already aborted";
            }
            require(rejected && installed == 0, "aborted DAG installed another output generation");
        } else {
            throw std::runtime_error("unknown DAG installation case");
        }
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(DagInstallationTest, abort_fence) {
    char program[] = "dag_installation_test";
    char scenario[] = "abort-fence";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(DagInstallationTest, duplicate_stage) {
    char program[] = "dag_installation_test";
    char scenario[] = "duplicate-stage";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
