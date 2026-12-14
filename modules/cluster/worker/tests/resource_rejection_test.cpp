#include "gtest_runner.hpp"
#include "../src/resource_configuration.hpp"
#include <fstream>
#include <iostream>
#include <iterator>
#include <unistd.h>
#include <cstdlib>
#include <vector>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
std::string contents(const std::filesystem::path &file) {
    std::ifstream in(file);
    require(bool(in), "cannot read persisted resource state");
    std::string value{std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
    require(!in.bad(), "failed reading persisted resource state");
    return value;
}
}
static int run_contract_scenario(int argc, char **argv) {
    struct Cleanup {
        std::filesystem::path path;
        ~Cleanup() { if (!path.empty()) std::cerr << "retained resource fixture: " << path << '\n'; }
    } cleanup;
    try {
        require(argc == 2, "expected a resource rejection case");
        auto pattern = (std::filesystem::temp_directory_path() / "lemo-resource-rejection-XXXXXX").string();
        std::vector<char> name_buffer(pattern.begin(), pattern.end()); name_buffer.push_back('\0');
        const auto *created = ::mkdtemp(name_buffer.data());
        require(created != nullptr, "cannot create resource rejection fixture");
        const std::filesystem::path root = created; cleanup.path = root;
        std::mutex mutex;
        std::condition_variable changed;
        std::atomic<bool> stopping{false};
        unsigned applied = 0;
        lemo::worker_detail::ResourceConfiguration controller(root, mutex, changed, stopping,
            {[] { return false; }, [] { return true; },
             [&](const auto &) { ++applied; }, [](uint32_t) {}},
            [] { return lemo::WorkerResourceConfig{}; });
        controller.initialize();
        const auto before = controller.snapshot();
        const auto persisted = contents(root / "resources.state");
        auto target = before.effective;
        ++target.slots;
        std::string id = "valid";
        uint64_t revision = before.revision;
        const std::string name = argv[1];
        if (name == "invalid-id") id = "../escape";
        else if (name == "oversized-id") id.assign(81, 'a');
        else if (name == "stale-revision") ++revision;
        else if (name == "invalid-budget") target.slots = 0;
        else throw std::runtime_error("unknown resource rejection case");
        bool rejected = false;
        try { (void)controller.update(revision, id, target); }
        catch (const std::invalid_argument &error) {
            rejected = name == "invalid-budget" && std::string(error.what()) == "invalid Worker resource budget";
        } catch (const std::runtime_error &error) {
            const auto expected = name == "stale-revision" ? "network protocol: stale resource revision" :
                "network protocol: invalid resource request id";
            rejected = name != "invalid-budget" && std::string(error.what()) == expected;
        }
        require(rejected, "invalid resource update was accepted");
        const auto after = controller.snapshot();
        require(after.revision == before.revision && after.effective == before.effective &&
            after.target == before.target && after.request_id == before.request_id &&
            after.state == before.state && applied == 0 &&
            contents(root / "resources.state") == persisted,
            "rejected resource update changed effective or durable state");
        require(std::distance(std::filesystem::directory_iterator(root),
            std::filesystem::directory_iterator{}) == 1,
            "rejected resource update created a request receipt");
        controller.join();
        std::error_code cleanup_error; std::filesystem::remove_all(root, cleanup_error);
        require(!cleanup_error, "cannot remove resource rejection fixture");
        cleanup.path.clear();
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(ResourceRejectionTest, invalid_budget) {
    char program[] = "resource_rejection_test";
    char scenario[] = "invalid-budget";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(ResourceRejectionTest, invalid_id) {
    char program[] = "resource_rejection_test";
    char scenario[] = "invalid-id";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(ResourceRejectionTest, oversized_id) {
    char program[] = "resource_rejection_test";
    char scenario[] = "oversized-id";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(ResourceRejectionTest, stale_revision) {
    char program[] = "resource_rejection_test";
    char scenario[] = "stale-revision";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
