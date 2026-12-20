#include "gtest_runner.hpp"
#include "../src/admin_commands.hpp"
#include "../src/cluster.hpp"
#include "../src/query_observation.hpp"
#include <filesystem>
#include <vector>
#include <string>
#include <unistd.h>
#include <map>
#include <optional>
#include <cstdlib>
#include <stdexcept>
namespace {
TEST(ApplicationCli, QueryObservationRetriesOnlyBusyAndKeepsTheAcceptedQuery) {
    int observations = 0;
    const std::string accepted = "already-accepted";
    const auto result = lemo::application_detail::observe_query([&] {
        ++observations;
        if (observations < 3) throw lemo::WorkerBusy("registry busy");
        return accepted;
    });
    EXPECT_EQ(result, accepted);
    EXPECT_EQ(observations, 3);
    observations = 0;
    EXPECT_THROW(lemo::application_detail::observe_query([&]() -> int {
        ++observations;
        throw std::invalid_argument("unknown query");
    }), std::invalid_argument);
    EXPECT_EQ(observations, 1);
    observations = 0;
    EXPECT_THROW(lemo::application_detail::observe_query([&]() -> int {
        ++observations;
        throw lemo::WorkerBusy("still busy");
    }, std::chrono::seconds(0)), lemo::WorkerBusy);
    EXPECT_EQ(observations, 1);
}
using Entry = bool (*)(int, char **);
bool invoke(Entry entry, std::vector<std::string> arguments) {
    std::vector<char *> argv; for (auto &arg : arguments) argv.push_back(arg.data());
    return entry(static_cast<int>(argv.size()), argv.data());
}
void rejects(Entry entry, std::vector<std::string> arguments, const std::string &reason) {
    try { invoke(entry, std::move(arguments)); FAIL() << "invalid command accepted"; }
    catch (const std::exception &error) { EXPECT_NE(std::string(error.what()).find(reason), std::string::npos) << error.what(); }
}
TEST(ApplicationCli, UnknownDomainsDoNotConsumeCommandsAndRetiredCommandsFailLocally) {
    for (const auto entry : {lemo::run_metadata_cli, run_cluster_cli}) {
        EXPECT_FALSE(invoke(entry, {"lemo"})); EXPECT_FALSE(invoke(entry, {"lemo", "other-command"}));
    }
    for (const auto *command : {"metadata-resume", "metadata-abort", "metadata-reclaim"})
        rejects(lemo::run_metadata_cli, {"lemo", command}, "retired file-based metadata recovery");
    rejects(lemo::run_metadata_cli, {"lemo", "metadata-create"}, "requires endpoint and arguments");
}
struct MasterCase { const char *name, *option, *value, *reason; };
class ApplicationMasterAdmission : public testing::TestWithParam<MasterCase> {};
TEST_P(ApplicationMasterAdmission, RefusesBeforeStartingServicesOrCreatingRoleState) {
    struct LocalResults {
        std::map<std::string, std::optional<std::string>> saved;
        LocalResults() {
            for (const auto *name : {"LEMO_STORAGE_RESULT_MODE", "LEMO_STORAGE_RESULT_MODE", "LEMO_STORAGE_RESULT_ROOT_URI", "LEMO_STORAGE_RESULT_ROOT_URI"}) {
                const auto old = getenv(name); saved[name] = old ? std::optional<std::string>(old) : std::nullopt;
                unsetenv(name);
            }
        }
        ~LocalResults() { for (const auto &[name, value] : saved) if (value) setenv(name.c_str(), value->c_str(), 1); else unsetenv(name.c_str()); }
    } local_results;
    auto pattern = (std::filesystem::temp_directory_path() / "lemo-app-cli-XXXXXX").string();
    const auto path = mkdtemp(pattern.data()); ASSERT_NE(path, nullptr);
    const std::filesystem::path root(path);
    struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{root};
    rejects(run_cluster_cli, {"lemo", "master", "127.0.0.1:0", (root / "role").string(), GetParam().option, GetParam().value}, GetParam().reason);
    EXPECT_TRUE(std::filesystem::is_empty(root));
}
INSTANTIATE_TEST_SUITE_P(Options, ApplicationMasterAdmission, testing::Values(
    MasterCase{"Boolean", "--query-exchange-reuse-enabled", "maybe", "--query-exchange-reuse-enabled requires on|off"},
    MasterCase{"KnownBooleanWithoutSources", "--query-exchange-reuse-enabled", "true", "missing registered sources"},
    MasterCase{"Mode", "--master-auto-rewrite-mode", "unknown", "independent|embedded"},
    MasterCase{"Percentage", "--master-auto-rewrite-resource-percent", "101", "0..100"},
    MasterCase{"Bytes", "--master-auto-rewrite-target-bytes", "3", "target size"},
    MasterCase{"Rate", "--master-auto-rewrite-bytes-per-second", "0", "bytes per second"},
    MasterCase{"Interval", "--master-auto-rewrite-interval-ms", "999", "1000..3600000"},
    MasterCase{"FileCount", "--master-auto-rewrite-min-files", "33", "2..32"},
    MasterCase{"Join", "--query-join-strategy", "hash", "--query-join-strategy requires auto|shuffle|broadcast-right"},
    MasterCase{"NoEndpoint", "--master-catalog-table", "orders=sales.orders", "--master-metadata-endpoint or --master-legacy-catalog-endpoint"},
    MasterCase{"Source", "--master-internal-table", "orders=", "NAME=SOURCE"},
    MasterCase{"ReservedSource", "--master-internal-table", "managed:orders=/unused", "reserved managed source"},
    MasterCase{"RemovedObject", "--master-object-table", "orders=s3://unused/data", "registration is retired"},
    MasterCase{"RemovedShared", "--master-shared-table", "orders=/unused", "registration is retired"},
    MasterCase{"RemovedInternalWarehouse", "--master-internal-warehouse-directory", "/unused", "unknown Coordinator option"},
    MasterCase{"ForeignOption", "--worker-heartbeat-interval-ms", "5000", "unknown Coordinator option"}),
    [](const auto &info) { return info.param.name; });
TEST(ApplicationCli, WorkerHeartbeatBoundsAndRoleIsolationRejectBeforeLaunch) {
    for (const auto *value : {"49", "60001", "12x"})
        rejects(run_cluster_cli, {"lemo", "worker", "127.0.0.1:1", "127.0.0.1:0", "/unused-app-test-root", "--worker-heartbeat-interval-ms", value}, "50..60000");
    rejects(run_cluster_cli, {"lemo", "worker", "127.0.0.1:1", "127.0.0.1:0", "/unused-app-test-root", "--master-frontend-role", "reader"}, "unknown Worker membership option");
}
TEST(ApplicationCli, MetadataLocalActionsValidateBeforeRpc) {
    rejects(lemo::run_metadata_cli, {"lemo", "metadata-catalog", "127.0.0.1:1", "not-an-action"}, "unknown catalog action");
    rejects(lemo::run_metadata_cli, {"lemo", "metadata-catalog", "127.0.0.1:1", "create"}, "create|drop");
    rejects(lemo::run_metadata_cli, {"lemo", "metadata-namespace", "127.0.0.1:1", "not-an-action", "catalog"}, "unknown namespace action");
    rejects(lemo::run_metadata_cli, {"lemo", "metadata-preview-rewrite", "127.0.0.1:1", "cat.ns.t", "12x"}, "invalid BIGINT partition value");
    rejects(lemo::run_metadata_cli, {"lemo", "metadata-rpc", "127.0.0.1:1", "begin-read \"cat\" \"ns\" \"table\" \"operation\" not-a-revision"}, "missing revision");
}
TEST(ApplicationCli, SubmitOptionsRejectBeforeOpeningPlanFilesOrMakingRpc) {
    rejects(run_cluster_cli, {"lemo", "cluster-submit", "127.0.0.1:1", "--native-query", "/does-not-exist", "--query-principal", "reader"},
        "retired parameter --native-query; use --query-native-plan-file");
    rejects(run_cluster_cli, {"lemo", "cluster-sql", "127.0.0.1:1", "new-job", "--query-native-plan-file", "/does-not-exist", "--principal", "reader"},
        "retired parameter --principal; use --query-principal");
    rejects(run_cluster_cli, {"lemo", "cluster-submit", "127.0.0.1:1", "--query-native-plan-file", "/does-not-exist", "--query-principal", "reader", "--query-partitions", "0"}, "invalid partitions");
    rejects(run_cluster_cli, {"lemo", "cluster-submit", "127.0.0.1:1", "--query-native-plan-file", "/does-not-exist", "--query-principal", "reader", "--query-principal", "another"}, "duplicate parameter");
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
