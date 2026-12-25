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
    MasterCase{"AdmissionDisabled", "--task-admission-timeout-ms", "0", "missing registered sources"},
    MasterCase{"AdmissionMaximum", "--task-admission-timeout-ms", "3600000", "missing registered sources"},
    MasterCase{"AdmissionBelow", "--task-admission-timeout-ms", "-1", "Coordinator timeout must be 0..3600000 ms"},
    MasterCase{"AdmissionAbove", "--task-admission-timeout-ms", "3600001", "Coordinator timeout must be 0..3600000 ms"},
    MasterCase{"ExecutionDisabled", "--task-execution-timeout-ms", "0", "missing registered sources"},
    MasterCase{"ExecutionMaximum", "--task-execution-timeout-ms", "3600000", "missing registered sources"},
    MasterCase{"ExecutionBelow", "--task-execution-timeout-ms", "-1", "Coordinator timeout must be 0..3600000 ms"},
    MasterCase{"ExecutionAbove", "--task-execution-timeout-ms", "3600001", "Coordinator timeout must be 0..3600000 ms"},
    MasterCase{"RetainMinimum", "--query-result-retain-concurrency", "1", "missing registered sources"},
    MasterCase{"RetainMaximum", "--query-result-retain-concurrency", "4", "missing registered sources"},
    MasterCase{"RetainBelow", "--query-result-retain-concurrency", "0", "result retain concurrency must be 1..4"},
    MasterCase{"RetainAbove", "--query-result-retain-concurrency", "5", "result retain concurrency must be 1..4"},
    MasterCase{"IcebergPlanner", "--query-iceberg-scan-planner", "maybe", "--query-iceberg-scan-planner requires master|metadata"},
    MasterCase{"RetiredIcebergPlanner", "--managed-iceberg-scan", "off", "retired parameter --managed-iceberg-scan; use --query-iceberg-scan-planner"},
    MasterCase{"IcebergPrune", "--query-iceberg-partition-pruning-enabled", "maybe", "--query-iceberg-partition-pruning-enabled requires on|off"},
    MasterCase{"RetiredIcebergPrune", "--iceberg-partition-pruning", "off", "retired parameter --iceberg-partition-pruning; use --query-iceberg-partition-pruning-enabled"},
    MasterCase{"IcebergJoin", "--query-iceberg-join-partition-pruning-enabled", "maybe", "--query-iceberg-join-partition-pruning-enabled requires on|off"},
    MasterCase{"RetiredIcebergJoin", "--iceberg-join-partition-pruning", "off", "retired parameter --iceberg-join-partition-pruning; use --query-iceberg-join-partition-pruning-enabled"},
    MasterCase{"DppReuse", "--query-dpp-reuse-broadcast-only", "maybe", "--query-dpp-reuse-broadcast-only requires on|off"},
    MasterCase{"SplitOff", "--query-source-row-group-splitting-enabled", "off", "missing registered sources"},
    MasterCase{"SplitInvalid", "--query-source-row-group-splitting-enabled", "maybe", "requires on|off"},
    MasterCase{"PackingOff", "--query-source-small-file-packing-enabled", "0", "missing registered sources"},
    MasterCase{"PackingInvalid", "--query-source-small-file-packing-enabled", "yes", "requires on|off"},
    MasterCase{"ScanTargetZero", "--query-source-partition-bytes", "0", "requires a positive byte count"},
    MasterCase{"ScanTargetOne", "--query-source-partition-bytes", "1", "missing registered sources"},
    MasterCase{"ScanTargetOverflow", "--query-source-partition-bytes", "18446744073709551616", "requires a positive byte count"},
    MasterCase{"ScanCostNegative", "--query-source-file-open-cost-bytes", "-1", "requires a nonnegative byte count"},
    MasterCase{"ScanCostSuffix", "--query-source-file-open-cost-bytes", "1MB", "requires a nonnegative byte count"},
    MasterCase{"ScanCostZero", "--query-source-file-open-cost-bytes", "0", "missing registered sources"},
    MasterCase{"ScanCostMax", "--query-source-file-open-cost-bytes", "18446744073709551615", "missing registered sources"},
    MasterCase{"RetiredSplit", "--query-aqe-rule", "non-equi-split=on", "unknown AQE rule: non-equi-split"},
    MasterCase{"RetiredSplitOff", "--query-aqe-rule", "non-equi-split=off", "unknown AQE rule: non-equi-split"},
    MasterCase{"RetiredPairs", "--query-aqe-non-equi-target-pairs", "1", "unknown Coordinator option"},
    MasterCase{"RetiredShortPairs", "--aqe-non-equi-target-pairs", "1", "unknown Coordinator option"},
    MasterCase{"CboOn", "--query-cbo-enabled", "on", "missing registered sources"},
    MasterCase{"CboOff", "--query-cbo-enabled", "off", "missing registered sources"},
    MasterCase{"CboMalformed", "--query-cbo-enabled", "maybe", "--query-cbo-enabled requires on|off"},
    MasterCase{"CboReorderTrue", "--query-cbo-join-reorder-enabled", "true", "missing registered sources"},
    MasterCase{"CboReorderMalformed", "--query-cbo-join-reorder-enabled", "auto", "--query-cbo-join-reorder-enabled requires on|off"},
    MasterCase{"AdaptiveMalformed", "--query-aqe-enabled", "maybe", "--query-aqe-enabled requires on|off"},
    MasterCase{"RuleMalformed", "--query-aqe-rule", "coalesce=auto", "--query-aqe-rule requires NAME=on|off"},
    MasterCase{"CoalesceOff", "--query-aqe-rule", "coalesce=off", "missing registered sources"},
    MasterCase{"AdaptiveBroadcastOff", "--query-aqe-rule", "broadcast=off", "missing registered sources"},
    MasterCase{"SkewOff", "--query-aqe-rule", "skew=off", "missing registered sources"},
    MasterCase{"MalformedRule", "--query-optimizer-rule", "window-group-limit=auto", "--query-optimizer-rule requires NAME=on|off"},
    MasterCase{"FilterPushdown", "--query-optimizer-rule", "filter-pushdown=off", "missing registered sources"},
    MasterCase{"UnusedColumns", "--query-optimizer-rule", "unused-columns=off", "missing registered sources"},
    MasterCase{"JoinOrder", "--query-optimizer-rule", "join-order=off", "missing registered sources"},
    MasterCase{"RetiredBuildSideProbeSide", "--query-optimizer-rule", "build-side-probe-side=off", "unknown native optimizer rule"},
    MasterCase{"RetiredTopN", "--query-optimizer-rule", "top-n=off", "unknown native optimizer rule"},
    MasterCase{"RetiredInClause", "--query-optimizer-rule", "in-clause=off", "unknown native optimizer rule"},
    MasterCase{"RetiredKernelGrouping", "--query-optimizer-rule", "grouping-sets=on", "unknown native optimizer rule"},
    MasterCase{"RetiredGrouping", "--query-optimizer-rule", "distributed-grouping-sets=off", "unknown native optimizer rule"},
    MasterCase{"RetiredPushdown", "--query-optimizer-rule", "closed-input-pushdown=off", "unknown native optimizer rule"},
    MasterCase{"Boolean", "--query-exchange-reuse-enabled", "maybe", "--query-exchange-reuse-enabled requires on|off"},
    MasterCase{"HashReuse", "--query-hash-partition-reuse-enabled", "maybe", "--query-hash-partition-reuse-enabled requires on|off"},
    MasterCase{"AggregateStates", "--query-state-aggregates-enabled", "maybe", "--query-state-aggregates-enabled requires on|off"},
    MasterCase{"KnownBooleanWithoutSources", "--query-exchange-reuse-enabled", "true", "missing registered sources"},
    MasterCase{"Mode", "--master-auto-rewrite-mode", "unknown", "independent|embedded"},
    MasterCase{"Percentage", "--master-auto-rewrite-resource-percent", "101", "0..100"},
    MasterCase{"Bytes", "--master-auto-rewrite-target-bytes", "3", "target size"},
    MasterCase{"Rate", "--master-auto-rewrite-bytes-per-second", "0", "bytes per second"},
    MasterCase{"Interval", "--master-auto-rewrite-interval-ms", "999", "1000..3600000"},
    MasterCase{"FileCount", "--master-auto-rewrite-min-files", "33", "2..32"},
    MasterCase{"NegativeRows", "--query-non-equi-broadcast-max-rows", "-1", "--query-non-equi-broadcast-max-rows requires"},
    MasterCase{"MaxRows", "--query-non-equi-broadcast-max-rows", "18446744073709551615", "missing registered sources"},
    MasterCase{"OverflowRows", "--query-non-equi-broadcast-max-rows", "18446744073709551616", "--query-non-equi-broadcast-max-rows requires"},
    MasterCase{"BroadcastOff", "--query-auto-broadcast-enabled", "off", "missing registered sources"},
    MasterCase{"BroadcastTrue", "--query-auto-broadcast-enabled", "true", "missing registered sources"},
    MasterCase{"BroadcastMalformed", "--query-auto-broadcast-enabled", "maybe", "--query-auto-broadcast-enabled requires"},
    MasterCase{"ThresholdNegative", "--query-broadcast-threshold-bytes", "-1", "missing registered sources"},
    MasterCase{"ThresholdMinimum", "--query-broadcast-threshold-bytes", "-9223372036854775808", "missing registered sources"},
    MasterCase{"ThresholdMaximum", "--query-broadcast-threshold-bytes", "9223372036854775807", "missing registered sources"},
    MasterCase{"ThresholdUnderflow", "--query-broadcast-threshold-bytes", "-9223372036854775809", "--query-broadcast-threshold-bytes requires"},
    MasterCase{"ThresholdOverflow", "--query-broadcast-threshold-bytes", "9223372036854775808", "--query-broadcast-threshold-bytes requires"},
    MasterCase{"ThresholdMalformed", "--query-broadcast-threshold-bytes", "abc", "--query-broadcast-threshold-bytes requires"},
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
    for (const auto *count : {"0", "4097", "10000", "10001", "4x"}) {
        rejects(run_cluster_cli, {"lemo", "cluster-submit", "127.0.0.1:1", "--query-native-plan-file", "/does-not-exist",
            "--query-principal", "reader", "--query_partitions", count}, "query_partitions must be in 1..4096");
        rejects(run_cluster_cli, {"lemo", "cluster-sql", "127.0.0.1:1", "unused", "--query-native-plan-file", "/does-not-exist",
            "--query-principal", "reader", "--query_partitions", count}, "query_partitions must be in 1..4096");
        rejects(run_cluster_cli, {"lemo", "cluster-import-files", "127.0.0.1:1", "reader", "target",
            "operation", count, "unused"}, "query_partitions must be in 1..4096");
    }
    for (const auto *old : {"--partitions", "--query-partitions"})
        rejects(run_cluster_cli, {"lemo", "cluster-submit", "127.0.0.1:1", "--query-native-plan-file", "/does-not-exist",
            "--query-principal", "reader", old, "2"}, "use --query_partitions");
    rejects(run_cluster_cli, {"lemo", "cluster-submit", "127.0.0.1:1", "--query-native-plan-file", "/does-not-exist", "--query-principal", "reader", "--query-principal", "another"}, "duplicate parameter");
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
