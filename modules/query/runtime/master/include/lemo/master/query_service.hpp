#pragma once
#include "lemo/master/coordinator.hpp"
#include "lemo/query/compiled_query.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/query/write_execution.hpp"
#include "lemo/plan/plan.hpp"
#include "lemo/plan/statement.hpp"
#include "lemo/plan/native_analysis.hpp"
#include "lemo/protocol/write_result.hpp"
#include "lemo/cluster/registry.hpp"
#include <stdexcept>

namespace lemo {
// Resolves fixed sources/authorization and lowers an owned plan. Never re-parses SQL.
using ClusterPlanResolver = std::function<CompiledQuery(const NativeQuery &, uint32_t, const std::string &, const PlanningCheck &)>;
using ClusterJobPlanResolver = std::function<CompiledQuery(const NativeQuery &, uint32_t, const std::string &,
    const PlanningCheck &, PlanningJobExecutor &)>;
using ClusterNativeDescribeResolver = std::function<NativeAnalysisResult(const NativeAnalysisRequest &, const std::string &, const PlanningCheck &)>;
using ClusterSchemaResolver = std::function<std::string(const std::string &)>;
using ClusterReadContextResolver = std::function<std::vector<SourceBinding>(const std::vector<std::string> &, const std::string &, const PlanningCheck &)>;
using ClusterWriteReceiptResolver = std::function<std::string(const std::string &, const std::string &, const PlanningCheck &)>;
using ClusterWriteResolver = std::function<PreparedClusterWrite(const StatementPlan &, uint32_t,
                                                               const std::string &, const std::string &, bool, const PlanningCheck &, PlanningJobExecutor &)>;
class MessageKey;
class VerifiedProjection;
struct ClusterProjectionResolver {
    std::shared_ptr<const MessageKey> key;
    std::function<bool(uint32_t, size_t)> accepts;
    std::function<CompiledQuery(const VerifiedProjection &, uint32_t, const std::string &, const PlanningCheck &)> compile;
    bool shared_join_allowed = false;
};
struct ResultJournal;
struct QueryConsumptionOptions {
    int lease_ms = 30000;
    int sweep_ms = 250;
    // Per-owner renewal cadence, below the fixed one-hour Worker result hold.
    int result_renew_ms = 600000;
    std::shared_ptr<ResultJournal> journal = {};
};
struct ClusterCatalogSource {
    std::string source, endpoint, table;
};
class ClusterQueryService {
public:
    ClusterQueryService(Endpoint bind, std::string advertise_host, std::filesystem::path root,
                        NetworkOptions options = {}, int lease_ms = 60000,
                        ClusterPlanResolver plan_resolver = {}, QueryConsumptionOptions consumption = {}, ClusterReadContextResolver read_context = {}, std::vector<ClusterCatalogSource> catalog_sources = {}, ClusterWriteResolver write_resolver = {}, ClusterNativeDescribeResolver native_describe = {}, ClusterSchemaResolver schema_resolver = {}, ClusterWriteReceiptResolver write_receipt = {}, ClusterJobPlanResolver job_plan_resolver = {},
                        ClusterProjectionResolver projections = {});
    ~ClusterQueryService();
    Endpoint endpoint() const;
    bool maintenance_available();
    // In-process only. The owner keeps its read pin through catalog publication.
    struct MaintenanceRead {
        std::shared_ptr<ExecutionLifecycle> lifecycle;
        std::function<CompiledQuery(const PlanningCheck &)> compile;
        std::function<void(const std::filesystem::path &)> consume;
    };
    void run_maintenance_read(MaintenanceRead, const CancellationContext &);
    void configure_compaction_monitor(std::string mode, bool enabled, std::function<uint64_t()> selector_pid = {},
                                      std::function<std::optional<uint64_t>()> pending_tables = {});
    bool maintenance_query_running(const std::string &query);
    std::string submit_maintenance_rewrite(const std::string &operation, const std::string &principal,
        const StatementPlan &plan);
    // Registry owns remote closing; observers receive only exact closed facts.
    void watch_query_drain(const SchedulingWorker &, const std::string &, std::function<void()>);
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace lemo
