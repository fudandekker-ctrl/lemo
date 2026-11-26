#pragma once
#include "lemo/master/coordinator.hpp"
#include "lemo/master/compiled_query.hpp"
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
using ClusterNativeDescribeResolver = std::function<NativeAnalysisResult(const NativeAnalysisRequest &, const std::string &)>;
using ClusterSchemaResolver = std::function<std::string(const std::string &)>;
using ClusterReadContextResolver = std::function<std::vector<SourceBinding>(const std::vector<std::string> &, const std::string &)>;
using ClusterWriteReceiptResolver = std::function<std::string(const std::string &, const std::string &)>;
struct ClusterQueryError : std::runtime_error {
    std::string sqlstate;
    ClusterQueryError(std::string state, const std::string &message)
        : std::runtime_error(message), sqlstate(std::move(state)) {}
};
struct PreparedClusterWrite {
    CompiledQuery plan;
    // Called only after effective Attempt selection and cancellation/publication arbitration.
    std::function<WriteResult(const std::vector<ResultManifest> &, const std::string &)> publish;
    std::function<void(const std::string &)> prepare; // Durable begin before any Task dispatch.
    TableAttemptObserver table_attempt;
    std::function<void(const std::string &)> abort_unpublished;
};
using ClusterWriteResolver = std::function<PreparedClusterWrite(const StatementPlan &, uint32_t,
                                                               const std::string &, const std::string &, bool, const PlanningCheck &)>;
struct QueryConsumptionOptions {
    int lease_ms = 30000;
    int sweep_ms = 250;
    // Per-owner renewal cadence, below the fixed one-hour Worker result hold.
    int result_renew_ms = 600000;
};
struct ClusterCatalogSource {
    std::string source, endpoint, table;
};
class ClusterQueryService {
public:
    ClusterQueryService(Endpoint bind, std::string advertise_host, std::filesystem::path root,
                        NetworkOptions options = {}, int lease_ms = 60000,
                        ClusterPlanResolver plan_resolver = {}, QueryConsumptionOptions consumption = {}, ClusterReadContextResolver read_context = {}, std::vector<ClusterCatalogSource> catalog_sources = {}, ClusterWriteResolver write_resolver = {}, ClusterNativeDescribeResolver native_describe = {}, ClusterSchemaResolver schema_resolver = {}, ClusterWriteReceiptResolver write_receipt = {}, ClusterJobPlanResolver job_plan_resolver = {});
    ~ClusterQueryService();
    Endpoint endpoint() const;
    bool maintenance_available();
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
