#pragma once
#include "cspark/master/coordinator.hpp"
#include "cspark/master/compiled_query.hpp"
#include "cspark/plan/plan.hpp"
#include "cspark/plan/statement.hpp"
#include "cspark/plan/native_analysis.hpp"
#include "cspark/protocol/write_result.hpp"
#include "cspark/master/registry.hpp"
#include <stdexcept>

namespace cspark {
// Resolves fixed sources/authorization and lowers an owned plan. Never re-parses SQL.
using ClusterPlanResolver = std::function<CompiledQuery(const NativeQuery &, uint32_t, const std::string &)>;
using ClusterNativeDescribeResolver = std::function<NativeAnalysisResult(const NativeAnalysisRequest &, const std::string &)>;
using ClusterReadContextResolver = std::function<std::vector<SourceBinding>(const std::vector<std::string> &, const std::string &)>;
struct ClusterQueryError : std::runtime_error {
    std::string sqlstate;
    ClusterQueryError(std::string state, const std::string &message)
        : std::runtime_error(message), sqlstate(std::move(state)) {}
};
struct PreparedClusterWrite {
    ExecutionPlan plan;
    // Called only after effective Attempt selection and cancellation/publication arbitration.
    std::function<WriteResult(const std::vector<ResultManifest> &, const std::string &)> publish;
};
using ClusterWriteResolver = std::function<PreparedClusterWrite(const StatementPlan &, uint32_t,
                                                               const std::string &, const std::string &)>;
struct QueryConsumptionOptions {
    int lease_ms = 30000;
    int sweep_ms = 250;
    // Current-service on-demand result partitions, including in-flight downloads.
    // Released after the cursor drops/deletes each partition. Metadata, Worker
    // retained payloads, spill and merged result files have separate ownership.
    uint64_t result_staging_bytes = 8ULL * 1024 * 1024 * 1024;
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
                        ClusterPlanResolver plan_resolver = {}, QueryConsumptionOptions consumption = {}, ClusterReadContextResolver read_context = {}, std::vector<ClusterCatalogSource> catalog_sources = {}, ClusterWriteResolver write_resolver = {}, ClusterNativeDescribeResolver native_describe = {});
    ~ClusterQueryService();
    Endpoint endpoint() const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace cspark
