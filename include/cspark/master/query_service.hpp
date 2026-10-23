#pragma once
#include "cspark/master/coordinator.hpp"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/master/registry.hpp"

namespace cspark {
// The caller owns SQL semantics; this module only manages queries and execution.
using ClusterCompiler = std::function<ExecutionPlan(const std::string &, uint32_t)>;
// Resolves fixed sources/authorization and lowers an owned plan. Never re-parses SQL.
using ClusterPlanResolver = std::function<ExecutionPlan(const BoundPlan &, uint32_t, const std::string &)>;
using ClusterReadContextResolver = std::function<std::vector<BoundPlan>(const std::vector<std::string> &, const std::string &)>;
struct QueryConsumptionOptions {
    int lease_ms = 30000;
    int sweep_ms = 250;
};
struct ClusterCatalogSource {
    std::string source, endpoint, table;
};
class ClusterQueryService {
public:
    ClusterQueryService(Endpoint bind, std::string advertise_host, std::filesystem::path root,
                        ClusterCompiler compiler, NetworkOptions options = {}, int lease_ms = 5000,
                        ClusterPlanResolver plan_resolver = {}, QueryConsumptionOptions consumption = {}, ClusterReadContextResolver read_context = {}, std::vector<ClusterCatalogSource> catalog_sources = {});
    ~ClusterQueryService();
    Endpoint endpoint() const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace cspark
