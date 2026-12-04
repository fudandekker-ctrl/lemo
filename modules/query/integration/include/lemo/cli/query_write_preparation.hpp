#pragma once
#include "lemo/catalog/metadata_model.hpp"
#include "lemo/query/compiled_query.hpp"
#include "lemo/transport/endpoint.hpp"
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>

namespace lemo {
class ScopedQueryCompiler;
class NativePlanningRuntime;
class PlanningJobExecutor;
enum class QueryPlanningEngine;
struct TableOutput;
class InternalTransactionCleanup;
struct NativeQuery;
struct StatementPlan;
struct PreparedClusterWrite;
// Bind the existing table writer to a completed query compilation and revalidate
// the changed output contract, preserving actual native Stage provenance.
void bind_table_write_output(CompiledQuery &, TableOutput);
// Query-owned orchestration of the existing write preparation and publication
// callbacks. Catalog/transaction retain commit authority; no new state machine.
class QueryWritePreparer final {
public:
    using Authorize = std::function<void(const std::string &)>;
    using Target = std::function<MetadataTable(const std::string &)>;
    QueryWritePreparer(ScopedQueryCompiler, QueryPlanningEngine, std::shared_ptr<NativePlanningRuntime>, Authorize,
        std::set<std::string> internal_tables, std::map<std::string, std::string> catalog_tables,
        std::optional<Endpoint>, std::filesystem::path internal_warehouse,
        std::shared_ptr<InternalTransactionCleanup>, bool iceberg_metadata,
        std::filesystem::path metadata_writes, Target);
    PreparedClusterWrite operator()(const StatementPlan &, uint32_t partitions, const std::string &principal,
        const std::string &operation, bool pg_receipt, const PlanningCheck &, PlanningJobExecutor &) const;
private:
    using Prepare = std::function<PreparedClusterWrite(const StatementPlan &, uint32_t, const std::string &,
        const std::string &, bool, const PlanningCheck &, PlanningJobExecutor &)>;
    Prepare prepare_;
};
class QuerySchemaControl final {
public:
    using ManagedTarget = std::function<std::optional<std::string>(const std::string &)>;
    QuerySchemaControl(QueryWritePreparer::Authorize, QueryWritePreparer::Target, ManagedTarget,
        std::optional<Endpoint>, bool iceberg_metadata);
    std::string operator()(const std::string &bytes) const;
private:
    std::function<std::string(const std::string &)> control_;
};
class QueryWriteReceiptLookup final {
public:
    QueryWriteReceiptLookup(QueryWritePreparer::Authorize, std::optional<Endpoint>, bool iceberg_metadata);
    std::string operator()(const std::string &operation, const std::string &principal, const PlanningCheck & = {}) const;
private:
    std::function<std::string(const std::string &, const std::string &, const PlanningCheck &)> lookup_;
};
} // namespace lemo
