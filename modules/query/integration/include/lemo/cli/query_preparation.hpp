#pragma once
#include "lemo/cli/read_statistics.hpp"
#include "lemo/plan/fixed_column_costs.hpp"
#include "lemo/catalog/metadata_model.hpp"
#include "lemo/query/compiled_query.hpp"
#include "lemo/plan/native_query.hpp"
#include "lemo/plan/source_binding.hpp"
#include "lemo/plan/native_optimizer.hpp"
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace duckdb { class LogicalOperator; }
namespace lemo {
struct DuckDBProjection;
class VerifiedProjection;
struct BoundProjectionView;
std::string export_bound_projection(const BoundProjectionView &);
struct NativePlanningOptions;
class FixedSourceResolver;
class MetadataReadScope;
class MetadataReadManager;
class NativePlanningRuntime;
class NativeReadPlanningApplication;
struct NativeReadCompilationResult;
void bind_broadcast_scan_preparation(NativeReadCompilationResult &, const PartitionFileSelectors &,
    bool dynamic_pruning, const NativeOptimizerOptions &);
enum class SourceAccess;

// Read-only source descriptions; no execution read transaction is acquired.
std::vector<SourceBinding> describe_source_bindings(const FixedSourceResolver &,
    const std::function<void(const std::string &)> &authorize, const std::vector<std::string> &names,
    const std::string &principal, const PlanningCheck &);

// Copyable query-owned replacement for the original fixed-source closure.
// The callable copies its resolver/authorization state, rather than sharing it.
class FixedQuerySources final {
public:
    FixedQuerySources(FixedSourceResolver, std::function<void(const std::string &)> authorize,
        bool iceberg_partition_pruning, bool iceberg_join_partition_pruning);
    TableCatalog operator()(const NativeQuery &, const std::string &principal, SourceAccess,
        const PlanningCheck &check_cancelled = {}, const std::shared_ptr<MetadataReadScope> &scope = {},
        std::optional<MetadataIntegerEquality> delete_equality = {}, bool master_scan = false,
        PartitionFileSelectors *selectors = nullptr,
        std::map<std::string, MetadataRead> *observed = nullptr) const;
private:
    friend class ScopedQueryCompiler;
    struct ProjectionInput {
        const BoundRelation &source;
        duckdb::LogicalOperator &plan;
        const BoundRelation *right = nullptr;
    };
    using Input = std::variant<std::reference_wrapper<const NativeQuery>, ProjectionInput>;
    using Resolve = std::function<TableCatalog(Input, SourceAccess,
        const PlanningCheck &, const std::shared_ptr<MetadataReadScope> &,
        std::optional<MetadataIntegerEquality>, bool, PartitionFileSelectors *, std::map<std::string, MetadataRead> *)>;
    bool metadata_reads_;
    std::function<void(const std::string &)> authorize_;
    Resolve resolve_;
};

// Already-resolved entry settings: defaults and command parsing stay in application.
struct ScopedQueryCompilerOptions {
    JoinStrategy strategy;
    NativeOptimizerOptions native_optimizer;
    bool auto_broadcast;
    int64_t auto_broadcast_threshold_bytes;
    uint64_t non_equi_broadcast_max_rows;
    bool adaptive_coalesce, source_aqe_enabled, source_coalesce_enabled, source_exchange_reuse;
    bool reuse_hash_partitioning, exchange_reuse, state_aggregates;
    bool dpp_reuse_broadcast_only = true;
    bool adaptive_broadcast = true;
    bool adaptive_skew = true;
    struct SourceOptions {
        bool row_group_splitting;
        bool small_file_packing;
        uint64_t partition_bytes;
        uint64_t file_open_cost_bytes;
    } source;
    using Observe = std::function<std::function<void()>(const ReadStatisticsInput &, const TableCatalog &, const std::string &)>;
    Observe observe = {};
    using Lookup = std::function<std::map<std::string, FileGroupObservation>(const ReadStatisticsInput &, const TableCatalog &,
        const std::map<std::string, MetadataRead> &, const PlanningCheck &, FixedCostCatalog *)>;
    Lookup lookup_stats = {};
    bool coalesce_fragment_result = false;
};
// A trusted, in-process handoff. The lease is aborted on abandonment or
// failure, and transfers to exactly one compiled Job (including EXPLAIN).
class ScopedProjectionRead final {
public:
    ~ScopedProjectionRead();
    ScopedProjectionRead(const ScopedProjectionRead &) = delete;
    ScopedProjectionRead &operator=(const ScopedProjectionRead &) = delete;
    CompiledQuery compile(const PlanningCheck &);
private:
    friend class ScopedQueryCompiler;
    struct State;
    explicit ScopedProjectionRead(std::unique_ptr<State>);
    CompiledQuery compile(const PlanningCheck &,
        const std::function<TableCatalog(duckdb::LogicalOperator &, State &)> &pin);
    std::unique_ptr<State> state_;
};

class ScopedQueryCompiler final {
public:
    using ManagedTarget = std::function<std::optional<std::string>(const std::string &)>;
    ScopedQueryCompiler(std::shared_ptr<MetadataReadManager>, std::map<std::string, std::string> catalog_tables,
        ManagedTarget, std::shared_ptr<NativePlanningRuntime>, std::shared_ptr<NativeReadPlanningApplication>,
        FixedQuerySources, ScopedQueryCompilerOptions);
    CompiledQuery operator()(const NativeQuery &, uint32_t partitions, const std::string &principal,
        const PlanningCheck &, std::optional<MetadataIntegerEquality> delete_equality,
        const std::vector<std::string> &rewrite_files, bool master_scan,
        PlanningJobExecutor *jobs = nullptr, bool table_write = false,
        const std::vector<std::string> &import_files = {}, bool preserve_import_file = false) const;
    // Ordinary reads and EXPLAIN prefer an eligible single-table fragment.
    // EXPLAIN has no executor and cannot run preparation Jobs.
    CompiledQuery compile_master_read(const NativeQuery &, uint32_t partitions, const std::string &principal,
        const PlanningCheck &, bool master_scan, PlanningJobExecutor *jobs = nullptr) const;
    // Synchronous with binding. A null result leaves the original binding
    // available for compatibility encoding. Compile only after leaving Binder.
    std::unique_ptr<ScopedProjectionRead> try_prepare_master_projection(
        duckdb::LogicalOperator &, const std::string &environment, const DuckDBProjection &,
        const BoundRelation &, const LogicalSchema &output, uint32_t partitions,
        const std::string &principal, const PlanningCheck &, bool master_scan, bool explain) const;
    bool allows_shared_join() const;
    bool can_receive_projection(uint32_t partitions, size_t sources = 1) const;
    CompiledQuery compile_master_projection(const VerifiedProjection &, uint32_t partitions,
        const std::string &principal, const PlanningCheck &, bool master_scan) const;
    // The isolated resolver also admits the experimental multi-stage shapes.
    CompiledQuery compile_isolated_read(const NativeQuery &, uint32_t partitions, const std::string &principal,
        const PlanningCheck &, PlanningJobExecutor &, bool master_scan) const;
private:
    enum class Route { Standard, MasterRead, IsolatedRead };
    CompiledQuery compile(const NativeQuery &, uint32_t, const std::string &,
        const PlanningCheck &, std::optional<MetadataIntegerEquality>, const std::vector<std::string> &,
        bool, PlanningJobExecutor *, bool, const std::vector<std::string> &, bool, Route) const;
    class ReadPlans;
    std::shared_ptr<ReadPlans> read_plans_;
    std::shared_ptr<MetadataReadManager> read_manager_;
    std::map<std::string, std::string> catalog_tables_;
    ManagedTarget managed_target_;
    std::shared_ptr<NativeReadPlanningApplication> application_;
    FixedQuerySources fixed_sources_;
    ScopedQueryCompilerOptions options_;
    std::shared_ptr<NativePlanningRuntime> runtime_;
    NativePlanningOptions planning_options() const;
    std::unique_ptr<ScopedProjectionRead::State> begin_projection(const BoundRelation &, uint32_t,
        const std::string &, const PlanningCheck &, bool explain) const;
};
} // namespace lemo
