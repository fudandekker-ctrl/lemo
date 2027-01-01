#pragma once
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
#include <vector>

namespace lemo {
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
    using Resolve = std::function<TableCatalog(const NativeQuery &, const std::string &, SourceAccess,
        const PlanningCheck &, const std::shared_ptr<MetadataReadScope> &,
        std::optional<MetadataIntegerEquality>, bool, PartitionFileSelectors *, std::map<std::string, MetadataRead> *)>;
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
    using Observe = std::function<std::function<void()>(const NativeQuery &, const TableCatalog &, const std::string &)>;
    Observe observe = {};
    std::function<std::map<std::string, FileGroupObservation>(const NativeQuery &, const TableCatalog &,
        const std::map<std::string, MetadataRead> &, const PlanningCheck &, FixedCostCatalog *)> lookup_stats = {};
    bool coalesce_fragment_result = false;
    bool single_table_fragments = false;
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
    // Only the standard Master's ordinary read and EXPLAIN resolvers use
    // this entry. EXPLAIN has no executor and cannot run preparation Jobs.
    CompiledQuery compile_master_read(const NativeQuery &, uint32_t partitions, const std::string &principal,
        const PlanningCheck &, bool master_scan, PlanningJobExecutor *jobs = nullptr) const;
    // The isolated resolver also admits the experimental multi-stage shapes.
    CompiledQuery compile_isolated_read(const NativeQuery &, uint32_t partitions, const std::string &principal,
        const PlanningCheck &, PlanningJobExecutor &, bool master_scan) const;
private:
    enum class Route { Standard, MasterRead, IsolatedRead };
    using Compile = std::function<CompiledQuery(const NativeQuery &, uint32_t, const std::string &,
        const PlanningCheck &, std::optional<MetadataIntegerEquality>, const std::vector<std::string> &,
        bool, PlanningJobExecutor *, bool, const std::vector<std::string> &, bool, Route)>;
    Compile compile_;
};
} // namespace lemo
