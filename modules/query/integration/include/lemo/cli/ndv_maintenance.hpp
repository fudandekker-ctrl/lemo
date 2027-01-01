#pragma once
#include "lemo/cli/read_statistics.hpp"
#include "lemo/plan/fixed_column_costs.hpp"
#include "lemo/catalog/metadata_model.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/plan/native_query.hpp"
#include <chrono>
#include <functional>
#include <memory>
#include <set>

namespace lemo {
class MetadataReadManager;
class ClusterQueryService;
class NativeReadPlanningApplication;
class ExecutionLifecycle;
struct Endpoint;

struct NdvDemand {
    MetadataTable table;
    SourceSnapshot snapshot;
    uint32_t field;
    bool key;
    bool collect_files = false;
    bool join_key = false;
};

// Only resolved, authorized managed bindings may be supplied. No plan or
// foreground pin survives this call.
std::vector<NdvDemand> ndv_demands(const ReadStatisticsInput &, const TableCatalog &,
                                   const std::map<std::string, MetadataTable> &bindings);

struct NdvMaintenanceOptions {
    std::string version;
    size_t capacity = 0;
    uint64_t rows_per_window = 0, files_per_window = 0;
    std::chrono::milliseconds window{}, retry_delay{};
};

struct NdvMaintenanceStats {
    size_t pending = 0;
    uint64_t merged = 0, dropped = 0, busy = 0, deferred = 0;
    uint64_t failures = 0, published = 0, skipped = 0;
};

// One optional background consumer per owner. The executor attaches the
// supplied lifecycle to its coordinator before dispatching any worker.
class NdvMaintenance {
public:
    using Available = std::function<bool()>;
    using Execute = std::function<metadata::NdvSample(const TableDefinition &, size_t,
        const std::shared_ptr<ExecutionLifecycle> &, const CancellationContext &)>;
    NdvMaintenance(NdvMaintenanceOptions, const Endpoint &, std::shared_ptr<MetadataReadManager>, Available, Execute);
    ~NdvMaintenance();
    void observe(const NativeQuery &, const TableCatalog &, const std::map<std::string, MetadataTable> &) noexcept;
    void offer(std::vector<NdvDemand>) noexcept;
    NdvMaintenanceStats stats() const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
NdvMaintenance::Execute master_ndv_executor(ClusterQueryService &, std::shared_ptr<NativeReadPlanningApplication>);
std::string ndv_engine_version();
std::map<std::string, FileGroupObservation> lookup_planning_ndv(
                 const Endpoint &, const ReadStatisticsInput &, const TableCatalog &,
                 const std::map<std::string, MetadataRead> &, const std::set<std::string> &internal_tables,
                 const CancellationContext &, bool observe, FixedCostCatalog *costs);
} // namespace lemo
