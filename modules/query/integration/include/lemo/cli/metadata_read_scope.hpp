#pragma once
#include "lemo/catalog/metadata_model.hpp"
#include "lemo/query/compiled_query.hpp"
#include "lemo/plan/logical.hpp"
namespace lemo {
class MetadataReadScope : public ExecutionLifecycle {
public:
    virtual MetadataRead acquire(const MetadataTable &, int64_t revision, const std::string &expected_id,
                                 std::optional<MetadataIntegerEquality> equality = {},
                                 bool snapshot_only = false, const CancellationContext & = {}) = 0;
};
// Entry/transaction adapter owns identities and durable recovery. Master sees
// only ExecutionLifecycle; Registry owns all remote drain RPCs.
struct ReadScopeOwner;
class MetadataReadManager {
public:
    using DrainObserver = std::function<void(const SchedulingWorker &,const std::string &,std::function<void()>)>;
    explicit MetadataReadManager(Endpoint);
    ~MetadataReadManager();
    void activate(DrainObserver, std::string master);
    ReadScopeOwner journal_owner() const;
    void stop();
    // The caller supplies a query obtained from a durable handoff in the Catalog.
    bool query_drained(const std::string &query) const;
    std::shared_ptr<MetadataReadScope> create();
private:
    struct Impl;
    std::shared_ptr<Impl> impl_;
};
// Entry-owned version bindings for preparation Jobs.
// No fixed input files or partitions are replanned by this adapter.
struct MetadataReadJobVersion {
    MetadataTable table;
    SourceSnapshot snapshot;
    LogicalSchema schema;
};
class MetadataReadPlanningJobs final : public PlanningJobExecutor {
public:
    MetadataReadPlanningJobs(PlanningJobExecutor &, MetadataReadManager *, std::vector<MetadataReadJobVersion>, PlanningCheck,
        std::shared_ptr<MetadataReadScope> owner = {});
    DeliveredQueryResult run_job(CompiledQuery) override;
    PreparedExchangeOutputs run_exchanges(CompiledQuery, const std::vector<uint32_t> &) override;
    bool run_cache_fill(CompiledQuery, DiskCacheGeneration &) override;
    CompiledQuery bind_fixed_read(CompiledQuery);
    CompiledQuery bind_final_read(CompiledQuery);
    const std::vector<MetadataReadJobVersion> &fixed_versions() const { return versions_; }
private:
    CompiledQuery prepare(CompiledQuery, bool allow_share);
    std::shared_ptr<MetadataReadScope> owner_;
    bool borrowed_ = false;
    bool retired_ = false;
    PlanningJobExecutor &jobs_;
    MetadataReadManager *manager_;
    const std::vector<MetadataReadJobVersion> versions_;
    const PlanningCheck check_cancelled_;
};

// Bind preparation Jobs to the snapshots selected for the parent query.
std::optional<MetadataReadPlanningJobs> bind_metadata_read_jobs(
    PlanningJobExecutor *, MetadataReadManager *, const TableCatalog &,
    const std::function<MetadataTable(const std::string &)> &resolve_table, const PlanningCheck &,
    std::shared_ptr<MetadataReadScope> owner = {});

}
