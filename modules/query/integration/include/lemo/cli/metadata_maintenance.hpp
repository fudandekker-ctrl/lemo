#pragma once
#include "lemo/catalog/metadata_model.hpp"
#include "lemo/common/cancellation.hpp"
#include <functional>
#include <memory>

namespace lemo {
class MetadataClient;
struct Endpoint;
class ClusterQueryService;
class MetadataReadManager;
struct StatementPlan;
struct TableDefinition;
// The read owner keeps the dedicated pin until participating workers drain.
// Execute must run the full unfiltered scan and return only its selected final row.
using NdvExecution = std::function<metadata::NdvSample(const TableDefinition &, size_t, const CancellationContext &)>;
metadata::NdvDecision collect_managed_ndv(MetadataClient &, const MetadataRead &, const std::string &version,
                                         const metadata::NdvPolicy &, const NdvExecution &,
                                         const CancellationContext & = {});
struct MetadataMaintenanceOptions {
    std::string source, principal;
    std::optional<int64_t> partition;
    bool enabled = true;
    uint64_t target_bytes = lemo::metadata_rewrite_byte_limit;
    uint64_t bytes_per_second = 8 * 1024 * 1024;
    int interval_ms = 10000;
    size_t min_files = 4;
};
class MetadataRewriteSelector {
public:
    using Targets = std::map<std::string, MetadataTable>;
    // One namespace per discovery step. No value ends the current sweep.
    using Discover = std::function<std::optional<Targets>(MetadataClient &)>;
    using NextCheck = std::function<std::optional<std::pair<std::string,MetadataDataRewriteCheck>>(MetadataClient &)>;
    using Candidate = std::pair<std::string,MetadataRewritePreview>;
    MetadataRewriteSelector(MetadataMaintenanceOptions, Discover, NextCheck, const Endpoint &,
        const std::filesystem::path &);
    ~MetadataRewriteSelector();
    std::optional<Candidate> select();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
// Master owns dispatch and recovery in both deployment modes.
class MetadataMaintenanceService {
public:
    using Select = std::function<std::optional<MetadataRewriteSelector::Candidate>()>;
    using Resolve = std::function<MetadataTable(const std::string &)>;
    using Sample = std::function<void(MetadataClient &)>;
    MetadataMaintenanceService(MetadataMaintenanceOptions, Select, Resolve, Sample,
        const Endpoint &, ClusterQueryService &, const std::filesystem::path &,
        std::shared_ptr<MetadataReadManager>);
    ~MetadataMaintenanceService();
    MetadataMaintenanceService(const MetadataMaintenanceService &) = delete;
    MetadataMaintenanceService &operator=(const MetadataMaintenanceService &) = delete;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
StatementPlan make_metadata_rewrite_statement(const std::string &, const MetadataRewritePreview &);
} // namespace lemo
