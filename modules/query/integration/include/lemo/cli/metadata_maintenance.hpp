#pragma once
#include "lemo/catalog/metadata_model.hpp"
#include <functional>
#include <memory>

namespace lemo {
class MetadataClient;
struct Endpoint;
class ClusterQueryService;
class MetadataReadManager;
struct StatementPlan;
struct MetadataMaintenanceOptions {
    std::string source, principal;
    std::optional<int64_t> partition;
    bool enabled = true;
    uint64_t target_bytes = lemo::metadata_rewrite_byte_limit;
    uint64_t bytes_per_second = 8 * 1024 * 1024;
    int interval_ms = 10000;
    size_t min_files = 4;
};
// Coordinates the existing maintenance query/catalog handoff. The product owns
// this service's lifetime; query and catalog retain execution and commit authority.
class MetadataMaintenanceService {
public:
    using Targets = std::map<std::string, MetadataTable>;
    using Discover = std::function<Targets(MetadataClient &)>;
    using Resolve = std::function<MetadataTable(const std::string &)>;
    MetadataMaintenanceService(MetadataMaintenanceOptions, Discover, Resolve,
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
