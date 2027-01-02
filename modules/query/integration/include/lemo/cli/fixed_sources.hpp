#pragma once
#include "lemo/transport/endpoint.hpp"

#include "lemo/catalog/metadata_model.hpp"
#include "lemo/common/cancellation.hpp"
#include <functional>
#include <set>
#include "lemo/plan/native_query.hpp"
#include "lemo/table/scan.hpp"

namespace duckdb { class LogicalOperator; }
namespace lemo {
class MetadataReadScope;
TableDefinition fixed_metadata_source(const MetadataRead &);
enum class SourceAccess { Describe, Read };

class FixedSourceResolver {
public:
    using ManagedTarget = std::function<std::optional<std::string>(const std::string &)>;
    FixedSourceResolver(TableCatalog, std::map<std::string, std::string>, std::optional<Endpoint>,
        std::filesystem::path extensions, bool iceberg_metadata,
        ManagedTarget);

    bool uses_metadata_reads() const { return iceberg_metadata_; }
    TableDefinition operator()(const std::string &name, const std::optional<SourceSnapshot> &snapshot,
        SourceAccess, const std::shared_ptr<MetadataReadScope> &scope = {},
        std::optional<MetadataIntegerEquality> equality = {}, bool snapshot_only = false,
        const IcebergPartitionDomains &partitions = {}, PartitionFileSelectors *selectors = nullptr,
        const CancellationContext &check_cancelled = {},
        std::map<std::string, MetadataRead> *observed = nullptr) const;

private:
    TableCatalog tables_;
    std::map<std::string, std::string> catalog_tables_;
    std::optional<Endpoint> catalog_endpoint_;
    std::filesystem::path extensions_;
    bool iceberg_metadata_;
    ManagedTarget managed_target_;
};

using ScanDomains = std::map<std::string, IcebergPartitionDomains>;

// Pruning is keyed by source, even when both schemas reuse the same field IDs.
struct ProjectionPruning {
    IcebergPartitionDomains partitions;
    std::optional<MetadataIntegerEquality> equality;
};
using ProjectionPrunings = std::map<std::string, ProjectionPruning>;
ProjectionPrunings projection_prunings(duckdb::LogicalOperator &, const BoundRelation &left,
    const BoundRelation *right, bool master_scan, bool propagate_join_keys);

ScanDomains scan_partition_domains(const NativeQuery &, bool propagate_join_keys);
std::optional<MetadataIntegerEquality> fixed_source_integer_equality(const NativeQuery &);
void restrict_rewrite_sources(TableCatalog &, const std::vector<std::string> &rewrite_files);
} // namespace lemo
