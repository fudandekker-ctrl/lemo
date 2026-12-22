#pragma once
#include "lemo/catalog/catalog_model.hpp"
#include "lemo/storage/file_io.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/plan/logical.hpp"
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <utility>
#include <vector>

namespace lemo {
class CatalogClient;
// Optional hints for an already pinned managed read. No new file discovery.
void collect_managed_row_groups(TableCatalog &tables, uint64_t target_bytes,
                                const CancellationContext &check_cancelled);
struct PlannedScan {
    CatalogSnapshot catalog_snapshot;
    int64_t table_snapshot_id = 0;
    TableDefinition table;
    std::optional<uint32_t> integer_identity_partition;
    // Only files with proven partition data are present. A null value is a
    // known SQL NULL; absent files must be retained by dynamic pruning.
    std::map<std::string,std::optional<int64_t>> file_partition_values;
};
struct IcebergPartitionDomain {
    // Sorted disjoint closed intervals. DECIMAL values are signed unscaled integers.
    std::vector<std::pair<__int128, __int128>> intervals;
    bool includes_null = false;
    // TEXT predicates contribute discrete binary-equality values.
    std::optional<std::set<std::string, std::less<>>> text_values;

    bool overlaps(__int128 lower, __int128 upper) const;
};
using IcebergPartitionDomains = std::map<uint32_t, IcebergPartitionDomain>;
class TableFormat {
public:
    virtual ~TableFormat() = default;
    virtual PlannedScan plan(const CatalogSnapshot &snapshot, const FileIO &io) const = 0;
};
// Initial adapter: Iceberg v2 flat supported schema, live Parquet data files.
// Rejects delete files and schema mapping rather than silently reading wrong rows.
class IcebergTableFormat final : public TableFormat {
public:
    explicit IcebergTableFormat(std::filesystem::path extension_directory);
    PlannedScan plan(const CatalogSnapshot &snapshot, const FileIO &io) const override;
    // Caller holds a read transaction and supplies the native Iceberg UUID in
    // snapshot.table_id. The managed writer has already validated Parquet.
    PlannedScan plan_pinned(const CatalogSnapshot &snapshot, int64_t snapshot_id,
                            const FileIO &io, const IcebergPartitionDomains &domains = {},
                            bool retain_partition_values = false,
                            const CancellationContext &check_cancelled = {}) const;
private:
    PlannedScan plan_impl(const CatalogSnapshot &snapshot, const FileIO &io,
                          std::optional<int64_t> pinned_snapshot,
                          const IcebergPartitionDomains &domains, bool retain_partition_values,
                          const CancellationContext &check_cancelled) const;
    std::filesystem::path extension_directory_;
};
class ScanPlanner {
public:
    ScanPlanner(CatalogClient &catalog, const TableFormat &format, const FileIO &io);
    PlannedScan plan(const std::string &table, std::optional<int64_t> revision = {}) const;
private:
    CatalogClient &catalog_;
    const TableFormat &format_;
    const FileIO &io_;
};
} // namespace lemo
