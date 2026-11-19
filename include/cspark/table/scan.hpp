#pragma once
#include "cspark/catalog/catalog_service.hpp"
#include "cspark/plan/logical.hpp"
#include <memory>
#include <set>
#include <stdexcept>
#include <utility>
#include <vector>

namespace cspark {
class DuckDBExecutor;
// Metadata and durable data access are distinct from ephemeral Shuffle transport.
class FileIO {
public:
    virtual ~FileIO() = default;
    virtual std::string read_metadata(const std::string &uri) const = 0;
    // Durable, normalized identity for plans, deduplication and reference indexes.
    virtual std::string canonical_uri(const std::string &uri) const = 0;
    // Process-local read location only; never persist this result.
    virtual std::string scan_location(const std::string &uri) const = 0;
    virtual void configure(DuckDBExecutor &executor) const = 0;
};
class LocalFileIO final : public FileIO {
public:
    std::string read_metadata(const std::string &uri) const override;
    std::filesystem::path local_path(const std::string &uri) const;
    std::string canonical_uri(const std::string &uri) const override;
    std::string scan_location(const std::string &uri) const override;
    void configure(DuckDBExecutor &) const override {};
};
class S3FileIO final : public FileIO {
public:
    std::string read_metadata(const std::string &uri) const override;
    std::string canonical_uri(const std::string &uri) const override;
    std::string scan_location(const std::string &uri) const override;
    void configure(DuckDBExecutor &executor) const override;
};
// Owns process-local native read capabilities; keep alive through all scans using them.
// One namespace per instance. Only request_stop may run concurrently with use.
class HdfsFileIO final : public FileIO {
public:
    HdfsFileIO(std::string endpoint,
               std::string authority, std::string user = {});
    ~HdfsFileIO();
    HdfsFileIO(const HdfsFileIO &) = delete;
    HdfsFileIO &operator=(const HdfsFileIO &) = delete;
    std::string canonical_uri(const std::string &uri) const override;
    std::string scan_location(const std::string &uri) const override;
    std::string read_metadata(const std::string &uri) const override;
    void configure(DuckDBExecutor &executor) const override;
    void request_stop();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
struct PlannedScan {
    CatalogSnapshot catalog_snapshot;
    int64_t table_snapshot_id = 0;
    TableDefinition table;
    std::optional<uint32_t> integer_identity_partition;
    // Only files with proven partition data are present. A null value is a
    // known SQL NULL; absent files must be retained by dynamic pruning.
    std::map<std::string,std::optional<int64_t>> file_partition_values;
};
class IcebergManifestScanLimit : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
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
                            bool retain_partition_values = false) const;
private:
    PlannedScan plan_impl(const CatalogSnapshot &snapshot, const FileIO &io,
                          std::optional<int64_t> pinned_snapshot,
                          const IcebergPartitionDomains &domains, bool retain_partition_values) const;
    std::filesystem::path extension_directory_;
};
// Conservative v2 reachability through the supplied FileIO: includes all snapshots, manifest entries
// (also deleted entries), statistics objects and recursively retained metadata logs.
// Returns canonical sorted URIs or fails; never substitutes an empty set on error.
std::vector<std::string> collect_iceberg_references(const std::string &metadata_uri,
    const std::string &table_id, const std::filesystem::path &extension_directory, const FileIO &io);
class ScanPlanner {
public:
    ScanPlanner(CatalogClient &catalog, const TableFormat &format, const FileIO &io);
    PlannedScan plan(const std::string &table, std::optional<int64_t> revision = {}) const;
private:
    CatalogClient &catalog_;
    const TableFormat &format_;
    const FileIO &io_;
};
} // namespace cspark
