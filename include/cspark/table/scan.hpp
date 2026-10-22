#pragma once
#include "cspark/catalog/catalog_service.hpp"
#include "cspark/plan/logical.hpp"
#include <memory>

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
    explicit S3FileIO(std::filesystem::path extension_directory);
    std::string read_metadata(const std::string &uri) const override;
    std::string canonical_uri(const std::string &uri) const override;
    std::string scan_location(const std::string &uri) const override;
    void configure(DuckDBExecutor &executor) const override;
private:
    std::filesystem::path extension_directory_;
};
// Owns process-local bridge locations; keep alive through all scans using them.
// One namespace per instance. Only request_stop may run concurrently with use.
class HdfsFileIO final : public FileIO {
public:
    HdfsFileIO(std::filesystem::path extensions, std::string endpoint,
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
};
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
private:
    std::filesystem::path extension_directory_;
};
// Conservative v2 reachability through the supplied FileIO: includes all snapshots, manifest entries
// (also deleted entries), statistics objects and recursively retained metadata logs.
// Returns canonical sorted URIs or fails; never substitutes an empty set on error.
std::vector<std::string> collect_iceberg_references(const std::string &metadata_uri,
    const std::string &table_id, const std::filesystem::path &extension_directory, const FileIO &io);
// Compatibility wrapper for local-only callers.
std::vector<std::string> collect_local_iceberg_references(const std::string &metadata_uri,
    const std::string &table_id, const std::filesystem::path &extension_directory);
class ScanPlanner {
public:
    ScanPlanner(CatalogClient &catalog, const TableFormat &format, const FileIO &io);
    PlannedScan pin(const std::string &table, std::optional<int64_t> revision = {}) const;
private:
    CatalogClient &catalog_;
    const TableFormat &format_;
    const FileIO &io_;
};
} // namespace cspark
