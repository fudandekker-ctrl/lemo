#pragma once
#include "warehouse.hpp"
#include "cspark/catalog/metadata_client.hpp"
#include <iceberg/manifest/manifest_entry.h>
#include <iceberg/schema.h>
#include <iceberg/partition_spec.h>
#include <optional>
namespace cspark::metadata {
struct ValidatedFileSet {
    std::vector<std::shared_ptr<iceberg::DataFile>> files;
    std::vector<std::string> identities;
};
// Rebuildable, operation-bound validation material, never a second table head.
// The authoritative selected set and operation state remain in SqliteStore.
class ValidatedFiles {
public:
    ValidatedFiles(std::filesystem::path root, std::shared_ptr<Warehouse> warehouse)
        : root_(std::move(root)), warehouse_(std::move(warehouse)) {}
    std::optional<ValidatedFileSet> load(const MetadataWrite &, const std::vector<MetadataFile> &,
                                        std::shared_ptr<iceberg::Schema>, const std::shared_ptr<iceberg::PartitionSpec> &) const;
    void remove(const MetadataWrite &, const std::vector<MetadataFile> &) const;
    void save(const MetadataWrite &, const std::vector<MetadataFile> &,
              const ValidatedFileSet &, std::shared_ptr<iceberg::Schema>, const std::shared_ptr<iceberg::PartitionSpec> &) const;
private:
    bool enabled() const;
    std::string key(const MetadataWrite &, const std::vector<MetadataFile> &) const;
    std::filesystem::path root_;
    std::shared_ptr<Warehouse> warehouse_;
};
}
