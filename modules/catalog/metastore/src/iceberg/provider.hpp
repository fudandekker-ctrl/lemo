#pragma once
#include "lemo/catalog/provider.hpp"
#include "../catalog_manager.hpp"
#include "sqlite_store.hpp"
#include <array>
#include <functional>
#include <mutex>
#include <iceberg/file_io.h>
#include <iceberg/schema.h>
namespace lemo::metadata {
namespace provider_description_detail {
struct Entry;
class Cache {
  public:
    static constexpr size_t max_json_bytes = 64 * 1024;
    static constexpr size_t capacity = 16;
    std::shared_ptr<const Entry> find(const std::string &json, bool schema) const;
    void insert(std::shared_ptr<const Entry> entry);
  private:
    mutable std::mutex mutex_;
    std::array<std::shared_ptr<const Entry>, capacity> entries_;
    size_t next_ = 0;
};
} // namespace provider_description_detail

// The IO factory injects existing immutable-file access. Neither
// the public provider nor dispatcher depends on the transaction service.
class InternalIcebergProvider final : public CatalogProvider {
  public:
    using IOFactory = std::function<std::shared_ptr<iceberg::FileIO>(std::shared_ptr<SqliteStore>)>;
    InternalIcebergProvider(CatalogManager &, std::filesystem::path root, IOFactory, std::string warehouse = {});
    std::vector<MetadataCatalog> catalogs() const override;
    MetadataCatalogDescription catalog(const std::string &) const override;
    std::vector<MetadataNamespace> namespaces(const std::string &) const override;
    MetadataNamespace database(const std::string &, const std::string &) const override;
    std::vector<MetadataTable> tables(const std::string &, const std::string &) const override;
    bool exists(const MetadataTable &) const override;
    MetadataTableDescription table(const MetadataTable &, const std::string &version = "") const override;
    MetadataTableDescription table_layout(const MetadataTable &, const std::string &) const override;
    MetadataTableDescription table(const MetadataTable &, const std::string &, const std::function<void()> &) const;
    MetadataTableDescription table_layout(const MetadataTable &, const std::string &, const std::function<void()> &) const;
    // Capture under the service's catalog/table locks. The service protects this
    // exact immutable JSON until read_description returns; no store/name lookup
    // is allowed after releasing those locks.
    struct DescriptionRead {
        std::string catalog_id;
        MetadataTableDescription description;
        std::shared_ptr<iceberg::FileIO> io;
        bool schema;
    };
    DescriptionRead prepare_description(const MetadataTable &, const std::string &, bool schema) const;
    MetadataTableDescription read_description(DescriptionRead, const std::function<void()> & = {}) const;
    void manage(const std::string &, const std::string &, const std::string &, const std::string &,
                const MetadataProperties &) override;
  private:
    CatalogManager &manager_;
    std::filesystem::path root_;
    IOFactory io_;
    std::string warehouse_;
    MetadataTableDescription load(const MetadataTable &, const std::string &, bool schema, const std::function<void()> &cancelled = {}) const;
    std::shared_ptr<SqliteStore> store(const std::string &catalog_id) const;
    std::shared_ptr<SqliteStore> description_reader(const std::string &catalog_id) const;
    mutable provider_description_detail::Cache descriptions_;
    mutable std::mutex reader_mutex_;
    mutable std::string reader_catalog_;
    mutable std::shared_ptr<SqliteStore> reader_;
    MetadataCatalog info(const CatalogObject &) const;
};
struct IcebergSchemas {
    LogicalSchema logical;
    StorageSchema storage;
};
IcebergSchemas iceberg_schemas(const iceberg::Schema &);
} // namespace lemo::metadata
