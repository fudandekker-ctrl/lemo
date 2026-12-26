#pragma once
#include "lemo/catalog/provider.hpp"
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
namespace lemo::metadata {
// Routes object access without copying external Schema or table heads into SQLite.
class CatalogRouter final : public CatalogProvider {
    struct Mount { std::string id, name, connector, warehouse; };
  public:
    class DescriptionRead {
        friend class CatalogRouter;
        Mount mount_;
        MetadataTable table_;
        std::string version_;
        DescriptionRead(Mount mount, MetadataTable table, std::string version)
            : mount_(std::move(mount)), table_(std::move(table)), version_(std::move(version)) {}
    };
    // Capture only the mount registration under the service catalog lock.
    // Source filesystem/bridge work then uses owned values, never name lookup.
    DescriptionRead prepare_description(const MetadataTable &, const std::string &) const;
    MetadataTableDescription read_description(DescriptionRead, const std::function<void()> & = {}) const;
    MetadataRead plan_read(DescriptionRead, const std::string &expected_id, int64_t revision,
                           const std::string &request, const std::function<void()> &) const;
    CatalogRouter(CatalogProvider &, std::filesystem::path service_root, std::string hudi_bridge);
    ~CatalogRouter() override;
    std::vector<MetadataCatalog> catalogs() const override;
    MetadataCatalogDescription catalog(const std::string &) const override;
    std::vector<MetadataNamespace> namespaces(const std::string &) const override;
    MetadataNamespace database(const std::string &, const std::string &) const override;
    std::vector<MetadataTable> tables(const std::string &, const std::string &) const override;
    bool exists(const MetadataTable &) const override;
    MetadataTableDescription table(const MetadataTable &, const std::string &version = "") const override;
    MetadataTableDescription table_layout(const MetadataTable &, const std::string &) const override;
    bool external(const std::string &) const override;
    void attach(const std::string &, const std::string &, const std::string &, const std::string &) override;
    void attach(const std::string &, const std::string &, const std::string &, const std::string &,
                const std::function<void()> &lock_catalog);
    void detach(const std::string &, const std::string &) override;
    void refresh(const std::string &) const override;
    void manage(const std::string &, const std::string &, const std::string &, const std::string &,
                const MetadataProperties &) override;
  private:
    CatalogProvider &internal_;
    std::filesystem::path root_;
    std::string hudi_bridge_;
    struct RegistryReader;
    mutable std::mutex reader_mutex_;
    mutable std::unique_ptr<RegistryReader> idle_reader_;
    std::optional<Mount> lookup_mount(const std::string &) const;
    std::vector<Mount> mounts() const;
    Mount mount(const std::string &) const;
    void change(const std::string &, const std::string &, const std::string &, const std::string &,
                const std::string &, const std::function<void()> &lock_catalog = {});
    std::filesystem::path directory(const Mount &, const std::string &ns = "", const std::string &table = "") const;
    bool marker(const Mount &, const std::filesystem::path &) const;
    MetadataTableDescription load(const Mount &, const MetadataTable &, const std::function<void()> &,
                                  const std::string &version, MetadataRead *scan = nullptr) const;
};
} // namespace lemo::metadata
