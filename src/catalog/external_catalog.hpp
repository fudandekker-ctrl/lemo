#pragma once
#include "cspark/catalog/provider.hpp"
#include <filesystem>
namespace cspark::metadata {
// Routes object access without copying external Schema or table heads into SQLite.
class CatalogRouter final : public CatalogProvider {
  public:
    CatalogRouter(CatalogProvider &, std::filesystem::path service_root, std::string hudi_bridge);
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
    void detach(const std::string &, const std::string &) override;
    void refresh(const std::string &) const override;
    void manage(const std::string &, const std::string &, const std::string &, const std::string &,
                const MetadataProperties &) override;
    void legacy_manage(const std::string &, const std::string &, const std::string &) override;
  private:
    struct Mount { std::string id, name, connector, warehouse; };
    CatalogProvider &internal_;
    std::filesystem::path root_;
    std::string hudi_bridge_;
    std::vector<Mount> mounts() const;
    Mount mount(const std::string &) const;
    void change(const std::string &, const std::string &, const std::string &, const std::string &, const std::string &);
    std::filesystem::path directory(const Mount &, const std::string &ns = "", const std::string &table = "") const;
    bool marker(const Mount &, const std::filesystem::path &) const;
    MetadataTableDescription load(const Mount &, const MetadataTable &) const;
};
} // namespace cspark::metadata
